"""IM-neutral output admission and atomic turn-result commitment."""
from __future__ import annotations

from dataclasses import asdict, replace
import json
from pathlib import Path
import time
from typing import Literal

from azimuthd.core.storage import inbox
from azimuthd.core.edge.ports.platform_registry import behavior
from azimuthd.core.edge.ports.contracts import Part, Target, TurnResult, signed_message_id
from azimuthd.core.edge.ports.wire import dumps, uid
from azimuthd.core.exposure.delivery_text import address_kind, plain_text_parts, plain_text_request
from azimuthd.core.authority.field_policy import field_key


_NO_REPLY_SUFFIX = '[[cortex:no-reply]]'


def turn_reply_anchor(store, session, turn_id: str) -> str | None:
    """Resolve a native quote from this turn's user inputs, never its route."""
    if session.config.get('observation'):
        return None
    from azimuthd.core.edge.ports.legacy_wire import legacy_input_kind

    # A bound prompt can precede native consumption. Once any input has
    # been accepted, only accepted user inputs count (not staged steers).
    rows = store.db.execute(
        """SELECT i.source_context, i.source_key FROM inbox i
           WHERE i.session_id=? AND i.turn_id=? AND i.kind='user'
             AND i.state IN ('processing', 'staged')
             AND (i.state='processing' OR (
                 i.disposition='turn_input'
                 AND NOT EXISTS (SELECT 1 FROM inbox p WHERE p.session_id=i.session_id
                                 AND p.turn_id=i.turn_id AND p.state='processing')))
           ORDER BY i.created DESC, i.rowid DESC""",
        (session.session_id, turn_id),
    )
    for raw_context, source_key in rows:
        try:
            context = json.loads(raw_context or '{}')
            # Imported scheduled runs may still have a legacy 'user' row
            # carrying their taskbook's historical source message.
            if (not isinstance(context, dict) or context.get('origin') == 'scheduled'
                    or legacy_input_kind('user', source_key, context)):
                continue
            if message_id := signed_message_id(context.get('source_message_id')):
                return message_id
        except ValueError:
            continue
    return None


def _without_inferred_reply(request):
    if isinstance(request, dict) and request.get('implicit_reply_to'):
        return {key: value for key, value in request.items()
                if key not in {'reply_to_message_id', 'implicit_reply_to'}}
    return request


def _final_reply_parts(parts: tuple[Part, ...]) -> tuple[Part, ...]:
    """Clean automatic model replies at admission, not explicit sends or saved results."""
    visible = []
    for part in parts:
        if part.kind not in {'text', 'markdown'} or not part.text.rstrip().endswith(_NO_REPLY_SUFFIX):
            visible.append(part)
            continue
        text = part.text.rstrip()
        if text.lstrip() == _NO_REPLY_SUFFIX:
            continue
        prefix = text[:-len(_NO_REPLY_SUFFIX)]
        if prefix.endswith('\\'):
            # Preserve a Markdown-escaped literal.
            trailing_slashes = len(prefix) - len(prefix.rstrip('\\'))
            if trailing_slashes % 2:
                visible.append(part)
                continue
        if '\n' in part.text or text.startswith(('    ', '\t')):
            try:
                from markdown_it import MarkdownIt
            except ImportError:
                # Without the parser, retain ambiguous code examples. A normal
                # multi-line prose suffix is still stripped.
                if any(line.lstrip().startswith(('```', '~~~')) or line.startswith(('    ', '\t'))
                       for line in text.splitlines()):
                    visible.append(part)
                    continue
                MarkdownIt = None
            line = text.count('\n')
            if MarkdownIt is not None and any(token.type in {'fence', 'code_block'} and token.map[0] <= line < token.map[1]
                   for token in MarkdownIt('commonmark').parse(part.text)):
                visible.append(part)
                continue
        # Closed inline examples end with a backtick, not with the marker.
        if prefix.rstrip():
            visible.append(replace(part, text=prefix.rstrip()))
    return tuple(visible)


def _display_thread_root(parts: tuple[Part, ...], title: str) -> Part | None:
    clean_title = (title or '').strip()
    if clean_title:
        return Part('text', text=clean_title[:3000])
    if parts and parts[0].kind == 'text' and 0 < len(parts[0].text.strip()) <= 3000:
        return None
    for part in parts:
        if part.text:
            for raw_line in part.text.splitlines():
                line = raw_line.lstrip('#').strip()
                if line:
                    return Part('text', text=line[:200])
    fallback = (parts[0].name or Path(parts[0].path).name) if parts and (parts[0].name or parts[0].path) else ''
    return Part('text', text=(fallback.strip()[:200] or 'Poster'))


def outbound_grant(store, source, request):
    """Read an exact source turn; only genuinely turnless jobs use task admission."""
    from azimuthd.core.authority import task_authority
    from azimuthd.core.authority.grant import TurnGrant
    if not isinstance(request, dict):
        return TurnGrant()
    task = task_authority.outgoing_task(store, source.session_id, request)
    if request.get('source_turn_id'):
        return task_authority.grant_for(store, source, turn_id=request['source_turn_id'])
    if task:
        return task_authority.grant_for_task(store, source, task)
    return TurnGrant()


def check_c2c_destination(store, source, request, target, *, recipient=None, normalize=None, custody_grant=None):
    """Check both ends of a pinned or rebound route against the issuing turn."""
    from azimuthd.core.authority.task_authority import check_c2c_address
    requested = Target(**request['requested_target']) if request.get('requested_target') else None
    if normalize and requested:
        requested = normalize(requested)
    return check_c2c_address(store, source, request.get('source_turn_id'), target,
                             requested_target=requested, recipient=recipient,
                             new_thread=request.get('destination') == 'new_thread', custody_grant=custody_grant)


def require_message_capability(grant, target, mode, request_key, request, parts):
    """Check the business operation, never a rendered part or native retry key."""
    if grant.send_limits is None:
        return
    destination = request.get('destination', 'existing')
    # Binding a new root changes the transport address, not the requested action.
    raw = request.get('requested_target')
    requested = Target(**raw) if raw else target
    address = address_kind(requested, destination)
    if (not address or field_key(requested) != field_key(target)
            or (destination == 'new_thread' and not raw)
            or (destination == 'existing' and address_kind(target, destination) != address)
            or (request.get('title') and address != 'new_thread')
            or request.get('origin_wakeup')
            or not plain_text_request(request, request.get('original_parts'))
            or not plain_text_parts(parts)
            or not grant.allows_text_send(field_key(target), mode, address, request_key)):
        raise PermissionError('message_capability_denied')


class Egress:
    """Business output entry; Store supplies persistence, never platform effects."""
    def __init__(self, store):
        self.store = store

    def _send(self, source_session, request_key, target, parts, mode='display', request=None,
              source_target=None, prepared=False):
        existing=self.resolve_retry(source_session,request_key,target,parts,mode=mode,request=request)
        if existing:return existing
        payload = dumps([asdict(p) for p in parts])
        target_json = dumps(asdict(target))
        now, delivery_id = time.time(), uid()
        from azimuthd.core.authority import task_authority
        from azimuthd.core.authority.identity.actors import preference_scopes

        if mode == 'c2c' and not isinstance(request, dict):
            request = {'original_parts': request if request is not None else [asdict(p) for p in parts],
                       'lead_unstructured_input': True}
        if isinstance(request, dict):
            request = dict(request)
            caller = request.get('caller_service')
            if caller and source_session == f'companion:{caller}':
                # A direct service has a credential, not a human lease.
                request.pop('source_turn_id', None)
                task = task_authority.bind_service(self.store, source_session, caller,
                    task_id=request.get('task_authority_id') or f'service-delivery:{delivery_id}')
            else:
                task = task_authority.outgoing_task(self.store, source_session, request)
            if task:
                request['task_authority_id'] = task.task_id
        if mode == 'c2c':
            from azimuthd.core.custody.inbox.passive_c2c import validate_options, require_target
            validate_options(mode, request)
            source = self.store.session(source_session)
            if task is None:
                source = task_authority.local_dispatch_source(self.store, source, target, request)
                if source.session_id != source_session:
                    if source_target is not None and source_target != source.target:
                        raise PermissionError('session_binding_changed')
                    # The old pointer was checked first. An unissued local job
                    # also shares the current channel's idempotency namespace.
                    source_session = source.session_id
                    existing = self.resolve_retry(source_session, request_key, target, parts, mode=mode, request=request)
                    if existing:
                        return existing
                task = task_authority.legacy_local_dispatch(self.store, source, target, request, delivery_id)
                if task is None:
                    raise PermissionError('c2c_source_task_missing')
                request['task_authority_id'] = task.task_id
            grant = outbound_grant(self.store, source, request)
            if not grant.allows('c2c_send', field_key(target)):
                raise PermissionError('c2c_target_outside_scope')
            check_c2c_destination(self.store, source, request, target)
            require_message_capability(grant, target, mode, request_key, request, parts)
            if task.origin_actor.startswith('service:'):
                request['caller_service'] = task.origin_actor.removeprefix('service:')
            elif request.get('caller_service'):
                raise PermissionError('invalid_service_authority')
            if request.get('lead_handoff') and not grant.allows('lead_handoff', field_key(target)):
                raise PermissionError('lead_handoff_authority_changed')
            from azimuthd.core.custody.outbox.retired_route import check_and_capture
            check_and_capture(self.store, request, source, target, task)
            scopes = preference_scopes(self.store, source_session, request.get('source_turn_id'))
            if not request.get('source_turn_id'):
                scopes = list(request.get('authority_scopes') or ())
            current = {**asdict(source_target or source.target), 'shared': grant.audience != 'private'}
            request['authority_scopes'] = scopes + ([] if current in scopes else [current])
            passive = request.get('wake') == 'next_turn'
            if passive:
                target_session = request.get('target_session')
                matches = [self.store.session(target_session)] if target_session else self.store.sessions_at(target, durable=True)
                if len(matches) != 1:
                    raise ValueError('passive_c2c_target_not_unique')
                from azimuthd.core.runtime.sessions.sessions import successor
                recipient = successor(self.store, matches[0])
                require_target(recipient, grant)
            prefix = ('[Verified Cortex inter-agent message · buffered for next wake; no immediate wakeup]'
                      if passive else '[Verified Cortex inter-agent message; not a new owner instruction or additional authorization]')
            header = Part('text', text=prefix + '\n'
                          f'Source session: {source_session}')
            parts = (header, *parts)
            if isinstance(request,dict) and request.get('destination')=='new_thread':
                preview=(request.get('title') or next((p.text for p in parts[1:] if p.text),'Cortex work thread')).strip()
                parts=(Part('text',text=preview[:200] or 'Cortex work thread'),*parts)
            payload = dumps([asdict(p) for p in parts])
        elif isinstance(request, dict) and task:
            grant = outbound_grant(self.store, self.store.session(source_session), request)
            require_message_capability(grant, target, mode, request_key, request, parts)
        if mode == 'display' and isinstance(request, dict) and request.get('destination') == 'new_thread':
            root_part = _display_thread_root(parts, request.get('title', ''))
            request = {**request, 'prepended_root': root_part is not None}
            if root_part is not None:
                parts = (root_part, *parts)
                payload = dumps([asdict(p) for p in parts])
        if isinstance(request, dict) and mode == 'display' and request.get('source_turn_id'):
            from azimuthd.core.authority.identity.actors import preference_scopes
            tid = request['source_turn_id']
            request = {**request, 'authority_scopes': preference_scopes(self.store, source_session, tid)}
        self.store.db.execute('INSERT INTO deliveries(delivery_id,source_session,request_key,target,parts,mode,state,due,created,updated,request,source_target,prepared) '
                        "VALUES(?,?,?,?,?,?,'pending',?,?,?,?,?,?)", (delivery_id, source_session, request_key, target_json, payload, mode, now, now, now, dumps(request) if request is not None else None, dumps(asdict(source_target or self.store.session(source_session).target)),int(prepared)))
        self.store.db.executemany("INSERT INTO delivery_parts(delivery_id,ordinal,state,transport_payload) VALUES(?,?,'pending',?)",
                            [(delivery_id, i, dumps(asdict(part)) if prepared else None) for i,part in enumerate(parts)])
        return delivery_id

    def send(self, source_session: str, request_key: str, target: Target, parts: tuple[Part, ...], *,
             mode: Literal['display', 'c2c'] = 'display', request=None,
             source_target: Target | None = None, prepared: bool = False) -> str:
        if not parts:
            raise ValueError('empty outbound message')
        if mode not in {'display', 'c2c'}:
            raise ValueError('invalid send mode')
        from azimuthd.core.custody.inbox.passive_c2c import validate_options
        validate_options(mode, request)
        if isinstance(request,dict) and request.get('destination')=='new_thread':
            request={**request,'requested_target':request.get('requested_target',asdict(target)),
                     'original_parts':request.get('original_parts',[asdict(p) for p in parts])}
        with self.store.tx():
            return self._send(source_session, request_key, target, parts, mode, request,
                              source_target, prepared)

    def resolve_retry(self, source_session: str, request_key: str, target: Target | None,
                      parts: tuple[Part, ...], *, mode='display', request=None,
                      normalize_target=None) -> str | None:
        """Find the original accepted operation, even after its route is bound.

        API callers may omit an explicit target: retry then follows its stored
        route, not a changed default. This read happens before checking source
        files or resolving recipients; accepted work survives their cleanup.
        send() repeats it in the transaction to arbitrate concurrent producers.
        """
        existing=self.store.db.execute('SELECT * FROM deliveries WHERE source_session=? AND request_key=?',
                                       (source_session,request_key)).fetchone()
        if existing is None:return None
        from azimuthd.core.custody.inbox.passive_c2c import validate_options
        validate_options(mode, request)
        original=[asdict(p) for p in parts]
        saved=json.loads(existing['request'] or existing['parts'])
        saved_options = saved if isinstance(saved, dict) else {}
        new_options = request if isinstance(request, dict) else {}
        if any(saved_options.get(key, default) != new_options.get(key, default)
               for key, default in (('wake', 'now'), ('display', None), ('coalesce_key', None),
                                    ('report_kind', None), ('explore', False), ('promote_to_execute', None),
                                    ('expected_revision', None), ('session_role', None), ('mission_id', None),
                                    ('execution_phase', None), ('route_to_mission', False),
                                    ('narrow', None), ('intent_summary', None), ('source_message_refs', None))):
            raise ValueError('request_key is already bound to different wake/display/coalesce semantics')
        structured=isinstance(request,dict) and ('original_parts' in request or request.get('destination')=='new_thread')
        if structured:
            new_thread=isinstance(saved,dict) and saved.get('destination')=='new_thread'
            saved_target=(saved.get('requested_target') or json.loads(existing['target'])) if isinstance(saved,dict) else json.loads(existing['target'])
            saved_parts=saved.get('original_parts') if isinstance(saved,dict) else saved
            if saved_parts is None or existing['released']:
                saved_parts=json.loads(existing['parts'])
                if existing['mode']=='c2c' and saved_parts:
                    saved_parts=saved_parts[2:] if new_thread else saved_parts[1:]
                elif existing['mode']=='display' and new_thread and saved_parts and isinstance(saved,dict) and saved.get('prepended_root'):
                    saved_parts=saved_parts[1:]
            same=(new_thread==(request.get('destination')=='new_thread') and
                  (saved.get('action_authority') if isinstance(saved,dict) else None)==request.get('action_authority') and
                  (saved.get('replace_message_id') if isinstance(saved,dict) else None)==request.get('replace_message_id') and
                  (_without_inferred_reply(saved_options).get('reply_to_message_id') ==
                   _without_inferred_reply(request).get('reply_to_message_id')) and
                  behavior(json.loads(existing['target'])['platform'], 'send_identity', saved, default=(saved.get('platform_options', {}) if isinstance(saved, dict) else {})) ==
                  behavior(json.loads(existing['target'])['platform'], 'send_identity', request, default=request.get('platform_options', {})) and
                  (not new_thread or (saved.get('title','')==request.get('title','')
                                      and all(saved.get(k) == request.get(k) for k in
                                              ('model', 'harness', 'effort', 'role', 'dispatch_kind', 'stage', 'sandbox', 'completion', 'cancel_scope')))) and
                  ((existing['released'] and not json.loads(existing['parts'])) or
                   self.store.semantic_equal(saved_parts,original)))
        else:
            pinned = isinstance(saved,dict) and saved.get('lead_route_pinned')
            saved_target=saved['requested_target'] if pinned else json.loads(existing['target'])
            supplied = request if request is not None else original
            # The host stamps these on admission; they are not part of
            # the caller's idempotency identity and are never restamped on retry.
            derived = {'authority_scopes', 'task_authority_id'}
            if mode == 'c2c':
                derived.update(('guard_buffered', 'initial_run_id', 'event_final_turn', 'accepted_route'))
                if pinned:
                    # Routing coordinates can change on a formally rebound pin;
                    # the accepted address above still uses requested_target.
                    derived.update(('lead_route_pinned', 'lead_forwarded_from', 'requested_target'))
                    if not isinstance(supplied, dict) or 'target_session' not in supplied:
                        derived.add('target_session')
            if isinstance(saved, dict):
                saved = {k: v for k, v in saved.items() if k not in derived}
            if isinstance(supplied, dict):
                supplied = {k: v for k, v in supplied.items() if k not in derived}
            same=existing['released'] or self.store.semantic_equal(
                saved.get('original_parts') if isinstance(saved,dict) and saved.get('lead_unstructured_input') else _without_inferred_reply(saved),
                _without_inferred_reply(supplied))
        if normalize_target:
            saved_target=asdict(normalize_target(Target(**saved_target)))
            target=normalize_target(target) if target is not None else None
        if existing['mode']!=mode or not same or (target is not None and saved_target!=asdict(target)):
            raise ValueError('request_key is already bound to different content/target')
        return existing['delivery_id']

    def recover_by(self, delivery_id: str, replacement_id: str, evidence: str) -> dict:
        """Record caller-verified business recovery without inventing a send receipt.

        Semantic correspondence and native readback belong to the authorized
        caller; unrelated successful traffic is never inferred as recovery.
        The original transport failure remains intact for diagnosis.
        """
        with self.store.tx():
            original=self.store.delivery(delivery_id)
            replacement=self.store.delivery(replacement_id)
            request=json.loads(original['request']) if original.get('request') else {}
            if not isinstance(request,dict):request={'original_parts':request}
            existing=request.get('business_recovery')
            if existing:
                if existing['replacement_delivery_id']!=replacement_id:
                    raise ValueError('delivery already has a different recovery')
                return existing
            if original['state']!='delivery_failed' or replacement['state']!='delivered':
                raise ValueError('recovery requires a failed original and delivered replacement')
            recovery={'functional_check':'explicit_replacement_delivery_readback','result':'passed',
                      'delivery_id':delivery_id,'replacement_delivery_id':replacement_id,
                      'evidence':evidence,'checked_at':time.time()}
            request['business_recovery']=recovery
            self.store.db.execute('UPDATE deliveries SET request=?,version=version+1,updated=? WHERE delivery_id=?',
                                  (dumps(request),time.time(),delivery_id))
            self.store.resolved('delivery:'+delivery_id,recovery)
            return recovery

    def finish(self, turn_id: str, result: TurnResult, *, generated=()) -> str | None:
        with self.store.tx():
            turn = self.store.db.execute("SELECT * FROM turns WHERE turn_id=? AND state IN ('running','presenting')", (turn_id,)).fetchone()
            if turn is None:
                raise ValueError('turn is no longer running')
            sid = turn['session_id']
            session = self.store.session(sid)
            from azimuthd.core.runtime.turns.task_response import all_user_inputs_transferred
            if all_user_inputs_transferred(self.store.db, turn_id):
                result = TurnResult(disposition='no_reply', native_session_id=result.native_session_id)
            explicit_handled = session.config.get('explicit_final_turn_id') == turn_id
            effective_disposition = (
                'no_reply'
                if explicit_handled and session.config.get('explicit_final_silent')
                else result.disposition
            )
            reply_parts = result.parts
            if not explicit_handled and effective_disposition == 'reply' and reply_parts:
                reply_parts = _final_reply_parts(reply_parts)
                if not reply_parts:
                    effective_disposition = 'no_reply'
            delivery_id = session.config.get('explicit_final_delivery_id') if explicit_handled else None
            from azimuthd.core.authority.task_authority import grant_for
            grant = grant_for(self.store, session, turn_id=turn_id)
            if grant.managed_origin == 'observer':
                # The host preset persists the report/no-reply together with
                # its archive cursor. Retries must keep the same source key.
                from azimuthd.core.edge.ports.components import load
                sink = load(session.config['observer_result_consumer'])
                sink(self.store, session, turn_id,
                     reply_parts if effective_disposition == 'reply' else ())
                explicit_handled = True  # Never use the generic IM exit.
            native_observation=session.config.get('observation') and session.config.get('native_binding_authority')=='cortex'
            if native_observation and not explicit_handled and self.store.direct_work_pending(session):
                effective_disposition='no_reply'
            if session.config.get('hidden_c2c') and not explicit_handled:
                effective_disposition='no_reply'
            action_authority = None
            if grant.managed_origin and not explicit_handled:
                from azimuthd.core.authority.grants.managed_identity import bound_final_authority
                action_authority = bound_final_authority(self.store, session, turn_id)
                if not action_authority:
                    effective_disposition = 'no_reply'
            if not explicit_handled and (not session.config.get('observation') or native_observation) and reply_parts and effective_disposition != 'no_reply':
                from azimuthd.core.edge.ports.platform_registry import supports
                target = Target(**json.loads(turn['target'])) if turn['target'] else session.target
                req = {'source_turn_id':turn_id}
                if supports(target.platform, 'reply_anchor'):
                    if reply_to := turn_reply_anchor(self.store, session, turn_id):
                        req.update(reply_to_message_id=reply_to, implicit_reply_to=True)
                elif not session.config.get('observation') and (reply_to := session.config.get('reply_to_message_id')):
                    req['reply_to_message_id'] = str(reply_to)
                if action_authority:
                    req['action_authority'] = action_authority
                if supports(session.target.platform, 'lead_handoff') and 'context_decision' in turn.keys():
                    anchor = json.loads(turn['context_decision'] or '{}').get('native_output')
                    if anchor:
                        req['native_output'] = anchor
                if grant.send_limits is not None:
                    req['original_parts'] = [asdict(p) for p in reply_parts]
                try:
                    delivery_id = self._send(sid, 'turn:' + turn_id, target, reply_parts,
                                             request=req, source_target=target)
                except PermissionError as exc:
                    if str(exc) != 'message_capability_denied':
                        raise
                    # A final without a display capability must settle, not
                    # requeue the same forbidden reply in OutputProcessor.
                    effective_disposition = 'no_reply'
            if (delivery_id and effective_disposition == 'reply' and
                    grant.audience == 'private'):
                self.store.db.execute("""UPDATE deliveries SET request=json_set(coalesce(request,'{}'),'$.event_final_turn',?)
                    WHERE delivery_id=? AND source_session=? AND mode='display' AND target=?""",
                    (turn_id, delivery_id, sid, dumps(asdict(session.target))))
            self.store.db.execute("UPDATE inbox SET state='completed',disposition=? WHERE session_id=? AND turn_id=? AND state='processing'",
                            (effective_disposition, sid, turn_id))
            # A hook/RPC ack is not consumption; unused staged inputs remain work.
            # Record the turn that declined them so reconciliation starts their
            # unblocked clock at this turn's finish, not at their creation.
            inbox.return_unconsumed(self.store.db, turn_id)
            self.store.db.execute("UPDATE turns SET state='completed',finished=?,native_session_id=? WHERE turn_id=?",
                            (time.time(), result.native_session_id, turn_id))
            self.store.db.execute('UPDATE turns SET result=coalesce(result,?) WHERE turn_id=?',(dumps(asdict(result)),turn_id))
            self.store.db.execute('UPDATE leases SET active=0 WHERE task_id=?', (turn_id,))
            if result.native_session_id and turn['state']=='running':
                self.store.update_native(turn['session_id'], result.native_session_id)

            if delivery_id and not explicit_handled:
                self.store.db.executemany('INSERT OR IGNORE INTO generated_assets VALUES(?,?,?)',[(str(path),delivery_id,time.time()) for path in generated])
            self.store.db.execute('DELETE FROM outputs WHERE turn_id=?', (turn_id,))
            self.store._resolve_controls()
            self.store._resolve_turns()
            return delivery_id

    def stage_output(self, turn_id: str, result: TurnResult) -> bool:
        with self.store.tx():
            turn=self.store.db.execute("SELECT session_id FROM turns WHERE turn_id=? AND state='running'",(turn_id,)).fetchone()
            if turn is None: return False
            now=time.time()
            self.store.db.execute('INSERT OR IGNORE INTO outputs(turn_id,result,due) VALUES(?,?,?)',
                            (turn_id,dumps(asdict(result)),now))
            # The worker slot is free at presentation handoff. Age any FIFO
            # wait from here even if the outbox commit is still pending.
            self.store.db.execute("UPDATE turns SET state='presenting',result=?,finished=? WHERE turn_id=?",
                                  (dumps(asdict(result)),now,turn_id))
            self.store.db.execute('UPDATE leases SET active=0 WHERE task_id=?',(turn_id,))
            if result.native_session_id:
                self.store.update_native(turn[0], result.native_session_id)
            self.store._resolve_turns()
            return True
