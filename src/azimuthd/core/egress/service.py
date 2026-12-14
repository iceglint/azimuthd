"""IM-neutral output admission and atomic turn-result commitment."""
from __future__ import annotations

from dataclasses import asdict, replace
import json
from pathlib import Path
import time
from typing import Literal

from ..platform_registry import behavior
from ..contracts import Part, Target, TurnResult, signed_message_id
from ..store import dumps, uid


_NO_REPLY_SUFFIX = '[[cortex:no-reply]]'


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


class Egress:
    """Business output entry; Store supplies persistence, never platform effects."""
    def __init__(self, store):
        self.store = store

    def _send(self, source_session, request_key, target, parts, mode='display', request=None,
              source_target=None, prepared=False, *, frozen_provenance=None):
        existing=self.resolve_retry(source_session,request_key,target,parts,mode=mode,request=request)
        if existing:return existing
        payload = dumps([asdict(p) for p in parts])
        target_json = dumps(asdict(target))
        now, delivery_id = time.time(), uid()
        from ..grants import binding, envelope
        origin, _, _ = binding(self.store, source_session)
        shared_exit = origin and (target.platform, target.channel) == (origin['platform'], origin['channel'])
        if origin and not shared_exit:
            from ..platform_registry import activate
            source = self.store.session(source_session)
            adapter = activate(target.platform)
            owner_id = adapter.owner_id if adapter else None
            template_id = (request or {}).get('template_session')
            if template_id:
                recipients = [self.store.session(template_id)]
            else:
                recipients = self.store.sessions_at(target, durable=True)
            if (source.target.platform != target.platform or len(recipients) != 1
                    or not owner_id or not owner_id(source.config)
                    or owner_id(source.config) != owner_id(recipients[0].config)
                    or any(recipients[0].config.get(key) for key in ('public','semi_public'))
                    or (recipients[0].target.platform, recipients[0].target.channel) !=
                       (target.platform, target.channel)):
                raise ValueError('authority_recipient_unverified')
        if shared_exit and mode == 'display':
            # Arbitrary private execution output is not reliably redactable.
            # Publish a host-authored receipt, never model text or attachments.
            parts = (Part('text', text='本次请求已在后台处理。'),)
            payload = dumps([asdict(p) for p in parts])
            request = {k: v for k, v in (request or {}).items()
                       if k in {'source_turn_id','reply_to_message_id','wake','coalesce_key','display'}}
            request['authority_receipt_only'] = True
            prepared = False
        if mode == 'c2c':
            from ..actor_trust import C2C_PROVENANCES, delivery_provenance
            if isinstance(request, dict):
                request = dict(request)
            else:
                request = {'original_parts': request if request is not None else [asdict(p) for p in parts],
                           'lead_unstructured_input': True}
            if frozen_provenance is not None:
                # Only host code can supply a provenance captured at admission.
                if frozen_provenance not in C2C_PROVENANCES:
                    raise ValueError('invalid_frozen_c2c_provenance')
                provenance = frozen_provenance
            else:
                provenance = delivery_provenance(self.store, source_session, request)
            if provenance == 'owner' and delivery_provenance(self.store, source_session, {
                    'caller_service': request.get('caller_service')}) != 'owner':
                provenance = 'collaborator'
            if provenance == 'service' and not request.get('caller_service'):
                from ..actor_trust import session_lineage
                lineage = session_lineage(self.store, source_session) or ''
                if lineage.startswith('service:'):
                    request['caller_service'] = lineage.removeprefix('service:')
            if provenance == 'owner':
                from ..plugin_registry import call

                # An installed site's authority may constrain, never elevate,
                # the original lineage result before the host freezes it.
                verdict = call(getattr(self.store, 'plugin_config', {}), 'restrict_c2c_provenance',
                               self.store, source_session, request, provenance, default=provenance)
                if verdict in {'service', 'collaborator', 'unverified'}:
                    provenance = verdict
            request['c2c_provenance'] = provenance
            request['authority'] = envelope(self.store, source_session, narrow=request.get('narrow') == 'readonly')
            if request.get('lead_handoff') and request['authority']['grant_id'] and provenance != 'owner':
                raise PermissionError('grant_handoff_requires_owner')
            if shared_exit:
                raise ValueError('authority_shared_c2c_forbidden')
            from ..passive_c2c import validate_options, require_target
            validate_options(mode, request)
            passive = request.get('wake') == 'next_turn'
            if passive:
                target_session = request.get('target_session')
                matches = [self.store.session(target_session)] if target_session else self.store.sessions_at(target, durable=True)
                if len(matches) != 1:
                    raise ValueError('passive_c2c_target_not_unique')
                from ..lead_handoff import successor
                recipient = successor(self.store, matches[0])
                require_target(recipient, provenance)
                if request['authority'] != envelope(self.store, recipient.session_id):
                    raise ValueError('passive_c2c_cannot_change_authority_binding')
            prefix = ('[Verified Cortex inter-agent message · buffered for next wake; no immediate wakeup]'
                      if passive else '[Verified Cortex inter-agent message; not a new owner instruction or additional authorization]')
            header = Part('text', text=prefix + '\n'
                          f'Source session: {source_session}')
            parts = (header, *parts)
            if isinstance(request,dict) and request.get('destination')=='new_thread':
                preview=(request.get('title') or next((p.text for p in parts[1:] if p.text),'Cortex work thread')).strip()
                parts=(Part('text',text=preview[:200] or 'Cortex work thread'),*parts)
            payload = dumps([asdict(p) for p in parts])
        elif mode == 'display' and isinstance(request, dict) and request.get('destination') == 'new_thread':
            root_part = _display_thread_root(parts, request.get('title', ''))
            request = {**request, 'prepended_root': root_part is not None}
            if root_part is not None:
                parts = (root_part, *parts)
                payload = dumps([asdict(p) for p in parts])
        self.store.db.execute('INSERT INTO deliveries(delivery_id,source_session,request_key,target,parts,mode,state,due,created,updated,request,source_target,prepared) '
                        "VALUES(?,?,?,?,?,?,'pending',?,?,?,?,?,?)", (delivery_id, source_session, request_key, target_json, payload, mode, now, now, now, dumps(request) if request is not None else None, dumps(asdict(source_target or self.store.session(source_session).target)),int(prepared)))
        self.store.db.executemany("INSERT INTO delivery_parts(delivery_id,ordinal,state,transport_payload) VALUES(?,?,'pending',?)",
                            [(delivery_id, i, dumps(asdict(part)) if prepared else None) for i,part in enumerate(parts)])
        return delivery_id

    def send(self, source_session: str, request_key: str, target: Target, parts: tuple[Part, ...], *,
             mode: Literal['display', 'c2c'] = 'display', request=None,
             source_target: Target | None = None, prepared: bool = False,
             frozen_provenance: str | None = None) -> str:
        if not parts:
            raise ValueError('empty outbound message')
        if mode not in {'display', 'c2c'}:
            raise ValueError('invalid send mode')
        from ..passive_c2c import validate_options
        validate_options(mode, request)
        if isinstance(request,dict) and request.get('destination')=='new_thread':
            request={**request,'requested_target':request.get('requested_target',asdict(target)),
                     'original_parts':request.get('original_parts',[asdict(p) for p in parts])}
        with self.store.tx():
            return self._send(source_session, request_key, target, parts, mode, request,
                              source_target, prepared, frozen_provenance=frozen_provenance)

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
        from ..passive_c2c import validate_options
        validate_options(mode, request)
        original=[asdict(p) for p in parts]
        saved=json.loads(existing['request'] or existing['parts'])
        saved_options = saved if isinstance(saved, dict) else {}
        new_options = request if isinstance(request, dict) else {}
        if any(saved_options.get(key, default) != new_options.get(key, default)
               for key, default in (('wake', 'now'), ('display', None), ('coalesce_key', None), ('narrow', None))):
            raise ValueError('request_key is already bound to different wake/display/coalesce semantics')
        if saved_options.get('authority_receipt_only'):
            # The only allowed output here is the same host-authored receipt;
            # never persist the dropped private payload even for idempotency.
            if mode != existing['mode'] or (target is not None and asdict(target) != json.loads(existing['target'])):
                raise ValueError('request_key is already bound to a different target')
            return existing['delivery_id']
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
                  (saved.get('reply_to_message_id') if isinstance(saved,dict) else None)==request.get('reply_to_message_id') and
                  behavior(json.loads(existing['target'])['platform'], 'send_identity', saved, default=(saved.get('platform_options', {}) if isinstance(saved, dict) else {})) ==
                  behavior(json.loads(existing['target'])['platform'], 'send_identity', request, default=request.get('platform_options', {})) and
                  (not new_thread or (saved.get('title','')==request.get('title','')
                                      and all(saved.get(k) == request.get(k) for k in
                                              ('model', 'harness', 'effort', 'role', 'dispatch_kind', 'stage')))) and
                  ((existing['released'] and not json.loads(existing['parts'])) or
                   self.store.semantic_equal(saved_parts,original)))
        else:
            pinned = isinstance(saved,dict) and saved.get('lead_route_pinned')
            saved_target=saved['requested_target'] if pinned else json.loads(existing['target'])
            supplied = request if request is not None else original
            if mode == 'c2c':
                if isinstance(saved, dict):
                    saved = {k: v for k, v in saved.items() if k not in {'c2c_provenance', 'authority'}}
                if isinstance(supplied, dict):
                    supplied = {k: v for k, v in supplied.items() if k not in {'c2c_provenance', 'authority'}}
            same=existing['released'] or self.store.semantic_equal(
                saved.get('original_parts') if isinstance(saved,dict) and saved.get('lead_unstructured_input') else saved,
                supplied)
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
            if session.config.get('managed_origin') == 'observer':
                # The host preset persists the report/no-reply together with
                # its archive cursor. Retries must keep the same source key.
                from ..components import load
                sink = load(session.config['observer_result_consumer'])
                sink(self.store, session, turn_id,
                     reply_parts if effective_disposition == 'reply' else ())
                explicit_handled = True  # Never use the generic IM exit.
            native_observation=session.config.get('observation') and session.config.get('native_binding_authority')=='cortex'
            if native_observation and not explicit_handled and self.store.direct_work_pending(session):
                effective_disposition='no_reply'
            from ..grants import binding
            # Only the initial Owner ingress sends the fixed public receipt.
            # Silent downstream workers do not fan out per-worker receipts.
            ingress_outsource = str(session.config.get('execution_scope') or '').startswith('owner-ingress:')
            if session.config.get('hidden_c2c') and not (ingress_outsource and binding(self.store, sid)[0]) and not explicit_handled:
                effective_disposition='no_reply'
            action_authority = None
            if 'managed_capabilities' in session.config and not explicit_handled:
                from ..managed_actions import bound_final_authority
                action_authority = bound_final_authority(self.store, session, turn_id)
                if not action_authority:
                    effective_disposition = 'no_reply'
            if not explicit_handled and (not session.config.get('observation') or native_observation) and reply_parts and effective_disposition != 'no_reply':
                reply_to = session.config.get('reply_to_message_id')
                from ..platform_registry import supports
                if supports(session.target.platform, 'reply_anchor') and not session.config.get('observation'):
                    # Prompt binds and steers come from this turn's session.
                    # Keep reply-anchor reads and settlement on its indexed
                    # Inbox slice while the transaction owns the WAL writer.
                    user_rows = self.store.db.execute(
                        "SELECT source_context FROM inbox WHERE session_id=? AND turn_id=? AND kind='user' AND state='processing' ORDER BY created DESC, rowid DESC",
                        (sid, turn_id),
                    ).fetchall()
                    if not user_rows and self.store.db.execute(
                        "SELECT 1 FROM inbox WHERE session_id=? AND turn_id=? AND state='processing' LIMIT 1",
                        (sid, turn_id),
                    ).fetchone() is None:
                        # Unconfirmed prompt inputs still anchor the reply: only a
                        # staged *steer* is ineligible; a bound 'turn_input' carries
                        # the request this turn answers.
                        user_rows = self.store.db.execute(
                            "SELECT source_context FROM inbox WHERE session_id=? AND turn_id=? AND kind='user' "
                            "AND (state!='staged' OR disposition='turn_input') ORDER BY created DESC, rowid DESC",
                            (sid, turn_id),
                        ).fetchall()
                    valid_mid = None
                    for user_row in user_rows:
                        if not user_row or not user_row[0]:
                            continue
                        try:
                            source_mid = json.loads(user_row[0]).get('source_message_id')
                        except ValueError:
                            source_mid = None
                        cand_mid = signed_message_id(source_mid)
                        if cand_mid:
                            valid_mid = cand_mid
                            break
                    if 'reply_to_message_id' in session.config and session.config['reply_to_message_id'] is None and not valid_mid:
                        reply_to = None
                    elif valid_mid:
                        reply_to = valid_mid
                    elif not user_rows and self.store.db.execute(
                        "SELECT 1 FROM inbox WHERE session_id=? AND turn_id=? AND kind!='user' LIMIT 1",
                        (sid, turn_id),
                    ).fetchone() is not None:
                        reply_to = None
                req = {'source_turn_id':turn_id}
                if action_authority:
                    req['action_authority'] = action_authority
                if supports(session.target.platform, 'lead_handoff') and 'context_decision' in turn.keys():
                    anchor = json.loads(turn['context_decision'] or '{}').get('native_output')
                    if anchor:
                        req['native_output'] = anchor
                if reply_to and not session.config.get('observation'):req['reply_to_message_id']=str(reply_to)
                delivery_id = self._send(sid, 'turn:' + turn_id,
                                         Target(**json.loads(turn['target'])) if turn['target'] else session.target, reply_parts,
                                         request=req,
                                         source_target=Target(**json.loads(turn['target'])) if turn['target'] else None)
            self.store.db.execute("UPDATE inbox SET state='completed',disposition=? WHERE session_id=? AND turn_id=? AND state='processing'",
                            (effective_disposition, sid, turn_id))
            # A hook/RPC ack is not consumption; unused staged inputs remain work.
            # Record the turn that declined them so reconciliation starts their
            # unblocked clock at this turn's finish, not at their creation.
            self.store.db.execute("UPDATE inbox SET state=CASE WHEN mode='passive' THEN 'buffered' ELSE 'queued' END,box_id=NULL,turn_id=NULL,disposition=NULL,error=NULL,"
                                  "deferred_turn_id=? WHERE session_id=? AND turn_id=? AND state IN ('queued','staged')",
                                  (turn_id, sid, turn_id))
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
