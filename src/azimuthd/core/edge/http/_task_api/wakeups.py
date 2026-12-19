"""Register wakeup planning, related-session lookup and cancellation."""
from __future__ import annotations

from fastapi import HTTPException, Header, Request
from pydantic import BaseModel, Field, ValidationError
from azimuthd.core.authority.field_policy import field_key
from azimuthd.core.authority.grant import Audience
from azimuthd.core.edge.ports.contracts import Target
from azimuthd.core.edge.ports.platform_registry import supports
from .contracts import SendBody
from azimuthd.core.events.scheduling.wakeups import TIMER_ROW, _clean_key
from azimuthd.core.events.ownership import audience, manages
from azimuthd.core.exposure.discovery import route_disclosure
from azimuthd.core.authority.task_authority import context_task
from azimuthd.core.storage.task_authority import wakeup
from .authority import request_grant, require
from azimuthd.core.runtime.sessions.sessions import current_session


_WAKEUPS = 'wakeups'
_TREE = 'events.tree'
_DISPLAY = 'display'

_WAKE_BODY = {'kind', 'spec', 'request_key', 'session_id', 'replace', 'replace_wakeup_id',
              'idempotency_token', 'source_revision'}
_WAKE_SPEC = {'message', 'input_mode', 'cancel_on_user_turn'}
_TIMER_SPEC = _WAKE_SPEC | {'destination', 'delay_seconds', 'due_at', 'booking_owner_generation',
                            'interval_seconds', 'max_fires', 'until_run_id', 'until_waitpoint_id', 'label'}


def require_wakeup_shape(grant, kind, body, spec):
    """A send-limited producer may only use the timer's actual text-input contract."""
    if grant.send_limits is None:
        return
    allowed_body = _WAKE_BODY | ({'event'} if kind == 'event' else set())
    allowed_spec = _TIMER_SPEC if kind == 'timer' else _WAKE_SPEC
    if (body.keys() - allowed_body or spec.keys() - allowed_spec
            or spec.get('destination', 'existing') != 'existing'
            or not isinstance(spec.get('message'), str)
            or not isinstance(body.get('request_key'), str)
            or ('label' in spec and not isinstance(spec['label'], str))):
        raise HTTPException(403, detail={'code': 'message_capability_denied'})


def require_wakeup_scope(grant, target, kind, key):
    from azimuthd.core.events.bus.http import event_error

    try:
        clean = _clean_key(key)
    except ValueError as exc:
        raise event_error(exc) from exc
    field = field_key(target)
    if (not grant.allows_wakeup(field, kind, clean)
            or (key != clean and not grant.allows_wakeup(field, kind, key))):
        raise HTTPException(403, detail={'code': 'wakeup_not_allowed'})
    return clean


class RunProgress(BaseModel):
    version: int = Field(gt=0, strict=True)
    phase: str
    summary: str
    touched_paths: list[str] = Field(default_factory=list)
    milestone: str | None = None


def register_wakeups(groups, store, delivery, lease, permitted, ledger_write, bind_c2c,
    authenticated, auth_config, scoped_service, service_context, service_credential,
    service_principal, service_specs):
    def wake_context(principal, token, sid, *, validate=None):
        if principal is None:
            return lease(token)
        if not isinstance(sid, str) or not sid.strip():
            raise HTTPException(422, detail={'code': 'session_id_required_for_companion'})
        try:
            session = current_session(store, sid.strip())
        except KeyError as exc:
            raise HTTPException(404, detail={'code': 'session_not_found'}) from exc
        if audience(session) == Audience.PUBLIC:
            raise HTTPException(403, detail={'code': 'wakeup_requires_work_session'})
        return service_context(principal, default_target=session.target, action=_WAKEUPS, target=session.target,
                               validate=(lambda _ctx, grant: validate(grant, session.target)) if validate else None)

    async def _resolve_wakeup_session(context, requested_sid: str | None, operation: str = 'wakeups'):
        sid = requested_sid.strip() if isinstance(requested_sid, str) and requested_sid.strip() else None
        if sid is None:
            if str(context['session_id']).startswith('companion:'):
                raise HTTPException(422, detail={'code': 'session_id_required_for_companion'})
            sid = context['session_id']
        try:
            target_session = current_session(store, sid)
        except KeyError as exc:
            raise HTTPException(404, detail={'code': 'session_not_found'}) from exc
        if sid != context['session_id']:
            try:
                await permitted(context, target_session.target, 'status' if operation == 'status' else _WAKEUPS,
                                session_id=sid)
            except HTTPException as exc:
                raise HTTPException(404, detail={'code': 'session_not_found'}) from exc
        require(store, context, _WAKEUPS, target=target_session.target)
        if audience(target_session) == Audience.PUBLIC:
            raise HTTPException(403, detail={'code': 'wakeup_requires_work_session'})
        return target_session

    def timer_access(ledger, ctx, session, *, edit=False):
        task = context_task(ledger, ctx)
        grant = require(ledger, ctx, _WAKEUPS, target=session.target)
        def allowed(row):
            return (grant.allows_wakeup(field_key(session.target), row['kind'], row['request_key'])
                    and manages(ledger, session, task, wakeup(ledger.db, row['wakeup_id']),
                                grant=grant, edit=edit))
        return allowed

    def write_for(writer, planned, perform):
        with writer.tx():
            session = current_session(writer, planned.session_id)
            if session.target != planned.target:
                raise KeyError(planned.session_id)
            if audience(session) == Audience.PUBLIC:
                raise HTTPException(403, detail={'code': 'wakeup_requires_work_session'})
            return perform()

    def revisioned(writer, session, ctx, key, revision, operation, perform, *, kind, validate=None,
                   independent=False, edit=True):
        from azimuthd.core.events.scheduling.wakeup_progress import apply
        from azimuthd.core.events.scheduling.wakeups import wakeup_by_key
        def update():
            grant = request_grant(writer, ctx)
            normalized = (validate(grant, session.target) if validate
                          else require_wakeup_scope(grant, session.target, kind, key))
            producer = context_task(writer, ctx)
            current = wakeup_by_key(writer, session, normalized, producer)
            if current is not None and not timer_access(writer, ctx, session, edit=edit)(current):
                raise KeyError(key)
            return apply(writer, session_id=session.session_id, request_key=normalized, revision=revision,
                         operation_id=operation, perform=perform, independent=independent, kind=kind,
                         producer_task=producer.task_id)
        return write_for(writer, session, update)

    async def plan_thread_timer(ctx, session, body, spec):
        from unicodedata import category
        from azimuthd.core.events.scheduling.wakeups import prepare_thread_timer
        source = store.session(ctx['session_id'])
        raw_title = spec.get('title') or ''
        if not isinstance(raw_title, str):
            raise ValueError('invalid_timer_title')
        title = ' '.join(''.join(' ' if category(ch).startswith('C') else ch
                                 for ch in raw_title).split())[:200]
        effort = spec.get('effort')
        if effort is not None:
            from azimuthd.core.policy.models.model_selection import normalize_effort
            effort = normalize_effort(effort)
        out = SendBody(
            request_key=str(body.get('request_key') or ''), parts=[{'kind':'text', 'text':str(spec.get('message') or '')}],
            mode='c2c', destination='new_thread', title=title, target=spec.get('target'),
            model=spec.get('model'), harness=spec.get('harness'), effort=effort,
        )
        if out.target and out.target.thread:
            raise ValueError('new_thread_requires_channel_target')
        # Explicitly normalise the channel address before running the same
        # source, target and service checks as immediate C2C.
        default = ctx['context'].get('default_target') if session.session_id == source.session_id else None
        origin = Target(**default) if default else session.target
        target = delivery.normalize_target(Target(out.target.platform, out.target.channel) if out.target
                                           else Target(origin.platform, origin.channel))
        if not supports(target.platform, 'threads') or target.platform not in delivery.providers or not target.channel:
            raise ValueError('unsupported_new_thread_target')
        require(store, ctx, 'c2c_send', surface='c2c_send', target=target)
        await permitted(ctx, target, 'c2c')
        request = {'destination': 'new_thread', 'title': title}
        for name in ('model', 'harness', 'effort'):
            if (value := getattr(out, name)) is not None:
                request[name] = value
        base = await bind_c2c(out, ctx, source, target, request, delayed=True)
        same_workspace = spec.get('same_workspace', False)
        if not isinstance(same_workspace, bool) or ('workspace' in spec and not same_workspace):
            raise ValueError('invalid_same_workspace')
        return prepare_thread_timer(store, source, base, target, request, ctx, spec.get('brief_path'),
                                    same_workspace=same_workspace, workspace=spec.get('workspace'))

    @groups["wakeups"].post('/v1/wakeups', status_code=201)
    @route_disclosure((_WAKEUPS,), cross_field=((_WAKEUPS, 'cross_session'),))
    async def create_wakeup(
        request: Request,
        x_azimuth_task: str | None = Header(None, alias="X-Azimuth-Task"),
    ):
        from azimuthd.core.events.scheduling.wakeups import arm_wakeup
        principal = service_principal(request) if service_credential(request.headers) is not None else None
        body = await request.json()
        if not isinstance(body, dict):
            raise HTTPException(422, detail={'code': 'invalid_wakeup_body'})
        kind = str(body.get('kind') or '').strip()
        spec = body.get('spec') if isinstance(body.get('spec'), dict) else {}
        if kind == 'event' and not principal:
            raise HTTPException(403, detail={'code': 'event_principal_required'})
        if kind not in {'timer', 'event'}:
            raise HTTPException(422, detail={'code': 'wakeup_use_event_subscriptions',
                'guidance': 'Only timers can be scheduled here; use events, waitpoints, or subscriptions for completion.'})
        requested_sid = body.get('session_id')
        def validate(grant, target):
            require_wakeup_shape(grant, kind, body, spec)
            if kind == 'event' and not grant.allows('events.publish', field_key(target)):
                raise HTTPException(403, detail={'code': 'event_type_not_allowed'})
            return require_wakeup_scope(grant, target, kind, body.get('request_key'))

        ctx = wake_context(principal, x_azimuth_task, requested_sid, validate=validate)
        if (kind == 'timer' and ('interval_seconds' in spec or spec.get('max_fires', 1) != 1)
                and isinstance(requested_sid, str) and requested_sid.strip() not in {'', ctx['session_id']}):
            raise HTTPException(422, detail={'code': 'bound_target_unavailable'})
        target_session = await _resolve_wakeup_session(ctx, requested_sid, 'send')
        key = validate(request_grant(store, ctx), target_session.target)
        if kind == 'event':
            from azimuthd.core.events.bus.http import event_error, fact
            from azimuthd.core.events.bus.immediate import admit
            event = fact(principal, body.get('event'), 'wakeup')
            try:
                target_session = current_session(store, target_session.session_id)
            except KeyError as exc:
                raise HTTPException(404, detail={'code':'session_not_found'}) from exc
            def immediate(writer, mutate):
                task = context_task(writer, ctx)
                grant = request_grant(writer, ctx)
                validate(grant, target_session.target)
                return admit(writer, target_session, request_key=key,
                             generation=body.get('idempotency_token'), spec=spec, event=event,
                             replace=bool(body.get('replace', True)), modify_existing=mutate,
                             authorize_existing=timer_access(writer, ctx, target_session, edit=True),
                             grant=grant,
                             task_authority_id=task.task_id if task else None)
            try:
                if principal.config.get('revisioned_wakeups') is True:
                    if event['event_id'] != body.get('idempotency_token'):
                        raise ValueError('event_generation_must_match_event_id')
                    return await ledger_write(lambda writer: revisioned(
                        writer, target_session, ctx, key,
                        body.get('source_revision'), event['event_id'],
                        lambda mutate: immediate(writer, mutate), kind=kind, validate=validate, independent=True))
                return await ledger_write(lambda writer: write_for(writer, target_session, lambda: immediate(writer, True)))
            except KeyError as exc:
                raise HTTPException(404, detail={'code': 'wakeup_not_found'}) from exc
            except PermissionError as exc:
                raise HTTPException(403, detail={'code': 'wakeup_not_allowed'}) from exc
            except ValueError as exc:
                raise event_error(exc) from exc
        thread_plan = None
        if kind == 'timer' and spec.get('destination') == 'new_thread':
            try:
                thread_plan = await plan_thread_timer(ctx, target_session, body, spec)
            except ValidationError as exc:
                raise HTTPException(422, detail={'code': 'invalid_new_thread_timer_fields'}) from exc
            except ValueError as exc:
                from azimuthd.core.events.bus.http import event_error
                raise event_error(exc) from exc
        def arm(writer):
            task = context_task(writer, ctx)
            grant = request_grant(writer, ctx)
            validate(grant, target_session.target)
            return arm_wakeup(
                writer, target_session.session_id, request_key=key,
                kind=kind, spec=spec, replace_existing=bool(body.get('replace', thread_plan is None)),
                idempotency_token=body.get('idempotency_token'), thread_plan=thread_plan,
                replace_wakeup_id=body.get('replace_wakeup_id'),
                task_authority_id=task.task_id if task else None,
                grant=grant,
                booking_producer=bool(principal and principal.config.get('revisioned_wakeups') is True),
                authorize_existing=timer_access(writer, ctx, target_session, edit=True),
            )
        try:
            if principal and principal.config.get('revisioned_wakeups') is True:
                return await ledger_write(lambda writer: revisioned(
                    writer, target_session, ctx, key, body.get('source_revision'),
                    body.get('idempotency_token'), lambda _mutate: arm(writer), kind=kind, validate=validate))
            return await ledger_write(lambda writer: write_for(writer, target_session, lambda: arm(writer)))
        except KeyError as exc:
            raise HTTPException(404, detail={'code': 'wakeup_not_found'}) from exc
        except PermissionError as exc:
            raise HTTPException(403, detail={'code': 'wakeup_not_allowed'}) from exc
        except ValueError as exc:
            from azimuthd.core.events.bus.http import event_error
            raise event_error(exc) from exc

    @groups["self_chat"].put('/v1/run-progress')
    @route_disclosure((_DISPLAY,))
    async def run_progress(body: RunProgress, x_azimuth_task: str | None = Header(None, alias="X-Azimuth-Task")):
        from azimuthd.core.events.bus.runs import update_progress
        context = lease(x_azimuth_task)
        session = store.session(context['session_id'])
        require(store, context, _DISPLAY, target=session.target)
        try:
            return update_progress(store, context['session_id'], context['task_id'], **body.model_dump())
        except ValueError as exc:
            raise HTTPException(409, detail={'code': str(exc)}) from exc

    @groups["wakeups"].get('/v1/sessions/related')
    @route_disclosure(unbound=((_TREE,),))
    async def related_sessions(
        mission_id: str | None = None,
        parent_session_id: str | None = None,
        x_azimuth_task: str | None = Header(None, alias="X-Azimuth-Task"),
    ):
        context = lease(x_azimuth_task)
        grant = require(store, context, _TREE)
        try:
            candidates = store.related_sessions(mission_id=mission_id, parent_session_id=parent_session_id)
        except ValueError as exc:
            raise HTTPException(422, detail={'code': str(exc)}) from exc
        sessions = []
        for session in candidates:
            sid = session.session_id
            try:
                await permitted(context, session.target, 'read', session_id=sid)
            except HTTPException as exc:
                if exc.status_code in {403, 404}:
                    continue
                raise
            active = store.active_turn(sid)
            watches = []
            try:
                await _resolve_wakeup_session(context, sid, 'status')
            except HTTPException as exc:
                if exc.status_code not in {403, 404}:
                    raise
            else:
                allowed = timer_access(store, context, session)
                watches = [{k: row[k] for k in ('wakeup_id', 'kind', 'state', 'due_at')} for row in store.db.execute(
                    f"SELECT * FROM wakeups WHERE {TIMER_ROW} AND session_id=? AND state='armed' "
                    "ORDER BY due_at,wakeup_id", (sid,),
                ) if allowed(row)]
            from azimuthd.core.events.bus.runs import progress_view
            from azimuthd.core.events.ownership import allows
            # The signed grant supplies execution authority, not a permanent
            # promise that either room still has private readers.
            try:
                reader = current_session(store, context['session_id'])
                current = current_session(store, sid)
            except KeyError:
                continue
            if current.target != session.target:
                continue
            private = (grant.audience == audience(reader) == audience(current) == Audience.PRIVATE
                       and allows(grant, _TREE, current))
            sessions.append({**progress_view(store, sid, private=private), 'session_id': sid, 'session_role': session.session_role,
                             'mission_id': session.mission_id, 'execution_phase': session.execution_phase,
                             'parent_session_id': session.config.get('parent_session_id'),
                             'active_turn': ({key: active[key] for key in ('turn_id', 'state', 'started')}
                                             if active is not None else None),
                             'wakeups': watches})
        return {'sessions': sessions}

    @groups["wakeups"].get('/v1/wakeups')
    @route_disclosure((_WAKEUPS,), cross_field=((_WAKEUPS, 'status', 'cross_session'),))
    async def get_wakeups(
        request: Request,
        session_id: str | None = None,
        active_only: bool = True,
        limit: int = 100,
        wakeup_id: str | None = None,
        x_azimuth_task: str | None = Header(None, alias="X-Azimuth-Task"),
    ):
        from azimuthd.core.events.scheduling.wakeups import list_wakeups
        principal = service_principal(request) if service_credential(request.headers) is not None else None
        ctx = wake_context(principal, x_azimuth_task, session_id)
        target_session = await _resolve_wakeup_session(ctx, session_id, 'status')
        sid = target_session.session_id
        watches = list_wakeups(store, sid, active_only=active_only, limit=limit, wakeup_id=wakeup_id,
                               authorize=timer_access(store, ctx, target_session))
        result = {'session_id': sid, 'wakeups': watches}
        if sid == ctx['session_id'] and not ctx.get('caller_service'):
            receipt, _ = origin_receipt(ctx, target_session)
            if receipt is not None:
                result['origin_wakeup'] = receipt
        return result

    @groups["wakeups"].get('/v1/wakeups/origin/brief')
    @route_disclosure((_WAKEUPS,))
    async def get_wakeup_brief(x_azimuth_task: str | None = Header(None, alias="X-Azimuth-Task")):
        ctx = lease(x_azimuth_task)
        session = store.session(ctx['session_id'])
        require(store, ctx, _WAKEUPS, target=session.target)
        receipt, brief = origin_receipt(ctx, session, with_brief=True)
        if receipt is None or brief is None:
            raise HTTPException(404, detail={'code': 'wakeup_brief_not_found'})
        return {'origin_wakeup': receipt, 'document': brief}

    def origin_receipt(ctx, session, *, with_brief=False):
        from azimuthd.core.events.scheduling.wakeups import received_wakeup
        receipt, _ = received_wakeup(store, session)
        if receipt is None:
            return None, None
        row = store.db.execute("""SELECT json_extract(request,'$.task_authority_id'),
                               json_extract(source_target,'$.platform'), json_extract(source_target,'$.channel')
                               FROM deliveries WHERE delivery_id=?""",
                               (receipt['delivery_id'],)).fetchone()
        grant = require(store, ctx, _WAKEUPS, target=session.target)
        if (grant.wakeup_limits is not None and (not row or not row[1] or not row[2]
                or not grant.allows_wakeup(field_key(Target(row[1], row[2])), 'timer', receipt.get('request_key')))):
            return None, None
        if manages(store, session, context_task(store, ctx), row[0] if row else None, grant=grant):
            return received_wakeup(store, session, with_brief=with_brief) if with_brief else (receipt, None)
        return None, None

    @groups["wakeups"].delete('/v1/wakeups/{key_or_id:path}')
    @route_disclosure((_WAKEUPS,), cross_field=((_WAKEUPS, 'cross_session'),))
    async def delete_wakeup(
        key_or_id: str,
        request: Request,
        session_id: str | None = None,
        source_revision: int | None = None,
        operation_id: str | None = None,
        x_azimuth_task: str | None = Header(None, alias="X-Azimuth-Task"),
    ):
        from azimuthd.core.events.scheduling.wakeups import cancel_wakeup, wakeup_by_address, wakeup_by_key
        principal = service_principal(request) if service_credential(request.headers) is not None else None
        ctx = wake_context(principal, x_azimuth_task, session_id,
                           validate=(lambda grant, target: require_wakeup_scope(grant, target, 'timer', key_or_id))
                           if principal and principal.config.get('revisioned_wakeups') is True else None)
        target_session = await _resolve_wakeup_session(ctx, session_id, 'send')
        # The receipt still names the old lead after an armed timer moves.
        # Follow only that captured origin, and reauthorize the new owner.
        if target_session.config.get('superseded_by') and not principal:
            from azimuthd.core.custody.outbox.lead_handoff import successor
            current = successor(store, target_session)
            caller = context_task(store, ctx)
            original = wakeup_by_address(store, target_session, key_or_id, caller=caller,
                                         authorize=timer_access(store, ctx, target_session))
            moved = wakeup_by_address(store, current, key_or_id, caller=caller,
                                      authorize=timer_access(store, ctx, current))
            if moved is not None and original is None:
                import json
                spec = json.loads(moved['spec'])
                if (spec.get('destination'), spec.get('origin_session')) == ('new_thread', target_session.session_id):
                    target_session = await _resolve_wakeup_session(ctx, current.session_id, 'send')
        def cancel_timer(writer):
            try:
                row = wakeup_by_key(writer, target_session, key_or_id, context_task(writer, ctx))
                if row is None:
                    raise KeyError(key_or_id)
                return cancel_wakeup(writer, target_session.session_id, row['wakeup_id'],
                                     authorize=timer_access(writer, ctx, target_session))
            except KeyError:
                return {'state':'not_found', 'session_id':target_session.session_id, 'request_key':key_or_id}
        def cancel(writer):
            return cancel_wakeup(writer, target_session.session_id, key_or_id,
                                 caller=context_task(writer, ctx),
                                 authorize=timer_access(writer, ctx, target_session))
        try:
            if principal and principal.config.get('revisioned_wakeups') is True:
                return await ledger_write(lambda writer: revisioned(
                    writer, target_session, ctx, key_or_id, source_revision,
                    operation_id, lambda _mutate: cancel_timer(writer), kind='timer', edit=False))
            return await ledger_write(lambda writer: write_for(writer, target_session, lambda: cancel(writer)))
        except KeyError as exc:
            raise HTTPException(404, detail={'code': 'wakeup_not_found'}) from exc
        except ValueError as exc:
            from azimuthd.core.events.bus.http import event_error
            raise event_error(exc) from exc


def register_event_tree(groups, store, lease, permitted):
    @groups["self_schedule"].get('/v1/events/tree')
    @route_disclosure((_TREE, 'read'), cross_field=((_TREE, 'read', 'cross_session'),))
    async def event_tree(root_run_id: str, limit: int = 64, after: str | None = None,
                         x_azimuth_task: str | None = Header(None, alias="X-Azimuth-Task")):
        from azimuthd.core.edge.http.external_tasks import waiting_tree
        from azimuthd.core.events.bus.subscriptions import current_session
        ctx = lease(x_azimuth_task)
        if not request_grant(store, ctx).allows(_TREE):
            raise HTTPException(404,detail={'code':'wait_not_found'})
        try:
            reader = current_session(store,ctx['session_id'])
        except KeyError:
            raise HTTPException(404,detail={'code':'wait_not_found'}) from None
        return await waiting_tree(store,ctx,reader,root_run_id,permitted,limit=limit,after=after)
