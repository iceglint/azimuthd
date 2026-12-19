"""Register service dispatch, delivery reads, and interruption."""
from __future__ import annotations

from dataclasses import asdict, replace
from fastapi import HTTPException, Request
from azimuthd.core.capabilities.plugins import plugin_registry
from azimuthd.core.edge.ports.contracts import Part, Target
from azimuthd.core.authority.grant import Audience
from azimuthd.core.policy.routes.route_view import configured_field_access
from .authority import capture_service_obligation, require
from .contracts import SendBody
from .messages import require_text_send


def register_services(groups, store, delivery, auth_config, ingress_factory, service_context,
    service_principal, session_bindings, permitted):
    @groups["service_admin"].get('/v1/service/deliveries')
    async def service_deliveries(request:Request,request_key:str|None=None):
        principal=service_principal(request)
        context=service_context(principal, action='service.receipts')
        if request_key:
            row=store.db.execute('SELECT delivery_id FROM deliveries WHERE source_session=? AND request_key=?',
                (context['session_id'],request_key)).fetchone()
            if not row:return {'delivery':None}
            value=store.delivery(row[0]);value.pop('parts',None);value.pop('request',None)
            return {'delivery':value}
        counts={row[0]:row[1] for row in store.db.execute('SELECT state,count(*) FROM deliveries WHERE source_session=? GROUP BY state',(context['session_id'],))}
        return {'counts':counts}

    @groups["service_admin"].post('/v1/service/sessions/dispatch',status_code=202)
    async def service_dispatch(request:Request):
        from azimuthd.core.edge.ports.contracts import IngressContext, MessageRequest
        principal=service_principal(request)
        body=await request.json()
        if not isinstance(body, dict) or not isinstance(body.get('request_key'), str) or not body['request_key'].strip():
            raise HTTPException(422,detail={'code':'request_key_required'})
        from azimuthd.core.events.bus.http import event_error, fact
        target = delivery.normalize_target(_parse_target(body.get('target') or principal.config.get('default_target')))
        action = 'service.bind_receipt' if 'bind_receipt' in body else 'service.dispatch'
        def validate_dispatch(ctx, grant):
            if grant.send_limits is None or action != 'service.dispatch':
                return
            if (body.keys() - {'target', 'session_id', 'parts', 'request_key', 'input_mode'}
                    or body.get('input_mode', 'queue') != 'queue'):
                raise HTTPException(403, detail={'code': 'message_capability_denied'})
            try:
                outgoing = SendBody(request_key=body['request_key'], parts=body.get('parts') or [], mode='c2c')
            except ValueError as exc:
                raise HTTPException(403, detail={'code': 'message_capability_denied'}) from exc
            require_text_send(grant, outgoing, target)

        context = service_context(principal, target, action=action, target=target, validate=validate_dispatch)
        await permitted(context, target, action)
        grant = require(store, context, action, target=target)
        table = getattr(store, 'event_route_table', None)
        route = table.route(target.platform, target.channel) if table else None
        if route and configured_field_access(route) == Audience.PUBLIC:
            raise HTTPException(403, detail={'code': 'companion_requires_nonpublic_work_session'})
        event = fact(principal, body['event'], 'dispatch') if 'event' in body else None
        if event and event['event_id'] != body['request_key']:
            raise HTTPException(422,detail={'code':'event_id_must_match_request_key'})
        ingress=ingress_factory(store,bindings=session_bindings)
        if 'bind_receipt' in body:
            # A site producer may bind only the exact private thread proved by
            # its own delivered root. This branch does not enqueue an input.
            allowed = plugin_registry.call(auth_config, 'service_bind_receipt',
                                           store, principal, target, body, default=False)
            if not allowed:
                raise HTTPException(403,detail={'code':'service_receipt_binding_forbidden'})
            try:
                bound = await ingress.resolve(target)
            except KeyError as exc:
                raise HTTPException(404,detail={'code':'session_not_found'}) from exc
            if bound.target != target or configured_field_access(route or bound.config) != Audience.PRIVATE:
                raise HTTPException(403,detail={'code':'service_receipt_binding_requires_private_thread'})
            store.put_session(replace(bound,config={**bound.config,'receipt_bound_input':principal.name}))
            return {'state':'bound','session_id':bound.session_id}
        try:session=await ingress.resolve(target,body.get('session_id'))
        except KeyError as exc:raise HTTPException(404,detail={'code':'session_not_found'}) from exc
        if event:
            from azimuthd.core.events.bus.subscriptions import current_session
            try:
                session = current_session(store, session.session_id)
            except KeyError as exc:
                raise HTTPException(404,detail={'code':'session_not_found'}) from exc
        if session.target != target or configured_field_access(route or session.config) == Audience.PUBLIC:
            raise HTTPException(403, detail={'code': 'companion_target_mismatch'})
        await permitted(context, session.target, action, session_id=session.session_id)
        try:
            parts = tuple(Part(**p) for p in body.get('parts', []))
        except (TypeError, ValueError) as error:
            raise HTTPException(422, detail={'code': 'invalid_parts'}) from error
        if not parts:
            raise HTTPException(422, detail={'code': 'parts_required'})
        scope=body.get('execution_scope')
        dispatch_policy = {}
        if scope:
            from azimuthd.core.runtime.sessions.execution_scope import execution_session
            dispatch_policy = plugin_registry.call(auth_config, 'service_dispatch_policy',
                principal, session, scope, event, grant=grant, default={}) or {}
            if body.get('require_background') and not dispatch_policy.get('hidden_c2c'):
                raise HTTPException(403, detail={'code':'background_dispatch_not_available'})
            session=execution_session(store,session,scope)
            session=replace(session,config={**session.config,**dispatch_policy,
                                            'companion':True,'caller_service':principal.name})
            store.put_session(session)
        with store.tx():
            key = capture_service_obligation(store, context, action, target, (session.session_id, body['request_key']))
        context = IngressContext(source_key='companion:'+principal.name+':'+body['request_key'],
            actor='companion:'+principal.name, kind='c2c', source_context={'caller_service': principal.name,
                'source_session': 'companion:'+principal.name, 'task_authority_id': key,
                'execution_scope': scope, 'request_key': body['request_key']})
        message = MessageRequest(target=target, session_id=session.session_id, parts=parts, mode=body.get('input_mode','queue'))
        if event is None:
            return asdict(await ingress.submit(message,context=context))
        from azimuthd.core.events.bus import publish
        try:
            with store.tx():
                item_id = ingress.messages.admit_parts(platform=target.platform, channel=target.channel,
                    thread=target.thread, source_key=context.source_key, parts=parts,
                    mode=message.mode, kind=context.kind, actor=context.actor, session=session,
                    source_context=context.source_context)
                publish(store, **event, existing_item_id=item_id)
        except ValueError as exc:
            raise event_error(exc) from exc
        return {'state': 'accepted' if item_id else 'ignored', 'item_id': item_id,
                'session_id': session.session_id, 'result': None}

    @groups["service_admin"].get('/v1/service/sessions/{session_id}/status')
    async def service_session_status(session_id:str,request:Request,request_key:str|None=None):
        principal=service_principal(request)
        try:session=store.session(session_id)
        except KeyError as exc:raise HTTPException(404,detail={'code':'session_not_found'}) from exc
        ctx = service_context(principal, session.target, action='service.status', target=session.target)
        await permitted(ctx, session.target, 'service.status', session_id=session_id)
        params=[session_id]
        where='session_id=?'
        if request_key:
            where+=' AND source_key=?';params.append('companion:'+principal.name+':'+request_key)
        inputs=[dict(row) for row in store.db.execute('SELECT item_id,state,disposition,turn_id,error,source_key FROM inbox WHERE '+where+' ORDER BY created DESC LIMIT 20',params)]
        turn_ids=[row['turn_id'] for row in inputs if row['turn_id']]
        turns=[dict(row) for row in store.db.execute('SELECT turn_id,state,started,finished,native_session_id,result FROM turns WHERE session_id=? ORDER BY started DESC LIMIT 5',(session_id,)) if not request_key or row['turn_id'] in turn_ids]
        return {'session_id':session_id,'caller_service':principal.name,'target':asdict(session.target),
                'harness':session.harness,'inputs':inputs,'turns':turns,
                'active_turn':dict(store.active_turn(session_id) or {})}

    @groups["service_admin"].post('/v1/service/sessions/{session_id}/interrupt')
    async def service_interrupt(session_id:str,request:Request):
        from azimuthd.core.edge.ports.contracts import IngressContext, InterruptTurn
        principal=service_principal(request)
        body=await request.json()
        if (not isinstance(body, dict) or 'expected_turn_id' not in body
                or (body['expected_turn_id'] is not None and not isinstance(body['expected_turn_id'], str))
                or not isinstance(body.get('request_key'), str) or not body['request_key'].strip()):
            raise HTTPException(422,detail={'code':'bound_turn_and_request_key_required'})
        try:session=store.session(session_id)
        except KeyError as exc:raise HTTPException(404,detail={'code':'session_not_found'}) from exc
        ctx = service_context(principal, session.target, action='control.stop', target=session.target)
        await permitted(ctx, session.target, 'control.stop', session_id=session_id)
        request_key = body['request_key']
        with store.tx():
            command = InterruptTurn(target=session.target, session_id=session_id,
                                    expected_turn_id=body['expected_turn_id'], force=bool(body.get('force', False)))
            if command.expected_turn_id is None:
                # Null means the turn active at admission, not any future turn.
                if command.force:
                    command = replace(command, **store.force_stop_snapshot(session_id))
                else:
                    active = store.active_turn(session_id)
                    command = replace(command, expected_turn_id=active['turn_id'] if active else '')
            binding = capture_service_obligation(store, ctx, 'control.stop', session.target,
                (session_id, request_key, command.expected_turn_id, command.force))
        result=await ingress_factory(store,bindings=session_bindings).submit(
            command,
            context=IngressContext(source_key='companion-interrupt:'+principal.name+':'+request_key,
                actor='companion:'+principal.name,kind='c2c',source_context={'caller_service':principal.name,
                                'source_session': ctx['session_id'], 'task_authority_id': binding,
                                'request_key': request_key}))
        return asdict(result)


def _parse_target(raw_target) -> Target:
    if not isinstance(raw_target, dict):
        raise HTTPException(422, detail={'code': 'invalid_target'})
    platform = str(raw_target.get('platform') or '').strip()
    channel = str(raw_target.get('channel') or '').strip()
    if not platform or not channel:
        raise HTTPException(422, detail={'code': 'invalid_target'})
    raw_thread = raw_target.get('thread')
    thread = str(raw_thread).strip() if raw_thread is not None and str(raw_thread).strip() else None
    return Target(platform=platform, channel=channel, thread=thread)
