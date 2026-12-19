"""Register context and resource controls on their existing route groups."""
from __future__ import annotations

import json
from fastapi import HTTPException, Header, Request
from azimuthd.core.authority.field_policy import field_key
from azimuthd.core.authority.grant import Audience
from azimuthd.core.exposure.discovery import route_disclosure
from azimuthd.core.policy.routes.route_view import configured_field_access
from azimuthd.core.edge.ports.contracts import CortexError, Target
from azimuthd.core.edge.ports.platform_registry import supports
from .authority import TASK_HEADER, request_grant, require
from .contracts import ContextRebuildBody, LeadHandoffBody


def register_context(groups, store, delivery, catalog, lease, permitted, route_table,
    session_bindings):
    async def context_session(sid, context, operation):
        grant = request_grant(store, context)
        if sid and sid != context['session_id'] and not grant.allows('cross_session'):
            raise HTTPException(404, detail={'code': 'session_not_found'})
        try:
            session = store.session(sid or context['session_id'])
        except KeyError as exc:
            raise HTTPException(404, detail={'code': 'session_not_found'}) from exc
        if session.session_id != context['session_id'] and not grant.allows_target(field_key(session.target)):
            raise HTTPException(404, detail={'code': 'session_not_found'})
        await permitted(context, session.target, operation, session_id=session.session_id)
        return session

    async def resource_session(sid, context, operation):
        session = await context_session(sid, context, operation)
        if session.session_id != context['session_id']:
            live = (route_table.route(session.target.platform, session.target.channel)
                    if route_table is not None else None)
            if any(configured_field_access(cfg) == Audience.PUBLIC for cfg in (session.config, live or {})):
                raise HTTPException(403, detail={'code': 'public_target_isolation'})
        return session

    @groups["context_ctl"].get('/v1/context/preview')
    @route_disclosure(('context_preview',), cross_field=(('context_preview', 'cross_session'),))
    async def context_preview(session_id:str|None=None,x_azimuth_task:str|None=Header(None, alias=TASK_HEADER)):
        from azimuthd.core.cognition.projection.context_rebuild import projection, policy
        session=await context_session(session_id,lease(x_azimuth_task),'context_preview')
        body,sizes=await projection(session,store.path)
        family,threshold,enabled=policy(session)
        return {'session_id':session.session_id,'context':body,**sizes,
                'family':family,'threshold_seconds':threshold,'automatic_enabled':enabled}

    async def context_control_session(sid, ctx, operation):
        grant = request_grant(store, ctx)
        target = await context_session(sid, ctx, operation)
        if route_table is not None:
            from azimuthd.core.cognition.projection.context_rebuild.control import with_surface_route
            target = with_surface_route(
                target, route_table.context_policy(target.target.platform, target.target.channel),
            )
        # The audience of the caller hasn't changed just because their task
        # can control another session.
        return target, not grant.prompt_profile.private_context or grant.audience != Audience.PRIVATE

    @groups["self_chat"].get('/v1/context/status')
    @route_disclosure(('context_status',), cross_field=(('context_status', 'cross_session'),))
    async def context_status(session_id: str | None = None, x_azimuth_task: str | None = Header(None, alias=TASK_HEADER)):
        from azimuthd.core.cognition.projection.context_rebuild.control import is_context_exempt, status
        ctx = lease(x_azimuth_task)
        session, restricted = await context_control_session(session_id, ctx, 'context_status')
        if is_context_exempt(session):
            raise HTTPException(409, detail={'code': 'context_control_unavailable'})
        turn_id = ctx['task_id'] if ctx['session_id'] == session.session_id else None
        include_provenance = not restricted
        result, _ = await status(store, session, include_provenance=include_provenance, source_turn_id=turn_id)
        if include_provenance:
            from azimuthd.core.runtime.turns.spin_guard import projection
            spin = projection(store.active_turn(session.session_id))
            if spin:
                result['worker_spin_guard'] = spin
        if restricted:
            return {k: result[k] for k in ('input_tokens', 'peak_input_tokens', 'turns_since_reset',
                     'active_watches_count', 'pending_rebuild', 'recommended_action')}
        return result

    @groups["context_ctl"].post('/v1/context/lead-handoff', status_code=202)
    @route_disclosure(('lead_handoff',))
    async def lead_handoff(body: LeadHandoffBody, request: Request, x_azimuth_task: str | None = Header(None, alias=TASK_HEADER)):
        from azimuthd.core.cognition.projection.context_rebuild.control import is_context_exempt
        from azimuthd.core.custody.outbox.lead_handoff import enqueue, existing_delivery
        from azimuthd.core.policy.models.model_selection import default_choice, resolve_source_model_choice, resolve_spawn_choice
        from azimuthd.core.policy.models.model_roles import spawn_role
        ctx = lease(x_azimuth_task)
        source = store.session(ctx['session_id'])
        grant = require(store, ctx, 'lead_handoff', target=source.target)
        if grant.send_limits is not None:
            # A lead handoff transfers task custody, not just a text message.
            raise HTTPException(403, detail={'code': 'message_capability_denied'})
        if (not supports(source.target.platform, 'lead_handoff') or not source.target.thread
                or is_context_exempt(source)
                or any(source.config.get(k) for k in ('ephemeral', 'observation'))):
            raise HTTPException(409, detail={'code': 'lead_handoff_unavailable'})
        target = delivery.normalize_target(Target(source.target.platform, body.channel or source.target.channel))
        cross = target.channel != source.target.channel
        await permitted(ctx, target, 'lead_handoff')
        await permitted(ctx, target, 'c2c')
        template = session_bindings.template(target) if cross and session_bindings else source if not cross else None
        route = route_table.context_policy(target.platform, target.channel) if route_table else {}
        target_route = route_table.route(target.platform, target.channel) if route_table else None
        if (template is None or template.workspace != source.workspace or route.get('disabled')
                or template.config.get('hidden_c2c')
                or configured_field_access(target_route or template.config) == Audience.PUBLIC
                or any(template.config.get(k) or route.get(k) for k in ('ephemeral', 'observation'))):
            raise HTTPException(409, detail={'code': 'lead_handoff_target_unavailable'})
        hide_brief = (grant.audience != Audience.PRIVATE or
                      configured_field_access(target_route or template.config) != Audience.PRIVATE)
        try:
            did = existing_delivery(store, source.session_id, body.request_key, stage=body.stage)
            if did is None:
                choice = default_choice(store, template, target) if cross else resolve_source_model_choice(store, source)
                role = spawn_role(route_table.data if route_table else {}, source.target, target,
                                  kind='handoff', stage=body.stage)
                if role:
                    choice = await resolve_spawn_choice(store, template, target=target,
                                                        model='role:' + role, catalog=catalog)
                did = enqueue(store, source, target, body.request_key, body.title, body.brief,
                              template=template, choice=choice, channel_binding=cross, stage=body.stage,
                              source_turn_id=ctx['task_id'], caller_service=ctx.get('caller_service'),
                              hide_handoff_brief=hide_brief)
        except ValueError as exc:
            raise HTTPException(422, detail={'code': str(exc)}) from exc
        except CortexError as exc:
            detail = {'code': exc.code}
            if exc.code == 'already_superseded':
                detail['url'] = exc.to_dict()['detail']
            raise HTTPException(409, detail=detail) from exc
        result = store.delivery(did)
        if (result['target']['platform'], result['target']['channel']) != (
                target.platform, target.channel):
            raise HTTPException(409, detail={'code': 'lead_handoff_target_unavailable'})
        delivery.wake.set()
        bound = json.loads(result.get('request') or '{}')
        return {'delivery_id': did, 'state': result['state'], 'target': result['target'],
                'new_session_id': bound.get('target_session'), 'status_url': f'/v1/status/{did}'}

    @groups["self_chat"].post('/v1/context/rebuild')
    @route_disclosure(('context_rebuild',), cross_field=(('context_rebuild', 'cross_session'),))
    async def context_rebuild(body: ContextRebuildBody, request: Request,
                              x_azimuth_task: str | None = Header(None, alias=TASK_HEADER)):
        from azimuthd.core.cognition.projection.context_rebuild import request_rebuild
        from azimuthd.core.cognition.projection.context_rebuild.control import is_context_exempt, managed, status
        ctx = lease(x_azimuth_task)
        grant = request_grant(store, ctx)
        # Preserve the old scoped 404 when this endpoint was not mounted.
        if not grant.has_surface('context_ctl'):
            require(store, ctx, 'context_rebuild', scoped_not_found=request)
        session, restricted = await context_control_session(body.session_id, ctx, 'context_rebuild')
        if is_context_exempt(session):
            raise HTTPException(409, detail={'code': 'context_control_unavailable'})
        legacy = not (body.model_fields_set & {'mode', 'completed', 'active', 'keep_recent_turns',
                                               'goal', 'deliverables', 'constraints', 'next_step'})
        intent = {}
        watermarks = None
        if not legacy:
            if not managed(session):
                raise HTTPException(409, detail={'code': 'context_control_unavailable'})
            intent = {**body.model_dump(exclude={'request_key', 'session_id'}), 'mode': body.mode or 'task_close'}
            if intent['mode'] != 'phase_cut' and intent['reason'] is None:
                intent['reason'] = 'task_completed'
            if intent['mode'] == 'task_close' and not body.force:
                usage, first = await status(store, session)
                watermarks = session.native_session_id, usage['input_tokens'], first
                session, restricted = await context_control_session(
                    body.session_id, lease(x_azimuth_task), 'context_rebuild')
        result = request_rebuild(store, session.session_id, body.request_key, intent=intent, watermarks=watermarks)
        if result['state'] == 'conflict':
            raise HTTPException(409, detail={'code': result['code']})
        if restricted:
            result.pop('native_session_id', None)
        return result

    @groups["context_ctl"].get('/v1/context/history')
    @route_disclosure(('context_history',), cross_field=(('context_history', 'cross_session'),))
    async def context_history(session_id:str|None=None,since:float|None=None,x_azimuth_task:str|None=Header(None, alias=TASK_HEADER)):
        from azimuthd.core.cognition.projection.context_rebuild.report import rows
        session=await context_session(session_id,lease(x_azimuth_task),'context_history')
        return {'records':rows(store.path,session.session_id,since)}

    @groups["memory"].get('/v1/resources')
    async def resources(session_id:str|None=None,x_azimuth_task:str|None=Header(None, alias=TASK_HEADER)):
        from azimuthd.core.runtime.sessions.resources import host_session_resources_status
        ctx=lease(x_azimuth_task)
        await resource_session(session_id, ctx, 'resources')
        return await host_session_resources_status(store,ctx,session_id)

    @groups["memory"].post('/v1/memory')
    async def memory(request:Request,x_azimuth_task:str|None=Header(None, alias=TASK_HEADER)):
        from azimuthd.core.runtime.sessions.resources import host_session_memory_mutate
        from azimuthd.core.runtime.sessions.budget_domain import parse_memory_target, policy as budget_policy
        ctx=lease(x_azimuth_task)
        body=await request.json()
        if not isinstance(body,dict):
            raise HTTPException(422,detail={'code':'invalid_memory_target'})
        target_sid=body.get('session_id')
        if target_sid is not None and (not isinstance(target_sid,str) or not target_sid.strip()):
            raise HTTPException(422,detail={'code':'invalid_session_id'})
        target_sid=target_sid.strip() if isinstance(target_sid,str) else None
        await resource_session(target_sid, ctx, 'resource_admin')
        action=str(body.get('action') or '').strip().lower()
        tier=body.get('tier')
        target_bytes=body.get('target_bytes')
        if action=='release' or (isinstance(tier,str) and tier.strip().lower()=='release') or (isinstance(target_bytes,str) and target_bytes.strip().lower()=='release'):
            return await host_session_memory_mutate(store,ctx,target_session_id=target_sid,action='release',reason=str(body.get('reason') or ''))
        raw_target=tier if tier is not None else target_bytes
        if raw_target is None:
            raise HTTPException(422,detail={'code':'invalid_memory_target'})
        try:
            cfg=budget_policy()
        except Exception:
            cfg=None
        try:
            resolved_bytes=parse_memory_target(raw_target,cfg)
        except ValueError as exc:
            raise HTTPException(422,detail={'code':'invalid_memory_target','detail':str(exc)})
        return await host_session_memory_mutate(
            store,
            ctx,
            target_session_id=target_sid,
            target_bytes=resolved_bytes,
            tier=str(tier) if tier is not None else None,
            reason=str(body.get('reason') or ''),
        )
