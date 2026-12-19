"""Shared HTTP admission and dispatch for host and isolated listeners."""
from __future__ import annotations

import inspect
from dataclasses import asdict, replace
from typing import Literal

from fastapi import Depends, HTTPException, Header, Request
from fastapi.responses import JSONResponse, PlainTextResponse
from starlette.routing import get_route_path

from azimuthd.core.authority.field_policy import field_key
from azimuthd.core.authority.grant import Audience
from azimuthd.core.edge.ports.contracts import Target, service_obligation_key
from azimuthd.core.edge.ports.platform_registry import activate, supports
from azimuthd.core.exposure.delivery_text import display_target_allowed
from azimuthd.core.exposure.discovery import route_disclosure
from .contracts import DOCS, OperationBody, TaskAuthorityPlan

TASK_HEADER = "X-Azimuth-Task"
READS = frozenset({'read', 'discover', 'context_preview', 'context_status',
                   'context_history', 'resources', 'status'})


# The wire send mode and the grant action have different names.
def action_key(action):
    return 'c2c_send' if action == 'c2c' else action


def source_session(store, context):
    return context.get('_preview_session') or store.session(context['session_id'])


def request_grant(store, context):
    from azimuthd.core.authority.task_authority import grant_for

    try:
        if '_preview_grant' in context:
            return context['_preview_grant']
        return grant_for(store, source_session(store, context), context=context)
    except (KeyError, PermissionError) as exc:
        raise HTTPException(403, detail={'code': 'task_grant_unavailable'}) from exc


def require(store, context, action=None, *, surface=None, target=None, scoped_not_found=None):
    grant = request_grant(store, context)
    field = field_key(target) if target else None
    if ((surface is not None and not grant.has_surface(surface))
            or (action is not None and not grant.allows(action_key(action), field))
            or (action is None and field is not None and not grant.allows_target(field))):
        if scoped_not_found is not None and getattr(scoped_not_found.app.state, 'exposure', None) is not None:
            raise HTTPException(404, detail='Not Found')
        raise HTTPException(403, detail={'code': 'task_capability_denied'})
    return grant


def require_c2c_address(store, source, turn_id, target, **options):
    from azimuthd.core.authority.task_authority import check_c2c_address
    try:
        return check_c2c_address(store, source, turn_id, target, **options)
    except PermissionError as exc:
        raise HTTPException(403, detail={'code': str(exc)}) from exc


def target_permission(store, authorize, route_table, service_config=None, *, normalize_target=None):
    normalize = normalize_target or (lambda target: target)

    async def permitted(ctx, target, operation, *, session_id=None, capability=None, new_thread=False):
        source = source_session(store, ctx)
        grant = request_grant(store, ctx)
        field = field_key(target)
        action = capability or action_key(operation)
        different_session = (session_id is not None and session_id != source.session_id
                             or target != source.target)
        readonly = operation in READS

        def deny():
            if readonly:
                raise HTTPException(404, detail={'code': 'session_not_found'})
            raise HTTPException(403, detail={'code': 'task_context_access'})

        if not grant.allows(action, field):
            deny()
        cross_actions = {'c2c', 'lead_handoff', 'service.status', 'service.dispatch', 'service.bind_receipt'}
        if operation == 'c2c':
            require_c2c_address(store, source, ctx['task_id'] if ctx.get('token') else None,
                                normalize(target), new_thread=new_thread)
        elif operation == 'display':
            if session_id is not None and session_id != source.session_id and not grant.allows('cross_session', field):
                deny()
            if not display_target_allowed(grant, normalize(source.target), normalize(target),
                                          service=bool(ctx.get('caller_service') and not ctx.get('token')),
                                          new_thread=new_thread):
                deny()
        elif different_session and operation not in cross_actions and not grant.allows('cross_session', field):
            deny()
        adapter = activate(target.platform)
        blocked = (adapter.target_guard(target, operation, route_table)
                   if adapter and adapter.target_guard else None)
        if blocked:
            raise HTTPException(blocked.get('status', 403), detail={'code': blocked['code']})
        if authorize:
            result = authorize(ctx, target, operation)
            if inspect.isawaitable(result):
                result = await result
            if not result:
                deny()
    return permitted


def service_access(store, lease, service_config):
    from azimuthd.core.authority.identity.service_auth import ServiceAuth, service_credential

    service_auth = ServiceAuth(service_config or {})

    def service_principal(request):
        if request.headers.get(TASK_HEADER):
            raise HTTPException(401, detail={'code': 'service_credential_required'})
        try:
            return service_auth.authenticate(service_credential(request.headers),
                                             request.client.host if request.client else '')
        except PermissionError as exc:
            raise HTTPException(401, detail={'code': str(exc)}) from exc

    class Preview(Exception):
        def __init__(self, context):
            self.context = context

    def service_context(principal, default_target=None, *, action=None, target=None, surface=None, preflight=False, validate=None):
        from azimuthd.core.authority.task_authority import bind_service, ensure_service_session
        from azimuthd.core.storage.task_authority import get
        configured = principal.config.get('default_target')
        origin = Target(**configured) if configured else default_target or Target('service', principal.name)
        try:
            with store.tx():
                bound = ensure_service_session(store, principal.name, origin, principal.config.get('workspace', '/tmp'))
                if bound is None:
                    raise HTTPException(422, detail={'code': 'companion_target_required'})
                sid = bound.session_id
                if get(store.db, sid) is None:
                    bind_service(store, sid, principal.name)
                ctx = {'session_id': sid, 'task_id': sid, 'caller_service': principal.name,
                       'context': {'default_target': asdict(origin or bound.target)}}
                grant = require(store, ctx, action, target=target, surface=surface)
                if validate is not None:
                    validate(ctx, grant)
                if preflight:
                    raise Preview({**ctx, '_preview_session': bound, '_preview_grant': grant,
                                   '_preview_task': get(store.db, sid)})
            return ctx
        except Preview as preview:
            return preview.context

    def authenticated(request, task, *, default_target=None, service_action=None, service_surface=None, preflight=False, service_validate=None):
        if task is not None:
            if service_credential(request.headers) is not None:
                raise HTTPException(401, detail={'code': 'ambiguous_task_credential'})
            return lease(task)
        if service_credential(request.headers) is not None:
            return service_context(service_principal(request), default_target, action=service_action,
                                   target=default_target, surface=service_surface, preflight=preflight, validate=service_validate)
        return lease(None)

    return service_credential, service_principal, service_context, authenticated


def capture_service_obligation(store, ctx, action, target, request_key):
    """Freeze the ceiling of queued registered-service work under its business key."""
    from azimuthd.core.authority.task_authority import capture_obligation, context_task
    from azimuthd.core.storage.task_authority import get
    from azimuthd.core.storage.turn_grants import ceiling

    grant = require(store, ctx, action, target=target)
    task = context_task(store, ctx)
    if task is None or not ctx.get('caller_service') or ctx.get('token'):
        raise HTTPException(403, detail={'code': 'service_task_binding_required'})
    key = service_obligation_key(task.task_id, action, target, request_key)
    saved = get(store.db, key)
    if saved is None:
        capture_obligation(store, store.db, replace(task, task_id=key, writer_session_id=key), grant)
    elif saved.origin_actor != task.origin_actor or ceiling(store, saved) is None:
        raise HTTPException(409, detail={'code': 'service_dispatch_binding_conflict'})
    return key


def register_managed_surface(app, store, lease, *, binding=None, profile_is_current=None):
    """Install the same lease and managed-transport checks on either listener."""
    scoped = binding is not None or getattr(app.state, 'exposure', None) is not None

    @app.middleware('http')
    async def managed_task_surface(request, call_next):
        token = request.headers.get(TASK_HEADER)
        path = get_route_path(request.scope)
        try:
            if not token:
                if scoped and path not in {'/v1/docs', '/v1/help'}:
                    raise HTTPException(401, detail={'code': 'task_lease_required'})
                return await call_next(request)
            ctx = lease(token)
            session = store.session(ctx['session_id'])
            grant = request_grant(store, ctx)
            if binding is not None and (session.session_id != binding.session_id
                                        or session.workspace != binding.workspace):
                raise HTTPException(403, detail={'code': 'task_surface_mismatch'})
            if profile_is_current is not None and not profile_is_current(session, ctx):
                raise HTTPException(404, detail={'code': 'task_surface_reconfigured'})
            # Host service ingress may introspect a live isolated lease.
            # Do not expose any other host handler on that credential path.
            introspection = request.method == 'GET' and path == '/v1/grant'
            surfaces = getattr(app.state, 'workspace_surfaces', None)
            if not scoped and surfaces is not None:
                try:
                    current = surfaces.transport_matches(session, ctx, grant)
                except PermissionError:
                    current = False
                if not current or (not introspection and grant.network.egress_mode != 'direct'):
                    raise HTTPException(404, detail={'code': 'task_surface_reconfigured'})
            if grant.managed_origin:
                surface = (request.method, path)
                managed_entry = (
                    surface in {('POST', '/v1/operation'), ('POST', '/v1/transfer-input'),
                                ('GET', '/v1/grant'), ('GET', '/v1/help'), ('GET', '/v1/docs')}
                    or (request.method == 'POST' and path.startswith('/v1/assets/'))
                    or (surface == ('GET', '/v1/media') and request.query_params.get('reference', '').startswith('asset://'))
                )
                if not managed_entry:
                    raise HTTPException(403, detail={'code': 'task_capability_denied'})
            if (session.config.get('explore_delivery') and request.method not in {'GET', 'HEAD'}
                    and (request.method, path) not in {('POST', '/v1/send'), ('PUT', '/v1/run-progress')}):
                raise HTTPException(403, detail={'code': 'explore_readonly'})
            return await call_next(request)
        except HTTPException as exc:
            return JSONResponse(status_code=exc.status_code, content={'detail': exc.detail}, headers=exc.headers)


def register_task_authority(groups, store, lease):
    async def authority_context(request: Request, x_azimuth_task: str | None = Header(None, alias=TASK_HEADER)):
        ctx = lease(x_azimuth_task)
        grant = request_grant(store, ctx)
        if not grant.allows('task_authority'):
            if grant.audience == Audience.PUBLIC or getattr(request.app.state, 'exposure', None) is not None:
                raise HTTPException(404, detail='Not Found')
            raise HTTPException(403, detail={'code': 'task_capability_denied'})
        return ctx

    @groups["self_chat"].get('/v1/task-authority')
    @route_disclosure(unbound=(('task_authority',),))
    async def read_task_authority(ctx=Depends(authority_context)):
        from azimuthd.core.authority.task_authority import context_task, visible_intent
        task = context_task(store, ctx)
        if task is None:
            raise HTTPException(404, detail={'code': 'task_authority_unavailable'})
        return {**task.to_dict(), 'session_id': ctx['session_id'], 'turn_id': ctx['task_id'],
                'intent_summary': visible_intent(
            store, store.session(ctx['session_id']), ctx['task_id'], task)}

    @groups["self_chat"].post('/v1/task-authority')
    @route_disclosure(unbound=(('task_authority',),))
    async def set_task_authority(body: TaskAuthorityPlan, ctx=Depends(authority_context)):
        from azimuthd.core.authority.task_authority import set_plan, visible_intent
        changes = body.model_dump(exclude_unset=True, exclude={'expected_revision'})
        if changes.get('intent_summary', '') is None:
            changes['intent_summary'] = ''
        try:
            task = set_plan(store, ctx, body.expected_revision, changes)
            return {**task.to_dict(), 'session_id': ctx['session_id'], 'turn_id': ctx['task_id'],
                'intent_summary': visible_intent(
                store, store.session(ctx['session_id']), ctx['task_id'], task)}
        except PermissionError as exc:
            raise HTTPException(403, detail={'code': str(exc)}) from None
        except ValueError as exc:
            raise HTTPException(409 if str(exc) == 'task_authority_stale' else 422,
                                detail={'code': str(exc)}) from None


def register_discovery(groups, store, delivery, catalog, lease, *, route_table):
    from azimuthd.core.exposure.discovery import catalog as surface_catalog, describe, docs
    from azimuthd.core.exposure.discovery import governance_catalog, projected_routes
    from azimuthd.core.exposure.profile import profile_from_grant
    from azimuthd.core.policy.routes.route_view import configured_field_access

    def discovery(ctx, grant, routes):
        names, fields = [], {}
        if delivery.live_policy is not None and grant.has_surface('cross_field_manage'):
            names, fields = governance_catalog(store, route_table, ctx, include_targets=True)
        # Automatic help may describe C2C without enumerating private rooms.
        shared_names = (f'{platform}:{channel}' for platform, channel, route in
                        (route_table.effective_targets() if route_table else ())
                        if channel != '*' and configured_field_access(route) != 'private')
        return surface_catalog(profile_from_grant(grant), routes=routes,
                               management_fields=fields, management_operations=fields,
                               management_operation_names=names, target_names=shared_names)

    @groups["discovery"].get('/v1/help')
    async def task_help(request: Request, topic: str = 'overview', format: Literal['text', 'json'] = 'json',
                        x_azimuth_task: str | None = Header(None, alias=TASK_HEADER)):
        from azimuthd.core.cognition.projection.task_help import TOPICS, render, snapshot, topic_name
        ctx = lease(x_azimuth_task)
        session = store.session(ctx['session_id'])
        grant = request_grant(store, ctx)
        topic = topic_name(topic)
        if topic not in TOPICS:
            raise HTTPException(400, detail={'code': 'unknown_help_topic', 'topics': TOPICS})
        data = await snapshot(store, session, grant=grant, topic=topic, catalog_reader=catalog, task_api=True)
        if topic in {'overview', 'commands'}:
            routes = projected_routes(request.app, grant, field_key(session.target))
            data.update(discovery(ctx, grant, routes))
        if format != 'text':
            return data
        if 'surfaces' not in data:
            return PlainTextResponse(render(data))
        header_data = {k: v for k, v in data.items() if k not in ('authority', 'management_operation_names')}
        return PlainTextResponse(render(header_data) + '\n' + describe(data))

    @groups["discovery"].get('/v1/docs', response_class=PlainTextResponse)
    async def task_docs(request: Request, x_azimuth_task: str | None = Header(None, alias=TASK_HEADER)):
        if not x_azimuth_task:
            return '# Azimuthd task HTTP API\nAttach the current X-Azimuth-Task lease to discover available routes.\n'
        ctx = lease(x_azimuth_task)
        grant = request_grant(store, ctx)
        session = store.session(ctx['session_id'])
        routes = projected_routes(request.app, grant, field_key(session.target))
        data = discovery(ctx, grant, routes)
        text = docs(data)
        if ('POST /v1/send' in data['routes'] and grant.send_limits is None
                and grant.allows('display', field_key(session.target))):
            adapter = activate(session.target.platform)
            if adapter and adapter.platform_options:
                text += ('\nPOST /v1/send (display here): optional platform_options keys: '
                         + ', '.join(sorted(adapter.platform_options)) + '.')
        from azimuthd.core.exposure.profile import ALL
        if (grant.allows('host_ops') and ALL.issubset(grant.api_surfaces)
                and routes == request.app.state.surface_routes):
            text += '\n' + DOCS
        provider = delivery.providers.get(session.target.platform)
        if grant.has_surface('self_chat') and provider is not None and hasattr(provider, 'task_docs'):
            text += '\n' + provider.task_docs(session, grant=grant)
        return text


def register_operation(app, groups, store, delivery, lease, permitted):
    from azimuthd.core.authority.grants.managed_actions import ManagedActions
    from azimuthd.core.edge.ports.media_errors import FileError

    @groups["self_chat"].post('/v1/operation')
    async def operation(body:OperationBody,x_azimuth_task:str|None=Header(None, alias="X-Azimuth-Task")):
        context=lease(x_azimuth_task);session=store.session(context['session_id'])
        grant = require(store, context, surface='self_chat', target=session.target)
        if grant.managed_origin:
            if getattr(delivery, 'live_policy', None) is None:
                raise HTTPException(403, detail={'code': 'task_policy_unavailable'})
            adapter = activate(session.target.platform)
            operations = adapter.task_operations(store, session) if adapter and adapter.task_operations else {}
            if adapter and adapter.job_binding:
                from azimuthd.core.events.scheduling.managed_jobs import job_operations
                operations = {**operations, **job_operations(store, session)}
            if session.config.get('member_preferences') or adapter and adapter.member_preferences:
                from azimuthd.core.cognition.state.member_preferences import binding_for, member_operations
                if binding := binding_for(session):
                    operations = {**operations, **member_operations(binding)}
            permitted_operations = {name: spec for name, spec in operations.items()
                                    if grant.allows(getattr(spec, 'capability', name), field_key(session.target))}
            reference = body.payload.get('reference')
            if (body.operation == 'media.read' and isinstance(reference, str)
                    and reference.startswith('asset://')):
                if set(body.payload) != {'reference'}:
                    raise HTTPException(422, detail={'code': 'invalid_operation_payload'})
                capability = getattr(operations.get('media.read'), 'capability', 'media.read')
                return await _managed_asset_image(store, delivery, lease, x_azimuth_task,
                                                  session, capability, reference)
            controls = getattr(app.state, 'surface_managed_controls', {}).get(session.target.platform, {})
            permitted_controls = {
                name: handler for name, (capability, handler) in controls.items()
                if grant.allows(capability, field_key(session.target))
            }
            try:
                if body.operation in controls:
                    if body.operation not in permitted_controls:
                        raise HTTPException(403, detail={'code': 'task_capability_denied'})
                    return await permitted_controls[body.operation](x_azimuth_task, body.payload)
                from azimuthd.core.cognition.state.member_cognitive import verify_current_binding
                actions = ManagedActions(store, getattr(delivery, 'live_policy', None), delivery,
                                         check_member_binding=verify_current_binding)
                if body.operation == 'media.read':
                    return await actions.read_media(context, session, body.payload, permitted_operations)
                result = actions.invoke(context, session, body.operation, body.payload, permitted_operations)
                catalog = getattr(app.state, 'surface_managed_catalogs', {}).get(session.target.platform)
                if catalog and body.operation == 'catalog':
                    result['operations'].extend(
                        item for item in await catalog(x_azimuth_task)
                        if item['operation'] in permitted_controls)
                return result
            except FileError as exc:
                raise HTTPException(exc.status, detail={'code': exc.code}) from exc
            except PermissionError as exc:
                code = str(exc)
                if code not in {'task_policy_unavailable', 'task_lease_inactive', 'task_lease_expired'}:
                    code = 'task_capability_denied'
                raise HTTPException(403, detail={'code': code}) from None
            except ValueError:
                raise HTTPException(422, detail={'code': 'invalid_operation_payload'}) from None
        require(store, context, 'self_chat', target=session.target)
        from azimuthd.core.edge.ports.platform_registry import FORWARD_DENIED, FORWARD_OPERATIONS
        if body.operation in FORWARD_OPERATIONS and not supports(session.target.platform, 'native_forward'):
            raise HTTPException(403, detail={'code': FORWARD_DENIED})
        provider=delivery.providers.get(session.target.platform)
        if provider is None or not hasattr(provider,'operation'):
            raise HTTPException(404,detail={'code':'adapter_operation_unavailable'})
        return await provider.operation(context,session,body.operation,body.payload)


async def _managed_asset_image(store, delivery, lease, token, session, capability, reference):
    import asyncio
    from azimuthd.core.authority.grants.managed_identity import make_lease
    from azimuthd.core.capabilities.media.managed_media import asset_image_result
    from azimuthd.core.edge.ports.media_errors import FileError
    from azimuthd.core.runtime.sessions.transfers import media_lock
    from .messages import meter_asset

    def authorize():
        context = lease(token)
        require(store, context, capability, surface='assets', target=session.target)
        origin = make_lease(store, session, context['task_id'])
        delivery.live_policy.require(origin, capability, readonly=True, target=session.target)
        return context

    try:
        ctx = authorize()
        async with media_lock(session.session_id, ctx['task_id']):
            ctx = authorize()
            grant, field, pinned = meter_asset(store, ctx, session, delivery.assets, reference)
            budget = int(session.config.get('mcp_image_max_bytes', 16 * 1024 * 1024))
            result = await asyncio.to_thread(asset_image_result, delivery.assets, grant, field, pinned, budget)
            authorize()
            return result
    except FileError as exc:
        raise HTTPException(exc.status, detail={'code': exc.code}) from exc
    except PermissionError as exc:
        raise HTTPException(403, detail={'code': str(exc)}) from exc
    except ValueError as exc:
        raise HTTPException(422, detail={'code': 'invalid_operation_payload'}) from exc


def scoped_application(app, store, lease):
    def scoped_app(profile, *, binding=None, profile_is_current=None):
        from azimuthd.core.exposure.surface_mount import build_scoped_app

        def setup(scoped):
            scoped.state.authority_store = store
            register_managed_surface(scoped, store, lease, binding=binding,
                                     profile_is_current=profile_is_current)
            for error, handler in app.exception_handlers.items():
                scoped.add_exception_handler(error, handler)

        return build_scoped_app(profile, app.state.api_route_registrars, shared_setup=setup)
    return scoped_app
