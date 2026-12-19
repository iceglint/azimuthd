"""Assemble the task-bound HTTP control plane; admission is not completion."""
from __future__ import annotations

from contextlib import closing

from fastapi import Depends, FastAPI, HTTPException, Request
from fastapi.exception_handlers import request_validation_exception_handler
from fastapi.exceptions import RequestValidationError
from fastapi.responses import JSONResponse
from starlette.concurrency import run_in_threadpool

from azimuthd.core.capabilities.plugins import plugin_registry
from azimuthd.core.edge.ports.contracts import CortexError
from azimuthd.core.edge.ports.platform_registry import behavior

from .wire import TaskPathAlias, TaskRouter, canonical_openapi, legacy_registrations

from ._task_api import authority, context, host, messages, services, wakeups
from ._task_api.contracts import (
    ContextRebuildBody as ContextRebuildBody,
    DeliveryRecoveryBody as DeliveryRecoveryBody,
    DOCS as DOCS,
    LeadHandoffBody as LeadHandoffBody,
    OperationBody as OperationBody,
    PartBody as PartBody,
    SendBody as SendBody,
    TargetBody as TargetBody,
    TaskAuthorityPlan as TaskAuthorityPlan,
    TransferInputBody as TransferInputBody,
    sse_event as sse_event,
    validate_surface_send_options as validate_surface_send_options,
)


def build_app(store, delivery, *, lifespan, update_view, writer_factory, ingress_factory,
              authorize=None, run_delivery=True, incident_bridge=None, loaded_generation=None,
              media_reader=None, session_bindings=None, route_table=None, activity=None,
              service_config=None, catalog=None):
    """authorize(context,target,operation) may enforce actual task/ingress authority.

    Bind the ledger and credential readers once, register the domain and
    extension groups, then mount the same task routes on either listener.
    Native-adapter credentials and health stay on the host listener.
    """
    if route_table is None:
        route_table = getattr(store, "event_route_table", None)
    if service_config is not None or not hasattr(store, 'plugin_config'):
        store.plugin_config = service_config or {}

    ledger_write = _ledger_writer(store, writer_factory)
    permitted = authority.target_permission(store, authorize, route_table, service_config,
                                            normalize_target=delivery.normalize_target)

    app = FastAPI(title='Azimuthd', version='1', lifespan=lifespan)
    lease = _lease_reader(store)

    def task_surface(name):
        async def guard(request: Request):
            if token := request.headers.get(authority.TASK_HEADER):
                authority.require(store, lease(token), surface=name)
        return guard

    groups = {name: TaskRouter(dependencies=[Depends(task_surface(name))]
                                if name not in {"discovery", "grant", "host_transport"} else []) for name in (
        "self_chat", "c2c_send", "context_ctl", "wakeups", "memory",
        "assets", "self_schedule", "cross_field_manage", "host_ops", "service_admin", "discovery", "grant", "host_transport",
    )}
    app.state.api_route_groups = groups
    app.state.api_route_registrars = {name: router_for(router) for name, router in groups.items()}

    app.add_exception_handler(RequestValidationError, _validation_error)
    auth_config = service_config or {}
    service_credential, service_principal, service_context, authenticated = authority.service_access(
        store, lease, auth_config)
    services.register_services(groups, store, delivery, auth_config, ingress_factory,
        service_context, service_principal, session_bindings, permitted)
    if activity is None:
        from azimuthd.core.custody.outbox.activity import ActivityHub
        activity=ActivityHub()
    app.state.activity=activity

    from azimuthd.core.edge.http.remote_surface import RemoteSurfaceProvider, SurfaceBroker
    from azimuthd.core.edge.http.surface_routes import create_surface_router
    surface_broker = SurfaceBroker(store, delivery)
    delivery.providers.setdefault('surface', RemoteSurfaceProvider(store, surface_broker))
    app.include_router(create_surface_router(store, delivery, auth_config, activity, surface_broker,
                                             bindings=session_bindings, route_table=route_table, ingress_factory=ingress_factory))

    local_adapter = host.register_activity(groups, activity, auth_config, _sse_frame)


    host.register_update(groups, store, lease, route_table, service_config, update_view)

    app.state.authority_store = store
    authority.register_managed_surface(app, store, lease)

    authority.register_task_authority(groups, store, lease)

    from azimuthd.core.events.bus.http import mount as mount_events
    mount_events(groups["self_schedule"], store, service_app=groups["service_admin"],
                 service_principal=service_principal, lease=lease, permitted=permitted,
                 bindings=session_bindings, service_context=service_context)
    from azimuthd.core.edge.http.external_tasks import mount as mount_external_tasks
    mount_external_tasks(groups["service_admin"], store)

    wakeups.register_event_tree(groups, store, lease, permitted)

    from azimuthd.core.edge.ports.platform_registry import adapters
    from azimuthd.core.authority.grants.assets import mount as mount_assets
    def authorize_assets(request):
        from azimuthd.core.authority.field_policy import field_key
        ctx = authenticated(request, request.headers.get(authority.TASK_HEADER))
        source = store.session(ctx['session_id'])
        return authority.require(store, ctx, surface='assets', target=source.target), field_key(source.target)

    mount_assets(groups["assets"], delivery.assets, authorize_assets)
    from azimuthd.core.edge.http.grant_view import register_grant_view
    register_grant_view(groups["grant"], store, lease, config=auth_config)
    app.state.live_policy = getattr(delivery, 'live_policy', None)
    for surface in adapters(discover=True):
        if surface.control_plane:
            before = len(app.routes)
            surface.control_plane(app, store, route_table, lease, permitted, activity)
            # Adapter handlers are registered once; both listeners mount the
            # same endpoints with the same captured policy and dependencies.
            groups["self_chat"].routes.extend(app.routes[before:])
            del app.routes[before:]

    host.register_health(app, store, incident_bridge, loaded_generation, writer_factory)

    app.add_exception_handler(CortexError, _cortex_error)

    authority.register_discovery(groups, store, delivery, catalog, lease, route_table=route_table)

    authority.register_operation(app, groups, store, delivery, lease, permitted)

    def platform_behavior(*args, **kwargs):
        return behavior(*args, **kwargs)

    bind_c2c = messages.register_send(groups, store, delivery, authenticated, lease, permitted,
        ledger_write, session_bindings, route_table, catalog, platform_behavior)

    context.register_context(groups, store, delivery, catalog, lease, permitted, route_table,
        session_bindings)

    wakeups.register_wakeups(groups, store, delivery, lease, permitted, ledger_write, bind_c2c,
        authenticated, auth_config, None, service_context, service_credential,
        service_principal, {})

    messages.register_targets(groups, store, lease, permitted, session_bindings, route_table)

    host.register_management(app, groups, store, auth_config, local_adapter, route_table,
        service_credential, service_principal, service_context, session_bindings)

    messages.register_reads(groups, store, delivery, lease, media_reader, permitted,
        session_bindings, service_credential, service_principal)

    site_api = plugin_registry.HttpServices(store, delivery, auth_config, lease, service_context,
                                            permitted, authenticated=authenticated)
    preference_routers = plugin_registry.callbacks(
        auth_config, 'http', entrypoint=plugin_registry.BUILTIN_PREFERENCES)
    for factory in plugin_registry.callbacks(auth_config, 'http'):
        router = factory(site_api)
        # Trusted extension control routes use the same host-ops group on
        # both listeners. The built-in preference surface has its own group.
        group = 'memory' if factory in preference_routers else 'host_ops'
        groups[group].include_router(router)
    for router in groups.values():
        app.include_router(router)

    from azimuthd.core.exposure.surface_mount import route_inventory
    app.state.route_disclosures = {}
    app.state.surface_routes = {
        name: route_inventory(router.routes, disclosures=app.state.route_disclosures)
        for name, router in groups.items() if name != "host_transport"
    }
    app.add_middleware(TaskPathAlias, legacy_routes=legacy_registrations(app))
    app.openapi = canonical_openapi(app)

    app.state.build_scoped_app = authority.scoped_application(app, store, lease)
    return app


def _ledger_writer(store, writer_factory):
    async def ledger_write(write):
        if store.path in ('', ':memory:'):
            return write(store)

        def commit():
            # The foreground Store is thread-affine. Keep busy-timeout waits
            # in the request worker pool, separate from the health executor.
            with closing(writer_factory(store.path)) as writer:
                writer.plugin_config = store.plugin_config
                writer.event_route_table = getattr(store, "event_route_table", None)
                if getattr(store, 'policy_compiler', None) is not None:
                    writer.policy_compiler = store.policy_compiler
                return write(writer)

        return await run_in_threadpool(commit)
    return ledger_write


def _sse_frame(event: dict) -> bytes:
    return ('data: ' + sse_event(event) + '\n\n').encode('utf-8')


def router_for(router):
    return lambda app: app.include_router(router)


async def _validation_error(request, exc):
    if request.url.path == '/v1/send' and any(
            tuple(error.get('loc', ())) == ('body', 'effort') for error in exc.errors()):
        return JSONResponse(status_code=422, content={'detail': {'code': 'invalid_effort'}})
    return await request_validation_exception_handler(request, exc)


async def _cortex_error(request, error):
    status = 413 if error.code=='task_transfer_limit' else (400 if error.code=='invalid_media_reference' else 502)
    return JSONResponse(status_code=status, content={'error': error.to_dict()})


def _lease_reader(store):
    def lease(cortex):
        try:
            return store.lease(cortex or '')
        except PermissionError as exc:
            raise HTTPException(401 if str(exc)=='task_lease_unknown' else 410, detail={'code': str(exc)}) from exc
    return lease
