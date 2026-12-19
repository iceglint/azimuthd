"""Register health, live activity and host management endpoints."""
from __future__ import annotations

import asyncio
import os
from starlette.routing import get_route_path
from fastapi import HTTPException, Header, Request
from fastapi.responses import JSONResponse, StreamingResponse
from starlette.concurrency import run_in_threadpool
from azimuthd.core import __version__
from azimuthd.core.edge.ports.contracts import Part

from .authority import TASK_HEADER, require
from .services import _parse_target


def register_activity(groups, activity, auth_config, _sse_frame):
    def local_adapter(request):
        from azimuthd.core.edge.http.admin_auth import is_loopback
        from azimuthd.core.edge.http.activity_auth import HEADER as ACTIVITY_HEADER, authorized as authorized_activity
        if not request.client or not is_loopback(request.client.host):
            raise HTTPException(403, detail={'code': 'local_adapter_required'})
        if not authorized_activity(auth_config, request.headers.get(ACTIVITY_HEADER, '')):
            raise HTTPException(403, detail={'code': 'activity_credential_required'})

    @groups["host_transport"].get('/v1/activity/snapshot')
    async def activity_snapshot(request:Request):
        local_adapter(request)
        return activity.snapshot()

    @groups["host_transport"].get('/v1/activity/stream')
    async def activity_stream(request:Request):
        local_adapter(request)
        async def stream():
            async with activity.subscribe() as queue:
                while not await request.is_disconnected():
                    try:event=await asyncio.wait_for(queue.get(),15)
                    except TimeoutError:
                        yield ': keepalive\n\n';continue
                    if event is None:return
                    # Snapshots/deltas can contain large presentation payloads.
                    # Preserve their bytes and order without serializing a burst
                    # of frames inline on the shared HTTP loop.
                    yield await run_in_threadpool(_sse_frame, event)
        return StreamingResponse(stream(),media_type='text/event-stream',headers={'Cache-Control':'no-cache'})
    return local_adapter


def register_update(groups, store, lease, route_table, service_config, update_view):
    from azimuthd.core.exposure.discovery import route_disclosure

    @groups["self_chat"].get('/v1/update')
    @route_disclosure(('control.update.read',))
    async def update_status(request: Request, x_azimuth_task: str | None = Header(None, alias=TASK_HEADER)):
        ctx = lease(x_azimuth_task)
        grant = require(store, ctx, 'control.update.read', target=store.session(ctx['session_id']).target,
                        scoped_not_found=request)
        scope = str(grant.audience)
        cfg = service_config or {}
        try:
            return await asyncio.to_thread(update_view, cfg, store.path, scope)
        except (OSError, ValueError, TypeError):
            raise HTTPException(503, detail={'code': 'update_status_unavailable'}) from None


def register_health(app, store, incident_bridge, loaded_generation, writer_factory):
    @app.get('/health')
    async def health(liveness: bool = False):
        loops={name:not job.done() for name,job in getattr(app.state,'background',{}).items() if job is not None}
        draining=getattr(app.state,'stopping',False)
        identity = {'draining':draining,'service':'cortex','version':__version__,'pid':os.getpid(),
                    'loaded_generation':loaded_generation,'background_loops':loops}
        if liveness:
            # The Watchdog needs a fresh PID and loop status, not the ledger.
            # Keep full /health authoritative for business/incident probes.
            return {'ok':bool(loops) and all(loops.values()), 'health_semantics':'process-liveness', **identity}
        from azimuthd.core.edge.http.message_health import read_health
        started_at=getattr(app.state,'started_at',0)
        if store.path == ':memory:':
            ledger = read_health(store, loops, started_at, draining)
        else:
            # Coalesce probes from the Router, Watchdog and diagnostics; the
            # worker owns its SQLite connection, not the event loop's Store.
            if (sample := getattr(app.state, 'health_sample', None)) is None or sample.done():
                from azimuthd.core.edge.http.message_health import read_health_file
                sample = app.state.health_sample = asyncio.create_task(
                    asyncio.to_thread(read_health_file, store.path, loops, started_at, draining,
                                      open_store=writer_factory))
            ledger = await asyncio.shield(sample)
        ledger = dict(ledger)
        bridge_health = getattr(incident_bridge, 'health_error', None)
        bridge_error=(bridge_health() if callable(bridge_health) else incident_bridge.error
                      if incident_bridge else getattr(app.state, 'incident_extension_error', None))
        return {'ok':not ledger.get('ledger_unavailable') and not ledger['functional_failures'] and (not incident_bridge or bridge_error is None) and (draining or all(loops.values())),
                **identity, 'health_semantics':'service-availability',
                'incident_bridge':{'configured':incident_bridge is not None or bridge_error is not None,'error':bridge_error,
                                   **({'retrying':True} if getattr(incident_bridge,'retry',None) else {}),
                                   'pending_samples':ledger.pop('pending_samples',None)}, **ledger}


def register_management(app, groups, store, auth_config, local_adapter, route_table,
    service_credential, service_principal, service_context, session_bindings):
    def require_loopback(request: Request):
        host = request.client.host if request.client else ''
        if host not in {'127.0.0.1', '::1', 'localhost', 'testclient', ''}:
            raise HTTPException(403, detail={'code': 'loopback_only'})

    from azimuthd.core.edge.http.admin_auth import CORE_WRITES, HEADER, authorized

    @app.middleware('http')
    async def restrict_management_listener(request, call_next):
        port = auth_config.get('admin_port')
        if port is not None:
            server = request.scope.get('server') or ()
            on_admin = len(server) == 2 and server[1] == int(port)
            management = request.method == 'POST' and get_route_path(request.scope).rstrip('/') in CORE_WRITES
            if on_admin != management:
                return JSONResponse(status_code=404, content={'detail': {'code': 'not_found'}})
        return await call_next(request)

    def require_admin(request):
        require_loopback(request)
        if request.headers.get(TASK_HEADER) or service_credential(request.headers) is not None or not authorized(
                auth_config, request.headers.get(HEADER, '')):
            raise HTTPException(403, detail={'code': 'admin_credential_required'})

    @groups["host_transport"].post('/v1/routes/reload')
    async def reload_routes(request: Request):
        require_admin(request)
        if route_table is None:
            return {'ok': True, 'configured': False}
        route_table.reload(force=True)
        return {'ok': True, 'configured': True, **route_table.summary()}

    @groups["host_transport"].get('/v1/groups/{group_id}/activity-state')
    async def group_activity_state(group_id: str, request: Request):
        local_adapter(request)
        return store.group_activity_state(group_id)

    @groups["host_transport"].post('/v1/observations/admit')
    async def admit_observation(request: Request):
        from azimuthd.core.edge.ports.contracts import session_from_dict
        principal = None
        if service_credential(request.headers) is not None:
            principal = service_principal(request)
            def validate_observation(ctx, grant):
                if grant.send_limits is not None:
                    raise HTTPException(403, detail={'code': 'message_capability_denied'})
            service_context(principal, action='service.dispatch', preflight=True, validate=validate_observation)
        else:
            require_admin(request)
        body = await request.json()
        if not isinstance(body, dict):
            raise HTTPException(422, detail={'code': 'object_required'})
        session = session_from_dict(body['session'])
        parts = tuple(Part(**p) for p in body['parts'])
        target = _parse_target(body['target']) if body.get('target') else None
        if principal is not None:
            from dataclasses import replace
            if (session.target.channel != str(body.get('group_id'))
                    or target is not None and (target.platform, target.channel) !=
                    (session.target.platform, session.target.channel)):
                raise HTTPException(403, detail={'code': 'observation_target_mismatch'})
            ctx = service_context(principal, action='service.dispatch', target=session.target)
            require(store, ctx, 'service.dispatch', target=session.target)
            template = session_bindings.template(session.target) if session_bindings else None
            if template is None or template.target != session.target:
                raise HTTPException(404, detail={'code': 'observation_route_not_found'})
            # Use the existing route's actual execution/linkage settings.
            # The service supplies the observation data, not a new binding.
            try:
                existing = store.session(session.session_id)
            except KeyError:
                existing = None
            if existing and (existing.target != template.target or not existing.config.get('observation')):
                raise HTTPException(403, detail={'code': 'observation_session_mismatch'})
            session = replace(template, session_id=session.session_id, native_session_id=None,
                              config={**template.config, 'observation': True,
                                      'observation_details': session.config.get('observation_details', {})})
        return store.admit_observation(
            str(body['group_id']),
            session,
            str(body.get('source_key') or body['source_id']),
            parts,
            target=target,
            control=body.get('control'),
        )
