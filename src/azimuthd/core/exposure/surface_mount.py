"""Per-workspace ASGI server; lifecycle is owned by Core, not uvicorn signals."""

import asyncio
from collections.abc import Callable, Mapping
from contextlib import asynccontextmanager, nullcontext
from pathlib import Path
import socket

from fastapi import FastAPI, Request
from fastapi.responses import PlainTextResponse
import uvicorn

from .discovery import catalog, describe, docs
from .profile import ExposureProfile
from azimuthd.core.edge.ports.task_wire import canonical_task_path


def _http_routes(routes):
    # FastAPI 0.141+ stores included APIRouters lazily, with their prefix
    # and dependencies attached to the effective route contexts.
    for route in routes:
        if hasattr(route, "effective_route_contexts"):
            yield from route.effective_route_contexts()
        else:
            yield route


def route_inventory(routes, *, disclosures=None):
    paths = []
    for route in _http_routes(routes):
        for method in getattr(route, 'methods', ()):
            path = f"{method} {canonical_task_path(route.path)}"
            paths.append(path)
            if disclosures is not None:
                rule = getattr(getattr(route, 'endpoint', None), 'task_route_disclosure', None)
                if rule is not None:
                    disclosures[path] = rule
    return sorted(paths)


def build_scoped_app(
    profile: ExposureProfile,
    route_groups: Mapping[str, Callable[[FastAPI], None]],
    *,
    shared_setup=None,
    visible_fields=None,
    management_catalog=None,
    dependencies=None,
) -> FastAPI:
    """Setup installs dependencies/middleware, never routes. Groups own distinct
    method/path pairs; self_chat's send handler must be self-display only unless
    c2c_send is enabled. The host supplies per-request visibility after lease auth.
    """
    app = FastAPI(
        openapi_url=None, docs_url=None, redoc_url=None, redirect_slashes=False, dependencies=dependencies
    )
    app.state.exposure = profile
    if shared_setup:
        shared_setup(app)
    if app.routes:
        raise ValueError("setup cannot publish endpoints")
    paths, disclosures = {}, {}
    reserved = {"GET /v1/docs", "GET /v1/help"}
    shared = 'discovery' in route_groups
    seen = set() if shared else set(reserved)
    groups = profile.api_surfaces | ({'discovery', 'grant'} & route_groups.keys())
    for group in sorted(groups):
        before = len(app.routes)
        route_groups[group](app)
        paths[group] = route_inventory(app.routes[before:], disclosures=disclosures)
        for entry in paths[group]:
            if entry in seen:
                raise ValueError("duplicate surface route: " + entry)
            seen.add(entry)
    app.state.surface_routes = paths
    app.state.route_disclosures = disclosures
    from azimuthd.core.edge.http.wire import TaskPathAlias, legacy_registrations
    app.add_middleware(TaskPathAlias, legacy_routes=legacy_registrations(app))
    if shared:
        return app
    paths["discovery"] = sorted(reserved)

    async def current(request):
        fields = await visible_fields(request) if visible_fields else None
        names, operations = await management_catalog(request) if management_catalog else (None, None)
        return catalog(profile, visible_fields=fields, management_fields=operations, routes=paths,
                       management_operations=operations, management_operation_names=names)

    @app.get("/v1/docs")
    async def docs_page(request: Request):
        return PlainTextResponse(docs(await current(request)))

    @app.get("/v1/help")
    async def help_page(request: Request, format: str = "json", topic: str = "overview"):
        from azimuthd.core.cognition.projection.task_help import authority_help, topic_name
        data = await current(request)
        if (topic_name(topic) in {"overview", "commands"} and
                "GET /v1/task-authority" in data["routes"]):
            data["authority"] = authority_help()
        return PlainTextResponse(describe(data)) if format == "text" else data

    return app


class _EmbeddedServer(uvicorn.Server):
    def capture_signals(self):
        return nullcontext()


@asynccontextmanager
async def listen(app, *, uds=None):
    """Yield a ready Path (socket) or loopback origin. Never unlink a peer."""
    path = Path(uds) if uds else None
    with socket.socket(socket.AF_UNIX if path else socket.AF_INET) as sock:
        sock.bind(str(path) if path else ("127.0.0.1", 0))
        inode = path.stat().st_ino if path else None
        try:
            if path:
                path.chmod(0o600)
            server = _EmbeddedServer(
                uvicorn.Config(
                    app,
                    log_config=None,
                    access_log=False,
                    proxy_headers=False,
                    timeout_graceful_shutdown=5,
                )
            )
            task = asyncio.create_task(server.serve(sockets=[sock]))
            try:
                async with asyncio.timeout(10):
                    while not server.started:
                        if task.done():
                            await task
                            raise RuntimeError("surface not ready")
                        await asyncio.sleep(0.01)
                yield path or f"http://127.0.0.1:{sock.getsockname()[1]}"
            finally:
                server.should_exit = True
                try:
                    async with asyncio.timeout(10):
                        await task
                finally:
                    for listener in getattr(server, "servers", ()):
                        listener.close()
        finally:
            if path and path.exists() and path.stat().st_ino == inode:
                path.unlink()
