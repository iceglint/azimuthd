"""Task wire names and the temporary 0.8 listener compatibility adapter."""
import re

from fastapi import APIRouter
from starlette.datastructures import Headers
from starlette.routing import compile_path

from azimuthd.core.edge.ports.task_wire import canonical_task_path, credential_header, CREDENTIAL_KINDS


_HEADER_ALIASES = {('x-' + ns + '-' + kind).encode()
                   for kind in CREDENTIAL_KINDS if kind not in {'task', 'service'} for ns in ('azimuth', 'cortex')}


class TaskRouter(APIRouter):
    """Register the canonical path even for modules still declaring legacy routes."""

    def add_api_route(self, path, endpoint, **kwargs):
        super().add_api_route(canonical_task_path(path), endpoint, **kwargs)


def legacy_registrations(app):
    """Index old third-party route declarations without rebuilding their router.

    Including a project's original router retains its dependency tree,
    custom route class, mounted dependencies and lifespan across FastAPI
    versions. Normalize the address at the transport edge, once.
    """
    from azimuthd.core.exposure.surface_mount import _http_routes

    seen, legacy = {}, []
    for route in _http_routes(app.routes):
        path, methods = getattr(route, 'path', None), getattr(route, 'methods', None)
        if path is None or not methods:
            continue
        canonical = canonical_task_path(path)
        pattern, _, _ = compile_path(canonical)
        for method in methods:
            key = (method, re.sub(r"\(\?P<[^>]+>", "(", pattern.pattern))
            prior = seen.setdefault(key, path)
            if prior != path:
                raise ValueError(f'conflicting task route: {method} {prior} and {path}')
        if canonical != path:
            legacy.append((pattern, frozenset(methods)))
    return tuple(legacy)


def canonical_openapi(app):
    """Advertise canonical addresses and headers, not transition aliases."""
    original = app.openapi

    def openapi():
        schema = original()
        paths = {}
        for path, item in schema['paths'].items():
            paths.setdefault(canonical_task_path(path), {}).update(item)
        for item in paths.values():
            for operation in item.values():
                if not isinstance(operation, dict):
                    continue
                for parameter in operation.get('parameters', ()):
                    if parameter.get('in') == 'header':
                        name = parameter.get('name', '').lower()
                        if name.encode() in _HEADER_ALIASES:
                            parameter['name'] = 'X-Azimuth-' + name.rsplit('-', 1)[1].title()
        schema['paths'] = paths
        return schema

    return openapi


class TaskPathAlias:
    """Translate old paths and headers once, before auth and route matching."""

    def __init__(self, app, legacy_routes=()):
        self.app = app
        self.legacy_routes = legacy_routes

    async def __call__(self, scope, receive, send):
        if scope['type'] == 'http':
            path = scope['path']
            root = scope.get('root_path', '')
            prefix = root if root and path.startswith(root + '/') else ''
            canonical = canonical_task_path(path[len(prefix):])
            # A still-legacy third-party registration keeps its original
            # endpoint object and route dependencies. Both URLs reach it.
            if any(scope['method'] in methods and pattern.fullmatch(canonical)
                   for pattern, methods in self.legacy_routes):
                canonical = '/cortex' + canonical
            if prefix + canonical != path:
                scope = {**scope, 'path': prefix + canonical}
            # Both spellings feed the same auth value, including handlers in
            # older route groups whose FastAPI Header binding still uses Cortex.
            headers = Headers(scope=scope)
            supplied = [(kind, credential_header(headers, kind)) for kind in CREDENTIAL_KINDS if kind not in {'task', 'service'}]
            if any(value is not None for _, value in supplied):
                raw = [(key, value) for key, value in headers.raw if key.lower() not in _HEADER_ALIASES]
                for kind, value in supplied:
                    if value is not None:
                        raw.extend((f'x-{namespace}-{kind}'.encode(), value.encode('latin-1'))
                                   for namespace in ('azimuth', 'cortex'))
                scope = {**scope, 'headers': raw}
        await self.app(scope, receive, send)
