"""Bind the portable plugin CLI to native or standalone host authority."""
import json
import os
from pathlib import Path
from urllib.request import ProxyHandler, Request, build_opener

from azimuthd.core.authority.grant import Audience, GrantContext, Principal, TurnGrant, compile_grant
from azimuthd.core.edge.http.task_mcp import NoRedirect


def resolve_grants(args, registry):
    """Resolve authority before projecting the locally declared command forms."""
    token = os.environ.get('AZIMUTH_TASK_TOKEN')
    api = os.environ.get('AZIMUTH_TASK_API_URL')
    if token or api or os.environ.get('AZIMUTH_SESSION_ID'):
        if not token or not api:
            raise PermissionError('Task plugin discovery requires the live task binding')
        if args.action != 'list':
            raise PermissionError('Workspace cards require a host-compiled shared grant')
        request = Request(api.rstrip('/') + '/v1/grant?include_catalog=false',
                          headers={'X-Azimuth-Task': token})
        with build_opener(ProxyHandler({}), NoRedirect()).open(request, timeout=5) as response:
            view = json.load(response)
        return (TurnGrant(allowed_actions=view['allowed_actions'], plugins=view['plugins']),)
    if args.grant_file:
        return tuple(TurnGrant.from_dict(json.loads(Path(path).read_bytes())) for path in args.grant_file)

    if args.action == 'list':
        return (standalone_grant(registry, shared=False),)

    from .onboarding import config_path, read_setup_document
    from .route_cli import settings
    from azimuthd.core.policy.routes.routes import validate_routes_payload

    if not args.config and not config_path().is_file():
        return (standalone_grant(registry, shared=True),)
    path, root, filename = settings(args)
    routes = validate_routes_payload(read_setup_document(filename), root=root)
    return workspace_grants(registry, routes, args.workspace, base=path.parent)


def workspace_grants(registry, routes, workspace, *, base):
    """Intersect installation and effective readers; never publish a speaker's catalog."""
    from azimuthd.core.policy.routes.route_view import RouteView

    target = Path(workspace).resolve()
    default = routes.get('defaults', {}).get('workspace')
    bound = bool(default and (base / default).resolve() == target)
    grants = []
    for _, _, route in RouteView.compile(routes, normalized=True).effective_targets():
        directory = route.get('workspace') or default
        if not directory:
            continue
        reader = (base / directory).resolve()
        if target.is_relative_to(reader):
            bound |= target == reader
            grants.append(standalone_grant(registry, shared=False, route=route))
    return (standalone_grant(registry, shared=not bound), *grants)


def standalone_grant(registry, *, shared: bool, route=None) -> TurnGrant:
    """Compile discovery from a standalone installation, never a turn's speaker."""
    principal = (Principal('unverified', verified=False) if shared
                 else Principal('local:automation', human=False))
    names, public = set(), set()
    for manifest in registry.manifests:
        for form in registry.forms(manifest):
            names.add(form.selector)
            if manifest.access == 'public' and (form.operation is None
                    or manifest.operations[form.operation].access == 'public'):
                public.add(form.selector)
    context = GrantContext(plugins=frozenset(names), public_plugins=frozenset(public), route=route or {})
    return compile_grant(principal, 'local:plugins', Audience.PRIVATE, context)
