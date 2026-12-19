"""Build the same validated route edit for CLI and the owner-only Task API."""
from pathlib import Path
import re

from azimuthd.core.policy.models.model_roles import normalize_spec, resolve_effective_model
from azimuthd.core.policy.routes.routes import canonical_document, validate_routes_payload

MODES = ('coordinator', 'routed', 'direct', 'per_request')
SLUG = re.compile(r'[a-zA-Z0-9][a-zA-Z0-9_-]{0,79}')


def workspace_location(root, defaults, slug):
    from azimuthd.core.edge.ports.paths import resolve_state_dir
    base = Path(defaults.get('workspace_root') or
                Path(root.get('data_dir') or root.get('state_dir') or resolve_state_dir(root)) / 'workspaces')
    if not base.is_absolute() or '..' in base.parts or base.resolve() != base:
        raise ValueError('workspace_root_not_a_real_absolute_directory')
    if not SLUG.fullmatch(slug):
        raise ValueError('workspace_must_be_a_single_safe_slug')
    candidate = base / slug
    if candidate.resolve() != candidate or (candidate.exists() and not candidate.is_dir()):
        raise ValueError('workspace_not_a_real_directory')
    return str(candidate)


def candidate(raw, root, gid, *, action, access=None, mode=None, workspace=None,
              slug=None, preset=None, model=None, senders=None, name=None, confined=False):
    if not gid.isascii() or not gid.isdecimal() or int(gid) <= 0:
        raise ValueError('invalid_group_id')
    document = canonical_document(raw, root=root)
    groups = document['platforms'].setdefault('qq', {}).setdefault('groups', {})
    previous = groups.get(gid)
    if action == 'set-mode' and (not previous or previous.get('archive_only') or not previous.get('enabled', True)):
        raise ValueError('group_not_configured')
    if action == 'add-group' and previous and (confined or previous.get('archive_only')):
        raise ValueError('group_already_configured')
    old_access = previous.get('access') if previous else None
    requested = access or old_access or 'private'
    if previous and old_access != requested:
        # An existing group's native history, accepted Outbox work and
        # reliable consumer cursors are still owned by its original domain.
        # Flipping access in-place would expose their old audience to the new one.
        raise ValueError('existing_group_access_requires_migration')
    if requested == 'public' and mode not in (None, 'per_request'):
        raise ValueError('public_groups_require_per_request')
    if requested == 'public' and slug:
        raise ValueError('public_group_workspace_is_automatically_isolated')
    if previous and action == 'set-mode':
        entry = dict(previous)
        if workspace or slug:
            raise ValueError('mode_change_does_not_move_existing_workspace')
    else:
        # New routes only receive explicitly declared settings.
        entry = {'access': requested}
        if requested == 'public':
            entry['preset'] = 'az_like'
        elif confined:
            entry['workspace'] = workspace_location(root, document['defaults'], slug or 'qq-' + gid)
            entry['workspace_slug'] = slug or 'qq-' + gid
        if workspace:
            entry['workspace'] = workspace
        if name or (previous and previous.get('name')):
            entry['name'] = name or previous['name']
    if preset:
        entry['preset'] = preset
    if senders:
        entry['authorized_senders'] = senders
    if model:
        entry['model'] = normalize_spec(model)
    if mode == 'per_request':
        entry['session_mode'] = mode
        entry.pop('qq_thread_mode', None)
    elif mode:
        entry['session_mode'] = 'persistent'
        entry['qq_thread_mode'] = mode
    if action == 'add-group' and previous and previous != entry:
        raise ValueError('QQ group already configured')
    groups[gid] = entry
    checked = validate_routes_payload(document, root=root)
    route = checked['qq']['groups'][gid]
    from azimuthd.surfaces.qq.product.configuration import parse_route
    parse_route(route, root)
    if confined and requested != 'public' and not previous:
        path = Path(route['workspace'])
        for other_id, other in checked['qq']['groups'].items():
            if other_id != gid and other.get('workspace'):
                other_path = Path(other['workspace']).resolve()
                if path.is_relative_to(other_path) or other_path.is_relative_to(path):
                    raise ValueError('workspace_already_bound')
        for other in checked['platforms'].get('slack', {}).get('channels', {}).values():
            other_path = Path(other['workspace']).resolve()
            if path.is_relative_to(other_path) or other_path.is_relative_to(path):
                raise ValueError('workspace_already_bound')
    spec, source, role = resolve_effective_model(checked, 'qq', gid)
    preview = {'group_id': gid, 'name': entry.get('name') or gid, 'access': route['access'],
               'mode': route['session_mode'] if route['session_mode'] == 'per_request' else route['qq_thread_mode'],
               'workspace': route['workspace'], 'model': {k: spec[k] for k in ('harness', 'model', 'effort') if k in spec},
               'model_source': source, 'model_role': role}
    return document, preview, previous


async def check_runtime(root, route):
    """Read own native host health without posting into the group."""
    import asyncio
    import httpx

    scope = route['scope']
    socket = root.get('qq_' + scope + '_http_socket')
    base_url = root.get('qq_' + scope + '_url')
    if not (socket or base_url):
        return 'route_validated_runtime_pending'
    transport = httpx.AsyncHTTPTransport(uds=str(socket)) if socket else None
    async with httpx.AsyncClient(base_url=base_url or 'http://localhost', transport=transport,
                                 timeout=1.5, trust_env=False) as client:
        for delay in (0, .5, 1.5):
            if delay:
                await asyncio.sleep(delay)
            try:
                response = await client.get('/groups/' + route['group_id'] + '/health')
                if response.is_success:
                    result = response.json()
                    if (result.get('group_id') == route['group_id'] and result.get('scope') == scope
                            and all(result.get(k) == route.get(k) for k in ('session_mode', 'qq_thread_mode'))):
                        if result.get('status') == 'degraded':
                            return 'mounted_degraded'
                        if result.get('intake_registered') is True:
                            return 'mounted'
            except (httpx.HTTPError, ValueError):
                continue
    return 'route_validated_runtime_pending'
