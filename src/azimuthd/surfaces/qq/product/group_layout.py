"""QQ route paths: identity, project files, native state and login profiles."""
import json
from pathlib import Path
import re

from azimuthd.core.host.lifecycle.sandbox_layout import Layout

KEY = re.compile(r'[A-Za-z0-9][A-Za-z0-9_-]{0,79}')
MEMORY_FIELDS = ('cross_group_impressions_dir', 'subjects_identity_map_path', 'shared_preferences_path')


def canonical_path(raw):
    path = Path(raw)
    if not path.is_absolute() or path == Path('/') or path.resolve() != path:
        raise ValueError('QQ resource must be a canonical absolute path')
    return path


def resolve_cross_group_memory(entry, binding, root):
    """Only target bindings can opt in; do not inherit these grants from defaults."""
    if 'qq_resource_bindings' not in root and root.get('_config_path'):
        root = json.loads(Path(root['_config_path']).read_bytes())
    options = root.get('qq_resource_bindings', {}).get(entry['group_id'], {})
    shared = canonical_path(options['root']) if options.get('root') else None
    if shared:
        entry['_cross_group_assets_root'] = str(shared)
    else:
        entry.pop('_cross_group_assets_root', None)
    values = {key: entry.get(key, binding.get(key)) for key in MEMORY_FIELDS}
    assets = entry.get('shared_readonly_assets', [])
    if not any(value is not None for value in values.values()) and not assets:
        return
    slug = Path(entry['workspace']).name
    if shared is None or not KEY.fullmatch(slug):
        raise ValueError('cross-group QQ memory needs a canonical resource binding and workspace name')
    expected = {
        'cross_group_impressions_dir': shared / 'impressions' / ('for-' + slug),
        'subjects_identity_map_path': shared / 'private-ledgers' / 'subjects-identity-map.json',
        'shared_preferences_path': shared / 'private-ledgers' / 'personal-preferences',
    }
    for key, raw in values.items():
        if raw is not None:
            if canonical_path(raw) != expected[key]:
                raise ValueError(f'invalid target-specific QQ {key}')
            entry[key] = str(expected[key])
    if not isinstance(assets, list) or any(not isinstance(a, str) or not re.fullmatch(r'[\w-][\w.-]*', a) or a not in options.get('assets', []) for a in assets):
        raise ValueError('invalid shared_readonly_assets; select exact public asset names')
    views = {}
    for name in assets:
        path = canonical_path(shared / 'public-ro' / name)
        if path.exists():
            views[name] = str(path)
    if entry.get('cross_group_impressions_dir'):
        path = expected['cross_group_impressions_dir']
        if path.is_dir():
            views['base-impressions'] = str(path)
    entry['_cross_group_views'] = views


def resolve_resources(entry, options, data):
    public = entry['access'] == 'public'
    if not public and any(k in entry for k in ('public_kind', 'service_pack', 'public_web_search')):
        raise ValueError('public group options require public access')
    if not public:
        return
    pack = entry.get('service_pack')
    kind = entry.setdefault('public_kind', 'shared_service' if pack else 'stateful')
    if kind not in ('stateful', 'shared_service') or (kind == 'shared_service') != bool(pack):
        raise ValueError('shared-service public groups require a named service pack')
    resources = options.get('shared_resources', {})
    if not isinstance(resources, dict) or resources.keys() - {'skills', 'plugins', 'rendering'}:
        raise ValueError('invalid QQ shared resources')
    views = {name: str(canonical_path(path)) for name, path in resources.items()}
    if pack:
        if not isinstance(pack, str) or not KEY.fullmatch(pack):
            raise ValueError('invalid QQ service pack name')
        packs = options.get('service_packs', {})
        if not isinstance(packs, dict) or pack not in packs:
            raise ValueError('unknown QQ service pack')
        views['service'] = str(canonical_path(packs[pack]))
    profile = entry.setdefault('credential_profile', options.get('public_credential_profile', 'public'))
    if not isinstance(profile, str) or not KEY.fullmatch(profile):
        raise ValueError('invalid QQ credential profile name')
    credentials = canonical_path(data / 'credentials' / profile)
    if type(entry.get('public_web_search', True)) is not bool:
        raise ValueError('public_web_search must be boolean')
    # Sharing a service directory with its parent runtime, private projects
    # or credential storage would undermine all per-group isolation.
    for path in map(Path, views.values()):
        if not path.is_dir():
            raise ValueError('QQ shared resource must be an existing directory')
        if path.is_relative_to(data) and not path.is_relative_to(data / 'shared'):
            raise ValueError('QQ shared resources inside data_dir must be under shared')
        if data.is_relative_to(path):
            raise ValueError('QQ shared resource contains runtime state')
    entry['_shared_views'] = views
    entry['_credential_home'] = str(credentials)


def execution_layout(route, workspace, *, extra_read=()):
    workspace = canonical_path(workspace)
    ordinary = [workspace, *map(canonical_path, route.get('_shared_views', {}).values()),
                *map(canonical_path, extra_read)]
    if raw := route.get('_cross_group_assets_root'):
        shared = Path(raw)
        if any(path.is_relative_to(shared) or shared.is_relative_to(path) for path in ordinary):
            raise ValueError('QQ ordinary sandbox roots cannot cover cross-group assets')
    overlays = [path for path in (workspace / 'AGENTS.md', workspace / '.cortex', workspace / '.agents')
                if path.exists() or path.is_symlink()]
    return Layout.compile(allow_rw=[workspace], ro_overlays=overlays,
                          allow_ro=[*ordinary[1:], *route.get('_cross_group_views', {}).values()])


def readonly_view_leaves(route):
    """Keep only declared, existing leaves from the validated group projection."""
    if route.get('access') != 'public' or not route.get('_cross_group_assets_root'):
        return ()
    root = Path(route['_cross_group_assets_root'])
    workspace = Path(route['workspace'])
    impressions = root / 'impressions' / ('for-' + workspace.name)
    assets = route.get('shared_readonly_assets', ())
    leaves = set()
    for name, value in route.get('_cross_group_views', {}).items():
        if value == str(impressions) and name == 'base-impressions':
            expected = impressions
        elif name in assets and re.fullmatch(r'[\w-][\w.-]*', name):
            expected = root / 'public-ro' / name
        else:
            continue
        if value != str(expected):
            continue
        try:
            if canonical_path(value).exists():
                leaves.add(value)
        except (OSError, RuntimeError, ValueError):
            continue
    return tuple(sorted(leaves))


def verified_readonly_views(session, live):
    if session.target.platform != 'qq':
        return ()
    if live is not None:
        if (str(live.get('group_id')) != session.target.channel
                or live.get('workspace') != session.workspace):
            return ()
        return readonly_view_leaves(live)
    if session.config.get('access') != 'public':
        return ()
    bound = session.config.get('_qq_readonly_views') or {}
    if (bound.get('channel'), bound.get('workspace')) != (session.target.channel, session.workspace):
        return ()
    leaves = []
    for path in bound.get('leaves', ()):
        try:
            if canonical_path(path).exists():
                leaves.append(path)
        except (OSError, RuntimeError, ValueError):
            continue
    return tuple(leaves)
