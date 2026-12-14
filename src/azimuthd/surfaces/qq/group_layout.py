"""QQ route paths: identity, project files, native state and login profiles."""
from pathlib import Path
import re

from azimuthd.core.sandbox_layout import Layout

KEY = re.compile(r'[A-Za-z0-9][A-Za-z0-9_-]{0,79}')


def canonical_path(raw):
    path = Path(raw)
    if not path.is_absolute() or path == Path('/') or path.resolve() != path:
        raise ValueError('QQ resource must be a canonical absolute path')
    return path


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
    overlays = [path for path in (workspace / 'AGENTS.md', workspace / '.cortex', workspace / '.agents')
                if path.exists() or path.is_symlink()]
    return Layout.compile(allow_rw=[workspace], ro_overlays=overlays,
                          allow_ro=[*route.get('_shared_views', {}).values(), *extra_read])
