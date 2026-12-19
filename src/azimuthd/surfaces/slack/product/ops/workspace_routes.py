"""Route channels to distinct working directories and Codex homes."""
import json
import re
from pathlib import Path
from azimuthd.tools.process.atomic_config import write_json
from azimuthd.tools.process.config_guard import config_lock

from azimuthd.surfaces.slack.product.runtime_paths import RUNTIME_ROOT
DEFAULT_PATH = RUNTIME_ROOT / 'channel-workspaces.json'


def profile(name, workspace, codex_home):
    if not isinstance(name, str) or not name.strip():
        raise ValueError('workspace name required')
    paths = []
    for value in (workspace, codex_home):
        if not isinstance(value, str) or not Path(value).is_absolute():
            raise ValueError('workspace and codex_home must be absolute paths')
        path = Path(value).resolve(strict=True)
        if not path.is_dir():
            raise ValueError('workspace and codex_home must be directories')
        paths.append(str(path))
    if paths[0] == paths[1]:
        raise ValueError('workspace and codex_home must be different directories')
    return {'name': name, 'workspace': paths[0], 'codex_home': paths[1]}


def identity(value):
    return value['workspace'], value['codex_home']


def default_profile(cfg):
    return profile(cfg.get('name', 'Cortex'), cfg['workspace'], cfg['codex_home'])


def load_routes(path):
    data = json.loads(Path(path).read_text())
    if not isinstance(data, dict) or set(data) != {'channels'} or not isinstance(data['channels'], dict):
        raise ValueError('invalid channel workspace document')
    channels = {}
    for channel, value in data['channels'].items():
        if not re.fullmatch(r'[CG][A-Z0-9]+', channel):
            raise ValueError('invalid channel ID')
        if not isinstance(value, dict) or set(value) != {'name', 'workspace', 'codex_home'}:
            raise ValueError('workspace profile requires name, workspace, codex_home')
        channels[channel] = profile(**value)
    return {'channels': channels}


def resolve_workspace(cfg, channel):
    base = default_profile(cfg)
    path = cfg.get('workspace_routes_file')
    if path is None:
        return base
    # An explicitly configured but missing/corrupt registry must not route to the default home.
    routes = load_routes(path)
    value = routes['channels'].get(channel, base)
    homes = {}
    for candidate in [base, *routes['channels'].values()]:
        prior = homes.setdefault(candidate['codex_home'], candidate['workspace'])
        if prior != candidate['workspace']:
            raise ValueError('one Codex home cannot back different workspace directories')
    return value


def set_workspace(cfg, channel, value, *, only_if_unset=False):
    if not re.fullmatch(r'[CG][A-Z0-9]+', channel):
        raise ValueError('invalid channel ID')
    value = profile(**value)
    path = Path(cfg['workspace_routes_file'])
    with config_lock(path):
        data = load_routes(path)
        if only_if_unset and channel in data['channels']:
            if identity(data['channels'][channel]) != identity(value):
                raise ValueError('existing channel workspace mismatch')
            return data['channels'][channel]
        data['channels'][channel] = value
        homes = {}
        for candidate in [default_profile(cfg), *data['channels'].values()]:
            prior = homes.setdefault(candidate['codex_home'], candidate['workspace'])
            if prior != candidate['workspace']:
                raise ValueError('Codex home already belongs to a different workspace')
        write_json(path, data)
    return value
