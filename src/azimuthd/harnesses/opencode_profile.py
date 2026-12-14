"""Managed OpenCode identity and process environment, independent of host profiles."""
from __future__ import annotations

import json
from pathlib import Path
import secrets

from .common import clean_persisted_environment, environment
from azimuthd.core.contracts import CortexError

_MARKER = '.azimuthd-opencode-profile'
_DIRECTORIES = ('home', 'data', 'config', 'state', 'cache')


def options(cfg):
    return (cfg.get('harnesses') or {}).get('opencode') or {}


def sync_binding_config(cfg, *sources):
    """Refresh OpenCode settings from host configuration in private sessions."""
    harnesses = dict(cfg.get('harnesses') or {})
    harnesses.pop('opencode', None)
    aliases = ('opencode_profile_dir', 'opencode_executable')
    for key in aliases:
        cfg.pop(key, None)
    if not any(cfg.get(key) for key in ('public', 'semi_public', 'isolated_context')):
        configured = [(source.get('harnesses') or {}).get('opencode') for source in sources]
        settings = [value for value in configured if isinstance(value, dict)]
        if settings:
            merged = {}
            for value in settings:
                merged.update(value)
            harnesses['opencode'] = merged
        for source in sources:
            for key in aliases:
                if key in source:
                    cfg[key] = source[key]
    cfg['harnesses'] = harnesses


def profile_dir(cfg, *, initialize=False):
    value = options(cfg).get('profile_dir') or cfg.get('opencode_profile_dir')
    if not value:
        from azimuthd.core.paths import resolve_state_dir
        value = resolve_state_dir(cfg) / 'opencode-profile'
    path = Path(value).expanduser().absolute()
    root = path.resolve()
    home = Path.home().resolve()
    host_profiles = [(home / suffix / 'opencode').resolve() for suffix in
                     ('.local/share', '.config', '.state', '.cache')]
    invalid = path.is_symlink() or root in (Path('/'), home)
    invalid |= any(root.is_relative_to(host) for host in host_profiles)
    marker = root / _MARKER
    invalid |= root.exists() and not root.is_dir()
    invalid |= marker.is_symlink() or (marker.exists() and not marker.is_file())
    if invalid:
        raise CortexError('validation_error', 'OpenCode requires an independent managed Profile directory.', category='harness')
    if root.exists() and any(root.iterdir()) and not marker.is_file():
        raise CortexError('validation_error', 'The OpenCode Profile directory is nonempty and unmanaged.', category='harness')
    for name in _DIRECTORIES:
        child = root / name
        if child.is_symlink() or not child.resolve().is_relative_to(root) or (child.exists() and not child.is_dir()):
            raise CortexError('validation_error', 'OpenCode Profile subdirectories must remain inside the managed root.', category='harness')
    if initialize:
        root.mkdir(parents=True, exist_ok=True, mode=0o700)
        root.chmod(0o700)
        marker.touch(mode=0o600, exist_ok=True)
        for name in _DIRECTORIES:
            (root / name).mkdir(exist_ok=True, mode=0o700)
    return root


def profile_initialized(cfg):
    return (profile_dir(cfg) / _MARKER).is_file()


def executable(cfg):
    import os
    return str(options(cfg).get('executable') or cfg.get('opencode_executable')
               or os.environ.get('OPENCODE_EXECUTABLE') or 'opencode')


def managed_environment(session, *, server=True, include_mcp=True):
    root = profile_dir(session.config, initialize=True)
    env = environment(session)
    env.update(clean_persisted_environment(options(session.config).get('environment') or {}))
    # OpenCode config and credentials must resolve exclusively inside this Profile.
    for name in tuple(env):
        if name.startswith(('OPENCODE_', 'XDG_')) or name in ('ALL_PROXY', 'all_proxy'):
            env.pop(name)
    for key, directory in (('HOME', 'home'), ('XDG_DATA_HOME', 'data'), ('XDG_CONFIG_HOME', 'config'),
                           ('XDG_STATE_HOME', 'state'), ('XDG_CACHE_HOME', 'cache')):
        path = root / directory
        env[key] = str(path)
    no_proxy = ','.join(filter(None, (env.get('NO_PROXY'), env.get('no_proxy'), '127.0.0.1,localhost')))
    env.update(NO_PROXY=no_proxy, no_proxy=no_proxy, OPENCODE_CONFIG_PROJECT_DISABLE='1',
               OPENCODE_DISABLE_CLAUDE_CODE='1', OPENCODE_DISABLE_MODELS_FETCH='1',
               OPENCODE_FILEWATCHER_DISABLE='1', OPENCODE_DISABLE_FFF='1')
    config = dict(options(session.config).get('config') or session.config.get('opencode_config') or {})
    if server and include_mcp:
        from .claude import mcp_servers
        mcp = dict(config.get('mcp') or {})
        servers = dict(mcp.get('servers') or {})
        for name, spec in mcp_servers(session).items():
            if name == 'cortex_task':
                packaged = Path(__file__).resolve().parents[3] / 'bin' / 'cortex-task-mcp.py'
                if packaged.is_file():
                    tail = spec['args'][spec['args'].index('--database'):]
                    spec = {**spec, 'args': ['-I', str(packaged), *tail]}
            child_env = dict(spec.get('env') or {})
            for key in {*env, *child_env}:
                if key == 'OPENCODE_CONFIG_CONTENT' or any(word in key.upper() for word in
                        ('API_KEY', 'AUTH_TOKEN', 'SERVER_PASSWORD', 'ACCESS_TOKEN', 'REFRESH_TOKEN')):
                    child_env[key] = ''
            child_env.update(OPENCODE_SERVER_PASSWORD='', OPENCODE_CONFIG_CONTENT='')
            servers[name] = {'type': 'local', 'command': [spec['command'], *spec.get('args', ())],
                         'environment': child_env}
        if servers:
            mcp['servers'] = servers
            config['mcp'] = mcp
    if server:
        env['OPENCODE_SERVER_PASSWORD'] = secrets.token_urlsafe(32)
    if config:
        env['OPENCODE_CONFIG_CONTENT'] = json.dumps(config)
    return env
