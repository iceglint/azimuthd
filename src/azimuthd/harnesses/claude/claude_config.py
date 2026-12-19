"""Claude Code launch configuration. Never persist resolved credentials."""
from __future__ import annotations

import json
import os
from pathlib import Path
import subprocess
from urllib.parse import urlsplit

from azimuthd.core.edge.ports.paths import resolve_claude_executable

from azimuthd.harnesses.common.common import load_env_value

_API_KEY = 'ANTHROPIC_API_KEY'
_AUTH_TOKEN = 'ANTHROPIC_AUTH_TOKEN'
_BASE_URL = 'ANTHROPIC_BASE_URL'
_ROUTING_ENV = frozenset({_BASE_URL, _API_KEY, _AUTH_TOKEN})
_ROUTING_CFG = frozenset({'base_url', 'api_key_file', 'api_key_env', 'auth_type'})
_HOST_ENV = frozenset({
    'HOME', 'USER', 'LOGNAME', 'PATH', 'LANG', 'LC_ALL', 'LC_CTYPE', 'TMPDIR',
    'HTTPS_PROXY', 'HTTP_PROXY', 'ALL_PROXY', 'NO_PROXY',
    'https_proxy', 'http_proxy', 'all_proxy', 'no_proxy',
    'SSL_CERT_FILE', 'SSL_CERT_DIR', 'NODE_EXTRA_CA_CERTS', 'XDG_CONFIG_HOME',
    'XDG_CACHE_HOME', 'XDG_DATA_HOME', 'XDG_RUNTIME_DIR', 'DBUS_SESSION_BUS_ADDRESS',
})
_CLAUDE_ENV = frozenset({
    'CLAUDE_CONFIG_DIR', 'ANTHROPIC_MODEL', 'ANTHROPIC_DEFAULT_HAIKU_MODEL',
    'ANTHROPIC_DEFAULT_SONNET_MODEL', 'ANTHROPIC_DEFAULT_OPUS_MODEL',
    'CLAUDE_CODE_SUBAGENT_MODEL', 'CLAUDE_CODE_EFFORT_LEVEL', 'CLAUDE_CODE_AUTO_COMPACT_WINDOW',
})


def claude_config(cfg):
    harness = cfg.get('harnesses', {}).get('claude') or {}
    upper_env = cfg.get('environment') or {}
    lower_env = dict(harness.get('environment') or {})
    # Worker-injected session metadata must not erase harness authentication.
    # An actual endpoint/key override replaces the whole inherited pair.
    if any(cfg.get(k) for k in _ROUTING_CFG - {'auth_type'}) or _ROUTING_ENV & upper_env.keys():
        old_key = harness.get('api_key_env')
        harness = {k: v for k, v in harness.items() if k not in _ROUTING_CFG}
        lower_env = {k: v for k, v in lower_env.items() if k not in _ROUTING_ENV and k != old_key}
    return {**harness, **cfg, 'environment': {**lower_env, **upper_env}}


def claude_command(cfg):
    return cfg.get('claude_executable') or cfg.get('executable') or resolve_claude_executable(cfg)


def claude_environment(cfg, *, environ=None, gateway=False):
    """Select only OS/network settings and the credential of this route."""
    ambient = os.environ if environ is None else environ
    route = cfg.get('environment') or {}
    from azimuthd.tools.history.native_memory import report
    memory = report('claude', cfg)
    source = {**ambient, **route}
    env = {key: str(source[key]) for key in _HOST_ENV | _CLAUDE_ENV if source.get(key)}
    from azimuthd.harnesses.common.common import task_environment
    task_environment(cfg, env)
    if memory['effective_rw_capability']['auto_write'] == 'disabled':
        env['CLAUDE_CODE_DISABLE_AUTO_MEMORY'] = '1'
    if directory := env.get('CLAUDE_CONFIG_DIR'):
        env['CLAUDE_CONFIG_DIR'] = str(Path(directory).expanduser().absolute())
    env.update(CLAUDE_CODE_DISABLE_NONESSENTIAL_TRAFFIC='1', DISABLE_AUTOUPDATER='1',
               CLAUDE_CODE_DISABLE_AUTO_MEMORY='1')
    if gateway:
        if model := cfg.get('model'):
            if model != 'default':
                env.update(ANTHROPIC_MODEL=str(model), CLAUDE_CODE_SUBAGENT_MODEL=str(model))
                for family in ('HAIKU', 'SONNET', 'OPUS'):
                    env[f'ANTHROPIC_DEFAULT_{family}_MODEL'] = str(model)
        return env
    key_file, key_name = cfg.get('api_key_file'), cfg.get('api_key_env')
    endpoint = cfg.get('base_url')
    route_endpoint = route.get(_BASE_URL)
    if endpoint and route_endpoint and str(endpoint).rstrip('/') != str(route_endpoint).rstrip('/'):
        raise ValueError('Conflicting Claude endpoints in route settings')
    route_bound = bool(endpoint or route_endpoint or key_file or key_name or _ROUTING_ENV & route.keys())
    ambient_base = ambient.get(_BASE_URL)
    base = (endpoint or route_endpoint) if route_bound else ambient_base
    original_base = base
    if base:
        try:
            from azimuthd.harnesses.common.providers import normalize_url
            base = normalize_url(base, 'anthropic-messages')
            origin = urlsplit(base)
            direct_http = origin.scheme == 'http' and origin.hostname in ('localhost', '127.0.0.1', '::1')
            if not (origin.scheme == 'https' or direct_http) or not origin.hostname or (
                    origin.username or origin.password or origin.query or origin.fragment):
                raise ValueError
            origin.port  # validate an explicit port
        except (TypeError, ValueError, AttributeError):
            raise ValueError('Claude base_url must be an HTTPS URL (HTTP only on loopback), without credentials, query or fragment') from None
        env[_BASE_URL] = base
        if cfg.get('no_proxy'):
            exclusions = ','.join(filter(None, (env.get('NO_PROXY'), env.get('no_proxy'), origin.hostname)))
            env['NO_PROXY'] = env['no_proxy'] = exclusions

    auth = cfg.get('auth_type') or ('bearer' if base else 'api_key')
    if auth not in ('bearer', 'api_key'):
        raise ValueError('Claude auth_type must be bearer or api_key')
    auth_var = _AUTH_TOKEN if auth == 'bearer' else _API_KEY
    if key_file or key_name:
        name = key_name or auth_var
        try:
            key = load_env_value(Path(key_file).expanduser(), name) if key_file else route.get(name)
            if not key_file and name not in route:
                # Explicitly named service variables are supported. Standard
                # ambient Anthropic credentials remain bound to their endpoint.
                if name not in {_API_KEY, _AUTH_TOKEN} or (
                    str(original_base or '').rstrip('/') == str(ambient_base or '').rstrip('/')
                ):
                    key = ambient.get(name)
        except (OSError, ValueError, TypeError):
            raise ValueError('Claude credential file must be a readable private dotenv file') from None
        if not key:
            raise ValueError('Claude credential is missing from the configured source')
        env[auth_var] = str(key)
    else:
        keys = route if {_API_KEY, _AUTH_TOKEN} & route.keys() else (
            ambient if str(original_base or '').rstrip('/') == str(ambient_base or '').rstrip('/') else {}
        )
        for name in (auth_var, _API_KEY if auth_var == _AUTH_TOKEN else _AUTH_TOKEN):
            if keys.get(name):
                env[name] = str(keys[name])
                break
    from azimuthd.harnesses.common.credential_binder import active_key
    managed = active_key(cfg, 'claude', source)
    if managed or cfg.get('_credential_account'):
        for name in (_API_KEY, _AUTH_TOKEN):
            env.pop(name, None)
        if managed:
            env[auth_var] = managed
    if base and not any(env.get(name) for name in (_API_KEY, _AUTH_TOKEN)):
        raise ValueError('Claude custom endpoint needs an explicit credential source or matching ANTHROPIC_BASE_URL credentials')

    model = cfg.get('model')
    if model and model != 'default':
        env['ANTHROPIC_MODEL'] = str(model)
        if base:
            for family in ('HAIKU', 'SONNET', 'OPUS'):
                env[f'ANTHROPIC_DEFAULT_{family}_MODEL'] = str(model)
            env['CLAUDE_CODE_SUBAGENT_MODEL'] = str(model)
    if small := cfg.get('small_fast_model'):
        env['ANTHROPIC_DEFAULT_HAIKU_MODEL'] = str(small)
        env['CLAUDE_CODE_SUBAGENT_MODEL'] = str(small)
    return env


def claude_keys(env):
    return tuple(env[name] for name in (_API_KEY, _AUTH_TOKEN) if env.get(name))


def require_claude_auth(cfg, env):
    """Validate native login through Claude itself; never read its OAuth file."""
    if claude_keys(env):
        return
    home = Path(env.get('HOME') or Path.home())
    directory = Path(env.get('CLAUDE_CONFIG_DIR') or home / '.claude')
    message = 'No Claude login; run claude auth login or configure an API credential.'
    try:
        credential = directory / '.credentials.json'
        if not credential.is_file() or not credential.stat().st_size:
            raise ValueError(message)
    except OSError:
        raise ValueError(message) from None
    try:
        result = subprocess.run([claude_command(cfg), 'auth', 'status', '--json'],
                                env=env, cwd=home, capture_output=True, timeout=5, check=False)
        status = json.loads(result.stdout)
    except (OSError, ValueError, subprocess.TimeoutExpired):
        raise ValueError('Could not check local Claude login; run claude auth status.') from None
    if not isinstance(status, dict) or status.get('loggedIn') is not True or result.returncode:
        raise ValueError(message)
