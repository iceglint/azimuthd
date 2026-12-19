"""Deployment-defined OpenAI-compatible providers and Codex app-server routing."""
from __future__ import annotations

from azimuthd.harnesses.common.execution import isolated
from ipaddress import ip_address
import json
import os
from pathlib import Path
import re
from urllib.parse import urlparse

from azimuthd.tools.process.environment import env_value
from azimuthd.core.edge.ports import paths

_NAME = re.compile(r'[a-z0-9][a-z0-9_-]*')
_ENV = re.compile(r'[A-Za-z_][A-Za-z0-9_]*')
_MODEL = re.compile(r'[A-Za-z0-9][A-Za-z0-9._:/-]*')
_WIRES = {'codex': 'responses', 'dsh': 'openai-completions'}


def definitions(cfg=None):
    """Read a private registry file, with per-install/session JSON overrides."""
    value = {}
    explicit = env_value('AZIMUTH_CUSTOM_PROVIDERS_FILE')
    path = Path(explicit).expanduser() if explicit else paths.config_dir() / 'custom-providers.json'
    try:
        value = json.loads(path.read_text(encoding='utf-8'))
    except FileNotFoundError:
        if explicit:
            raise
    if not isinstance(value, dict):
        raise ValueError('custom provider registry must be a JSON object')
    return {**value, **local_definitions(cfg)}


def local_definitions(cfg):
    from azimuthd.harnesses.common.providers import definitions as unified, legacy_projection
    modern = {name: projected for name, entry in unified(cfg or {}).items()
              if (projected := legacy_projection(name, entry)) is not None}
    return {**((cfg or {}).get('custom_providers') or {}), **modern}


def definition(name, cfg=None, *, allow_host_defaults=True):
    if not name or name in {'openai', 'codex', 'deepseek-official', 'volcengine-ark'}:
        return None
    entries = definitions(cfg) if allow_host_defaults else local_definitions(cfg)
    entry = entries.get(name)
    if entry is None:
        return None
    if not _NAME.fullmatch(name) or not isinstance(entry, dict):
        raise ValueError('invalid custom provider definition')
    return entry


def wire_apis(entry):
    value = entry.get('wire_api', 'openai-completions')
    return value if isinstance(value, list) else [value]


def env_names(entry):
    key = entry.get('api_key_env')
    url = entry.get('base_url_env')
    if not isinstance(key, str) or not _ENV.fullmatch(key) or (
            url is not None and (not isinstance(url, str) or not _ENV.fullmatch(url))):
        raise ValueError('custom provider requires a valid api_key_env and optional base_url_env')
    return key, url


def base_url(value):
    parsed = urlparse(value)
    if parsed.scheme not in {'http', 'https'} or not parsed.hostname or parsed.username is not None or parsed.query or parsed.fragment:
        raise ValueError('custom provider requires an HTTP(S) base_url without credentials, query or fragment')
    return value.rstrip('/')


def upstream_model_id(model, provider_name=None):
    """Remove only the selected provider's explicit prefix, not vendor model slashes."""
    raw = str(model or '')
    return raw.removeprefix(f'{provider_name}/') if provider_name else raw


def isolated_fallback(entry, backend, model, provider):
    """None means legacy routing; an empty tuple means primary only, still isolated."""
    if not entry or entry.get('isolate_fallback', False) is False:
        return None
    chains = entry.get('fallback_routes', {})
    if entry.get('isolate_fallback') is not True or not isinstance(chains, dict):
        raise ValueError('invalid custom provider fallback configuration')
    chain = chains.get(backend, [])
    if not isinstance(chain, list):
        raise ValueError('custom provider fallback_routes must contain arrays')
    routes = []
    for row in chain:
        if not isinstance(row, dict) or set(row) != {'backend', 'model'}:
            raise ValueError('custom provider fallback route requires backend and upstream model')
        target, upstream = row['backend'], row['model']
        if (not isinstance(target, str) or _WIRES.get(target) not in wire_apis(entry)
                or not isinstance(upstream, str) or not _MODEL.fullmatch(upstream)
                or upstream.startswith(provider + '/')):
            raise ValueError('invalid custom provider fallback backend or upstream model')
        routes.append((target, upstream))
    if len(set(routes)) != len(routes):
        raise ValueError('duplicate custom provider fallback route')
    selected = (backend, upstream_model_id(model, provider))
    start = routes.index(selected) + 1 if selected in routes else 0
    return tuple((target, f'{provider}/{upstream}') for target, upstream in routes[start:])


def codex_route_provider(cfg):
    cfg = cfg or {}
    return cfg.get('provider') or ((cfg.get('harnesses') or {}).get('codex') or {}).get('provider')


def ensure_direct_no_proxy(env, url):
    host = urlparse(url).hostname
    if not host:
        return
    items = [item.strip() for key in ('NO_PROXY', 'no_proxy')
             for item in env.get(key, '').split(',') if item.strip()]
    env['NO_PROXY'] = env['no_proxy'] = ','.join(dict.fromkeys([*items, '127.0.0.1', 'localhost', '::1', host]))


def resolve_credentials(entry, env, load_env_value):
    key_env, url_env = env_names(entry)
    file = entry.get('api_key_file')
    key = env.get(key_env) or (load_env_value(file, key_env) if file else None)
    url = ((env.get(url_env) if url_env else None) or entry.get('base_url') or
           (load_env_value(file, url_env) if file and url_env else None))
    return key_env, key, url


def codex_custom_overrides(cfg, env, *, guard_url=None):
    name = codex_route_provider(cfg)
    entry = definition(name, cfg)
    from azimuthd.harnesses.common.providers import selected
    modern = selected(cfg, 'codex', name)
    if modern or env.get('AZIMUTH_OFFICIAL_CODEX_ACCOUNT'):
        from azimuthd.harnesses.common.provider_runtime import codex_overrides
        return codex_overrides(cfg, modern, guard_url, env)
    if entry is None:
        return {}
    if 'responses' not in wire_apis(entry):
        raise ValueError(f'Codex provider {name} requires the responses wire API')
    from azimuthd.harnesses.common.common import load_env_value
    key_env, _, url = resolve_credentials(entry, env, load_env_value)
    prefix = f'model_providers.{name}.'
    overrides = {
        'model_provider': name,
        prefix + 'name': entry.get('display_name') or name,
        prefix + 'base_url': base_url(guard_url or url or ''),
        prefix + 'wire_api': 'responses',
        prefix + 'env_key': key_env,
        prefix + 'requires_openai_auth': False,
        prefix + 'supports_websockets': False,
        'features.apps': False,
    }
    for setting in ('stream_idle_timeout_ms', 'stream_max_retries'):
        value = entry.get(setting)
        if value is not None:
            if isinstance(value, bool) or not isinstance(value, int) or value <= 0:
                raise ValueError(f'{setting} must be a positive integer')
            overrides[prefix + setting] = value
    if model := cfg.get('model'):
        overrides['model'] = upstream_model_id(model, name)
    return overrides


def toml_value(value):
    if isinstance(value, dict):
        return '{ ' + ', '.join(json.dumps(k) + ' = ' + toml_value(v) for k, v in value.items()) + ' }'
    if isinstance(value, (list, tuple)):
        return '[' + ', '.join(map(toml_value, value)) + ']'
    return json.dumps(value, ensure_ascii=False)


def readonly_profile_args(cfg, env):
    """Preserve the named profile's read/deny paths and network policy."""
    import tomllib
    from azimuthd.core.edge.ports.contracts import CortexError
    profile = cfg.get('codex_permission_profile')
    if profile == 'cortex-workspace' and cfg.get('turn_grant'):
        return ()
    if not profile or cfg.get('sandbox') != 'read-only' or not cfg.get('thread_sandbox_override'):
        return ()
    key = f'permissions.{profile}.filesystem'
    raw_args = list(cfg.get('codex_raw_args') or ())
    filesystem = (cfg.get('codex_overrides') or {}).get(key)
    for flag, arg in zip(raw_args, raw_args[1:]):
        if flag in ('-c', '--config') and arg.partition('=')[0].strip() == key:
            filesystem = tomllib.loads(arg)['permissions'][profile]['filesystem']
    if filesystem is None and env.get('CODEX_HOME'):
        path = Path(env['CODEX_HOME']) / 'config.toml'
        if path.is_file():
            filesystem = tomllib.loads(path.read_text())['permissions'][profile]['filesystem']
    if not isinstance(filesystem, dict):
        raise CortexError('sandbox_unavailable', 'Cannot narrow the configured Codex permission profile.',
                          category='harness')

    def narrow(value):
        if isinstance(value, dict):
            return {k: narrow(v) for k, v in value.items()}
        return 'read' if value == 'write' else value

    return ('-c', key + '=' + toml_value(narrow(filesystem)))


def codex_launch_command(cfg, env, *, guard_url=None):
    prefix = list(cfg.get('codex_prefix') or [cfg.get('codex_executable', paths.resolve_codex_executable())])
    if not cfg.get('codex_prefix'):
        from azimuthd.core.capabilities.plugins import plugin_registry
        prefix = plugin_registry.call(cfg, 'codex_launch_prefix', prefix, env, default=prefix)
    custom = codex_custom_overrides(cfg, env, guard_url=guard_url)
    overrides = {**custom, **dict(cfg.get('codex_overrides') or {})}
    if 'shell_environment_policy.exclude' in custom:
        # The selected model transport owns its endpoint and credentials.
        overrides.update(custom)
    if guard_url:
        overrides[f'model_providers.{codex_route_provider(cfg)}.base_url'] = guard_url
    if cfg.get('native_project_dir') and not isolated(cfg) and cfg.get('sandbox') == 'workspace-write':
        key = 'sandbox_workspace_write.writable_roots'
        overrides[key] = list(dict.fromkeys([*overrides.get(key, ()), cfg['native_project_dir']]))
    flags = [arg for key, value in overrides.items() for arg in ('-c', key + '=' + toml_value(value))]
    return [*prefix, *flags, 'app-server', *(cfg.get('codex_raw_args') or ()), *readonly_profile_args(cfg, env)]


async def start_codex_stream_guard(cfg, env, *, on_pre_header_timeout=None):
    from azimuthd.harnesses.common.providers import selected, RUNTIME_KEY
    from azimuthd.harnesses.common.provider_runtime import endpoint_for, ProviderRelay, strip_gateway_sources
    if choice := selected(cfg, 'codex'):
        endpoint = endpoint_for(cfg, 'codex', env, choice)
        guard = ProviderRelay(endpoint)
        url = await guard.start()
        strip_gateway_sources(env, choice)
        env[RUNTIME_KEY] = guard.token
        ensure_direct_no_proxy(endpoint.network_environment(env), url)
        return guard, url
    entry = definition(codex_route_provider(cfg), cfg)
    options = entry.get('stream_guard') if entry else None
    if not options:
        return None, None
    if not isinstance(options, dict) or not isinstance(options.get('enabled', False), bool):
        raise ValueError('invalid stream_guard configuration')
    if not options.get('enabled'):
        return None, None
    from azimuthd.harnesses.common.common import load_env_value
    from azimuthd.harnesses.common.stream_guard import StreamGuard
    _, _, url = resolve_credentials(entry, env, load_env_value)
    upstream = base_url(url or '')
    guard = StreamGuard(upstream, options, direct=entry.get('direct_no_proxy') is True,
                        on_pre_header_timeout=on_pre_header_timeout)
    try:
        guard_url = await guard.start()
    except BaseException:
        await guard.close()
        raise
    ensure_direct_no_proxy(env, guard_url)
    return guard, guard_url


def codex_catalog_routes(cfg, env, *, load_env_value_fn, effort=None):
    routes = {}
    for name in definitions(cfg):
        entry = definition(name, cfg)
        if not entry or 'responses' not in wire_apis(entry):
            continue
        _, key, url = resolve_credentials(entry, env, load_env_value_fn)
        if (not key and not entry.get('unified')) or not url:
            continue
        for upstream, default_effort in (entry.get('codex_models') or {}).items():
            route_id = f'{name}/{upstream}'
            routes[route_id] = dict(backend='codex', provider=name, model=route_id, effort=effort or default_effort)
    return routes


def cleartext_diagnostics(cfg, env):
    from azimuthd.harnesses.common.common import load_env_value
    for name in definitions(cfg):
        entry = definition(name, cfg)
        if entry is None:
            continue
        _, key, url = resolve_credentials(entry, env, load_env_value)
        if not key or not url:
            continue
        endpoint = urlparse(base_url(url))
        host = endpoint.hostname
        try:
            loopback = ip_address(host).is_loopback
        except ValueError:
            loopback = host.rstrip('.').lower() == 'localhost'
        if endpoint.scheme == 'http' and not loopback:
            yield f'{name}: http://{host} uses cleartext transport for the API key; prefer HTTPS or a trusted network'
