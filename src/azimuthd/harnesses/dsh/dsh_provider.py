"""Provider metadata shared by DSH routing, credentials and model discovery."""
from __future__ import annotations
from azimuthd.core.edge.ports import paths

from azimuthd.harnesses.common.custom_provider import definition, definitions, env_names, wire_apis

from dataclasses import dataclass
from pathlib import Path

DEFAULT_DSH_PROVIDER = 'deepseek-official'
DEFAULT_DSH_MODEL = 'deepseek-flash'
DEFAULT_ARK_API_KEY_FILE = Path(paths.setting('CORTEX_ARK_ENV', paths.config_dir() / 'ark.env'))
DEFAULT_DEEPSEEK_API_KEY_FILE = Path(paths.setting('CORTEX_DEEPSEEK_ENV', paths.config_dir() / 'deepseek.env'))
@dataclass(frozen=True)
class DshProvider:
    name: str
    display_name: str
    api_key_env: str
    base_url_env: str | None
    default_base_url: str
    default_key_file: Path | None
    api: str | None = None
    key_file_config: str | None = None
    base_url_config: str | None = None
    custom: dict | None = None


DSH_PROVIDERS = {
    'deepseek-official': DshProvider(
        name='deepseek-official',
        display_name='DeepSeek',
        api_key_env='DEEPSEEK_API_KEY',
        base_url_env='DEEPSEEK_BASE_URL',
        default_base_url='https://api.deepseek.com',
        default_key_file=DEFAULT_DEEPSEEK_API_KEY_FILE,
        key_file_config='deepseek_api_key_file',
        base_url_config='dsh_base_url',
    ),
    'volcengine-ark': DshProvider(
        name='volcengine-ark',
        display_name='火山方舟',
        api_key_env='ARK_API_KEY',
        base_url_env='ARK_BASE_URL',
        default_base_url='https://ark.cn-beijing.volces.com/api/v3',
        default_key_file=DEFAULT_ARK_API_KEY_FILE,
        api='openai-completions',
        key_file_config='ark_api_key_file',
        base_url_config='ark_base_url',
    ),
}


def provider(name: str | None, cfg=None, *, allow_host_defaults=True) -> DshProvider:
    key = name or DEFAULT_DSH_PROVIDER
    if key in DSH_PROVIDERS:
        return DSH_PROVIDERS[key]
    entry = definition(key, cfg, allow_host_defaults=allow_host_defaults)
    if entry is None:
        raise ValueError(f'unsupported DSH provider: {key}')
    apis = wire_apis(entry)
    if 'openai-completions' not in apis:
        raise ValueError(f'DSH provider {key} requires the openai-completions wire API')
    api = 'openai-completions'
    key_env, url_env = env_names(entry)
    return DshProvider(
        key, entry.get('display_name') or key, key_env, url_env,
        entry.get('base_url') or '', entry.get('api_key_file'),
        api=api, custom=entry,
    )


def providers(cfg=None):
    yield from DSH_PROVIDERS.values()
    for name in definitions(cfg):
        entry = definition(name, cfg)
        if entry and 'openai-completions' in wire_apis(entry):
            yield provider(name, cfg)



def configured_key_file(spec: DshProvider, cfg: dict | None):
    cfg = cfg or {}
    if spec.name == DEFAULT_DSH_PROVIDER:
        return (cfg.get('deepseek_api_key_file') or cfg.get('dsh_api_key_file') or cfg.get('api_key_file')
                or paths.resolve_deepseek_api_key_file(cfg))
    if spec.key_file_config:
        return cfg.get(spec.key_file_config)
    return None


def configured_base_url(spec: DshProvider, cfg: dict | None):
    cfg = cfg or {}
    if spec.base_url_config:
        return cfg.get(spec.base_url_config)
    return None


def route_provider(config: dict | None) -> str:
    """Return the DSH provider carried by an effective session config."""
    config = config or {}
    route = config.get('harnesses', {}).get('dsh', {})
    value = config.get('provider')
    if not value and isinstance(route, dict):
        value = route.get('provider')
    return str(value or DEFAULT_DSH_PROVIDER)


def model_capabilities(spec, model, config):
    """Explicit declarations; native ACP still has the final say."""
    aliases = (spec.custom or {}).get('model_capacities') or {}
    model_spec = aliases.get(model) or {}
    configured = (config.get('dsh_model_capabilities') or {}).get(model) or {}
    capabilities = {**model_spec, **configured}
    return capabilities.get('input_modalities'), capabilities.get('reasoning_efforts')
