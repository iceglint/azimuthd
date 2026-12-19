"""Route identities for built-in harness registrations."""
from azimuthd.core.edge.ports.harness_registry import provider_native
from azimuthd.harnesses.common.custom_provider import upstream_model_id
from azimuthd.harnesses.dsh.dsh_provider import DEFAULT_DSH_MODEL, route_provider


def provider_key(backend, config):
    provider = config.get('provider')
    return backend + (':' + provider if provider else '')


def agy_key(config):
    account = config.get('agy_account_id')
    if account not in (None, '', 'primary'):
        return 'agy@acct:' + account
    return provider_key('agy', config)


def dsh_key(config):
    provider_name = route_provider(config)
    route = config.get('harnesses', {}).get('dsh', {})
    model = config.get('model') or (route.get('model') if isinstance(route, dict) else None) or DEFAULT_DSH_MODEL
    return f'dsh:{provider_name}:{upstream_model_id(model, provider_name)}'


def apply_runtime_binding(backend, config, runtime):
    config.pop('_credential_account', None)
    if runtime and runtime.get('credential_account'):
        config['_credential_account'] = runtime['credential_account']
    config.pop('agy_account_id', None)
    if backend == 'agy' and runtime and runtime.get('agy_account_id'):
        config['agy_account_id'] = runtime['agy_account_id']
    if provider_native(backend) and runtime and 'provider' in runtime:
        saved = config.setdefault('harnesses', {}).setdefault(backend, {})
        for field in ('provider', 'model', 'effort', 'context_window', 'max_tokens'):
            if field not in runtime:
                continue
            if runtime[field] is None:
                config.pop(field, None)
                saved.pop(field, None)
            else:
                config[field] = saved[field] = runtime[field]
    if backend == 'dsh' and runtime and runtime.get('model') and runtime.get('provider'):
        # A model control during a running turn updates session_choice
        # without rewriting its native identity. Index the started
        # attempt by what the adapter actually opened, not that choice.
        binding={field:runtime[field] for field in ('model','provider')}
        config.update(binding)
        config.setdefault('harnesses',{}).setdefault(backend,{}).update(binding)
