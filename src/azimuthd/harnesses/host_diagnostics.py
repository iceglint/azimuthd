"""Read-only diagnostics for installed Harnesses and provider configuration."""
import os
import shutil
import time

from .availability import state_path_for


def diagnose(preferred, cfg, route_data, *, check, add):
    def harness():
        from azimuthd.core.paths import resolve_agy_executable, resolve_codex_executable, resolve_dsh_executable
        resolvers = {'dsh': resolve_dsh_executable, 'codex': resolve_codex_executable, 'agy': resolve_agy_executable}
        if preferred == 'mock':
            return 'built-in mock harness'
        if preferred == 'claude':
            from azimuthd.harnesses.claude_config import claude_command, claude_config
            command = claude_command(claude_config(cfg))
        elif preferred not in resolvers:
            raise ValueError(f'unsupported harness: {preferred}')
        else:
            spec = (cfg.get('harnesses') or {}).get(preferred) or {}
            command = spec.get('executable') or resolvers[preferred](cfg)
        if not shutil.which(command):
            raise ValueError(f'{preferred} executable is not on PATH or is not executable: {command}')
        return command

    check('harness_executable', harness)
    if preferred == 'dsh':
        def dsh_credentials():
            from azimuthd.core.runtime.environment import load_env_value
            from azimuthd.harnesses.dsh_provider import configured_key_file, provider, route_provider
            route = (cfg.get('harnesses') or {}).get('dsh') or {}
            effective = {**cfg, **(route_data or {}).get('defaults', {})}
            spec = provider(route_provider(effective), effective)
            env = {**os.environ, **(effective.get('environment') or {}), **(route.get('environment') or {})}
            file = configured_key_file(spec, effective) or spec.default_key_file
            if env.get(spec.api_key_env, '').strip() or load_env_value(file, spec.api_key_env):
                return f'{spec.api_key_env} is configured (not tested against the endpoint)'
            raise ValueError(f'DSH headless mode needs {spec.api_key_env}; web login alone is not enough. '
                             f'Set {spec.api_key_env} in the service environment'
                             + (f' or add {spec.api_key_env}=... to {file} (mode 0600).' if file else '.'))
        check('dsh_credentials', dsh_credentials)

    from azimuthd.harnesses.custom_provider import cleartext_diagnostics
    def provider_warnings(node, inherited):
        effective = {**inherited, **node}
        env = {**os.environ, **(effective.get('environment') or {})}
        for warning in cleartext_diagnostics(effective, env):
            yield warning
        for key, value in node.items():
            if key not in {'environment', 'custom_providers'} and isinstance(value, dict):
                yield from provider_warnings(value, effective)
    try:
        for warning in dict.fromkeys(provider_warnings(route_data or {}, cfg)):
            add('custom_provider_transport', 'warn', warning)
    except (OSError, TypeError, ValueError):
        add('custom_provider_transport', 'warn', 'Could not inspect a custom provider definition')

    if preferred == 'claude':
        def claude_auth():
            from azimuthd.harnesses.claude_config import (
                claude_config, claude_environment, claude_keys, require_claude_auth,
            )
            options = claude_config(cfg)
            env = claude_environment(options)
            if claude_keys(env):
                route = 'custom Anthropic-compatible endpoint' if env.get('ANTHROPIC_BASE_URL') else 'Anthropic endpoint'
                return f'{route}: credential source configured (no live API call)'
            require_claude_auth(options, env)
            return 'Claude CLI reports a local login (no live API call)'

        check('claude_auth', claude_auth)


def fallback_facts(root, table, model, platform, channel, *, runtime_spec=None):
    """Use the execution planner without acquiring probes or creating a Store."""
    from azimuthd.core.contracts import Session, Target
    from azimuthd.harnesses import FallbackHarness
    from azimuthd.harnesses.availability import (ProviderAvailability, availability_domain, candidate_config,
                                             gateway_auth_domain, state_path_for, _route_scope)
    from azimuthd.core.model_roles import roles_for_target
    entry = table.route(platform, channel) or table.entries(platform, enabled_only=False).get(channel) or {}
    config = {**{k: v for k, v in root.items() if k not in ('fallbacks', 'model_fallbacks', 'no_fallback')},
              **{k: v for k, v in entry.items() if k not in ('fallbacks', 'model_fallbacks', 'no_fallback')},
              **{k: v for k, v in (runtime_spec or {}).items()
                 if k in ('codex_home', 'codex_executable', 'codex_prefix', 'codex_overrides')},
              **{k: v for k, v in model.items() if k != 'harness'},
              **{key: table.data[key] for key in ('model_roles', 'default_fallbacks', 'fallback_rules')
                 if key in table.data},
              'model_roles': roles_for_target(table.data, platform, channel)}
    if 'fallbacks' in model:
        config['model_fallbacks'] = model['fallbacks']
    if model.get('executable') and model['harness'] == 'codex':
        config['codex_executable'] = model['executable']
        config.pop('codex_prefix', None)
    session = Session('inspect', Target(platform, channel), entry.get('workspace') or '.',
                      model['harness'], config=config)
    runner = FallbackHarness(session)
    plan = runner.fallback_plan(session)
    state = ProviderAvailability(state_path_for(root))
    rows = []
    for index, spec in enumerate((plan['primary'], *plan['fallbacks'])):
        accounts = [('primary', None)]
        if spec['harness'] == 'agy':
            _, steps = runner.agy_routes(session, spec['model'], spec.get('provider'),
                                         allow_routes=spec.get('provider') != 'gemini-api')
            accounts = [(account['id'] if account else 'primary', account) for _, _, account in steps]
        for account_id, account in accounts:
            backend, provider = spec['harness'], spec.get('provider')
            effective = runner.backend_session(session, backend).config
            if index:
                effective = candidate_config(effective, backend, spec)
            domain = availability_domain(backend, spec['model'], provider,
                                         account=account_id if account else None, cfg=effective)
            auth_domain = gateway_auth_domain(backend, provider, effective)
            quota, auth, _, family = _route_scope(backend, domain, auth_domain)
            cooling = state.cooldown(backend, domain=domain, auth_domain=auth_domain)
            until = max(cooling.get('until', 0), cooling.get('probe_until', 0)) if cooling else 0
            rows.append({'model': spec, 'account': account_id if backend == 'agy' else None,
                         'quota_domain': quota, 'auth_domain': auth, 'quota_family': family,
                         'cooldown': {'state': 'cooling' if cooling else 'ready',
                                      'code': cooling.get('code') if cooling else None,
                                      'reason': cooling.get('reason') if cooling else None,
                                      'remaining_seconds': max(0, round(until - time.time(), 3)) if cooling else 0}})
    return {'source': plan['source'], 'isolated': plan['isolated'], 'candidates': rows}


def chat_example(command, harness):
    return command + (' --harness mock' if harness not in ('mock', 'dsh', 'claude') else '') + ' --once ping'
