"""Read-only diagnostics for installed Harnesses and provider configuration."""
import os
import shutil


def diagnose(preferred, cfg, route_data, *, check, add):
    def harness():
        from azimuthd.core.edge.ports.paths import resolve_agy_executable, resolve_codex_executable, resolve_dsh_executable
        resolvers = {'dsh': resolve_dsh_executable, 'codex': resolve_codex_executable, 'agy': resolve_agy_executable}
        if preferred == 'mock':
            return 'built-in mock harness'
        if preferred == 'claude':
            from azimuthd.harnesses.claude.claude_config import claude_command, claude_config
            command = claude_command(claude_config(cfg))
        elif preferred == 'opencode':
            from azimuthd.harnesses.opencode.opencode_profile import executable
            command = executable(cfg)
        elif preferred not in resolvers:
            raise ValueError(f'unsupported harness: {preferred}')
        else:
            spec = (cfg.get('harnesses') or {}).get(preferred) or {}
            command = spec.get('executable') or resolvers[preferred](cfg)
        if not shutil.which(command):
            raise ValueError(f'{preferred} executable is not on PATH or is not executable: {command}')
        return command

    check('harness_executable', harness)
    explicit_model_auth = False
    def dsh_check():
        def dsh_credentials():
            from azimuthd.core.runtime.turns.environment import load_env_value
            from azimuthd.harnesses.dsh.dsh_provider import configured_key_file, provider, route_provider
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

    from azimuthd.harnesses.common.auth_accounts import account_ids
    from azimuthd.harnesses.common.credential_binder import attempt_configs, check_route, check_purposes, scoped
    from azimuthd.harnesses.common.providers import definitions, selected

    if any(isinstance(row, dict) and 'protocols' in row for row in (cfg.get('providers') or {}).values()):
        check('model_providers', lambda: f'{len(definitions(cfg))} unified gateway declarations validated')
    if route_data is not None:
        from azimuthd.core.edge.ports.contracts import Session, Target
        from azimuthd.core.policy.models.model_roles import resolve_effective_model, roles_for_target
        from azimuthd.core.policy.routes.route_view import RouteView
        from azimuthd.core.policy.routes.routes import sync_preferred_agy_account
        view = RouteView.compile(route_data, root=cfg)
        defaults = route_data.get('defaults') or {}
        count = 0
        for platform, channel, route in view.effective_targets():
            spec, _, _ = resolve_effective_model(route_data, platform, channel)
            effective = {**cfg, **defaults, **(defaults.get(platform) or {}), **route, **spec}
            sync_preferred_agy_account(effective, view.session_policy(platform, channel))
            policy = view.session_policy(platform, channel)
            for key in ('account', 'account_pool', 'account_policy'):
                effective.pop(key, None)
                if key in policy:
                    effective[key] = policy[key]
            target = Target(platform, channel)
            effective.update({key: route_data[key] for key in ('default_fallbacks', 'fallback_rules')
                              if key in route_data})
            effective['model_roles'] = roles_for_target(route_data, platform, channel)
            effective['preferred_harness'] = spec['harness']
            if 'fallbacks' in spec:
                effective['model_fallbacks'] = spec['fallbacks']
            if not (account_ids(effective) or effective.get('account_policy') or effective.get('providers') or scoped(effective)):
                continue
            for purpose, result in check_purposes(effective, spec['harness'], target).items():
                count += 1
                add('route_credentials', 'pass' if result['ok'] else 'fail',
                    f"{platform}:{channel} ({purpose}): {result.get('detail', 'local credential check passed')}")
            from azimuthd.harnesses import FallbackHarness
            from azimuthd.harnesses.common.availability import candidate_config
            session = Session('doctor', target, route.get('workspace') or '.', spec['harness'], config=effective)
            runner = FallbackHarness(session)
            try:
                plan = runner.fallback_plan(session)
                configured = (runner.fallback_plan(session, check_capabilities=False)
                              if plan.get('rejected') else plan)
            except (OSError, ValueError):
                count += 1
                add('route_credentials', 'fail', f'{platform}:{channel}: could not plan credential candidates')
                continue
            for rejected in plan.get('rejected', ()):
                add('route_fallback', 'pass', f"{platform}:{channel} ({rejected['harness']}): "
                    f"excluded — {rejected['reason']}")
            for index, candidate in enumerate((configured['primary'], *configured['fallbacks'])):
                harness = candidate['harness']
                try:
                    attempt = runner.backend_session(session, harness).config
                    if index:
                        attempt = candidate_config(attempt, harness, candidate)
                    endpoint = selected(attempt, harness)
                    bound = any(row.get('account') for row in attempt_configs(attempt, harness))
                    if not (bound or endpoint or scoped(attempt)):
                        continue
                    count += 1
                    if harness == preferred and (bound or endpoint):
                        explicit_model_auth = True
                    result = check_route(attempt, harness, target)
                except ValueError as exc:
                    result = {'ok': False, 'detail': str(exc)}
                detail = result.get('detail', 'local credential check passed')
                add('route_credentials', 'pass' if result['ok'] else 'fail',
                    f'{platform}:{channel} ({harness}): {detail}')
        if not count:
            add('route_credentials', 'pass', 'no explicit route credential bindings to check')

    from azimuthd.harnesses.common.custom_provider import cleartext_diagnostics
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

    if preferred == 'dsh' and not explicit_model_auth:
        dsh_check()
    if preferred == 'claude' and not explicit_model_auth:
        def claude_auth():
            from azimuthd.harnesses.claude.claude_config import claude_config, claude_environment, claude_keys, require_claude_auth
            options = claude_config(cfg)
            env = claude_environment(options)
            if claude_keys(env):
                route = 'custom Anthropic-compatible endpoint' if env.get('ANTHROPIC_BASE_URL') else 'Anthropic endpoint'
                return f'{route}: credential source configured (no live API call)'
            require_claude_auth(options, env)
            return 'Claude CLI reports a local login (no live API call)'

        check('claude_auth', claude_auth)


def fallback_facts(root, table, model, platform, channel, *, runtime_spec=None):
    """Use the execution planner without contacting providers or creating a Store."""
    from azimuthd.core.edge.ports.contracts import Session, Target
    from azimuthd.harnesses import FallbackHarness
    from azimuthd.harnesses.common.availability import availability_domain, candidate_config, gateway_auth_domain, _route_scope
    from azimuthd.core.policy.models.model_roles import roles_for_target
    entry = table.route(platform, channel) or table.entries(platform, enabled_only=False).get(channel) or {}
    config = {**{k: v for k, v in root.items() if k not in ('fallbacks', 'model_fallbacks', 'no_fallback')},
              **{k: v for k, v in entry.items() if k not in ('fallbacks', 'model_fallbacks', 'no_fallback')},
            **{k: v for k, v in (runtime_spec or {}).items()
                 if k in ('codex_home', 'codex_executable', 'codex_prefix', 'codex_overrides', 'codex_raw_args',
                          'codex_permission_profile', 'sandbox', 'dsh_public_fence', 'required_features',
                          'turn_grant', 'access')},
              **{k: v for k, v in model.items() if k != 'harness'},
              **{key: table.data[key] for key in ('model_roles', 'default_fallbacks', 'fallback_rules')
                 if key in table.data},
              'preferred_harness': model['harness'],
              'model_roles': roles_for_target(table.data, platform, channel)}
    from azimuthd.core.policy.routes.routes import sync_preferred_agy_account
    policy = table.session_policy(platform, channel)
    sync_preferred_agy_account(config, policy)
    for key in ('account', 'account_pool', 'account_policy'):
        if key in policy:
            config[key] = policy[key]
    if 'fallbacks' in model:
        config['model_fallbacks'] = model['fallbacks']
    if model.get('executable') and model['harness'] == 'codex':
        config['codex_executable'] = model['executable']
        config.pop('codex_prefix', None)
    session = Session('inspect', Target(platform, channel), entry.get('workspace') or '.',
                      model['harness'], config=config)
    runner = FallbackHarness(session)
    plan = runner.fallback_plan(session)
    from azimuthd.core.policy.routes.route_view import account_policy
    from azimuthd.harnesses.common.credential_binder import check_purposes, check_route, ordered_attempts, ranked_accounts
    ordering = account_policy(config.get('account_policy', {}), purpose='main')
    rows = []
    for index, spec in enumerate((plan['primary'], *plan['fallbacks'])):
        backend, provider = spec['harness'], spec.get('provider')
        effective = runner.backend_session(session, backend).config
        if index:
            effective = candidate_config(effective, backend, spec)
        try:
            managed = ranked_accounts(effective, backend)
        except (ValueError, OSError):
            invalid = check_route(effective, backend, session.target)
            rows.append((0, {'model': spec, 'account': None, 'ready': False, 'reason': invalid.get('detail')}))
            continue
        if managed[0][1].get('account'):
            for rank, attempt in managed:
                account_id = attempt['account']
                domain = availability_domain(backend, spec['model'], provider, account=account_id, cfg=attempt)
                quota, auth, _, family = _route_scope(backend, domain, gateway_auth_domain(backend, provider, attempt))
                result = check_route(attempt, backend, session.target, selected_attempt=True)
                rows.append((rank, {'model': spec, 'account': account_id, 'ready': result['ok'],
                             'reason': result.get('detail'), 'quota_domain': quota,
                             'auth_domain': auth, 'quota_family': family}))
            continue
        accounts = [('primary', None)]
        if backend == 'agy':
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
            rows.append((0, {'model': spec, 'account': account_id if backend == 'agy' else None,
                         'quota_domain': quota, 'auth_domain': auth, 'quota_family': family}))
    return {'source': plan['source'], 'isolated': plan['isolated'],
            'candidates': [row for _, row in ordered_attempts(rows, ordering, rank=lambda item: item[0])],
            'rejected': plan.get('rejected', []), 'account_policy': ordering,
            'purpose_checks': check_purposes(config, model['harness'], session.target),
            'account_policy_origins': {key: value for key, value in (entry.get('field_origins') or {}).items()
                                       if key.startswith('account')}}


def chat_example(command, harness):
    return command + (' --harness mock' if harness not in ('mock', 'dsh', 'claude') else '') + ' --once ping'
