"""Optional task-free QQ classification and progress summaries."""
import asyncio
import os
from pathlib import Path
import shutil
import tempfile


class FastUnavailable(ValueError):
    pass


def _checked(root, spec):
    from azimuthd.core.model_roles import fallback_policy
    try:
        policy = fallback_policy(root, spec)
    except ValueError as exc:
        raise FastUnavailable('QQ fast fallback policy is invalid') from exc
    return {**spec, 'fallbacks': policy['fallbacks']}


def public_provider_access(route, provider):
    """Only an explicit, provider-specific grant on this trusted group route."""
    from azimuthd.core.surface_harness import base_url

    grant = (route.get('fast_provider_access') or {}).get(provider)
    if not isinstance(grant, dict) or not (grant.get('api_key_file') and grant.get('base_url')):
        return None
    path = Path(grant['api_key_file'])
    if not path.is_absolute() or path.resolve() != path or not path.is_file():
        return None
    return str(path), base_url(grant['base_url'])


async def call(*, prompt, system_prompt, schema, timeout=8.0, role=None, root=None, route=None,
               state_path=None, work_root=None, env=None, allow_trailing_data=False):
    """Try only the explicitly configured role/chain, in disposable native state."""
    if not role:
        raise FastUnavailable('QQ fast role is not configured')
    from azimuthd.core.surface_harness import DEFAULT_EXECUTABLES, run_codex_ephemeral_json, run_agy_structured, run_dsh_structured, run_deepseek_http_structured
    from azimuthd.core.surface_harness import link_ephemeral_agy_home

    route, root = route or {}, root or {}
    # The selected chain is already projected (and possibly reordered) by
    # configured(). Recheck it at the executor without replacing it with an
    # unprojected host override; direct callers with no local list use root policy.
    policy_root = {k: v for k, v in root.items() if k != 'model_fallbacks'} if 'fallbacks' in role else root
    role = _checked(policy_root, role)
    public = route.get('scope') == 'public' or route.get('access') == 'public'
    parent = Path(work_root or (Path(state_path).parent / 'qq-fast' if state_path else
                                Path(root.get('state_dir') or tempfile.gettempdir()) / 'qq-fast'))
    parent.mkdir(parents=True, exist_ok=True)
    original = dict(os.environ if env is None else env)
    safe = {k: v for k, v in original.items() if not k.startswith(('AZIMUTH_', 'CORTEX_', 'STATION_', 'QQ_AGENT_'))}
    if public:
        safe = {k: v for k, v in safe.items() if k in ('PATH', 'LANG', 'LC_ALL', 'SSL_CERT_FILE')}
    with tempfile.TemporaryDirectory(prefix='structured-', dir=parent) as directory:
        work = Path(directory)
        (work / 'home').mkdir()
        safe.update(HOME=str(work / 'home'), TMPDIR=str(work), XDG_CONFIG_HOME=str(work / 'config'),
                    XDG_DATA_HOME=str(work / 'data'), CODEX_HOME=str(work / 'codex-home'))
        loop = asyncio.get_running_loop()
        deadline = loop.time() + timeout
        candidates = [role, *([] if role.get('no_fallback') else role.get('fallbacks', []))]
        for index, spec in enumerate(candidates):
            remaining = deadline - loop.time()
            if remaining <= 0:
                break
            attempt = remaining / (len(candidates) - index)
            backend = spec['harness']
            model = spec['model'] if spec['model'] != 'default' else None
            executable = spec.get('executable') or root.get(backend + '_executable') or DEFAULT_EXECUTABLES.get(backend)
            shared = dict(system_prompt=system_prompt, schema=schema, env=safe)
            if model:
                shared['model'] = model
            try:
                async with asyncio.timeout(attempt):
                    if backend == 'codex':
                        source = (route.get('codex_home') if public else route.get('codex_home')
                                  or original.get('CODEX_HOME') or str(Path.home() / '.codex'))
                        if not source:
                            continue
                        home = Path(safe['CODEX_HOME'])
                        home.mkdir(mode=0o700, exist_ok=True)
                        for name in ('auth.json', 'config.toml'):
                            origin = Path(source) / name
                            if origin.is_file() and (not public or origin.resolve().is_relative_to(Path(source))):
                                shutil.copyfile(origin, home / name)
                        overrides = {'model_provider': spec['provider']} if spec.get('provider') else {}
                        if public:
                            # Do not ask the OS credential store for a missing group login.
                            overrides['cli_auth_credentials_store'] = 'file'
                            if not (home / 'auth.json').is_file():
                                import tomllib
                                conf = home / 'config.toml'
                                settings = tomllib.loads(conf.read_text()) if conf.is_file() else {}
                                name = spec.get('provider') or settings.get('model_provider')
                                provider = (settings.get('model_providers') or {}).get(name, {})
                                if not provider.get('experimental_bearer_token'):
                                    continue
                        shared.setdefault('model', None)
                        parsed, _ = await run_codex_ephemeral_json(
                            codex_executable=executable or 'codex', native_state=work / 'native',
                            cwd=work, prompt=prompt, effort=spec.get('effort') or 'low',
                            attempt_timeout=attempt, config_overrides=overrides, **shared)
                    elif backend == 'agy':
                        source = route.get('agy_home') or (route.get('configuration') or {}).get('agy', {}).get('home')
                        if public and not source:
                            continue
                        if public:
                            # Never link a public group's credential back into another login domain.
                            names = ('antigravity-oauth-token', 'jetski_state.pbtxt', 'installation_id')
                            base = Path(source)
                            auth = base if (base / names[0]).is_file() else base / '.gemini' / 'antigravity-cli'
                            dest = Path(safe['HOME']) / '.gemini' / 'antigravity-cli'
                            dest.mkdir(mode=0o700, parents=True, exist_ok=True)
                            for name in names:
                                origin = auth / name
                                if origin.is_file() and origin.resolve().is_relative_to(base):
                                    shutil.copyfile(origin, dest / name)
                            if not (dest / names[0]).is_file():
                                continue
                        else:
                            link_ephemeral_agy_home(safe['HOME'], source or original.get('HOME'))
                        parsed = await run_agy_structured(prompt, executable=executable, cwd=str(work),
                                                                 timeout=attempt, temp_root=work, **shared)
                    elif backend == 'dsh':
                        from azimuthd.core.surface_harness import DEFAULT_DSH_PROVIDER, DSH_PROVIDERS
                        provider = spec.get('provider') or DEFAULT_DSH_PROVIDER
                        options = root
                        scoped = {}
                        key_file = root.get('dsh_api_key_file')
                        if public:
                            grant = public_provider_access(route, provider)
                            if grant is None:
                                continue
                            key_file, endpoint = grant
                            scoped = dict(allow_host_defaults=False, explicit_base_url=endpoint)
                            options = {}
                            if provider not in DSH_PROVIDERS:
                                # Protocol and key label come from the authorization itself,
                                # never the host registry's credential or endpoint fields.
                                key_env = route['fast_provider_access'][provider].get('api_key_env', 'DSH_API_KEY')
                                options = {'custom_providers': {provider: {
                                    'wire_api': 'openai-completions', 'api_key_env': key_env,
                                }}}
                        parsed = await run_dsh_structured(
                            prompt, executable=executable, dsh_home=str(work / 'dsh-home'),
                            api_key_file=key_file, dsh_provider=spec.get('provider'),
                            provider_config=options, cwd=str(work), timeout=attempt, temp_root=work,
                            **scoped, **shared)
                    elif backend == 'deepseek_http':
                        key_file = root.get('deepseek_api_key_file') or root.get('dsh_api_key_file')
                        scoped = {}
                        if public:
                            grant = public_provider_access(route, 'deepseek-official')
                            if grant is None:
                                continue
                            key_file, endpoint = grant
                            scoped = dict(base_url=endpoint)
                        parsed = await run_deepseek_http_structured(
                            prompt, api_key_file=key_file, timeout=attempt,
                            allow_trailing_data=allow_trailing_data, **scoped, **shared)
                    else:
                        continue
                    if isinstance(parsed, dict):
                        return parsed
            except Exception:
                # Never expose provider errors (which can contain prompts/credentials) to QQ.
                continue
    raise FastUnavailable('QQ fast role unavailable')


def configured(route, root=None):
    """Prefer the group's native subscription within its declared fast chain."""
    from azimuthd.core.model_roles import role_spec
    route = route or {}
    roles = route.get('model_roles') or (root or {}).get('model_roles') or {}
    if 'fast' not in roles:
        return None
    config = {**(root or {}), 'model_roles': roles}
    try:
        spec = _checked(config, role_spec(config, 'fast'))
    except ValueError:
        return None
    model = route.get('model')
    preferred = ((model.get('harness') if isinstance(model, dict) else None)
                 or route.get('harness') or route.get('preferred_harness') or route.get('agent'))
    if spec.get('no_fallback') or not spec.get('fallbacks') or spec['harness'] == preferred:
        return spec
    chain = [{k: v for k, v in spec.items() if k != 'fallbacks'}, *spec['fallbacks']]
    for index, candidate in enumerate(chain[1:], 1):
        if candidate['harness'] == preferred:
            return {**candidate, 'fallbacks': chain[:index] + chain[index + 1:]}
    return spec
