"""Host one-shot structured inference without a task lease or workspace tools."""
import asyncio
import json
import os
from pathlib import Path
import shutil
import tempfile

from azimuthd.core.edge.ports import paths
from azimuthd.core.edge.ports.contracts import CortexError, Session, Target
from azimuthd.harnesses.common import availability as providers
from azimuthd.harnesses.common.credential_binder import CredentialBinder, active_key, attempt_configs, fast_endpoint, open_session, scoped
from azimuthd.harnesses.dsh.dsh_provider import DEFAULT_DSH_MODEL, configured_key_file, provider, route_provider


def _copy_login(source, dest):
    if source.is_file():
        dest.parent.mkdir(parents=True, exist_ok=True)
        shutil.copyfile(source, dest)
        dest.chmod(0o600)


async def run_account_structured(*, backend, cfg, target, purpose, work, env, prompt,
                                 system_prompt='', schema=None, model=None, executable=None,
                                 timeout=100, effort='low'):
    """Managed branch of structured callers; transport lifetime is the lease lifetime."""
    candidates = attempt_configs(cfg, backend, purpose=purpose)
    if not candidates[0].get('account'):
        return None
    deadline = asyncio.get_running_loop().time() + float(timeout)
    first_error = None

    async def closed():
        # The native one-shot runners close/reap their subprocesses before return.
        return None

    for candidate in candidates:
        ident = candidate['account']
        session = Session(f'{purpose}:{target.channel}', target, str(work), backend, config=candidate)
        try:
            if not CredentialBinder(candidate, backend).accounts.read().get(ident):
                raise CortexError('local_credentials_missing', 'The model account is not registered.', category='configuration')
            async with open_session(session, deadline=deadline, stop_writer=closed, purpose=purpose) as active:
                remaining = deadline - asyncio.get_running_loop().time()
                if remaining <= 0:
                    raise CortexError('turn_timeout', category='harness')
                projected = active.config
                transport_env = {**env, 'HOME': str(work)}
                if backend == 'codex':
                    config_overrides = {'cli_auth_credentials_store': 'file'}
                    from azimuthd.harnesses.common.provider_runtime import ProviderRelay, codex_overrides, endpoint_for
                    from contextlib import AsyncExitStack
                    if home := projected.get('codex_home'):
                        transport_env['CODEX_HOME'] = home
                    async with AsyncExitStack() as stack:
                        from azimuthd.harnesses.common.providers import RUNTIME_KEY, selected
                        if choice := selected(projected, backend):
                            relay = ProviderRelay(endpoint_for(projected, backend, os.environ, choice))
                            url = await relay.start()
                            stack.push_async_callback(relay.close)
                            transport_env[RUNTIME_KEY] = relay.token
                            config_overrides.update(codex_overrides(projected, choice, url, transport_env))
                        elif key := active_key(projected, backend, os.environ):
                            if projected.get('provider') not in (None, 'openai', 'codex'):
                                raise CortexError('invalid_provider_auth', category='configuration')
                            transport_env[RUNTIME_KEY] = key
                            config_overrides.update(codex_overrides(projected, None, None, transport_env))
                        parsed, _ = await providers.run_codex_ephemeral_json(
                            codex_executable=executable or paths.resolve_codex_executable(projected),
                            native_state=work / 'native', cwd=work, env=transport_env, model=model,
                            system_prompt=system_prompt, prompt=prompt, schema=schema, effort=effort,
                            attempt_timeout=remaining, config_overrides=config_overrides)
                elif backend == 'agy':
                    parsed = await providers.run_agy_structured(
                        prompt, system_prompt=system_prompt, model=model, schema=schema,
                        executable=executable or paths.resolve_agy_executable(projected),
                        env={**transport_env, 'HOME': projected['agy_home']}, temp_root=work,
                        timeout=remaining, no_tools=True)
                elif backend == 'dsh':
                    explicit_url = (fast_endpoint(projected, ident)
                                    if purpose == 'fast_role' and scoped(projected) else None)
                    spec = provider(route_provider(projected), projected)
                    if not (key := active_key(projected, backend, CredentialBinder(projected, backend).env)):
                        raise CortexError('local_credentials_missing', 'The model API key is not ready.', category='configuration')
                    transport_env[spec.api_key_env] = key
                    parsed = await providers.run_dsh_structured(
                        prompt, system_prompt=system_prompt, schema=schema, model=model or DEFAULT_DSH_MODEL,
                        executable=executable or paths.resolve_dsh_executable(projected), dsh_home=str(work / 'dsh'),
                        dsh_provider=spec.name, provider_config=projected, env=transport_env,
                        temp_root=work, timeout=remaining, allow_host_defaults=False, explicit_base_url=explicit_url,
                        temporary_native_home=True)
                else:
                    raise CortexError('unknown_harness', backend, category='configuration')
                return parsed
        except (ValueError, OSError) as exc:
            first_error = first_error or CortexError('local_credentials_missing', str(exc), category='configuration')
        except CortexError as exc:
            from azimuthd.harnesses.common.errors import classify_harness_error
            if exc.uncertain or (exc.code != 'account_busy' and classify_harness_error(exc).kind not in {
                    'local_credentials_missing', 'auth_failed', 'quota_exhausted'}):
                raise
            first_error = first_error or exc
    raise first_error or CortexError('local_credentials_missing', category='configuration')


def structured_runner(backend, chosen, settings):
    transport_env = {**os.environ, **settings["environment"]}
    # Native calls inherit transport and locale, not task leases or unrelated credentials.
    portable = ("PATH", "LANG", "LC_ALL", "SSL_CERT_FILE", "SSL_CERT_DIR", "REQUESTS_CA_BUNDLE",
                "HTTPS_PROXY", "HTTP_PROXY", "ALL_PROXY", "NO_PROXY",
                "https_proxy", "http_proxy", "all_proxy", "no_proxy")
    env = {k: transport_env[k] for k in portable if k in transport_env}

    async def call(system, prompt):
        with tempfile.TemporaryDirectory(prefix="azimuth-structured-") as base:
            work = Path(base)
            async with asyncio.timeout(120):
                managed = await run_account_structured(backend=backend, cfg=settings,
                    target=Target('cli', 'host-structured'), purpose='structured',
                    work=work, env=env, prompt=prompt, system_prompt=system, model=chosen,
                    executable=settings.get('executable'), timeout=100)
                if managed is not None:
                    return json.dumps(managed, ensure_ascii=False)
                if backend == "dsh":
                    spec = provider(route_provider(settings), settings)
                    provider_env = {**env, **{k: transport_env[k] for k in (spec.api_key_env, spec.base_url_env)
                                               if k and k in transport_env}}
                    provider_env["HOME"] = base
                    if spec.base_url_env and (url := settings.get(spec.base_url_config)):
                        provider_env[spec.base_url_env] = url
                    parsed = await providers.run_dsh_structured(
                        prompt, system_prompt=system, model=chosen or DEFAULT_DSH_MODEL,
                        executable=settings.get("executable") or paths.resolve_dsh_executable(settings),
                        dsh_home=str(work / "dsh"), dsh_provider=spec.name, provider_config=settings,
                        api_key_file=configured_key_file(spec, settings) or spec.default_key_file,
                        env=provider_env, temp_root=base, timeout=100, temporary_native_home=True)
                elif backend == "agy":
                    _copy_login(paths.resolve_agy_cli_dir(settings) / "antigravity-oauth-token",
                                work / ".gemini/antigravity-cli/antigravity-oauth-token")
                    parsed = await providers.run_agy_structured(
                        prompt, system_prompt=system, model=chosen,
                        executable=settings.get("executable") or paths.resolve_agy_executable(settings),
                        env={**env, "HOME": base, "XDG_CONFIG_HOME": str(work / "config")},
                        temp_root=base, timeout=100, no_tools=True, temporary_native_home=True)
                else:
                    from azimuthd.harnesses.common.custom_provider import codex_custom_overrides, codex_route_provider, definition, upstream_model_id
                    home = work / "codex"
                    name = codex_route_provider(settings)
                    codex_env = {**env, "HOME": base, "CODEX_HOME": str(home)}
                    route = definition(name, settings)
                    changes = {}
                    if route is not None:
                        from azimuthd.core.runtime.turns.environment import load_env_value
                        from azimuthd.harnesses.common.custom_provider import resolve_credentials
                        key_env, key, _ = resolve_credentials(route, transport_env, load_env_value)
                        if not key:
                            raise ValueError("missing credential for selected Codex provider")
                        changes = codex_custom_overrides(settings, transport_env)
                        codex_env[key_env] = key
                    elif name not in (None, "openai", "codex"):
                        raise ValueError("unknown Codex provider")
                    elif key := (transport_env.get("CODEX_API_KEY") or transport_env.get("OPENAI_API_KEY")):
                        # Codex's file-backed API-key login works in app-server
                        # too. Use exactly one explicit key, never a second
                        # environment key or the account login alongside it.
                        home.mkdir(mode=0o700)
                        auth = home / "auth.json"
                        auth.write_text(json.dumps({"auth_mode": "apikey", "OPENAI_API_KEY": key}), encoding="utf-8")
                        auth.chmod(0o600)
                    else:
                        _copy_login(paths.resolve_codex_home(settings) / "auth.json", home / "auth.json")
                    parsed, _ = await providers.run_codex_ephemeral_json(
                        codex_executable=settings.get("executable") or paths.resolve_codex_executable(settings),
                        native_state=home, cwd=work, env=codex_env, model=upstream_model_id(chosen, name) or None,
                        system_prompt=system, prompt=prompt, attempt_timeout=100, config_overrides=changes)
        return json.dumps(parsed, ensure_ascii=False)
    return call
