"""Host one-shot structured inference without a task lease or workspace tools."""
import asyncio
import json
import os
from pathlib import Path
import shutil
import tempfile

from azimuthd.core import paths
from azimuthd.harnesses import availability as providers
from azimuthd.harnesses.dsh_provider import (
    DEFAULT_DSH_MODEL, configured_key_file, provider, route_provider,
)


def _copy_login(source, dest):
    if source.is_file():
        dest.parent.mkdir(parents=True, exist_ok=True)
        shutil.copyfile(source, dest)
        dest.chmod(0o600)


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
                        env=provider_env, temp_root=base, timeout=100)
                elif backend == "agy":
                    _copy_login(paths.resolve_agy_cli_dir(settings) / "antigravity-oauth-token",
                                work / ".gemini/antigravity-cli/antigravity-oauth-token")
                    parsed = await providers.run_agy_structured(
                        prompt, system_prompt=system, model=chosen,
                        executable=settings.get("executable") or paths.resolve_agy_executable(settings),
                        env={**env, "HOME": base, "XDG_CONFIG_HOME": str(work / "config")},
                        temp_root=base, timeout=100, no_tools=True)
                else:
                    from azimuthd.harnesses.custom_provider import (
                        codex_custom_overrides, codex_route_provider, definition, upstream_model_id,
                    )
                    home = work / "codex"
                    name = codex_route_provider(settings)
                    codex_env = {**env, "HOME": base, "CODEX_HOME": str(home)}
                    route = definition(name, settings)
                    changes = {}
                    if route is not None:
                        from azimuthd.core.runtime.environment import load_env_value
                        from azimuthd.harnesses.custom_provider import resolve_credentials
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
