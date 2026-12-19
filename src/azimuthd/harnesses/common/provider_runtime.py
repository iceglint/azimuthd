"""Adapt the normalized provider to native launch without persisting secrets."""
from __future__ import annotations

from azimuthd.harnesses.common.execution import scoped_credentials
import hmac
import os
import secrets
import ssl

import httpx

from azimuthd.harnesses.common.auth_accounts import KEYS
from azimuthd.harnesses.common.credential_binder import active_key
from azimuthd.harnesses.common.loopback_http import HTTPError, LoopbackHTTP, forwarded
from azimuthd.harnesses.common.providers import HEADER_ENV, PROTOCOLS, RUNTIME_KEY, resolve, selected


def endpoint_for(cfg, harness, env, choice=None, *, route_key=None):
    choice = choice or selected(cfg, harness)
    if not choice:
        return None
    _, entry = choice
    return resolve(cfg, entry, PROTOCOLS[harness], env, route_key=route_key or active_key(cfg, harness, env))


def codex_env(cfg, env):
    if selected(cfg, 'codex'):
        return env  # The launch adapter supplies the local transport credential.
    key = active_key(cfg, 'codex', env)
    if key:
        env.update({RUNTIME_KEY: key, 'AZIMUTH_OFFICIAL_CODEX_ACCOUNT': '1'})
    elif cfg.get('_credential_account') or scoped_credentials(cfg):
        for name in KEYS['codex']:
            env.pop(name, None)
    elif env.get('OPENAI_API_KEY'):
        # Codex does not treat OPENAI_API_KEY alone as a login. For a private
        # ambient API credential, supply the native provider env_key explicitly.
        from azimuthd.harnesses.common.auth_accounts import key_value
        from azimuthd.harnesses.common.providers import normalize_url
        env.update({RUNTIME_KEY: key_value(env['OPENAI_API_KEY'].encode()), 'AZIMUTH_OFFICIAL_CODEX_ACCOUNT': '1'})
        if base := env.get('OPENAI_BASE_URL'):
            env['AZIMUTH_CODEX_API_ENDPOINT'] = normalize_url(base, 'openai-responses')
    return env


def codex_overrides(cfg, choice, gateway_url, env):
    from azimuthd.harnesses.common.custom_provider import upstream_model_id
    name = choice[0] if choice else 'azimuth-account'
    if choice and not gateway_url:
        raise ValueError('unified Codex provider requires its local transport')
    base = gateway_url or env.get('AZIMUTH_CODEX_API_ENDPOINT') or 'https://api.openai.com/v1'
    prefix = f'model_providers.{name}.'
    exclude = [*cfg.get('codex_overrides', {}).get('shell_environment_policy.exclude', ()), RUNTIME_KEY, 'OPENAI_API_KEY']
    return {
        'model_provider': name,
        prefix + 'name': name,
        prefix + 'base_url': base,
        prefix + 'wire_api': 'responses',
        prefix + 'requires_openai_auth': False,
        prefix + 'env_key': RUNTIME_KEY,
        'shell_environment_policy.exclude': list(dict.fromkeys(exclude)),
        **({'model': upstream_model_id(cfg['model'], name)} if cfg.get('model') not in (None, 'default') else {}),
    }


class ProviderRelay:
    """Use native bearer login locally; send the configured auth only upstream.

    Some native clients require a bearer value even for a keyless upstream.
    This transport adapter reuses the existing loopback HTTP implementation.
    Every request is authenticated, restricted to model endpoints, and never
    redirected with credentials. The relay lives only as long as its Harness.
    """
    ROUTES = {
        'openai-responses': {('GET', '/models'), ('POST', '/responses'), ('POST', '/responses/compact')},
        'openai-completions': {('GET', '/models'), ('POST', '/chat/completions')},
        'anthropic-messages': {('GET', '/v1/models'), ('POST', '/v1/messages'),
                               ('POST', '/v1/messages/count_tokens')},
    }

    def __init__(self, endpoint):
        self.endpoint = endpoint
        self.token = secrets.token_urlsafe(32)
        self.server = LoopbackHTTP(self.handle)
        self.client = None

    async def start(self):
        verify = ssl.create_default_context(cafile=self.endpoint.ca) if self.endpoint.ca else True
        self.client = httpx.AsyncClient(trust_env=not self.endpoint.direct, verify=verify,
            timeout=httpx.Timeout(None, connect=15), follow_redirects=False)
        try:
            return f'http://127.0.0.1:{await self.server.start()}'
        except BaseException:
            await self.close()
            raise

    async def close(self):
        try:
            await self.server.close()
        finally:
            if self.client:
                await self.client.aclose()

    async def handle(self, request):
        if (request.method, request.path) not in self.ROUTES[self.endpoint.protocol]:
            raise HTTPError(404)
        incoming = dict(request.headers)
        if not hmac.compare_digest(incoming.get('authorization', '').encode(), ('Bearer ' + self.token).encode()):
            raise HTTPError(401)
        headers = httpx.Headers(forwarded(request.headers))
        for name in ('authorization', 'x-api-key', 'cookie'):
            headers.pop(name, None)
        defaults = self.endpoint.request_headers()
        if 'anthropic-version' in headers and not any(k.lower() == 'anthropic-version' for k in self.endpoint.headers):
            defaults.pop('anthropic-version', None)
        headers.update(defaults)
        try:
            async with self.client.stream(request.method, self.endpoint.base_url + request.path,
                    params=request.query, headers=headers,
                    content=request.body() if request.has_body else None) as response:
                # Upstream diagnostics can echo credentials. Return the status
                # but not that body, redirects or authentication challenges.
                if not response.is_success:
                    raise HTTPError(response.status_code if response.is_error else 502)
                out = [(k, v) for k, v in forwarded(response.headers.multi_items())
                       if k.lower() not in ('set-cookie', 'location', 'www-authenticate')]
                await request.respond(response.status_code, out)
                async for chunk in response.aiter_raw():
                    await request.write(chunk)
        except httpx.HTTPError:
            raise HTTPError(502) from None


def source_environment(cfg):
    return {**os.environ, **(cfg.get('environment') or {})}


def strip_gateway_sources(env, choice):
    _, entry = choice
    if name := entry.get('api_key_env'):
        env.pop(name, None)
    for value in entry.get('headers', {}).values():
        if ref := HEADER_ENV.fullmatch(value):
            env.pop(ref[1], None)
