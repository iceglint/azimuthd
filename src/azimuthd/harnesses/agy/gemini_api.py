"""AGY Gemini API routes: reuse the configured credential and network route."""
from azimuthd.harnesses.common.execution import scoped_credentials
from azimuthd.core.edge.ports import paths
import asyncio
import json
import os
from pathlib import Path
import re
import secrets
import subprocess
import sys


from azimuthd.harnesses.agy.agy_accounts import gemini_api_home
from azimuthd.harnesses.common.custom_provider import ensure_direct_no_proxy

DEFAULT_CONFIG = str(paths.setting('CORTEX_GEMINI_CONFIG', str(paths.config_dir() / 'llm-config.yaml')))
PROVIDER = 'gemini-api'
SUFFIX = '-api'
DEFAULT_CATALOG_TIMEOUT = 30
UPSTREAM = 'https://generativelanguage.googleapis.com'
# The AGY transport uses generation and model discovery, not project/file
# administration. Inline multimodal input uses the same generation endpoints.
MODEL_PATH = re.compile(r'/v1(?:beta)?/models(?:/[A-Za-z0-9_.-]+)?')
GENERATE_PATH = re.compile(
    r'/v1(?:beta)?/models/[A-Za-z0-9_.-]+:(?:generateContent|streamGenerateContent|countTokens)')


def provider_config(cfg):
    path = Path(cfg.get('gemini_api_config', DEFAULT_CONFIG))
    if not path.exists():
        return {}
    raw = path.read_bytes()
    try:
        config = json.loads(raw)
    except (ValueError, UnicodeError):
        # Preserve legacy safe YAML semantics without retaining PyYAML in
        # every worker. Return only Google fields and never log parser output.
        conversion = subprocess.run(
            [sys.executable, '-c',
             'import json,sys,yaml; c=yaml.safe_load(sys.stdin.buffer) or {}; '
             'g=c.get("providers",{}).get("google",{}); '
             'print(json.dumps({k:g[k] for k in ("api_key","proxy") if k in g}))'],
            input=raw, stdout=subprocess.PIPE, stderr=subprocess.DEVNULL, check=False)
        if conversion.returncode:
            raise ValueError('invalid Gemini provider configuration')
        return json.loads(conversion.stdout)
    return (config or {}).get('providers', {}).get('google', {})


def api_key(cfg):
    key = (cfg.get('environment') or {}).get('GEMINI_API_KEY') or os.environ.get('GEMINI_API_KEY')
    if not key:
        key = provider_config(cfg).get('api_key')
    if not key:
        raise ValueError('missing GEMINI_API_KEY')
    return key


def upstream_proxy(cfg):
    env = cfg.get('environment') or {}
    proxy = cfg.get('gemini_api_proxy')
    if proxy is None:
        proxy = env.get('https_proxy') or env.get('HTTPS_PROXY')
    return provider_config(cfg).get('proxy') if proxy is None else proxy


def catalog(cfg):
    """Sync entrypoint shared by threaded Core and legacy catalog consumers."""
    timeout = float(cfg.get('gemini_catalog_timeout', DEFAULT_CATALOG_TIMEOUT))
    return asyncio.run(_catalog(api_key(cfg), upstream_proxy(cfg), timeout))


async def _catalog(key, proxy, timeout):
    import httpx

    choices, cursor = {}, None
    # The previous socket timeout restarted for each resolved IP and page.
    # Keep its 30-second intent as a configurable whole-directory deadline.
    async with asyncio.timeout(timeout):
        async with httpx.AsyncClient(proxy=proxy or None, trust_env=proxy is None,
                                     timeout=timeout) as client:
            while True:
                response = await client.get(UPSTREAM + '/v1beta/models',
                    params={'pageToken': cursor} if cursor else {}, headers={'x-goog-api-key': key})
                response.raise_for_status()
                data = response.json()
                for item in data.get('models', []):
                    name = item['name'].removeprefix('models/')
                    if name.startswith('gemini-') and 'generateContent' in item.get('supportedGenerationMethods', []):
                        choice = name + SUFFIX
                        choices[choice] = {'backend': 'agy', 'model': choice, 'provider': PROVIDER,
                                           'thinking': bool(item.get('thinking')),
                                           'display_name': item.get('displayName', name) + ' (API计费)'}
                cursor = data.get('nextPageToken')
                if not cursor:
                    return choices


def native_model(model):
    if not model or not model.endswith(SUFFIX) or not model.removesuffix(SUFFIX):
        raise ValueError('invalid Gemini API model route')
    return model.removesuffix(SUFFIX)


def legacy_settings(model):
    return {'modelProvider': 'gemini', 'customModelsConfig': {'customModels': {
        model: {'modelName': 'gemini-api://' + native_model(model), 'label': model + ' (API计费)'}}}}


def stream_json_command(command, model):
    return [command[0], '--settings', json.dumps(legacy_settings(model)), *command[1:]]


class GeminiApiRelay:
    """Loopback-only AGY transport; the upstream key never reaches AGY."""

    def __init__(self, cfg):
        self._key = api_key(cfg)
        self._proxy = upstream_proxy(cfg)
        self._token = secrets.token_urlsafe(32)
        self._runner = None
        self._client = None
        self.base_url = None

    async def start(self):
        import httpx
        from azimuthd.harnesses.common.loopback_http import LoopbackHTTP

        self._runner = LoopbackHTTP(self._handle)
        try:
            self._client = httpx.AsyncClient(proxy=self._proxy or None, trust_env=self._proxy is None,
                                             follow_redirects=False,
                                             timeout=httpx.Timeout(180, connect=30))
            port = await self._runner.start()
            self.base_url = f'http://127.0.0.1:{port}'
        except BaseException:
            await self.close()
            raise

    async def close(self):
        runner, self._runner = self._runner, None
        client, self._client = self._client, None
        self.base_url = None
        try:
            if runner is not None:
                await runner.close()
        finally:
            if client is not None:
                await client.aclose()

    def child_environment(self, cfg, env):
        if not self.base_url:
            raise RuntimeError('Gemini API relay is not listening')
        home = gemini_api_home(cfg.get('agy_home') or env.get('HOME') or Path.home(),
                               public=scoped_credentials(cfg), cfg=cfg)
        child = {key: value for key, value in env.items()
                 if key not in {'GEMINI_API_KEY', 'GOOGLE_API_KEY'} and self._key not in value}
        child.update(HOME=str(home), GEMINI_API_KEY=self._token, GOOGLE_GEMINI_BASE_URL=self.base_url)
        ensure_direct_no_proxy(child, self.base_url)
        return child

    async def _handle(self, request):
        import httpx
        from azimuthd.harnesses.common.loopback_http import HTTPError

        tokens = [value for key, value in request.headers if key == 'x-goog-api-key']
        tokens.extend(value for key, value in request.query if key == 'key')
        if not tokens or not all(secrets.compare_digest(token.encode(), self._token.encode()) for token in tokens):
            raise HTTPError(401)
        path = request.path
        if not ((request.method == 'GET' and MODEL_PATH.fullmatch(path))
                or (request.method == 'POST' and GENERATE_PATH.fullmatch(path))):
            raise HTTPError(404)
        incoming = dict(reversed(request.headers))
        headers = {name: incoming[name] for name in ('content-type', 'accept', 'content-encoding')
                   if name in incoming}
        headers['x-goog-api-key'] = self._key
        query = [(key, value) for key, value in request.query if key.lower() != 'key']
        try:
            async with self._client.stream(request.method, UPSTREAM + path, params=query, headers=headers,
                                           content=request.body() if request.has_body else None) as upstream:
                outgoing = [(name, upstream.headers[name]) for name in (
                    'Content-Type', 'Cache-Control', 'Retry-After') if name in upstream.headers]
                await request.respond(upstream.status_code, outgoing)
                async for chunk in upstream.aiter_bytes():
                    await request.write(chunk)
        except httpx.TimeoutException:
            raise HTTPError(504) from None
        except httpx.HTTPError:
            raise HTTPError(502) from None
