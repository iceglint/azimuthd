"""One endpoint declaration, projected into the native Harness protocols."""
from __future__ import annotations

from dataclasses import dataclass, field
from pathlib import Path
import re
import ssl
from urllib.parse import urlsplit, urlunsplit

import httpx

from azimuthd.harnesses.common.auth_accounts import Accounts, CredentialError, ENV, key_value, valid_id

PROTOCOLS = {'codex': 'openai-responses', 'dsh': 'openai-completions',
             'opencode': 'openai-completions', 'claude': 'anthropic-messages'}
AUTH = ('bearer', 'api_key', 'none')
RUNTIME_KEY = 'AZIMUTH_PROVIDER_KEY'
HEADER_ENV = re.compile(r'\{env:([A-Za-z_][A-Za-z0-9_]*)\}')
HEADER = re.compile(r"[!#$%&'*+.^_`|~0-9A-Za-z-]+")
RESERVED_NAMES = {'openai', 'codex', 'deepseek-official', 'volcengine-ark', 'qq', 'slack', 'mock', 'cli', 'google', 'doubao'}
NAME = re.compile(r'[a-z0-9][a-z0-9_-]*')


def normalize_url(value, protocol):
    try:
        url = urlsplit(value)
        if (not isinstance(value, str) or any(c.isspace() for c in value) or '\\' in value
                or url.scheme not in ('http', 'https') or not url.hostname or url.username is not None
                or url.query or url.fragment or '?' in value or '#' in value):
            raise ValueError
        _ = url.port
    except (ValueError, TypeError, AttributeError):
        raise ValueError('provider base URL must be HTTP(S), without userinfo, query or fragment') from None
    path = url.path.rstrip('/')
    if protocol == 'anthropic-messages':
        while path.endswith('/v1'):
            path = path[:-3]
    else:
        # Preserve explicit non-v1 API prefixes, such as /api/v3.
        path = path or '/v1'
    return urlunsplit((url.scheme, url.netloc, path, '', ''))


def validate(name, entry):
    allowed = {'protocols', 'base_url', 'auth', 'api_key_env', 'account', 'headers', 'direct_no_proxy',
               'ca_bundle', 'models'}
    if (not isinstance(name, str) or not NAME.fullmatch(name) or name in RESERVED_NAMES
            or not isinstance(entry, dict) or entry.keys() - allowed):
        raise ValueError('invalid unified provider definition')
    protocols = entry.get('protocols')
    if (not isinstance(protocols, list) or not protocols or not all(p in PROTOCOLS.values() for p in protocols)
            or len(protocols) != len(set(protocols))):
        raise ValueError('provider requires one or more distinct supported protocols')
    for protocol in protocols:
        normalize_url(entry.get('base_url'), protocol)
    auth, source, account = entry.get('auth', 'bearer'), entry.get('api_key_env'), entry.get('account')
    if (auth not in AUTH or (source is not None and (not isinstance(source, str) or not ENV.fullmatch(source)))
            or (account is not None and not valid_id(account)) or (account is not None and source is not None)
            or (auth == 'none' and (source is not None or account is not None))):
        raise ValueError('invalid provider auth or credential reference')
    if type(entry.get('direct_no_proxy', False)) is not bool:
        raise ValueError('provider direct_no_proxy must be boolean')
    ca = entry.get('ca_bundle')
    if ca is not None and (not isinstance(ca, str) or not Path(ca).expanduser().is_absolute()):
        raise ValueError('provider CA bundle must be an absolute file path')
    headers = entry.get('headers', {})
    if not isinstance(headers, dict):
        raise ValueError('invalid provider headers')
    seen = set()
    for key, value in headers.items():
        if (not isinstance(key, str) or not HEADER.fullmatch(key) or key.lower() in seen
                or key.lower() in {'authorization', 'x-api-key', 'proxy-authorization', 'host', 'content-length',
                                   'transfer-encoding', 'connection'}
                or not isinstance(value, str) or not safe_header_value(value)
                or ('{env:' in value and not HEADER_ENV.fullmatch(value))
                or (any(word in key.lower() for word in ('key', 'token', 'secret', 'cookie'))
                    and not HEADER_ENV.fullmatch(value))):
            raise ValueError('invalid provider header; use auth for credentials and {env:VAR} for sensitive headers')
        seen.add(key.lower())
    models = entry.get('models', [])
    if not isinstance(models, list) or any(not isinstance(m, str) or not re.fullmatch(r'[A-Za-z0-9][A-Za-z0-9._:/-]*', m)
                                           for m in models):
        raise ValueError('invalid provider model declaration')
    return entry


def safe_header_value(value):
    return all(32 <= ord(c) < 127 for c in value)


def definitions(cfg):
    entries = cfg.get('providers', {})
    if not isinstance(entries, dict):
        raise ValueError('providers must be an object')
    return {name: validate(name, entry) for name, entry in entries.items()
            if name not in RESERVED_NAMES and isinstance(entry, dict) and 'protocols' in entry}


def selected(cfg, harness, name=None):
    nested = (cfg.get('harnesses') or {}).get(harness) or {}
    name = name or cfg.get('provider') or nested.get('provider')
    if not name or name in RESERVED_NAMES or name not in (cfg.get('providers') or {}):
        return None
    raw = cfg['providers'][name]
    if not isinstance(raw, dict) or 'protocols' not in raw:
        return None
    entry = validate(name, raw)
    if PROTOCOLS.get(harness) not in entry['protocols']:
        raise ValueError('selected provider does not support the Harness protocol')
    return name, entry


def legacy_projection(name, entry):
    """Compatibility view for existing model selectors / DSH provider metadata."""
    validate(name, entry)
    protocols = entry['protocols']
    if not {'openai-completions', 'openai-responses'}.intersection(protocols):
        return None
    return {'wire_api': ['responses' if p == 'openai-responses' else p for p in protocols],
            'base_url': normalize_url(entry['base_url'], 'openai-completions'),
            'api_key_env': RUNTIME_KEY,
            'auth': entry.get('auth', 'bearer'),
            'codex_models': dict.fromkeys(entry.get('models', [])),
            'direct_no_proxy': entry.get('direct_no_proxy', False),
            'unified': True}


@dataclass(frozen=True)
class Endpoint:
    base_url: str
    protocol: str
    auth: str
    key: str | None = field(repr=False)
    headers: dict = field(repr=False)
    direct: bool
    ca: str | None

    def request_headers(self):
        headers = dict(self.headers)
        if self.auth == 'bearer':
            headers['Authorization'] = 'Bearer ' + self.key
        elif self.auth == 'api_key':
            headers['x-api-key'] = self.key
        if self.protocol == 'anthropic-messages':
            headers.setdefault('anthropic-version', '2023-06-01')
        return headers

    def network_environment(self, env):
        from azimuthd.harnesses.common.custom_provider import ensure_direct_no_proxy
        if self.direct:
            ensure_direct_no_proxy(env, self.base_url)
        if self.ca:
            env.update(SSL_CERT_FILE=self.ca, NODE_EXTRA_CA_CERTS=self.ca)
        return env


def resolve(cfg, entry, protocol, env, *, route_key=None):
    auth = entry.get('auth', 'bearer')
    key = None
    if auth != 'none':
        if route_key:
            key = route_key
        elif account := entry.get('account'):
            accounts = Accounts(cfg)
            row = accounts.read().get(account)
            if row is None or row['method'] == 'native':
                raise CredentialError('provider account must reference an API key source')
            key = accounts.read_source(account, row, env)
        elif var := entry.get('api_key_env'):
            key = key_value(str(env.get(var) or '').encode())
        else:
            raise CredentialError('provider needs an account or api_key_env credential reference')
    headers = {}
    for name, value in entry.get('headers', {}).items():
        if ref := HEADER_ENV.fullmatch(value):
            value = env.get(ref[1]) or ''
            if not value or not safe_header_value(value):
                raise ValueError('provider header environment reference is missing or invalid')
        headers[name] = value
    ca = entry.get('ca_bundle')
    if ca:
        ca = str(Path(ca).expanduser())
        try:
            ssl.create_default_context(cafile=ca)
        except (ValueError, OSError):
            raise ValueError('provider CA bundle cannot be loaded') from None
    return Endpoint(normalize_url(entry['base_url'], protocol), protocol, auth, key, headers,
                    entry.get('direct_no_proxy', False), ca)


def probe(endpoint):
    """Explicit read-only request. Never expose URL, body, headers or exceptions."""
    suffix = '/v1/models' if endpoint.protocol == 'anthropic-messages' else '/models'
    try:
        verify = ssl.create_default_context(cafile=endpoint.ca) if endpoint.ca else True
        with httpx.Client(timeout=8, trust_env=not endpoint.direct, verify=verify, follow_redirects=False) as client:
            # Streaming mode checks the endpoint without retaining a response body.
            with client.stream('GET', endpoint.base_url + suffix, headers=endpoint.request_headers()) as response:
                status = response.status_code
        if 200 <= status < 300:
            return {'ok': True, 'detail': f'HTTP {status}: model-list endpoint reachable'}
        hint = {401: 'check key and auth mode', 403: 'check credential permissions',
                404: 'check base URL /v1 prefix and model-list support', 407: 'check proxy authentication'}
        return {'ok': False, 'detail': f'HTTP {status}: ' + hint.get(status, 'check the gateway response')}
    except (OSError, ValueError, httpx.HTTPError) as exc:
        chain = exc
        while chain:
            if isinstance(chain, ssl.SSLError) or 'CERTIFICATE_VERIFY_FAILED' in str(chain):
                return {'ok': False, 'detail': 'TLS verification failed: check the hostname and CA bundle'}
            chain = chain.__cause__
        if isinstance(exc, httpx.ProxyError):
            return {'ok': False, 'detail': 'proxy connection failed: check proxy settings or direct_no_proxy'}
        return {'ok': False, 'detail': 'connection failed: check DNS, TLS, reachability and proxy settings'}
