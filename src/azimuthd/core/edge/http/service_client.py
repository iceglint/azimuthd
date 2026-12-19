"""One resilient HTTP client for background services; no database/IM drivers."""
from azimuthd.tools.process.environment import env_value
from azimuthd.core.edge.ports import paths
from azimuthd.core.edge.ports.task_wire import canonical_task_path
import json
import os
from pathlib import Path
import time
import urllib.error
import urllib.parse
import urllib.request

from azimuthd.core.authority.identity.service_auth import configured_credential

DEFAULT_CONFIG = str(paths.resolve_cortex_config_path())


def api_base_url(config_path=DEFAULT_CONFIG):
    try:
        cfg = json.loads(Path(config_path).read_text())
    except FileNotFoundError:
        cfg = {}
    return cfg.get('api_base_url', 'http://127.0.0.1:18184')


class DeliveryMismatch(RuntimeError):
    """A desired business message has no matching confirmed Core receipt."""


class ServiceClient:
    def __init__(self, service, *, config_path=DEFAULT_CONFIG, api_url=None, credential=None,
                 credential_header='X-Azimuth-Service'):
        self.service = service
        self.config_path = config_path
        self.api_url = api_url
        self.credential = credential
        self.credential_header = credential_header

    def request(self, method, path, payload=None, *, timeout=360):
        path = canonical_task_path(path)
        cfg = json.loads(Path(self.config_path).read_text()) if not (self.api_url and self.credential) else {}
        credential = self.credential or configured_credential(cfg, self.service)
        base = (self.api_url or cfg.get('api_base_url', 'http://127.0.0.1:18184')).rstrip('/')
        raw = json.dumps(payload, ensure_ascii=False).encode() if payload is not None else None
        deadline = time.monotonic() + timeout
        opener = urllib.request.build_opener(urllib.request.ProxyHandler({}))
        while True:
            req = urllib.request.Request(base + path, data=raw, method=method,
                headers={self.credential_header: credential, 'Content-Type': 'application/json'})
            if env_value('AZIMUTH_TASK_HTTP_PROXY') == 'managed':
                proxy = os.environ.get('http_proxy') or os.environ.get('HTTP_PROXY')
                if not proxy:
                    raise RuntimeError('native managed proxy is unavailable')
                parsed = urllib.parse.urlsplit(proxy)
                req.set_proxy(parsed.netloc, parsed.scheme)
            try:
                with opener.open(req, timeout=max(.001, deadline-time.monotonic())) as response:
                    return json.load(response)
            except urllib.error.HTTPError as exc:
                detail = exc.read().decode(errors='replace')
                if exc.code not in (502, 503, 504) or time.monotonic() >= deadline:
                    raise RuntimeError(f'Core {path}: HTTP {exc.code}: {detail}') from exc
            except (urllib.error.URLError, TimeoutError, OSError):
                if time.monotonic() >= deadline:
                    raise
            time.sleep(min(1, max(0, deadline-time.monotonic())))

    def send(self, *, request_key, parts, target=None, mode='display', timeout=360, **extra):
        payload = dict(request_key=request_key, parts=parts, mode=mode, **extra)
        if target is not None:
            payload['target'] = target
        return self.request('POST', '/v1/send', payload, timeout=timeout)

    def wait(self, delivery_id, *, timeout=360):
        deadline = time.monotonic()+timeout
        while True:
            row = self.request('GET', '/v1/status/'+delivery_id, timeout=max(.001, deadline-time.monotonic()))
            if row['state'] == 'delivered':
                return row
            if row['state'] == 'delivery_failed':
                raise RuntimeError('Core delivery failed: '+str(row.get('error')))
            if time.monotonic() >= deadline:
                raise TimeoutError('Core delivery pending: '+delivery_id)
            time.sleep(min(.5, max(0, deadline-time.monotonic())))

    def lookup(self, request_key):
        from urllib.parse import urlencode
        return self.request('GET','/v1/service/deliveries?'+urlencode({'request_key':request_key}))['delivery']

    @staticmethod
    def message_id(delivery):
        for part in delivery.get('receipts',[]):
            receipt=part.get('receipt') or {}
            stamp=receipt.get('ts') or (receipt.get('messages') or [{}])[0].get('ts')
            if stamp:return stamp
        return None

    def dispatch(self, **payload):
        return self.request('POST', '/v1/service/sessions/dispatch', payload)

    def status(self, session_id, *, request_key=None):
        from urllib.parse import quote, urlencode
        suffix = '?'+urlencode({'request_key':request_key}) if request_key else ''
        return self.request('GET', '/v1/service/sessions/'+quote(session_id, safe='')+'/status'+suffix)

    def interrupt(self, session_id, *, expected_turn_id, request_key):
        from urllib.parse import quote
        return self.request('POST', '/v1/service/sessions/'+quote(session_id, safe='')+'/interrupt',
                            dict(expected_turn_id=expected_turn_id, request_key=request_key))
