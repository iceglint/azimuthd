"""Deterministic direct-then-proxy retrieval; independent of model shell settings."""

import sys as _entry_sys
from pathlib import Path as _EntryPath
if __name__=='__main__' and not __package__:
    _entry_sys.path.insert(0,str(_EntryPath(__file__).resolve().parents[4]))
    from azimuthd.core.host.lifecycle.cli_entry import run
    run('azimuthd.surfaces.slack.transport.file_fetching')
import argparse
import json
from pathlib import Path
import time
from urllib.parse import urlsplit
from urllib.request import ProxyHandler

DEFAULTS = {'fallback_proxy': None, 'direct_timeout_seconds': 5}
TRANSPORT_FAILURES = {'download_timeout', 'file_info_timeout', 'network_connection_failed',
                      'network_resolution_failed', 'network_read_failed'}


class FixedProxyHandler(ProxyHandler):
    """An explicit route must not be silently bypassed by the tool shell's NO_PROXY."""
    def proxy_open(self, request, proxy, protocol):
        parsed = urlsplit(proxy)
        host = parsed.hostname
        if ':' in host:
            host = '[' + host + ']'
        port = parsed.port or (443 if parsed.scheme == 'https' else 80)
        request.set_proxy(host + ':' + str(port), parsed.scheme)
        return None


def policy(cfg):
    value = cfg.get('file_fetching', {})
    if not isinstance(value, dict) or set(value) - set(DEFAULTS):
        raise ValueError('invalid file fetching policy')
    result = {**DEFAULTS, **value}
    proxy = result['fallback_proxy']
    if proxy is not None:
        try:
            p = urlsplit(proxy)
            valid = (p.scheme in ('http','https') and p.hostname and not p.username and not p.password
                     and p.path in ('','/') and not p.query and not p.fragment
                     and (p.port is None or 1 <= p.port <= 65535))
        except (ValueError, TypeError):
            valid = False
        if not valid:
            raise ValueError('invalid fallback proxy')
    timeout = result['direct_timeout_seconds']
    if type(timeout) is not int or not 1 <= timeout <= 20:
        raise ValueError('invalid direct timeout')
    return result


def retrieve(operation, settings, stage, history, *, classify, record, clock=time.monotonic,
             sleep=time.sleep, retryable=TRANSPORT_FAILURES):
    """GET-like operations only. Never proxy-fallback permission/limit/rejection errors."""
    routing = policy({'file_fetching': settings.get('file_fetching', {})})
    deadline = clock() + settings['download_timeout_seconds']
    route = 'direct'
    for attempt in range(1, settings['network_attempts'] + 1):
        started = clock()
        remaining = deadline - started
        try:
            if remaining <= 0:
                raise TimeoutError()
            timeout = min(settings['request_timeout_seconds'], remaining)
            if route == 'direct' and routing['fallback_proxy']:
                timeout = min(timeout, routing['direct_timeout_seconds'])
            value = operation(route, routing['fallback_proxy'] if route == 'proxy' else None,
                              timeout, deadline)
        except Exception as exc:
            error = classify(exc, stage)
            item = record(stage, attempt, error, clock() - started)
            item['route'] = route
            history.append(item)
            if attempt >= settings['network_attempts'] or clock() >= deadline:
                raise error from None
            if route == 'direct' and routing['fallback_proxy'] and error.reason in TRANSPORT_FAILURES:
                route = 'proxy'  # Immediate fallback; no repeated direct timeout.
                continue
            if error.reason not in retryable:
                raise error from None
            delay = max(settings['retry_delay_seconds'] * 2 ** (attempt - 1),
                        getattr(error, 'retry_after', 0))
            if clock() + delay >= deadline:
                raise error from None
            item['retry_wait_seconds'] = delay
            sleep(delay)
        else:
            item = record(stage, attempt, elapsed=clock()-started)
            item['route'] = route
            history.append(item)
            return value


def configure(path, proxy, direct_timeout):
    from azimuthd.surfaces.slack.product.ops.incident_config_guard import mutate_guarded_config

    def _mutate(cfg):
        cfg['file_fetching'] = policy({'file_fetching': {
            'fallback_proxy': proxy, 'direct_timeout_seconds': direct_timeout}})

    actual, health = mutate_guarded_config(
        path, _mutate, readback_error='file fetching configuration readback mismatch'
    )
    return {'ok': True, 'saved': True, 'policy': policy(actual), 'configuration_health': health}


def main():
    from azimuthd.surfaces.slack.product.runtime_paths import RUNTIME_ROOT
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--config', default=str(RUNTIME_ROOT/'config.json'))
    parser.add_argument('--proxy')
    parser.add_argument('--direct-timeout', type=int, default=5)
    args = parser.parse_args()
    result = (configure(args.config, args.proxy, args.direct_timeout) if args.proxy else
              {'ok':True,'saved':False,'policy':policy(json.loads(Path(args.config).read_text()))})
    print(json.dumps(result, ensure_ascii=False))


if __name__ == '__main__':
    main()
