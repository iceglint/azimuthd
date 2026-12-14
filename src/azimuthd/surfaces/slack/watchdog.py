"""Standalone recovery hooks, frozen into the installed Core watchdog."""
from pathlib import Path
import json


def units():
    return ('cortex-slack.service',)


def _read_env_token(path, key='SLACK_BOT_TOKEN'):
    if not path:
        return None
    try:
        p = Path(path)
        if not p.is_file():
            return None
        raw = p.read_text(encoding='utf-8', errors='replace')
    except OSError:
        return None
    if raw.lstrip().startswith('{'):
        try:
            parsed = json.loads(raw)
        except ValueError:
            return None
        val = str(parsed.get(key) or '').strip() if isinstance(parsed, dict) else ''
        return val or None
    for raw_line in raw.splitlines():
        line = raw_line.strip()
        if not line or line.startswith('#'):
            continue
        if line.startswith('export '):
            line = line[7:].strip()
        name, sep, value = line.partition('=')
        if sep and name.strip() == key:
            val = value.strip()
            if len(val) >= 2 and val[0] == val[-1] and val[0] in ("'", '"'):
                val = val[1:-1]
            return val or None
    return None


def watchdog_health(config):
    budget = config.get('watchdog_slack_disconnect_seconds', 180)
    return [('cortex-slack.service', 'slack-health.json',
             lambda health: not health.get('failed_loops') and (health.get('socket_connected') is not False
                          or (health.get('socket_disconnected_seconds') or 0) < budget))]


def out_of_band_alert(config, text, thread_ts):
    """Send a zero-Cortex-dependency Slack Web API message (direct first, proxy fallback)."""
    import json
    import urllib.request
    cred_file = (
        config.get('watchdog_slack_credential_file')
        or config.get('providers', {}).get('slack', {}).get('credential_file')
    )
    token = _read_env_token(cred_file, 'SLACK_BOT_TOKEN')
    channel = config.get('watchdog_alert_channel')
    if not channel and (service := config.get('watchdog_alert_service')):
        channel = (config.get('services', {}).get(service)
                   or config.get('companions', {}).get(service, {})).get('default_target', {}).get('channel')
    if not token or not channel:
        return {'sent': False, 'reason': 'missing_slack_credentials_or_channel'}
    body = {'channel': channel, 'text': text}
    if thread_ts:
        body['thread_ts'] = str(thread_ts)
    encoded = json.dumps(body, ensure_ascii=False).encode('utf-8')
    headers = {
        'Authorization': f'Bearer {token}',
        'Content-Type': 'application/json; charset=utf-8',
    }
    proxy = config.get('watchdog_slack_proxy')
    attempts = [('direct', urllib.request.ProxyHandler({}), 8)]
    if proxy:
        attempts.append(('proxy', urllib.request.ProxyHandler({'https': proxy, 'http': proxy}), 10))
    last_error = None
    for via, handler, timeout in attempts:
        opener = urllib.request.build_opener(handler)
        req = urllib.request.Request('https://slack.com/api/chat.postMessage', data=encoded, headers=headers, method='POST')
        try:
            with opener.open(req, timeout=timeout) as resp:
                payload = json.loads(resp.read().decode('utf-8'))
            if payload.get('ok'):
                return {'sent': True, 'ts': payload.get('ts'), 'channel': payload.get('channel') or channel, 'via': via}
            last_error = f"slack_api:{payload.get('error', 'unknown')}"
        except Exception as exc:
            last_error = f'{via}:{type(exc).__name__}:{exc}'
    return {'sent': False, 'reason': last_error or 'unknown_error'}
