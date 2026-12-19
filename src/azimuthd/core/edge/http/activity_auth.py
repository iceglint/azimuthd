"""Local service identity for transient activity reads, not a Task API lease."""
from pathlib import Path
from urllib.parse import urlsplit

from azimuthd.core.edge.http.admin_auth import is_loopback, token

HEADER = 'X-Azimuth-Activity'


def credential_config(config):
    path = config.get('activity_token_file')
    if not path and config.get('state_dir'):
        path = Path(config['state_dir']) / 'activity.token'
    return {'admin_token_file': path} if path else {}


def provision(config):
    from azimuthd.core.events.bus.registration import ensure_credential
    import os
    path = credential_config(config).get('admin_token_file')
    if path:
        ensure_credential(Path(path), os.geteuid())


def headers(config, base_url):
    if not is_loopback(urlsplit(base_url).hostname or '') and urlsplit(base_url).hostname != 'localhost':
        raise ValueError('Activity credentials are only sent to a local Core endpoint')
    value = token(credential_config(config))
    return {HEADER: value} if value else {}


def authorized(config, supplied):
    import hmac
    if not supplied:
        return False
    try:
        expected = token(credential_config(config))
    except (OSError, ValueError):
        return False
    return bool(expected) and hmac.compare_digest(expected.encode(), supplied.encode())
