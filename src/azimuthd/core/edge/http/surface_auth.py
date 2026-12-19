"""Local credential for the cross-process Surface interface."""
import hmac
import os
from pathlib import Path
import stat
from urllib.parse import urlsplit

from azimuthd.core.edge.http.admin_auth import is_loopback, token
from azimuthd.tools.process.config_guard import check_file

HEADER = 'X-Azimuth-Surface'


def credential_config(config):
    path = config.get('surface_token_file')
    if not path and config.get('state_dir'):
        path = Path(config['state_dir']) / 'surface.token'
    return {'admin_token_file': path} if path else {}


def provision(config):
    from azimuthd.core.events.bus.registration import ensure_credential

    path = credential_config(config).get('admin_token_file')
    if path:
        ensure_credential(Path(path), os.geteuid())


def headers(config, base_url):
    host = urlsplit(base_url).hostname or ''
    if not is_loopback(host) and host != 'localhost':
        raise ValueError('Surface credentials are only sent to a local Core endpoint')
    value = surface_token(config)
    return {HEADER: value} if value else {}


def authorized(config, supplied):
    if not supplied:
        return False
    try:
        expected = surface_token(config)
    except (OSError, ValueError):
        return False
    return bool(expected) and hmac.compare_digest(expected.encode(), supplied.encode())


def surface_token(config):
    credential = credential_config(config)
    path = credential.get('admin_token_file')
    if path and stat.S_IMODE(check_file(path, os.geteuid()).st_mode) != 0o600:
        raise PermissionError('surface token file must have mode 0600')
    return token(credential)
