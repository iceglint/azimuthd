"""Admin HTTP identity, deliberately separate from model task leases."""
import hmac
from ipaddress import ip_address
from pathlib import Path

from azimuthd.tools.process.config_guard import check_file
import os

HEADER = 'X-Azimuth-Admin'
CORE_WRITES = frozenset({'/v1/routes/reload', '/v1/observations/admit'})


def is_loopback(host):
    try:
        return ip_address(host).is_loopback
    except ValueError:
        return False


def token(config):
    path = config.get('admin_token_file')
    if not path:
        return ''
    meta = check_file(path, os.geteuid())
    if meta.st_mode & 0o077:
        raise PermissionError('admin token file must be owner-only')
    value = Path(path).read_text().strip()
    if not value or not value.isascii():
        raise PermissionError('invalid admin token file')
    return value


def headers(config):
    value = token(config)
    return {HEADER: value} if value else {}


def authorized(config, supplied):
    try:
        expected = token(config)
    except OSError:
        return False
    # Legacy installs without an admin file retain their local-only workflow.
    return not config.get('admin_token_file') or hmac.compare_digest(expected.encode(), supplied.encode())
