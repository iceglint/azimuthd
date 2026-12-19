"""Authenticate local service identities; only the Grant compiler delegates authority."""
from collections.abc import Mapping
from dataclasses import dataclass
import hmac
from ipaddress import ip_address
from pathlib import Path
import re
from types import MappingProxyType


def service_table(config, *, mutable=False):
    """Canonical local service declarations (host configuration only)."""
    if mutable:
        return config.setdefault('services', {})
    services = config.get('services')
    return services if isinstance(services, Mapping) else {}


def registered_service(config, name):
    """Return the current enabled registration, never an authority decision."""
    if not isinstance(name, str) or not re.fullmatch(r'[A-Za-z0-9_.-]+', name):
        raise PermissionError('invalid_service_identity')
    spec = service_table(config).get(name)
    if not isinstance(spec, Mapping) or spec.get('enabled', True) is not True:
        raise PermissionError('companion_service_unavailable')
    return spec


def service_credential(headers):
    return headers.get('x-azimuth-service')


def _credential(spec):
    path = spec.get('credential_file')
    secret = Path(path).read_text(encoding='utf-8').strip() if path else spec.get('credential')
    return secret.encode() if isinstance(secret, str) and secret else b''


def configured_credential(config, name):
    try:
        credential = _credential(registered_service(config, name))
    except (PermissionError, OSError, TypeError, ValueError):
        credential = b''
    if not credential:
        raise ValueError('missing Azimuthd service credential: ' + name)
    return credential.decode()


@dataclass(frozen=True)
class ServiceIdentity:
    name: str
    config: Mapping


class ServiceAuth:
    def __init__(self, config):
        self.config = config

    def authenticate(self, credential, host):
        try:
            local = isinstance(host, str) and ip_address(host).is_loopback
        except ValueError:
            local = False
        if not local:
            raise PermissionError('companion_requires_local_transport')
        if not isinstance(credential, str) or not credential:
            raise PermissionError('companion_credential_required')
        supplied = credential.encode()
        match = None
        for name in service_table(self.config):
            try:
                spec = registered_service(self.config, name)
                expected = _credential(spec)
            except (PermissionError, OSError, TypeError, ValueError):
                continue
            if expected and hmac.compare_digest(expected, supplied):
                if match is not None:
                    raise PermissionError('companion_credential_ambiguous')
                match = ServiceIdentity(name, MappingProxyType({
                    key: value for key, value in spec.items()
                    if key not in {'credential', 'credential_file', 'delegate', 'enabled', 'operations'}
                }))
        if match is None:
            raise PermissionError('companion_credential_unknown')
        return match
