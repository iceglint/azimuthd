"""Single update policy shared by CLI, scheduler and IM."""
from dataclasses import dataclass, fields
import json
import math
import os
from pathlib import Path
import re
from urllib.parse import urlsplit

from azimuthd.tools.process.atomic_config import write_json
from azimuthd.tools.process.config_guard import config_lock
from azimuthd.core.host.lifecycle.onboarding import config_path, runtime_paths

SCOPES = ('stable', 'minor', 'patch')
RESTART = ('idle', 'manual')
PROFILE = re.compile(r'[A-Za-z0-9][A-Za-z0-9_.-]*\Z')
UNIT = re.compile(r'[A-Za-z0-9_][A-Za-z0-9_:@.-]*\.service\Z')
WRITE_FIELDS = {'enabled', 'notify', 'check_interval_hours', 'scope', 'restart_policy', 'sync_dsh_plugin'}


def registry(value, *, origin=False):
    if not isinstance(value, str) or any(c.isspace() or c == '\\' for c in value):
        raise ValueError('expected an HTTP(S) registry URL')
    u = urlsplit(value)
    if (u.scheme not in ('http', 'https') or not u.hostname or u.username is not None or
            u.query or u.fragment or (origin and u.path not in ('', '/'))):
        raise ValueError('expected an HTTP(S) registry URL without credentials, query or fragment')
    _ = u.port
    return value.rstrip('/')


@dataclass(frozen=True)
class Policy:
    enabled: bool = False
    notify: bool = True
    scope: str = 'stable'
    check_interval_hours: float = 6
    notify_cache_hours: float = 24
    sync_dsh_plugin: bool = True
    dsh_profiles: str | list[str] = 'auto'
    restart_policy: str = 'idle'
    restart_command: list[str] | None = None
    systemd_units: list[str] | None = None
    pypi_index_url: str | None = None
    npm_registry_url: str | None = None

    @classmethod
    def parse(cls, raw=False):
        if type(raw) is bool:
            return cls(enabled=raw)
        if raw == 'notify':
            return cls()
        if not isinstance(raw, dict) or raw.keys() - {f.name for f in fields(cls)}:
            raise ValueError('auto_update must be a boolean, "notify", or an object with known fields')
        p = cls(**raw)
        for key in ('enabled', 'notify', 'sync_dsh_plugin'):
            if type(getattr(p, key)) is not bool:
                raise ValueError(f'{key} must be boolean')
        if p.scope not in SCOPES or p.restart_policy not in RESTART:
            raise ValueError('invalid update scope or restart_policy')
        for key in ('check_interval_hours', 'notify_cache_hours'):
            value = getattr(p, key)
            if type(value) not in (int, float) or not math.isfinite(value) or value < 1 or (
                    key == 'check_interval_hours' and value > 168):
                raise ValueError(f'invalid {key} (check_interval_hours must be 1..168)')
        for value, pattern, optional in ((p.dsh_profiles, PROFILE, False), (p.systemd_units, UNIT, True),
                                         (p.restart_command, None, True)):
            if (optional and value is None) or (not optional and value == 'auto'):
                continue
            if not isinstance(value, list) or (pattern is None and not value) or any(
                not isinstance(item, str) or not item.strip() or '\x00' in item or
                (pattern and not pattern.fullmatch(item)) for item in value
            ):
                raise ValueError('invalid dsh_profiles, systemd_units, or restart_command')
        if p.restart_command and Path(p.restart_command[0]).name in {'supervisorctl', 'supervisord'}:
            raise ValueError('shared Supervisor is not an update target')
        if p.systemd_units and any('supervisor' in u.lower() for u in p.systemd_units):
            raise ValueError('shared Supervisor is not an update target')
        if p.pypi_index_url is not None:
            registry(p.pypi_index_url)
        if p.npm_registry_url is not None:
            registry(p.npm_registry_url, origin=True)
        return p

    @property
    def pypi(self):
        url = registry(os.environ.get('AZIMUTHD_PYPI_URL') or self.pypi_index_url or 'https://pypi.org')
        for suffix in ('/simple', '/pypi/azimuthd/json'):
            if url.endswith(suffix):
                url = url[:-len(suffix)]
                break
        return url + '/pypi/azimuthd/json', url + '/simple'

    @property
    def npm(self):
        return registry(os.environ.get('AZIMUTHD_NPM_REGISTRY_URL') or self.npm_registry_url or
                        'https://registry.npmjs.org', origin=True)


def no_check():
    return os.environ.get('AZIMUTHD_NO_UPDATE_CHECK') == '1'


def no_install():
    return os.environ.get('AZIMUTHD_NO_AUTO_UPDATE') == '1' or os.environ.get('CI', '').lower() == 'true'


def read(path):
    cfg = json.loads(path.read_text())
    if not isinstance(cfg, dict):
        raise ValueError('expected configuration object')
    return cfg


@dataclass(frozen=True)
class Context:
    path: Path
    raw: dict
    policy: Policy
    state: Path
    db: Path

    @classmethod
    def load(cls, explicit=None):
        path = config_path(explicit)
        raw = read(path)
        state, _, _ = runtime_paths(path, raw)
        if raw.get('state_dir'):
            state = (path.parent / raw['state_dir']).resolve()
        db = path.parent / (raw.get('db_path') or raw.get('db') or state / 'core.sqlite3')
        return cls(path, raw, Policy.parse(raw.get('auto_update', False)), state, db)


def change(path, edits):
    if edits.keys() - WRITE_FIELDS:
        raise ValueError('unsupported update configuration edit')
    with config_lock(path):
        cfg = read(path)
        current = cfg.get('auto_update', False)
        parsed = Policy.parse(current)
        values = dict(current) if isinstance(current, dict) else {'enabled': parsed.enabled}
        values.update(edits)
        Policy.parse(values)
        cfg['auto_update'] = values
        write_json(path, cfg, mode=0o600)
    return Context.load(path)
