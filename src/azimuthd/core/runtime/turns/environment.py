from __future__ import annotations

from collections.abc import Mapping
import os
from pathlib import Path

from azimuthd.tools.process.environment import env_value, is_control_plane_environment, legacy_env_name
from azimuthd.core.edge.ports import paths

# Retain secret filtering for historical host environment variable names.
LEGACY_SECRET_ENV_PREFIXES = ('QQ_AGENT_',)


def current_host_environment() -> dict[str, str]:
    """Return a detached snapshot of the Controller's host environment."""

    return dict(os.environ)


def inherited_host_environment(
    overrides: Mapping[str, str] | None = None,
    *,
    source: Mapping[str, str] | None = None,
) -> dict[str, str]:
    """Build a child environment while preserving the current inheritance policy.

    The first configs migration deliberately keeps full inheritance.  Centralizing
    it here makes the later allow-list change explicit and independently testable.
    """

    environment = dict(source) if source is not None else current_host_environment()
    if overrides is not None:
        environment.update(overrides)
    return environment


SHARED_PYTHON_ENV = paths.resolve_python_env()
SHARED_AGENT_PATH = (
    str(paths.python_bin()),
    str(Path.home() / '.local/bin'),
    '/usr/local/sbin',
    '/usr/local/bin',
    '/usr/sbin',
    '/usr/bin',
    '/sbin',
    '/bin',
    '/snap/bin',
)
_SYSTEMD_LEAK_KEYS = frozenset({
    'INVOCATION_ID',
    'JOURNAL_STREAM',
    'SYSTEMD_EXEC_PID',
    'MEMORY_PRESSURE_WATCH',
    'MEMORY_PRESSURE_WRITE',
    'CORTEX_TOOLS_CGROUP',
    'CORTEX_WORKER_PID',
    'CORTEX_USER_BASH_ENV',
    'CORTEX_TOOL_BASHENV',
    'CORTEX_TOOL_SHELL',
    'CORTEX_EXTERNAL_MEMORY_SUPERVISOR',
})
def _host_paths(key):
    return {item.rstrip('/') for item in env_value(key, '').split(os.pathsep) if item}


def _is_internal_pythonpath(value):
    return value.rstrip('/') in {str(paths.CORTEX_SRC_ROOT), *_host_paths('CORTEX_INTERNAL_PYTHONPATH')}


def _is_retired_venv(value: str) -> bool:
    return value.rstrip('/') in _host_paths('CORTEX_RETIRED_ENV_PREFIXES')


def _is_retired_bin(entry: str) -> bool:
    norm = entry.strip().rstrip('/')
    if not norm.endswith('/bin'):
        return False
    return _is_retired_venv(norm[:-4])


def load_env_value(path, name: str):
    """Read one guarded environment value without logging or persisting it."""
    from azimuthd.core.edge.ports.credentials import credentials
    value = credentials(path).get(name)
    return str(value).strip() or None if value is not None else None


def clean_persisted_environment(raw_env: dict | os._Environ, *, drop_default_path: bool = False) -> dict[str, str]:
    """Strip task tokens, systemd unit leaks, and retired control-plane venv snapshots."""
    cleaned: dict[str, str] = {}
    for raw_k, raw_v in raw_env.items():
        key = str(raw_k)
        val = str(raw_v)
        if is_control_plane_environment(key) or legacy_env_name(key) in _SYSTEMD_LEAK_KEYS:
            continue
        if key == 'VIRTUAL_ENV' and _is_retired_venv(val):
            continue
        if key == 'BASH_ENV' and val.endswith('/cortex-tool-bashenv.sh'):
            continue
        if key == 'SHELL' and val.endswith('/cortex-tool-shell'):
            continue
        if key == 'PYTHONPATH':
            kept = [p for p in val.split(':') if p and not _is_internal_pythonpath(p)]
            if not kept:
                continue
            val = ':'.join(kept)
        elif key == 'PATH':
            parts = [p for p in val.split(':') if p and not _is_retired_bin(p)]
            if drop_default_path and set(parts).issubset(set(SHARED_AGENT_PATH)):
                continue
            if not parts:
                continue
            val = ':'.join(parts)
        cleaned[key] = val
    return cleaned
