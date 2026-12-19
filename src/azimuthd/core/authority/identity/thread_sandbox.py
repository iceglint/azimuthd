"""Pure narrowing for C2C thread bindings; no Router policy decisions."""
from typing import Literal

ThreadSandbox = Literal['read-only', 'workspace-write']
_LEVELS = {'read-only': 0, 'workspace-write': 1, 'danger-full-access': 2}


def effective_sandbox(config):
    mode = config.get('sandbox')
    return 'danger-full-access' if mode is None else mode


def _mode(grant):
    return {'host_unrestricted': 'danger-full-access', 'bwrap_rw': 'workspace-write',
            'bwrap_ro': 'read-only'}[grant.fs.mode]


def spawn_limit(source_grant, target_grant, explicit):
    """The source process may never remove its isolation by spawning."""
    if explicit is not None:
        return explicit
    source, target = _mode(source_grant), _mode(target_grant)
    return source if _LEVELS[source] < _LEVELS[target] else None


def check(source_grant, target_grant, override):
    source, target = _mode(source_grant), _mode(target_grant)
    if override is not None:
        if override not in ('read-only', 'workspace-write'):
            raise ValueError('invalid_thread_sandbox')
        if _LEVELS[override] > _LEVELS[target]:
            raise ValueError('sandbox_widens_target')
    if _LEVELS[override or target] > _LEVELS[source]:
        raise PermissionError('sandbox_widens_source')


def enforce_override(config):
    """A harness/model fallback may tighten a thread limit, never replace it."""
    if limit := config.get('thread_sandbox_override'):
        config['sandbox'] = min(limit, effective_sandbox(config), key=_LEVELS.__getitem__)
        config['approval_policy'] = 'never'
    return config
