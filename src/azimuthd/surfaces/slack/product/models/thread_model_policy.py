"""Compatibility for older callers completing an in-memory model selection.

Historical policy files are imported only by the legacy route migration command. This
module neither opens them nor stores new thread bindings.
"""
from azimuthd.core.policy.models.surface_harness import default_agy_model
from azimuthd.core.policy.models.surface_harness import DEFAULT_DSH_MODEL


def complete(cfg, route):
    result = dict(route)
    backend = result['backend']
    default = (cfg.get('model') if backend == 'codex' else
               DEFAULT_DSH_MODEL if backend == 'dsh' else default_agy_model(cfg))
    result.setdefault('model', default or 'default')
    if backend == 'codex' and cfg.get('effort'):
        result.setdefault('effort', cfg['effort'])
    return result
