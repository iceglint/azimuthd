"""Select the existing emergency execution lane for bound repair work."""
from azimuthd.core.edge.ports.paths import setting as deployment_setting


INCIDENT_REPAIR_CHANNELS = frozenset(filter(None, deployment_setting('CORTEX_INCIDENT_REPAIR_CHANNELS', '').split(',')))


def is_incident_repair_session(session) -> bool:
    if session is None:
        return False
    cfg = getattr(session, 'config', None) or {}
    from azimuthd.core.capabilities.plugins.plugin_registry import call
    if cfg.get('incident_repair') or call(None, 'incident_service_session', cfg, default=False):
        return True
    scope = str(cfg.get('execution_scope') or '')
    if scope.startswith('incident:'):
        return True
    sid = str(getattr(session, 'session_id', '') or '')
    if ':execution:incident%3A' in sid or ':execution:incident:' in sid:
        return True
    target = getattr(session, 'target', None)
    if target is not None and getattr(target, 'channel', None) in INCIDENT_REPAIR_CHANNELS:
        return True
    return False
