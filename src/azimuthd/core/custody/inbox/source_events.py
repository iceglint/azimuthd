"""Project native input onto the unified router without changing Inbox ownership."""
from __future__ import annotations

import math

from azimuthd.core.edge.ports.contracts import Target


def admit(store, session_id, source_key, parts, **fact):
    return store.admit_source_event(session_id, source_key, parts, **fact)


def native_timestamp(value):
    try:
        stamp = float(value)
    except (TypeError, ValueError, OverflowError):
        return None
    return stamp if math.isfinite(stamp) else None


def ingress_event(target, key, kind, *, actor=None, source_context=None):
    """Recognize only trusted native ingress/vetted delivery identities."""
    from azimuthd.core.edge.ports.platform_registry import behavior
    return behavior(target.platform, 'ingress_event', target, key, kind,
                    actor=actor, source_context=source_context)


def admit_ingress(store, session_id, key, parts, *, target, actor=None, kind='user',
                  source_context=None, **options):
    details = ingress_event(target, key, kind, actor=actor, source_context=source_context)
    args = dict(target=target, actor=actor, kind=kind, source_context=source_context, **options)
    if details:
        return admit(store, session_id, key, parts, **details, **args)
    return store.ingest(session_id, key, parts, **args)
