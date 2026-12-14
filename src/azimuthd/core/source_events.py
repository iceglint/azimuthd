"""Project native input onto the unified router without changing Inbox ownership."""
from __future__ import annotations

import math
import time

from .contracts import Target


def admit(store, session_id, source_key, parts, *, source, event_type, scope,
          event_id=None, subject=None, payload=None, public_payload=None,
          occurred_at=None, kind='user', legacy_kind=None, **input_options):
    from .events import InboxInput, publish

    with store.tx():
        # These sources already had a durable native operation ledger: the
        # Inbox UNIQUE(session_id, kind, source_key) row. Reuse pre-cutover
        # rows and never fan out their replay as newly received events.
        old = store.db.execute(
            'SELECT item_id FROM inbox WHERE session_id=? AND kind IN (?,?) AND source_key=? '
            'ORDER BY created,rowid LIMIT 1',
            (session_id, kind, legacy_kind or kind, source_key),
        ).fetchone()
        if old:
            return old[0]
        receipt = publish(
            store, source=source, event_id=event_id or source_key, type=event_type,
            subject=subject or scope.channel, payload=payload or {}, scope=scope,
            public_payload=public_payload, occurred_at=occurred_at,
            # Direct producers keep the original Inbox operation identity.
            # Once all consumers settle, that original row still absorbs a
            # transport replay, so this receipt needs no independent retry window.
            retry_until=time.time(),
            direct=InboxInput(session_id=session_id, source_key=source_key, kind=kind,
                              parts=tuple(parts), **input_options),
        )
        return receipt['item_id']


def native_timestamp(value):
    try:
        stamp = float(value)
    except (TypeError, ValueError, OverflowError):
        return None
    return stamp if math.isfinite(stamp) else None


def ingress_event(target, key, kind, *, actor=None, source_context=None):
    """Recognize only trusted native ingress/vetted delivery identities."""
    from .platform_registry import behavior
    return behavior(target.platform, 'ingress_event', target, key, kind,
                    actor=actor, source_context=source_context)


def admit_ingress(store, session_id, key, parts, *, target, actor=None, kind='user',
                  source_context=None, **options):
    details = ingress_event(target, key, kind, actor=actor, source_context=source_context)
    args = dict(target=target, actor=actor, kind=kind, source_context=source_context, **options)
    if details:
        return admit(store, session_id, key, parts, **details, **args)
    return store.ingest(session_id, key, parts, **args)
