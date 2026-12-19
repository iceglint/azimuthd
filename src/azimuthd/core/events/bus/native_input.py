"""Transactional publication of an original native Inbox identity."""
import time
from .routing import InboxInput


def admit(store, session_id, source_key, parts, *, source, event_type, scope,
          event_id=None, subject=None, payload=None, public_payload=None,
          occurred_at=None, kind='user', legacy_kind=None, **input_options):
    from .routing import publish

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
