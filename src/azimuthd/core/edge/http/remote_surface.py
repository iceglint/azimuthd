"""Delivery bridge and transient notification hub for remote surfaces."""
from __future__ import annotations

import asyncio
import json
import time
from contextlib import asynccontextmanager
from dataclasses import asdict

from azimuthd.core.edge.ports.contracts import CortexError


class SurfaceBroker:
    def __init__(self, store, delivery):
        self.store, self.delivery = store, delivery
        self.subscribers = {}

    @asynccontextmanager
    async def subscribe(self, surface, instance):
        queue = asyncio.Queue(maxsize=1)
        key = (surface, instance)
        self.subscribers.setdefault(key, set()).add(queue)
        # Offline retries can be far in the future. Wake them when a surface reconnects.
        self.store.db.execute("UPDATE deliveries SET due=? WHERE state='retrying' AND json_extract(target,'$.platform')='surface' "
                              "AND json_extract(target,'$.channel')=? AND json_extract(error,'$.code') IN ('surface_offline','surface_pending')",
                              (time.time(), surface))
        self.delivery.wake.set()
        try:
            yield queue
        finally:
            self.subscribers[key].discard(queue)
            if not self.subscribers[key]:
                del self.subscribers[key]

    def publish(self, target, event):
        row = self.store.db.execute("SELECT surface_instance_id FROM native_leases WHERE owner_kind='surface_attach' "
                                    "AND surface=? AND native_session_id=? AND expires>?",
                                    (target.channel, target.thread, time.time())).fetchone()
        queues = self.subscribers.get((target.channel, row['surface_instance_id']), ()) if row else ()
        for queue in tuple(queues):
            if not queue.full():
                queue.put_nowait(event)
        return bool(queues)


class RemoteSurfaceProvider:
    def __init__(self, store, broker):
        self.store, self.broker = store, broker

    async def inspect(self, target, part, key, receipt):
        delivery_id, ordinal = key.rsplit(':', 1)
        row = self.store.db.execute('SELECT state,receipt FROM delivery_parts WHERE delivery_id=? AND ordinal=?',
                                    (delivery_id, int(ordinal))).fetchone()
        if row and row['state'] == 'delivered':
            return json.loads(row['receipt'])
        return None

    async def close(self):
        pass

    async def history_view(self, session, **options):
        from azimuthd.core.edge.ports.surface_history import history
        return await history(self.store, session, **options)

    async def send(self, target, part, key, receipt, checkpoint):
        delivery_id, ordinal = key.rsplit(':', 1)
        # Delivery has validated the target, payload and live policy at this point.
        # Persist eligibility before exposing the part through the reconnect scan.
        checkpoint({**receipt, 'surface_ready': True})
        event = {'event': 'outbox_delivery', 'data': {'native_session_id': target.thread,
                 'delivery_id': delivery_id, 'ordinal': int(ordinal), 'part': asdict(part)}}
        online = self.broker.publish(target, event)
        # The plugin confirms after its native flush. The durable part remains
        # retryable and is replayed with the same key until that confirmation.
        raise CortexError('surface_pending' if online else 'surface_offline', category='delivery', retryable=True)
