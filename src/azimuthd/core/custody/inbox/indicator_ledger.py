"""Durable activity indicator intents backed by the existing Core ledger."""
import json
import time

from azimuthd.core.runtime.sessions.store import LIVE_INBOX_STATES, dumps, without_busy_wait


class IndicatorLedger:
    def __init__(self, store, source):
        self.store = store
        self.source = source

    def watch(self,item_id):
        if not item_id:return
        # Ingress may return the same durable item on source redelivery. A
        # duplicate notification is not a new UI lifecycle.
        if self._watch_candidates(item_id).fetchone():
            with self.store.tx():
                row=self._watch_candidates(item_id).fetchone()
                if row:
                    if row['settled_at'] is not None:
                        self.store.db.execute("DELETE FROM imports WHERE source=? AND kind='indicator' AND source_id=?",(self.source,item_id))
                    self.store.db.execute("INSERT OR IGNORE INTO imports VALUES(?,'indicator',?,'{}')",(self.source,item_id))
                    if row['watched_at'] is None or row['settled_at'] is not None:
                        self.receipt(item_id, watched_at=time.time())

    def _watch_candidates(self, item_id=None):
        if item_id is None:
            restriction=f"i.state IN {LIVE_INBOX_STATES}"
            args=(self.source,)
        else:
            restriction='i.item_id=?'
            args=(self.source,item_id)
        # An active requeue or a newer turn may legitimately reuse an item ID.
        # Otherwise a durable settlement covers this input, not just this PID.
        return self.store.db.execute(f"""
            SELECT item_id,session_id,watched_at,settled_at
            FROM (
                SELECT i.item_id,i.session_id,i.state,t.started,m.source_id AS intent_id,
                       json_extract(i.source_context,'$.indicator.watched_at') AS watched_at,
                       json_extract(i.source_context,'$.indicator.settled_at') AS settled_at
                FROM inbox i LEFT JOIN imports m
                  ON m.source=? AND m.kind='indicator' AND m.source_id=i.item_id
                LEFT JOIN turns t ON t.turn_id=i.turn_id
                WHERE {restriction}
            )
            WHERE (settled_at IS NULL OR started>settled_at
                   OR state IN ('preparing','queued','staged','processing'))
              AND (intent_id IS NULL OR watched_at IS NULL OR settled_at IS NOT NULL)
            """,args)

    def receipt(self,item_id,**values):
        row=self.store.db.execute('SELECT source_context FROM inbox WHERE item_id=?',(item_id,)).fetchone()
        if row is None:return
        context=json.loads(row[0] or '{}')
        receipt=dict(context.get('indicator',{}))
        # Source platform/expected outcome are already in the authoritative
        # input and delivery records; retain only watch/confirmation timestamps.
        receipt.pop('platform',None);receipt.pop('outcome',None)
        if 'watched_at' in values:receipt.pop('settled_at',None)
        context['indicator']={**receipt,**values}
        self.store.db.execute('UPDATE inbox SET source_context=? WHERE item_id=?',(dumps(context),item_id))

    def recoverable(self):
        spawned={r[0] for r in self.store.db.execute(
            "SELECT json_extract(control,'$.result.data.item_id') FROM imports m JOIN inbox i ON m.source_id=i.item_id WHERE m.source=? AND m.kind='indicator' AND i.control IS NOT NULL",
            (self.source,)).fetchall() if r[0]}
        return [row for row in self._watch_candidates().fetchall() if row['item_id'] not in spawned]

    def pending(self):
        return self.store.db.execute(
            "SELECT source_id FROM imports WHERE source=? AND kind='indicator'", (self.source,)
        ).fetchall()

    def load(self, item_id):
        return self.store.db.execute(
            "SELECT dest_id FROM imports WHERE source=? AND kind='indicator' AND source_id=?",
            (self.source, item_id),
        ).fetchone()

    def input(self, item_id):
        return self.store.db.execute('SELECT * FROM inbox WHERE item_id=?', (item_id,)).fetchone()

    def _delete(self, item_id):
        self.store.db.execute(
            "DELETE FROM imports WHERE source=? AND kind='indicator' AND source_id=?",
            (self.source, item_id),
        )

    def discard(self, item_id):
        with without_busy_wait(self.store.db):
            self._delete(item_id)

    def save(self, item_id, value):
        with without_busy_wait(self.store.db):
            self.store.db.execute(
                "UPDATE imports SET dest_id=? WHERE source=? AND kind='indicator' AND source_id=?",
                (dumps(value), self.source, item_id),
            )

    def absorb(self, item_id, child_id, value):
        if dup := self.load(child_id):
            child = json.loads(dup['dest_id'])
            if isinstance(child.get('active'), list):
                value['active'] = list(dict.fromkeys([*value.get('active', []), *child['active']]))
            if not value.get('confirmed') and child.get('confirmed'):
                value['confirmed'] = child['confirmed']
            with without_busy_wait(self.store.db), self.store.tx():
                self.save(item_id, value)
                self._delete(child_id)

    def settle(self, item_id):
        with without_busy_wait(self.store.db), self.store.tx():
            self.receipt(item_id, settled_at=time.time())
            self.store.resolved('indicator:'+item_id,
                {'functional_check':'terminal_reaction_confirmed','result':'passed'})
            self._delete(item_id)

    def subturn_delivery(self, row):
        return self.store.db.execute(
            "SELECT state FROM deliveries WHERE source_session=? AND request_key LIKE ? ORDER BY created DESC LIMIT 1",
            (row['session_id'], f"subturn-final:{row['turn_id']}:%"),
        ).fetchone()

    def spawn_delivery(self, row, spawn_sid):
        return self.store.db.execute(
            "SELECT state FROM deliveries WHERE (source_session=? AND request_key=?) OR "
            "(source_session=? AND request_key LIKE 'thread-runtime:%') ORDER BY created DESC LIMIT 1",
            (row['session_id'], 'control:'+row['item_id'], spawn_sid),
        ).fetchone()

    def final_delivery(self, row, explicit_id):
        return self.store.db.execute(
            'SELECT state FROM deliveries WHERE (source_session=? AND request_key IN (?,?,?)) '
            'OR delivery_id=? ORDER BY created DESC LIMIT 1',
            (row['session_id'],'turn:'+str(row['turn_id']),'control:'+row['item_id'],
             'compat-final:'+row['item_id'],explicit_id or ''),
        ).fetchone()
