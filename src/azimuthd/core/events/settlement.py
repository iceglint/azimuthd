"""Drain committed lifecycle facts and deferred subscription matches."""
import json
import time

from ..contracts import Target
from .routing import _accepted, _binding, _compact, _deliver, publish
from .subscriptions import current_session, domain, routes


def _allowed(store, row):
    context = json.loads(row['source_context']) if row['source_context'] else {}
    if row['actor'] != 'cortex:event':
        if not context.get('event_direct_private'):
            return True
        try:
            target = current_session(store, row['session_id'])
        except KeyError:
            return False
        destination = Target(**json.loads(row['target'])) if row['target'] else target.target
        return not target.config.get('public') and domain(destination) == domain(target.target)
    guard = context['event_guard']
    binding = routes(store, guard)
    if binding:
        manager, target = binding
        private = not manager.config.get('public') and not target.config.get('public') and not target.config.get('semi_public')
        scope = Target(**json.loads(guard['scope'])) if guard['scope'] else None
        scoped = guard['projected'] and scope and all(
            not (s.config.get('public') or (s is target and target.config.get('semi_public')))
            or domain(s.target) == domain(scope) for s in binding)
        if target.target == Target(**guard['target']) and (private or scoped):
            return True
    return False


def authorize_input(store, row):
    """Last check before queue/steer handover, inside the same write lock."""
    if _allowed(store, row):
        return True
    store.db.execute("UPDATE inbox SET state='interrupted',disposition='event_authority_changed',parts='[]' "
                     "WHERE item_id=?", (row['item_id'],))
    store.db.execute("UPDATE event_matches SET state='authority_changed' WHERE item_id=?", (row['item_id'],))
    sub_id = json.loads(row['source_context']).get('event_subscription')
    if sub_id:
        store.db.execute("UPDATE event_subscriptions SET state='paused' WHERE id=? AND state='active'", (sub_id,))
    return False


def scrub_unstarted(store, sid):
    """Avoid launching a worker when all event inputs have lost authority."""
    query = ("SELECT * FROM inbox WHERE session_id=? AND state='queued' "
             "AND turn_id IS NULL AND (actor='cortex:event' OR "
             "json_extract(source_context,'$.event_direct_private')=1)")
    if not any(not _allowed(store, row) for row in store.db.execute(query, (sid,))):
        return
    with store.tx():
        for row in store.db.execute(query, (sid,)).fetchall():
            authorize_input(store, row)


def _native(store, row):
    ancestry = set()
    if row['cause_turn']:
        for (ancestry_json,) in store.db.execute(
                "SELECT json_extract(source_context,'$.event_ancestry') FROM inbox "
                "WHERE turn_id=? AND actor='cortex:event' AND source_context IS NOT NULL", (row['cause_turn'],)):
            if ancestry_json:
                ancestry.update(json.loads(ancestry_json))
    publish(store, source='cortex', event_id=row['event_id'], type=row['type'], subject=row['subject'],
            payload=json.loads(row['payload']), occurred_at=row['captured'], retry_until=row['captured'],
            scope=Target(**json.loads(row['scope'])) if row['scope'] else None,
            _ancestry=ancestry, _captured_at=row['captured'], _subscribers=json.loads(row['subscribers']))
    store.db.execute('DELETE FROM event_native_pending WHERE seq=?', (row['seq'],))


def _deferred(store, row, now):
    sub = store.db.execute('SELECT * FROM event_subscriptions WHERE id=?', (row['subscription'],)).fetchone()
    event = store.db.execute('SELECT * FROM events WHERE source=? AND event_id=?',
                             (row['source'], row['event_id'])).fetchone()
    state, item, due = 'cancelled', None, None
    if sub and sub['revision'] == row['revision'] and sub['state'] == 'active':
        if sub['expires'] is not None and sub['expires'] <= now:
            state = 'expired'
        else:
            binding = _binding(store, sub, event)
            if binding:
                state, item, due = _deliver(store, sub, event, *binding, now, None, json.loads(row['ancestry']))
            else:
                state = 'authority_changed'
    store.db.execute('''UPDATE event_matches SET state=?,item_id=?,due=?,ancestry=?
        WHERE source=? AND event_id=? AND subscription=?''', (state, item, due,
        row['ancestry'] if due is not None else None, row['source'], row['event_id'], row['subscription']))
    if item and state in ('admitted', 'reused', 'display_queued'):
        _accepted(store, sub, now)
    _compact(store, row['source'], row['event_id'])


def drain(store, *, now=None, batch=100):
    now = time.time() if now is None else now
    # Idle dispatcher ticks do not take the write reservation.
    queries = (
        ('SELECT * FROM event_native_pending ORDER BY seq LIMIT ?', (batch,), lambda row: _native(store, row)),
        ("SELECT * FROM event_matches WHERE state='pending' AND due<=? ORDER BY due,rowid LIMIT ?",
         (now, batch), lambda row: _deferred(store, row, now)),
    )
    for query, args, settle in queries:
        if store.db.execute(query, args).fetchone() is None:
            continue
        with store.tx():
            for row in store.db.execute(query, args).fetchall():
                if 'subscription' in row.keys():
                    current = store.db.execute("SELECT state FROM event_matches "
                        "WHERE source=? AND event_id=? AND subscription=?",
                        (row['source'], row['event_id'], row['subscription'])).fetchone()
                    if not current or current[0] != 'pending':
                        continue
                settle(row)


def prune(store, *, now=None, batch=100):
    now = time.time() if now is None else now
    # An expired retry window does not make an event collectible while its
    # primary input or a routed match is live. Share the eligibility predicate
    # between the read-only probe and the in-transaction deletion.
    collectible = """FROM events e WHERE e.retry_until<=? AND NOT EXISTS(
        SELECT 1 FROM json_each(e.primary_items) p JOIN inbox i ON i.item_id=p.value
        WHERE i.state IN ('preparing','queued','staged','processing','unknown')) AND NOT EXISTS(
        SELECT 1 FROM event_matches m LEFT JOIN inbox i ON m.item_id=i.item_id
        WHERE m.source=e.source AND m.event_id=e.event_id
        AND (m.state='pending' OR i.state IN ('preparing','queued','staged','processing','unknown')))"""
    probes = (
        ("SELECT 1 FROM event_subscriptions WHERE state='active' AND expires<=? LIMIT 1", (now,)),
        ("SELECT 1 FROM event_matches m JOIN event_subscriptions s ON s.id=m.subscription "
         "WHERE m.state='pending' AND s.state='expired' LIMIT 1", ()),
        ("SELECT 1 FROM events e WHERE e.payload IS NOT NULL AND NOT EXISTS(SELECT 1 FROM event_matches m "
         "WHERE m.source=e.source AND m.event_id=e.event_id AND m.state='pending') LIMIT 1", ()),
        ("SELECT 1 " + collectible + " LIMIT 1", (now,)),
    )
    if not any(store.db.execute(sql, params).fetchone() for sql, params in probes):
        return 0
    with store.tx():
        store.db.execute("UPDATE event_subscriptions SET state='expired',updated=? WHERE id IN "
                         "(SELECT id FROM event_subscriptions WHERE state='active' AND expires<=? LIMIT ?)",
                         (now, now, batch))
        store.db.execute("""UPDATE event_matches SET state='expired',due=NULL,ancestry=NULL WHERE rowid IN (
             SELECT m.rowid FROM event_matches m JOIN event_subscriptions s ON s.id=m.subscription
             WHERE m.state='pending' AND s.state='expired' LIMIT ?)""", (batch,))
        store.db.execute("""UPDATE events SET payload=NULL,public_payload=NULL,scope=NULL WHERE rowid IN(
             SELECT e.rowid FROM events e WHERE e.payload IS NOT NULL AND NOT EXISTS(
               SELECT 1 FROM event_matches m WHERE m.source=e.source AND m.event_id=e.event_id AND m.state='pending')
             LIMIT ?)""", (batch,))
        return store.db.execute("DELETE FROM events WHERE rowid IN (SELECT e.rowid " +
                                collectible + " ORDER BY e.retry_until LIMIT ?)",
                                (now, batch)).rowcount
