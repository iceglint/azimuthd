"""Drain committed lifecycle facts and deferred subscription matches."""
import json
import time

from azimuthd.core.edge.ports.contracts import Target
from azimuthd.core.authority.field_policy import field_key
from azimuthd.core.events.bus.routing import COLLECT, _accepted, _binding, _compact, _deliver, publish
from azimuthd.core.events.bus.subscriptions import current_session, domain, routes
from azimuthd.core.authority.grant import Audience
from azimuthd.core.events.ownership import allows, audience, renew
from azimuthd.core.storage import inbox


def _allowed(store, row):
    context = json.loads(row['source_context']) if row['source_context'] else {}
    if row['actor'] != 'cortex:event':
        if row['actor'] == 'cortex:wakeup':
            allowed = _wakeup_allowed(store, row, context)
            if allowed is not None:
                return allowed
        if not context.get('event_direct_private'):
            return True
        try:
            target = current_session(store, row['session_id'])
        except KeyError:
            return False
        destination = Target(**json.loads(row['target'])) if row['target'] else target.target
        return audience(target) == Audience.PRIVATE and domain(destination) == domain(target.target)
    guard = context['event_guard']
    binding = routes(store, guard)
    if binding:
        from azimuthd.core.events.bus.barrier import readable
        from azimuthd.core.events.bus.points import bound_fact
        from azimuthd.core.storage.task_authority import get, subscription

        sub = context.get('event_subscription')
        key = subscription(store.db, sub) if sub else None
        if context.get('task_authority_id') not in (None, key):
            return False
        task = get(store.db, key) if key else None
        current = store.db.execute(
            'SELECT run_id,revision,barrier,claim_task_id FROM event_subscriptions WHERE id=?', (sub,)
        ).fetchone()
        revision = _input_revision(store, row, context)
        if not current or (revision is not None and revision != current['revision']):
            return False
        action = 'events.barrier' if current['barrier'] else 'events.subscribe'
        if key and not all(allows(renew(store, session, task), action, session) for session in binding):
            return False
        callback = False
        for event in store.db.execute("""SELECT e.* FROM events e JOIN event_matches m USING(source,event_id)
               WHERE m.item_id=?""",(row['item_id'],)):
            if not readable(store, event, binding, task=task, parent_run=current['run_id'],
                            claim_task_id=current['claim_task_id']):
                return False
            callback = callback or bound_fact(store, event, binding, task)
        manager, target = binding
        private = audience(manager) != Audience.PUBLIC and audience(target) == Audience.PRIVATE
        scope = Target(**json.loads(guard['scope'])) if guard['scope'] else None
        scoped = guard['projected'] and scope and all(
            not (audience(s) == Audience.PUBLIC or s is target)
            or domain(s.target) == domain(scope) for s in binding)
        if target.target == Target(**guard['target']) and (private or scoped or callback):
            return True
    return False


def _wakeup_allowed(store, row, context):
    """Recheck actor, actual key and the captured grant, even on legacy queued timers."""
    from azimuthd.core.storage.task_authority import get, wakeup
    event = context.get('event_direct_private')
    wid = context.get('wakeup_id')
    bound = wakeup(store.db, wid) if not event and wid else None
    key = context.get('task_authority_id') or bound
    if not key:
        return None  # The caller handles retained inputs with no captured authority.
    if not event and bound != key and (bound is not None or not store.db.execute(
            """SELECT 1 FROM events, json_each(events.primary_items) i
            WHERE source='cortex.clock' AND event_id=? AND i.value=?""",
            (row['source_key'], row['item_id'])).fetchone()):
        return False
    try:
        target = current_session(store, row['session_id'])
    except KeyError:
        return False
    if audience(target) == Audience.PUBLIC:
        return False
    timer = store.db.execute('SELECT request_key,runtime_state FROM wakeups WHERE wakeup_id=?',
                             (wid,)).fetchone() if not event and wid else None
    if context.get('managed_wakeup'):
        job = json.loads(timer['runtime_state']).get('managed_job') if timer else None
        from azimuthd.core.events.scheduling.managed_jobs import authorize_due_job
        from azimuthd.core.policy.routes.live_policy import policy_from_config
        if not job:
            return False
        try:
            with authorize_due_job(store, policy_from_config(getattr(store, 'plugin_config', {})),
                                   job, target.session_id, wakeup_id=wid):
                return True
        except PermissionError:
            return False
    request_key = timer['request_key'] if timer else context.get('request_key')
    if not event and timer and context.get('request_key') not in (None, request_key):
        return False
    field = field_key(target.target)
    grant = renew(store, target, get(store.db, key))
    return (grant.allows_wakeup(field, 'event' if event else 'timer', request_key)
            and (not event or grant.allows('events.publish', field)))


def _input_revision(store, row, context):
    revision = context.get('event_revision')
    if revision is None:
        # Old queued inputs may predate the Inbox stamp. The match still
        # names its admission revision; never substitute today's revision.
        match = store.db.execute("""SELECT min(revision),max(revision) FROM event_matches
            WHERE item_id=? AND subscription=?""",
            (row['item_id'], context.get('event_subscription'))).fetchone()
        revision = match[0] if match[0] == match[1] else None
    return revision


def _revoke_input_and_pause_subscription(store, row):
    context = json.loads(row['source_context'])
    sub_id = context.get('event_subscription')
    revision = _input_revision(store, row, context) if sub_id else None
    inbox.revoke_event_input(store.db, row['item_id'])
    store.db.execute("UPDATE event_matches SET state='authority_changed' WHERE item_id=?", (row['item_id'],))
    if revision is not None:
        store.db.execute("UPDATE event_subscriptions SET state='paused' WHERE id=? AND revision=? AND state='active'",
                         (sub_id, revision))


def needs_revocation(store, row):
    """Read-only hint; recheck inside the handover transaction before revoking."""
    event_source = (row['actor'] or '').startswith(('cortex:event', 'cortex:wakeup', 'companion:'))
    return event_source and not _allowed(store, row)


def pending_after_revoking_invalid_events(store, rows):
    """Check and revoke lazily inside the handover transaction, up to the FIFO boundary."""
    for row in rows:
        if needs_revocation(store, row):
            _revoke_input_and_pause_subscription(store, row)
        else:
            yield row


def revoke_unstarted_events(store, sid):
    """Avoid launching a worker when all event inputs have lost authority."""
    query = ("SELECT * FROM inbox WHERE session_id=? AND state='queued' "
             "AND turn_id IS NULL AND (actor='cortex:event' OR "
             "json_extract(source_context,'$.event_direct_private')=1)")
    if not any(not _allowed(store, row) for row in store.db.execute(query, (sid,))):
        return
    with store.tx():
        for row in store.db.execute(query, (sid,)).fetchall():
            if not _allowed(store, row):
                _revoke_input_and_pause_subscription(store, row)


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
    from azimuthd.core.events.bus.barrier import deadlines
    deadlines(store, now)
    from azimuthd.core.events.bus.job_monitor import reconcile
    reconcile(store)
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
    collectible = "FROM events e WHERE " + COLLECT + """ AND e.retry_until<=? AND NOT EXISTS(
        SELECT 1 FROM json_each(e.primary_items) p JOIN inbox i ON i.item_id=p.value
        WHERE i.state IN ('preparing','queued','staged','processing','unknown')) AND NOT EXISTS(
        SELECT 1 FROM event_matches m LEFT JOIN inbox i ON m.item_id=i.item_id
        WHERE m.source=e.source AND m.event_id=e.event_id
        AND (m.state='pending' OR i.state IN ('preparing','queued','staged','processing','unknown')))"""
    probes = (
        ("SELECT 1 FROM event_subscriptions WHERE state='active' AND expires<=? LIMIT 1", (now,)),
        ("SELECT 1 FROM event_matches m JOIN event_subscriptions s ON s.id=m.subscription "
         "WHERE m.state='pending' AND s.state='expired' LIMIT 1", ()),
        ("SELECT 1 FROM events e WHERE e.payload IS NOT NULL AND " + COLLECT + " LIMIT 1", (now,)),
        ("SELECT 1 " + collectible + " LIMIT 1", (now,now)),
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
             SELECT e.rowid FROM events e WHERE e.payload IS NOT NULL AND """ + COLLECT + " LIMIT ?)", (now,batch))
        return store.db.execute("DELETE FROM events WHERE rowid IN (SELECT e.rowid " +
                                collectible + " ORDER BY e.retry_until LIMIT ?)",
                                (now, now, batch)).rowcount


def project_input(store, item, turn_id):
    """Project guarded terminal answers only into the actual authorized turn."""
    if item.actor != 'cortex:event' or not item.parts:
        return item
    from dataclasses import replace
    from azimuthd.core.events.bus.runs import project_answer
    from azimuthd.core.edge.ports.wire import dumps

    binding = routes(store, item.source_context['event_guard'])
    if not binding:
        return item
    facts = {(e['source'], e['event_id']): e for e in store.db.execute(
        """SELECT e.* FROM events e JOIN event_matches m USING(source,event_id)
           WHERE m.item_id=? AND e.type='session.settled' AND e.payload IS NOT NULL""", (item.item_id,))}
    if not facts:
        return item

    def project(value):
        if isinstance(value, list):
            return [project(v) for v in value]
        if 'settled' in value:
            return {**value, 'settled': [project(v) for v in value['settled']]}
        match = facts.get((value.get('source'), value.get('event_id')))
        return project_answer(store, match, binding, value, reader_turn=turn_id) if match else value

    part = replace(item.parts[0], text=dumps(project(json.loads(item.parts[0].text))))
    return replace(item, parts=(part, *item.parts[1:]))


def dream_watch_key(domain, name, source, event_type):
    import hashlib

    return 'internal:dream:' + hashlib.sha256(json.dumps([domain,name,source,event_type]).encode()).hexdigest()


def configure_dream_watch(store, domain, name, source, event_type, enabled, *, rearm=False):
    """Host-only watch. A cancelled row durably fences stale cognitive claims."""
    platform, channel = domain.split(':', 1)
    key = dream_watch_key(domain, name, source, event_type)
    now = time.time()
    current = store.db.execute("SELECT state FROM event_subscriptions WHERE id=?", (key,)).fetchone()
    if not enabled:
        if current and current['state'] == 'active':
            with store.tx():
                store.db.execute("UPDATE event_subscriptions SET state='cancelled',updated=? WHERE id=?", (now,key))
                store.db.execute("UPDATE event_matches SET state='cancelled' WHERE subscription=? AND state='dream_pending'", (key,))
        return key
    if current and current['state'] == 'cancelled' and not rearm:
        return key
    if not current or current['state'] != 'active':
        with store.tx():
            if current:
                # A plain UPDATE preserves the dirty trigger's OR IGNORE;
                # an outer UPSERT overrides the trigger conflict policy.
                store.db.execute("UPDATE event_subscriptions SET state='active',updated=? WHERE id=?", (now,key))
            else:
                store.db.execute("""INSERT INTO event_subscriptions(
                  id,platform,channel,manager,manager_public,session_id,type,source,subject,filters,
                  mode,busy,cooldown,coalesce,once_only,created,updated,state)
                  VALUES(?,?,?,'@dream',0,'@dream',?,?,NULL,'{}','dream_internal','queue',0,'drop',0,?,?,'active')""",
                                 (key,platform,channel,event_type,source,now,now))
    return key


def retire_dream_watches(store, retained=()):
    active = store.db.execute("SELECT id FROM event_subscriptions WHERE mode='dream_internal' AND state='active'").fetchall()
    stale = [(row[0],) for row in active if row[0] not in retained]
    if stale:
        with store.tx():
            store.db.executemany("UPDATE event_subscriptions SET state='cancelled' WHERE id=?", stale)
            store.db.executemany("""UPDATE event_matches SET state='cancelled'
                WHERE subscription=? AND state='dream_pending'""",stale)


def capture_dream(store, event):
    if event['type'] == 'dream.memory.changed' or event['source'] == 'cortex.cancel':
        return
    if not store.db.execute("""SELECT 1 FROM event_subscriptions WHERE mode='dream_internal'
        AND state='active' AND source=? AND type=? LIMIT 1""", (event['source'], event['type'])).fetchone():
        return
    if event['owner_sid']:
        try:
            session = current_session(store, event['owner_sid'])
        except KeyError:
            return
        if audience(session) != Audience.PRIVATE:
            return
        platform, channel = domain(session.target)
    elif event['scope']:
        platform, channel = domain(Target(**json.loads(event['scope'])))
    else:
        return
    store.db.execute("""INSERT OR IGNORE INTO event_matches(source,event_id,subscription,revision,state)
        SELECT ?,?,id,revision,'dream_pending' FROM event_subscriptions
        WHERE mode='dream_internal' AND state='active' AND source=? AND type=? AND platform=? AND channel=?""",
                     (event['source'],event['event_id'],event['source'],event['type'],platform,channel))
