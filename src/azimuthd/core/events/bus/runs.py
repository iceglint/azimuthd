"""One dispatch wave survives every blocking continuation until a terminal CAS."""

import json
import time

from azimuthd.core.edge.ports.wire import uid
from azimuthd.core.events.bus.routing import publish
from azimuthd.core.events.ownership import allows, current_grant, private_fact_access, renew, same_creator


def ensure_run(store, sid):
    db = store.db
    db.execute("INSERT OR IGNORE INTO event_runs(run_id,session_id,state,started,finished) VALUES(?,?,'running',?,NULL)", (uid(), sid, time.time()))
    return db.execute(
        "SELECT run_id FROM event_runs WHERE session_id=? AND finished IS NULL", (sid,)
    ).fetchone()[0]


def update_progress(store, sid, turn_id, version, phase, summary, touched_paths, milestone=None):
    """Compare and swap the active run's single slot; don't create runs on write."""
    from azimuthd.core.events.bus.subscriptions import current_session
    with store.tx():
        row = store.db.execute("""SELECT r.run_id,p.payload FROM event_runs r
            JOIN turns t ON t.run_id=r.run_id AND t.session_id=r.session_id
            LEFT JOIN event_run_progress p ON p.run_id=r.run_id
            WHERE t.session_id=? AND t.turn_id=? AND t.state='running' AND r.finished IS NULL""",
            (sid, turn_id)).fetchone()
        if not row:
            raise ValueError('no_active_run')
        previous = json.loads(row[1] or '{}')
        if version <= previous.get('version', 0):
            return dict(run_id=row[0], version=previous['version'], changed=False)
        slot = dict(version=version, phase=phase, summary=summary, touched_paths=touched_paths,
                    updated_at=time.time(), milestone=milestone or previous.get('milestone'))
        store.db.execute("""INSERT INTO event_run_progress(run_id,payload) VALUES(?,?)
            ON CONFLICT(run_id) DO UPDATE SET payload=excluded.payload
            WHERE json_extract(event_run_progress.payload,'$.version')<?""",
            (row[0], json.dumps(slot), version))
        if milestone and milestone != previous.get('milestone'):
            session = current_session(store, sid)
            # No free-form string from the slot belongs in the shared projection.
            status = 'delivered' if milestone == 'delivered' else 'milestone'
            public = {'status': status}
            publish(store, source='run_progress', type='mission.milestone',
                    event_id=f'{row[0]}:{version}', subject=session.mission_id or '',
                    owner_sid=sid, run_id=row[0], scope=session.target,
                    payload=dict(run_id=row[0], version=version, milestone=milestone, summary=summary, status=status),
                    public_payload=public)
        return dict(run_id=row[0], version=version, changed=True)


def progress_view(store, sid, *, private):
    row = store.db.execute("""SELECT r.run_id,p.payload FROM event_runs r
        LEFT JOIN event_run_progress p ON p.run_id=r.run_id WHERE r.session_id=?
        ORDER BY r.started DESC,r.rowid DESC LIMIT 1""", (sid,)).fetchone()
    if not row or not row[1]:
        return {}
    slot = json.loads(row[1])
    if private:
        return {'run_progress': dict(slot, run_id=row[0])}
    return {'run_progress': {key: slot[key] for key in ('version', 'updated_at')}}


def recompute_run_settlement(store, sid, run_id):
    db = store.db
    if db.execute(
        """SELECT 1 FROM turns WHERE session_id=? AND state IN ('running','presenting')
        UNION ALL SELECT 1 FROM inbox WHERE session_id=? AND state IN ('queued','staged','preparing','processing') LIMIT 1""",
        (sid, sid),
    ).fetchone():
        db.execute("UPDATE event_runs SET state='running' WHERE run_id=? AND state='waiting'", (run_id,))
        return
    last = db.execute(
        "SELECT * FROM turns WHERE run_id=? ORDER BY started DESC LIMIT 1", (run_id,)
    ).fetchone()
    failed = last and last["state"] in ("failed", "unknown", "interrupted")
    if failed:
        # Keep the original run_id and key on the durable subscription, but
        # revoke the dead harness's access to any outstanding or future result.
        db.execute(
            """UPDATE event_subscriptions SET claim_generation=claim_generation+1
                      WHERE run_id=? AND claim_mode='sync_wait' AND state IN ('active','ready')""",
            (run_id,),
        )
        db.execute(
            """UPDATE event_subscriptions SET state='cancelled' WHERE run_id=?
           AND wait_mode='blocking' AND state='active' AND claim_mode='async' AND remaining_count=1
           AND type='user.replied'""",
            (run_id,),
        )
    if (
        not failed
        and db.execute(
            """SELECT 1 FROM event_subscriptions WHERE session_id=? AND wait_mode='blocking'
        AND state IN ('active','ready','held') AND run_id=? LIMIT 1""",
            (sid, run_id),
        ).fetchone()
    ):
        db.execute("UPDATE event_runs SET state='waiting' WHERE run_id=? AND state='running'", (run_id,))
        return
    state = "failed" if failed else "settled"
    if db.execute(
        "UPDATE event_runs SET state=?,finished=? WHERE run_id=? AND finished IS NULL",
        (state, time.time(), run_id),
    ).rowcount:
        payload = dict(
            session_id=sid,
            run_id=run_id,
            state=state,
            turn_id=last["turn_id"] if last else None,
            error_code=last["event_error_code"] if last else None,
        )
        if state == 'settled' and last is not None:
            receipt = db.execute("""SELECT delivery_id FROM deliveries WHERE source_session=? AND mode='display'
                AND json_extract(request,'$.event_final_turn')=? LIMIT 1""", (sid, last['turn_id'])).fetchone()
            if receipt:
                payload['_final_delivery'] = receipt[0]
        publish(
            store,
            source="cortex",
            type="session." + state,
            subject=sid,
            event_id="run:" + run_id,
            run_id=run_id,
            payload=payload,
            owner_sid=sid,
        )


def flush(store):
    # Triggers record only the affected identities. Publishing can enqueue another
    # session inside this same transaction, so drain the worklist to a fixed point.
    db = store.db
    for turn_id, raw in db.execute("SELECT * FROM event_turns").fetchall():
        db.execute("DELETE FROM event_turns WHERE turn_id=?", (turn_id,))
        data = json.loads(raw)
        sid = data["session_id"]
        typ = "session.turn." + ("completed" if data["state"] == "completed" else "failed")
        publish(
            store,
            source="cortex",
            type=typ,
            subject=sid,
            event_id="turn:" + turn_id,
            payload=data,
            owner_sid=sid,
            run_id=data["run_id"],
        )
        db.execute(
            """UPDATE turns SET suspected_false_positive=1 WHERE turn_id=? AND EXISTS (
            SELECT 1 FROM inbox i JOIN event_subscriptions s ON s.id=json_extract(i.source_context,'$.event_subscription')
            WHERE i.turn_id=turns.turn_id AND i.actor='cortex:event' AND
            (instr(turns.result,'[[cortex:no-reply]]') OR i.disposition IN ('no_reply','no-reply') OR
            (EXISTS(SELECT 1 FROM event_subscriptions n WHERE n.manager=turns.session_id AND n.created>=turns.started
            AND n.selector_digest=s.selector_digest) AND NOT EXISTS(SELECT 1 FROM deliveries d WHERE
            d.source_session=turns.session_id AND d.created>=turns.started))))""",
            (turn_id,),
        )
    while row := db.execute("SELECT sid FROM event_dirty LIMIT 1").fetchone():
        sid = row[0]
        db.execute("DELETE FROM event_dirty WHERE sid=?", (sid,))
        from azimuthd.core.events.bus.barrier import release_held

        release_held(store, sid)
        run = db.execute(
            "SELECT run_id FROM event_runs WHERE session_id=? AND finished IS NULL", (sid,)
        ).fetchone()
        if run:
            recompute_run_settlement(store, sid, run[0])


def project_answer(store, event, bound, view, *, reader_turn=None, reader_task=None, reader_grant=None, full=False):
    """A result locator is not authority and never contains the original answer."""
    if event['type'] != 'session.settled' or 'source' not in view or not event['owner_sid']:
        return view
    from dataclasses import asdict
    from azimuthd.core.events.bus.subscriptions import current_session
    from azimuthd.core.authority.grant import Audience
    from azimuthd.core.events.ownership import audience

    raw = json.loads(event['payload'])
    if not raw.get('_final_delivery') or not raw.get('turn_id'):
        return view
    try:
        child = current_session(store, event['owner_sid'])
        allowed = {child.session_id, child.config.get('c2c_parent_session_id')}
        if any(session.session_id not in allowed for session in bound):
            return view
        if reader_grant is None and reader_turn is not None:
            reader_grant = current_grant(store, bound[-1], turn_id=reader_turn)
        allowed_reader = (all(audience(s) == Audience.PRIVATE and allows(reader_grant, 'events.tree', s)
                              for s in (*bound, child)) if reader_grant is not None
                          else private_fact_access(store, reader_task, *bound, child))
        if (not allowed_reader or not allows(current_grant(store, child, turn_id=raw['turn_id']),
                                             'events.tree', child)):
            return view
        delivery = store.delivery(raw['_final_delivery'])
    except (KeyError, ValueError, PermissionError):
        return view
    if (delivery['mode'] != 'display' or delivery['source_session'] != child.session_id
            or delivery['target'] != asdict(child.target)
            or delivery['state'] in ('delivery_failed', 'delivery_unknown')):
        return view
    request = json.loads(delivery['request'] or '{}')
    if request.get('event_final_turn') != raw['turn_id']:
        return view
    text = '\n'.join(p['text'] for p in delivery['parts']
                     if p.get('kind') in ('text', 'markdown') and p.get('text'))
    if not text:
        return view
    encoded = text.encode()
    payload = {**view['payload'], 'answer_kind': 'data',
               'summary': encoded[:512].decode(errors='ignore')}
    if len(encoded) > 512:
        payload['read_ref'] = {'source': view['source'], 'event_id': view['event_id']}
    if full:
        payload['answer'] = text
    return {**view, 'payload': payload}


def _run_turn(store, sid, run):
    row = store.db.execute("SELECT turn_id FROM turns WHERE session_id=? AND run_id=? ORDER BY started DESC,rowid DESC LIMIT 1",
                           (sid, run)).fetchone()
    return row[0] if row else None


def run_task(store, sid, run):
    from azimuthd.core.storage.task_authority import turn

    return turn(store.db, sid, _run_turn(store, sid, run))


def check_promotion(store, source, recipient, task, edge, revision):
    """The thread label and the caller's prose are never an authorization."""
    from azimuthd.core.events.bus.subscriptions import current_session
    from azimuthd.core.storage import task_authority as ledger
    from azimuthd.core.runtime.sessions.lead_state import successor

    if not task or not edge or recipient.config.get('explore_delivery') != edge:
        raise PermissionError('explore_edge_required')
    row = store.db.execute("""SELECT d.source_session,d.event_run_id,d.request
        FROM deliveries d JOIN inbox i ON i.item_id=d.target_item
        WHERE d.delivery_id=? AND d.mode='c2c' AND d.state='delivered' AND i.kind='c2c'
        AND i.session_id=? AND json_extract(i.source_context,'$.delivery_id')=d.delivery_id""",
        (edge, recipient.session_id)).fetchone()
    if row is None:
        raise PermissionError('explore_edge_required')
    request = json.loads(row['request'])
    parent = successor(store, current_session(store, row['source_session']))
    recipient = current_session(store, recipient.session_id)
    original = ledger.get(store.db, request.get('task_authority_id'))
    # A finished exploration need not keep a watch alive. A later native
    # decision by the same writer can have a fresh task ID.
    if not original or not same_creator(store, parent, task, original):
        raise PermissionError('promotion_dispatch_changed')
    renewed = (task.writer_session_id == parent.session_id and task.origin_field == original.origin_field
               and bool(set(task.source_message_refs) - set(original.source_message_refs)))
    if (not request.get('explore') or parent.session_id != source.session_id
            or request.get('target_session') != recipient.session_id
            or not task.source_message_refs or task.revision != revision
            or (task.task_id != original.task_id and not renewed)
            or not all(allows(renew(store, session, task), 'events.promote', session)
                       for session in (parent, recipient))):
        raise PermissionError('promotion_authority_changed')
    if child_run := request.get('initial_run_id'):
        if dispatch_task(store, parent.session_id, row['event_run_id'], recipient.session_id,
                         child_run, successors=True) != original:
            raise PermissionError('promotion_dispatch_changed')


def dispatch_task(store, parent, parent_run, child, child_run, *, managed=False, successors=False):
    """Find the precise host-created dispatch edge, not merely a parent label."""
    from azimuthd.core.storage.task_authority import get

    rows = store.db.execute("""SELECT json_extract(d.request,'$.task_authority_id') AS task_id,
        d.source_session, i.session_id AS recipient
        FROM deliveries d JOIN inbox i ON i.item_id=d.target_item AND i.kind='c2c'
        WHERE d.event_run_id=? AND d.mode='c2c'
          AND json_extract(d.request,'$.initial_run_id')=?
          AND (?=0 OR json_extract(d.request,'$.cancel_scope')='managed')""",
                            (parent_run, child_run, int(managed)))

    def binding(origin, current):
        if origin == current:
            return True
        if not successors:
            return False
        from azimuthd.core.runtime.sessions.lead_state import successor
        try:
            return successor(store, store.session(origin)).session_id == current
        except (KeyError, ValueError):
            return False

    for row in rows:
        if row['task_id'] and binding(row['source_session'], parent) and binding(row['recipient'], child):
            return get(store.db, row['task_id'])
    return None


def _cancel_authorized(store, parent_id, child_id, *, parent_run, child_run=None, point=None, obligation=None):
    from azimuthd.core.events.bus.subscriptions import current_session

    try:
        parent, child = (current_session(store, sid) for sid in (parent_id, child_id))
        task = run_task(store, parent_id, parent_run)
        grant = current_grant(store, parent, turn_id=_run_turn(store, parent_id, parent_run))
        grant = grant.intersect(renew(store, parent, task))
        if obligation:
            if not same_creator(store, parent, task, obligation):
                return False
            grant = grant.intersect(renew(store, parent, obligation))
        if not all(allows(grant, 'control.stop', session) for session in (parent, child)):
            return False
        if parent_id == child_id:
            if point is None:
                return True
            from azimuthd.core.events.bus.points import point_task_ref
            from azimuthd.core.storage.task_authority import get
            record = store.db.execute('SELECT * FROM event_waitpoints WHERE waitpoint_id=? AND owner_session_id=?',
                                      (point, child_id)).fetchone()
            return bool(record and same_creator(store, child, task, get(store.db, point_task_ref(record))))
        if child.config.get('c2c_parent_session_id') != parent_id:
            return False
        edge = dispatch_task(store, parent_id, parent_run, child_id, child_run, managed=True)
        active = run_task(store, child_id, child_run)
        return (same_creator(store, parent, task, edge) and
                (active is None or same_creator(store, child, edge, active)) and
                allows(renew(store, child, edge), 'control.stop', child))
    except (KeyError, ValueError, PermissionError):
        return False


def cancel_owned(store, sid, run, reason, *, sub_id=None):
    """Record host requests only for newly registered, still-running edges."""
    from azimuthd.core.events.bus.points import digest

    db = store.db
    if not run or not _cancel_authorized(store, sid, sid, parent_run=run):
        return 0
    requests = 0
    losers = winners = None
    obligation = None
    if sub_id is not None:
        from azimuthd.core.storage.task_authority import get, subscription
        obligation = get(db, subscription(db, sub_id))
        losers, winners = set(), set()
        for row in db.execute("SELECT * FROM event_subscription_members WHERE subscription_id=?", (sub_id,)):
            filters = json.loads(row['filters_json'])
            if 'run_id' in filters and row['subject']:
                identity = ('child', row['subject'], filters['run_id'])
            elif 'waitpoint_id' in filters:
                identity = ('job', filters['waitpoint_id'], None)
            else:
                continue
            (losers if row['state'] == 'pending' else winners).add(identity)
        losers -= winners

    def request(kind, target, target_run, bound):
        nonlocal requests
        identity = (kind, target, target_run)
        if losers is not None and identity not in losers:
            return
        if not _cancel_authorized(store, sid, bound, parent_run=run, child_run=target_run,
                                  point=target if kind == 'job' else None, obligation=obligation):
            return
        event_id = digest(json.dumps([sid, run, *identity]))
        receipt = publish(store, source='cortex.cancel', event_id=event_id, type='cancel.requested', subject=target,
                payload=dict(kind=kind, parent=sid, parent_run=run, target=target,
                             target_run=target_run, reason=reason),
                owner_sid=bound, run_id=target_run, waitpoint_id=target if kind == 'job' else None,
                terminal=True)
        requests += not receipt['replayed']

    for child, child_run in db.execute("""SELECT r.session_id,r.run_id
        FROM deliveries d JOIN event_runs r ON r.run_id=json_extract(d.request,'$.initial_run_id')
        WHERE d.source_session=? AND d.event_run_id=? AND d.mode='c2c' AND d.target_item IS NOT NULL
          AND json_extract(d.request,'$.cancel_scope')='managed' AND r.finished IS NULL""", (sid, run)):
        request('child', child, child_run, child)
    for point, in db.execute("""SELECT p.waitpoint_id FROM events e JOIN event_waitpoints p USING(waitpoint_id)
        WHERE e.source='cortex.local-job' AND e.owner_sid=? AND e.run_id=? AND p.state='open'
          AND json_extract(e.payload,'$.cancel_scope')='managed'""", (sid, run)):
        request('job', point, None, sid)
    return requests


def stop_scope(store, sid, cutoff):
    row = store.db.execute("""SELECT run_id FROM event_runs WHERE session_id=?
        AND finished IS NULL AND started<=?""", (sid, cutoff)).fetchone()
    return cancel_owned(store, sid, row[0], 'stop') if row else 0
