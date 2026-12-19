"""Surface SPI projections over Core custody state.

Surface hosts consume the projections, not Store's SQL state sets.
"""
from contextlib import closing
from dataclasses import dataclass
import json
import sqlite3

from azimuthd.core.authority.identity.actors import accepted_origin_inputs
from azimuthd.core.runtime.sessions.store import ACTIVE_TURN_STATES, LIVE_INBOX_STATES, Store, without_busy_wait


def lane_status(db, groups, *, platform):
    lanes={}
    for gid in groups:
        active=[dict(row) for row in db.execute(
            "SELECT t.turn_id AS task_id,t.started AS started_at,t.state,t.session_id "
            f"FROM turns t JOIN sessions s USING(session_id) WHERE t.state IN {ACTIVE_TURN_STATES} "
            "AND json_extract(coalesce(t.target,json_extract(s.data,'$.target')),'$.channel')=?",(gid,)
        )]
        waiting,queued=db.execute(
            "SELECT count(*),count(*) FILTER (WHERE i.state IN ('queued','staged')) "
            f"FROM inbox i JOIN sessions s USING(session_id) WHERE i.state IN {LIVE_INBOX_STATES} "
            "AND i.state IN ('preparing','queued','staged') "
            "AND json_extract(coalesce(i.target,json_extract(s.data,'$.target')),'$.channel')=?",(gid,)
        ).fetchone()
        # Processing Inbox can make a lane busy even if the active task
        # and waiting counters are both zero. No need for turn history.
        busy=bool(active or waiting or Store._group_busy_detail(db,gid,platform))
        lanes[gid]=(busy,active,queued,waiting+len(active))
    return lanes

def activity_candidates(store, root_sid, child_prefix, bridge_prefix):
    candidate_sids: set[str] = set()
    for row in store.db.execute(
        f"SELECT DISTINCT session_id FROM turns WHERE state IN {ACTIVE_TURN_STATES} "
        "AND (session_id=? OR session_id LIKE ? OR session_id LIKE ?)",
        (root_sid, child_prefix + '%', bridge_prefix + '%'),
    ).fetchall():
        candidate_sids.add(str(row['session_id']))
    for row in store.db.execute(
        f"SELECT DISTINCT session_id FROM inbox WHERE state IN {LIVE_INBOX_STATES} AND state!='unknown' "
        "AND control IS NULL AND (session_id LIKE ? OR session_id LIKE ?)",
        (child_prefix + '%', bridge_prefix + '%'),
    ).fetchall():
        candidate_sids.add(str(row['session_id']))
    try:
        for row in store.db.execute(
            "SELECT DISTINCT session_id FROM wakeups WHERE state='armed' AND (session_id LIKE ? OR session_id LIKE ?)",
            (child_prefix + '%', bridge_prefix + '%'),
        ).fetchall():
            candidate_sids.add(str(row['session_id']))
    except sqlite3.OperationalError:
        pass
    return candidate_sids


def latest_active_turn(store, sid):
    active_turn_db = store.db.execute(
        f"SELECT turn_id, started FROM turns WHERE session_id=? AND state IN {ACTIVE_TURN_STATES} "
        "ORDER BY started DESC LIMIT 1",
        (sid,),
    ).fetchone()
    return active_turn_db


def first_pending_input(store, sid):
    pending_inbox = store.db.execute(
        f"SELECT MIN(created) AS first_created FROM inbox WHERE session_id=? AND state IN {LIVE_INBOX_STATES} "
        "AND state!='unknown' AND control IS NULL",
        (sid,),
    ).fetchone()
    return pending_inbox


def record_source_projection(store, source, kind, key, value, *, replace=False):
    if replace:
        store.db.execute("INSERT OR REPLACE INTO imports VALUES(?,?,?,?)", (source, kind, key, value))
    else:
        store.db.execute("INSERT OR IGNORE INTO imports VALUES(?,?,?,?)", (source, kind, key, value))


def source_projections(store, source, kind, *, ordered=False):
    order = ' ORDER BY rowid' if ordered else ''
    return [(row['source_id'], row['dest_id']) for row in store.db.execute(
        'SELECT source_id,dest_id FROM imports WHERE source=? AND kind=?'+order, (source, kind))]


def source_projection(store, source, kind, key):
    row = store.db.execute('SELECT dest_id FROM imports WHERE source=? AND kind=? AND source_id=?',
                           (source, kind, key)).fetchone()
    return row[0] if row else None


def migrated_input(store, source, event_id):
    row = store.db.execute("SELECT dest_id FROM imports WHERE source=? AND kind IN ('input','live-input') "
                           "AND source_id=? LIMIT 1", (source, event_id)).fetchone()
    return row[0] if row else None


def first_source_input(store, source_key, *, actor=None):
    """Resolve a transport replay to its earliest durable Inbox admission."""
    query = 'SELECT item_id,session_id FROM inbox WHERE source_key=?'
    values = [source_key]
    if actor is not None:
        query += ' AND actor=?'
        values.append(actor)
    return store.db.execute(query + ' ORDER BY created LIMIT 1', values).fetchone()


def admitted_input_id(store, session_id, source_key):
    row = store.db.execute('SELECT item_id FROM inbox WHERE session_id=? AND source_key=?',
                           (session_id, source_key)).fetchone()
    return row[0] if row else None


def active_channel_turn_count(store, platform, channel):
    return store.db.execute(
        "SELECT count(*) FROM turns t JOIN sessions s USING(session_id) "
        "WHERE t.state IN ('running','presenting') AND json_extract(s.data,'$.target.platform')=? "
        "AND json_extract(s.data,'$.target.channel')=?", (platform, channel)).fetchone()[0]


def ready_delivery_target(store, now):
    row = store.db.execute(
        "SELECT target FROM deliveries WHERE state IN ('pending','retrying','delivery_unknown') "
        "AND due<=? ORDER BY due,created LIMIT 1", (now,)).fetchone()
    return row[0] if row else None


def unresolved_incident_seen_at(store, key):
    row = store.db.execute('SELECT last_seen FROM incidents WHERE incident_key=? AND resolved IS NULL',
                           (key,)).fetchone()
    return row[0] if row else None


def unresolved_incident(store, key):
    return store.db.execute('SELECT code,detail FROM incidents WHERE incident_key=? AND resolved IS NULL',
                            (key,)).fetchone()


def registered_worker_bindings(store, platform):
    return store.db.execute(
        "SELECT w.*,s.data FROM workers w JOIN sessions s USING(session_id) "
        "WHERE w.state NOT IN ('closed','retired','lost') AND json_extract(s.data,'$.target.platform')=?",
        (platform,),
    ).fetchall()


def session_lease_values(store, session_id):
    return tuple(row[0] for row in store.db.execute('SELECT token FROM leases WHERE session_id=?',
                                                    (session_id,)))


def remove_source_projection(store, source, kind, key):
    store.db.execute('DELETE FROM imports WHERE source=? AND kind=? AND source_id=?', (source, kind, key))


def clear_confirmed_projection(store, source, kind, key, value):
    """An older delivery acknowledgement cannot delete a newer pointer."""
    store.db.execute('DELETE FROM imports WHERE source=? AND kind=? AND source_id=? AND dest_id=?',
                     (source, kind, key, value))


def refresh_source_projection(store, source, kind, key, value):
    store.db.execute("""INSERT INTO imports VALUES(?,?,?,?)
        ON CONFLICT(source,kind,source_id) DO UPDATE SET dest_id=excluded.dest_id""",
        (source, kind, key, value))


def begin_external_admission(store, item_id, *, source, kind, pointer):
    with store.tx():
        row = store.db.execute('SELECT state,source_context FROM inbox WHERE item_id=?', (item_id,)).fetchone()
        if not row or row['state'] not in {'queued', 'preparing'}:
            return None
        context = json.loads(row['source_context'] or '{}')
        context['admission_pending'] = True
        pointer = {**pointer, 'restore_state': row['state']}
        store.db.execute("UPDATE inbox SET state='preparing',source_context=? WHERE item_id=?",
                         (json.dumps(context), item_id))
        record_source_projection(store, source, kind, item_id, json.dumps(pointer))
        return pointer


def settle_external_admission(store, item_id, *, source, pending_kind, target_state, error=None, receipt=None):
    with store.tx():
        row = store.db.execute('SELECT source_context FROM inbox WHERE item_id=?', (item_id,)).fetchone()
        if row is None:
            raise ValueError('pending admission input is unavailable')
        context = json.loads(row[0] or '{}')
        context.pop('admission_pending', None)
        store.db.execute("UPDATE inbox SET state=?,source_context=?,error=? WHERE item_id=? AND state='preparing'",
                         (target_state, json.dumps(context), json.dumps(error) if error is not None else None, item_id))
        remove_source_projection(store, source, pending_kind, item_id)
        if receipt is not None:
            receipt_kind, payload = receipt
            record_source_projection(store, source, receipt_kind, item_id, json.dumps(payload))


def persist_live_projection(store, source, kind, key, value):
    with without_busy_wait(store.db):
        if value is None:
            remove_source_projection(store, source, kind, key)
        else:
            record_source_projection(store, source, kind, key, value, replace=True)


def original_source_reference(store, source, kind, dest):
    row = store.db.execute('SELECT source_id FROM imports WHERE source=? AND kind=? AND dest_id=?',
                           (source, kind, dest)).fetchone()
    return row[0] if row else None


def has_unstaged_running_turn(store, turn_id):
    row = store.db.execute('SELECT state FROM turns WHERE turn_id=?', (turn_id,)).fetchone()
    return bool(row and row['state']=='running' and not store.db.execute(
        'SELECT 1 FROM outputs WHERE turn_id=? LIMIT 1', (turn_id,)).fetchone())


def first_input_of_kind(store, session_id, turn_id, kind):
    row = store.db.execute('SELECT * FROM inbox WHERE session_id=? AND turn_id=? AND kind=? '
                           'ORDER BY created LIMIT 1', (session_id, turn_id, kind)).fetchone()
    return dict(row) if row else None


def binding_candidates(store, target, key, physical_id, native_key):
    key_expr = "coalesce(json_extract(data,'$.config.channel_session_key'),json_extract(data,'$.config.legacy_session'))"
    rows = store.db.execute("SELECT session_id FROM sessions WHERE json_extract(data,'$.target.platform')=? AND ("
        + key_expr + "=? OR session_id=? OR (json_extract(data,'$.target.channel')=? "
        "AND json_extract(data,'$.target.thread') IS ? AND "
        + key_expr + "=?))", (target.platform, key, physical_id, target.channel, target.thread, native_key))
    return [store.session(row[0]) for row in rows]


def historical_thread_binding(store, target, source_key):
    roots = store.db.execute("""SELECT session_id FROM sessions
        WHERE json_extract(data,'$.target.platform')=?
        AND json_extract(data,'$.target.channel')=?
        AND json_extract(data,'$.target.thread') IS NULL
        AND json_extract(data,'$.config.execution_base_session') IS NULL
        AND coalesce(json_extract(data,'$.config.ephemeral'),0)=0""", (target.platform, target.channel)).fetchall()
    for root in roots:
        sid = root['session_id']
        if store.db.execute("""SELECT 1 FROM inbox WHERE session_id=?
            AND (source_key=? OR json_extract(target,'$.thread')=?) LIMIT 1""",
            (sid, source_key, target.thread)).fetchone():
            return store.session(sid)
    return None


def session_exists(store, session_id):
    return store.db.execute('SELECT 1 FROM sessions WHERE session_id=?', (session_id,)).fetchone() is not None


def can_reset_idle_input(store, session_id, source_key):
    if store.active_turn(session_id):
        return False
    return not store.db.execute(
        "SELECT 1 FROM inbox WHERE session_id=? AND "
        "(source_key=? OR state IN ('preparing','queued','staged','processing')) LIMIT 1",
        (session_id, source_key),
    ).fetchone()


def default_input_mode(store, session_id, *, default='steer'):
    row = store.db.execute("SELECT default_mode FROM sessions WHERE session_id=?", (session_id,)).fetchone()
    return row[0] if row else default


def session_modes_by_identity(store, session_id, family_pattern):
    return store.db.execute('SELECT session_id,default_mode FROM sessions WHERE session_id=? OR session_id GLOB ?',
                            (session_id, family_pattern)).fetchall()


def earliest_scoped_input_session(store, source_key, platform, channel):
    row = store.db.execute("""SELECT session_id FROM inbox
        WHERE source_key=? AND json_extract(target,'$.platform')=? AND json_extract(target,'$.channel')=?
        ORDER BY created LIMIT 1""", (source_key, platform, channel)).fetchone()
    return row[0] if row else None


def other_pending_input(store, session_id, source_key):
    return store.db.execute(
        "SELECT 1 FROM inbox WHERE session_id=? AND source_key!=? "
        "AND state IN ('preparing','queued','staged','processing') LIMIT 1",
        (session_id, source_key)).fetchone() is not None


def ordered_delivery_receipts(store, delivery_id):
    return [row[0] for row in store.db.execute(
        'SELECT receipt FROM delivery_parts WHERE delivery_id=? ORDER BY ordinal', (delivery_id,))]


def turn_origin_inputs(store, session_id, turn_id):
    """Read the durable origin rows for this exact execution, in admission order."""
    return [dict(row) for row in store.db.execute(
        """SELECT rowid AS ordinal,item_id,actor,kind,source_key,target,parts,created,source_context
           FROM inbox WHERE session_id=? AND turn_id=? ORDER BY created,rowid""",
        (session_id, turn_id),
    )]


def private_child_ids(store, parent_id, target, *, access):
    return tuple(row[0] for row in store.db.execute(
        """SELECT session_id FROM sessions
           WHERE json_extract(data,'$.config.c2c_parent_session_id')=?
             AND json_extract(data,'$.target.platform')=?
             AND json_extract(data,'$.target.channel')=?
             AND json_extract(data,'$.config.hidden_c2c')=1
             AND json_extract(data,'$.config.execution_base_session') IS NULL
             AND coalesce(json_extract(data,'$.config.ephemeral'),0)=0
             AND coalesce(json_extract(data,'$.config.access'),'private')=?""",
        (parent_id, target.platform, target.channel, access),
    ))


@dataclass(frozen=True)
class ChildActivity:
    since_pending: float | None
    latest_turn: dict | None
    wakeups: tuple[dict, ...]


def child_activity(store, session_id):
    pending = store.db.execute(
        """SELECT min(created) FROM inbox WHERE session_id=?
           AND state IN ('preparing','queued','staged')""", (session_id,),
    ).fetchone()[0]
    turn = store.db.execute(
        """SELECT turn_id,state,started,finished FROM turns
           WHERE session_id=? ORDER BY started DESC LIMIT 1""", (session_id,),
    ).fetchone()
    wakeups = tuple(dict(row) for row in store.db.execute(
        """SELECT kind,min(created_at) AS since FROM wakeups
           WHERE session_id=? AND state='armed' AND kind IN ('systemd_unit','child_session')
           GROUP BY kind""", (session_id,),
    ))
    return ChildActivity(pending, dict(turn) if turn else None, wakeups)


def turn_custody(store, turn_id):
    row = store.db.execute(
        """SELECT session_id,target,context_decision,state,native_session_id
           FROM turns WHERE turn_id=?""", (turn_id,),
    ).fetchone()
    return dict(row) if row else None


def turn_target(store, turn_id):
    row = store.db.execute('SELECT target FROM turns WHERE turn_id=?', (turn_id,)).fetchone()
    return row['target'] if row else None


def turn_confirmed_input_ids(store, turn_id):
    return tuple(row[0] for row in store.db.execute(
        """SELECT item_id FROM inbox WHERE turn_id=? AND state IN ('processing','completed')
           ORDER BY created,rowid""", (turn_id,),
    ))


def thread_source_inputs(store, scope, source_key):
    return tuple(dict(row) for row in store.db.execute(
        """SELECT item_id,source_context,turn_id,state FROM inbox
           WHERE source_key=? AND kind='user' AND json_extract(target,'$.thread')=?""",
        (source_key, scope.thread),
    ))


def delivered_message_receipts(store, scope, message_id, *, receipt_id_field):
    return tuple(dict(row) for row in store.db.execute(
        """SELECT d.delivery_id,d.mode,d.state,d.target_item,d.request_key,d.parts,d.request,dp.receipt,dp.ordinal,
                  (SELECT count(*) FROM delivery_parts p WHERE p.delivery_id=d.delivery_id) part_count
           FROM deliveries d JOIN delivery_parts dp USING(delivery_id)
           WHERE json_extract(d.target,'$.platform')=?
             AND json_extract(d.target,'$.channel')=?
             AND json_extract(d.target,'$.thread')=?
             AND dp.state='delivered'
             AND EXISTS (SELECT 1 FROM json_each(dp.receipt,'$.messages') m
                         WHERE json_extract(m.value,?)=?)""",
        (scope.platform, scope.channel, scope.thread, '$.' + receipt_id_field, message_id),
    ))


def admitted_c2c_delivery_input(store, item_id, delivery_id):
    row = store.db.execute(
        """SELECT item_id,turn_id,state,target,source_context FROM inbox
           WHERE item_id=? AND kind='c2c' AND source_key=?""",
        (item_id, 'delivery:' + delivery_id),
    ).fetchone()
    return dict(row) if row else None


def admitted_source_actor(store, source_key):
    row = store.db.execute(
        "SELECT actor FROM inbox WHERE kind='user' AND source_key=? ORDER BY created,rowid LIMIT 1",
        (source_key,),
    ).fetchone()
    return row['actor'] if row else None


def first_session_user_actor(store, session_id):
    row = store.db.execute(
        "SELECT actor FROM inbox WHERE session_id=? AND kind='user' ORDER BY created,rowid LIMIT 1",
        (session_id,),
    ).fetchone()
    return row[0] if row else None


def is_turn_actor(store, session_id, turn_id, actor):
    """Check the first admitted input and any conflicting human authorship."""
    first = store.db.execute(
        "SELECT kind,actor FROM inbox WHERE session_id=? AND turn_id=? ORDER BY created,rowid LIMIT 1",
        (session_id, turn_id),
    ).fetchone()
    return bool(first and first['kind'] == 'user' and first['actor'] == actor
                and not store.db.execute(
                    "SELECT 1 FROM inbox WHERE session_id=? AND turn_id=? AND kind='user' AND actor IS NOT ? LIMIT 1",
                    (session_id, turn_id, actor),
                ).fetchone())


def session_user_origins(store, session_id):
    return tuple(dict(row) for row in store.db.execute(
        "SELECT actor,source_context FROM inbox WHERE session_id=? AND kind='user'",
        (session_id,),
    ))


def session_user_actors(store, session_id):
    return tuple(row['actor'] for row in store.db.execute(
        "SELECT DISTINCT actor FROM inbox WHERE session_id=? AND kind='user'", (session_id,),
    ))


def session_snippet_evidence(store, session_id, *, include_c2c_first):
    predicate = "kind IN ('user','c2c')" if include_c2c_first else "kind='user'"
    first = store.db.execute(
        f"SELECT parts,actor FROM inbox WHERE session_id=? AND {predicate} "
        "ORDER BY created,rowid LIMIT 1", (session_id,),
    ).fetchone()
    last = store.db.execute(
        "SELECT parts,actor FROM inbox WHERE session_id=? AND kind='user' "
        "ORDER BY created DESC,rowid DESC LIMIT 1", (session_id,),
    ).fetchone()
    result = store.db.execute(
        "SELECT result FROM turns WHERE session_id=? AND state='completed' AND result IS NOT NULL "
        "ORDER BY finished DESC,rowid DESC LIMIT 1", (session_id,),
    ).fetchone()
    return tuple(dict(row) if row else None for row in (first, last, result))


def latest_session_display_parts(store, session_id):
    row = store.db.execute(
        "SELECT parts FROM deliveries WHERE source_session=? AND mode='display' "
        "ORDER BY created DESC,rowid DESC LIMIT 1", (session_id,),
    ).fetchone()
    return row['parts'] if row else None


def inflight_since(store, session_id):
    row = store.db.execute(
        "SELECT started FROM turns WHERE session_id=? AND state IN ('running','presenting') "
        "ORDER BY started DESC,rowid DESC LIMIT 1", (session_id,),
    ).fetchone()
    if row and row['started'] is not None:
        return row['started']
    pending = store.db.execute(
        "SELECT MIN(created) AS earliest FROM inbox WHERE session_id=? AND state IN ('preparing','queued','staged')",
        (session_id,),
    ).fetchone()
    return pending['earliest'] if pending else None


def session_inflight(store, session_id):
    return (store.active_turn(session_id) is not None or store.db.execute(
        "SELECT 1 FROM turns WHERE session_id=? AND state IN ('running','presenting') LIMIT 1", (session_id,),
    ).fetchone() is not None or store.db.execute(
        "SELECT 1 FROM inbox WHERE session_id=? AND state IN ('preparing','queued','staged') LIMIT 1", (session_id,),
    ).fetchone() is not None)
