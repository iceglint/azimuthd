"""Control custody and input provenance for trusted Surface entry points."""
import json
from .wire import dumps


def set_pending_delivery_options(store, session_id, request_key, options):
    """Change presentation options only before the first delivery attempt."""
    with store.tx():
        row = store.db.execute(
            "SELECT delivery_id,request FROM deliveries WHERE source_session=? AND request_key=? "
            "AND state='pending' AND attempts=0", (session_id, request_key)).fetchone()
        if row is None:
            return
        try:
            request = json.loads(row['request'] or '{}')
        except ValueError:
            request = {}
        if not isinstance(request, dict):
            request = {}
        if all(request.get(key) == value for key, value in options.items()):
            return
        store.db.execute('UPDATE deliveries SET request=? WHERE delivery_id=?',
                         (dumps({**request, **options}), row['delivery_id']))


def delivery_request(store, session_id, request_key):
    return store.db.execute('SELECT delivery_id,request,target FROM deliveries '
                            'WHERE source_session=? AND request_key=?', (session_id, request_key)).fetchone()


def active_channel_turns(store, platform, channel):
    return store.db.execute("""SELECT t.session_id,t.turn_id FROM turns t JOIN sessions s USING(session_id)
        WHERE t.state IN ('running','presenting') AND json_extract(s.data,'$.target.platform')=?
          AND json_extract(s.data,'$.target.channel')=?
          AND coalesce(json_extract(s.data,'$.config.observation'),0)=0
        ORDER BY CASE WHEN t.state='running' THEN 0 ELSE 1 END,t.started DESC""", (platform, channel)).fetchall()


def active_or_queued_channel_session(store, platform, channel):
    row = store.db.execute("""SELECT s.session_id FROM sessions s
        WHERE json_extract(s.data,'$.target.platform')=? AND json_extract(s.data,'$.target.channel')=?
          AND coalesce(json_extract(s.data,'$.config.observation'),0)=0
          AND (EXISTS(SELECT 1 FROM turns t WHERE t.session_id=s.session_id AND t.state IN ('running','presenting'))
            OR EXISTS(SELECT 1 FROM inbox i WHERE i.session_id=s.session_id AND i.state IN ('preparing','queued','staged')))
        ORDER BY (SELECT max(ts) FROM (
          SELECT max(started) AS ts FROM turns WHERE session_id=s.session_id
          UNION ALL SELECT max(created) AS ts FROM inbox WHERE session_id=s.session_id)) DESC LIMIT 1""",
        (platform, channel)).fetchone()
    return row['session_id'] if row else None


def stoppable_channel_sessions(store, platform, channel):
    return [r['session_id'] for r in store.db.execute("""SELECT s.session_id FROM sessions s
        WHERE json_extract(s.data,'$.target.platform')=? AND json_extract(s.data,'$.target.channel')=?
          AND coalesce(json_extract(s.data,'$.config.observation'),0)=0
          AND (EXISTS(SELECT 1 FROM turns t WHERE t.session_id=s.session_id AND t.state IN ('running','presenting'))
            OR EXISTS(SELECT 1 FROM inbox i WHERE i.session_id=s.session_id AND i.control IS NULL
                AND i.state IN ('preparing','queued','staged'))
            OR EXISTS(SELECT 1 FROM wakeups w WHERE w.session_id=s.session_id AND w.state='armed'))
        ORDER BY s.session_id""", (platform, channel))]


def input_by_source(store, source_key):
    return store.db.execute('SELECT * FROM inbox WHERE source_key=?', (source_key,)).fetchone()


def input_by_id(store, item_id):
    return store.db.execute('SELECT * FROM inbox WHERE item_id=?', (item_id,)).fetchone()


def add_input_context_fields(store, item_id, fields):
    row = input_by_id(store, item_id)
    store.db.execute('UPDATE inbox SET source_context=? WHERE item_id=?',
                     (dumps({**json.loads(row['source_context']), **fields}), item_id))


def admitted_control_id(store, source_key, operations):
    if not operations:
        return None
    placeholders = ','.join('?' for _ in operations)
    row = store.db.execute('SELECT item_id FROM inbox WHERE source_key=? '
        f"AND json_extract(control,'$.operation') IN ({placeholders})", (source_key, *operations)).fetchone()
    return row[0] if row else None


def running_bound_turn(store, session_id, turn_id):
    return store.db.execute("SELECT * FROM turns WHERE session_id=? AND turn_id=? AND state='running'",
                            (session_id, turn_id)).fetchone()


def turn_inputs_in_admission_order(store, session_id, turn_id):
    return store.db.execute('SELECT kind,state,actor,source_key,source_context,target FROM inbox '
                            'WHERE turn_id=? AND session_id=? ORDER BY rowid', (turn_id, session_id)).fetchall()


def running_task_origin(store, identity):
    return store.db.execute("""SELECT i.* FROM inbox i LEFT JOIN imports m ON m.dest_id=i.item_id
        AND m.kind IN ('input','live-input') JOIN turns t ON t.turn_id=i.turn_id
        WHERE (i.item_id=? OR m.source_id=? OR i.turn_id=?) AND t.state='running' AND i.state='processing'
        ORDER BY i.created LIMIT 1""", (identity, identity, identity)).fetchone()


def newest_processing_inputs(store, turn_id):
    return store.db.execute("SELECT * FROM inbox WHERE turn_id=? AND state='processing' "
                            'ORDER BY created DESC,rowid DESC LIMIT 2', (turn_id,)).fetchall()


def first_processing_input(store, turn_id, item_id=None):
    return store.db.execute("SELECT * FROM inbox WHERE turn_id=? AND state='processing' AND (? IS NULL OR item_id=?) "
                            'ORDER BY created,rowid LIMIT 1', (turn_id, item_id, item_id)).fetchone()


def forwarded_input_origin(store, source, item_id):
    row = store.db.execute("SELECT source_id FROM imports WHERE source=? AND kind IN ('input','live-input') "
                           'AND dest_id=? ORDER BY kind LIMIT 1', (source, item_id)).fetchone()
    return row[0] if row else None


def newest_processing_user_origin(store, turn_id):
    row = store.db.execute("SELECT source_context FROM inbox WHERE turn_id=? AND kind='user' AND state='processing' "
                           'ORDER BY created DESC,rowid DESC LIMIT 1', (turn_id,)).fetchone()
    return row[0] if row else None


def has_newer_pending_user_input(store, session_id, created, ordinal):
    return store.db.execute("""SELECT 1 FROM inbox
        WHERE session_id=? AND kind='user' AND (created,rowid)>(?,?)
          AND state IN ('preparing','queued','staged','processing') LIMIT 1""",
        (session_id, created, ordinal)).fetchone() is not None


def has_user_input_for_turn(store, session_id, turn_id):
    return store.db.execute("SELECT 1 FROM inbox WHERE session_id=? AND turn_id=? AND kind='user' "
                            "AND coalesce(disposition,'')!='steer_rejected' LIMIT 1",
                            (session_id, turn_id)).fetchone() is not None


def original_c2c_sender(store, session_id):
    return store.db.execute(
        "SELECT json_extract(source_context,'$.source_session') AS sender FROM inbox "
        "WHERE session_id=? AND kind='c2c' AND source_key LIKE 'delivery:%' ORDER BY created LIMIT 1",
        (session_id,)).fetchone()


def pending_wakeup_projections(store, session_id):
    return store.db.execute("SELECT wakeup_id,kind,spec,created_at FROM wakeups "
                            "WHERE session_id=? AND state='armed' ORDER BY created_at",
                            (session_id,)).fetchall()


def first_dialogue_parts(store, session_id):
    row = store.db.execute("SELECT parts FROM inbox WHERE session_id=? AND kind IN ('user','c2c') "
                           "ORDER BY created LIMIT 1", (session_id,)).fetchone()
    return row[0] if row else None


def delivered_or_pending_outputs(store, session_id, prefix):
    return store.db.execute("SELECT request_key,parts FROM deliveries WHERE source_session=? "
                            "AND substr(request_key,1,?)=? AND state!='delivery_failed'",
                            (session_id, len(prefix), prefix)).fetchall()
