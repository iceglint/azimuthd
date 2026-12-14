"""Read-only custody observations used by trusted task plugins."""
from contextlib import contextmanager
import json
from pathlib import Path
import sqlite3


@contextmanager
def _reader(database, *, timeout=5):
    db = sqlite3.connect(Path(database).resolve().as_uri() + '?mode=ro', uri=True, timeout=timeout)
    db.row_factory = sqlite3.Row
    try:
        yield db
    finally:
        db.close()


def task_in_progress(database, *, session_id=None, target=None):
    with _reader(database) as db:
        if session_id is not None:
            row = db.execute(
                "SELECT 1 FROM turns WHERE session_id=? AND state='running'", (session_id,),
            ).fetchone()
        else:
            row = db.execute(
                """SELECT 1 FROM turns t JOIN sessions s USING(session_id)
                   WHERE t.state='running' AND json_extract(s.data,'$.target.platform')=?
                   AND json_extract(s.data,'$.target.channel')=?
                   AND json_extract(s.data,'$.target.thread') IS ? LIMIT 1""",
                tuple(target.get(key) for key in ('platform', 'channel', 'thread')),
            ).fetchone()
    return row is not None


def delivery_execution_states(database, delivery_id):
    with _reader(database) as db:
        row = db.execute(
            "SELECT d.state AS delivery,i.state AS item,t.state AS turn FROM deliveries d "
            "LEFT JOIN inbox i ON i.item_id=d.target_item LEFT JOIN turns t ON t.turn_id=i.turn_id "
            "WHERE d.delivery_id=?", (delivery_id,),
        ).fetchone()
    return dict(row) if row else None


def legacy_model_choices(database):
    """Read retired per-route choices without opening a writable Store."""
    if not database or not Path(database).is_file():
        return {}
    with _reader(database) as db:
        if not db.execute("SELECT 1 FROM sqlite_master WHERE name='model_defaults' AND type='table'").fetchone():
            return {}
        return {(platform, channel): json.loads(choice) if choice is not None else None
                for platform, channel, choice in db.execute('SELECT platform, channel, choice FROM model_defaults')}


def calibration_draft(store, channel, thread, actor):
    return store.db.execute(
        'SELECT state,source_key,response FROM calibration_drafts WHERE channel=? AND thread=? AND actor=?',
        (channel, thread, actor)).fetchone()


def pending_control(store, target, actor, *, operation, action, channel_scope=False):
    return bool(store.db.execute(
        """SELECT 1 FROM inbox
           WHERE actor=? AND state='queued' AND json_extract(control,'$.operation')=?
           AND json_extract(control,'$.action')=? AND json_extract(target,'$.platform')=?
           AND json_extract(target,'$.channel')=?
           AND (? OR json_extract(target,'$.thread')=?) LIMIT 1""",
        (actor, operation, action, target.platform, target.channel, channel_scope, target.thread),
    ).fetchone())


def put_calibration_draft(store, channel, thread, actor, state, source_key, response):
    with store.tx():
        store.db.execute(
            """INSERT INTO calibration_drafts(channel,thread,actor,state,source_key,response) VALUES(?,?,?,?,?,?)
               ON CONFLICT(channel,thread,actor) DO UPDATE
               SET state=excluded.state,source_key=excluded.source_key,response=excluded.response""",
            (channel, thread, actor, state, source_key, response))


def turn_count(store):
    return store.db.execute('SELECT count(*) FROM turns').fetchone()[0]


def observed_turns_after(database, finished, rowid, *, session_id=None, private_completed=False):
    query = 'SELECT t.rowid,t.session_id,t.turn_id,t.state,t.finished FROM turns t '
    if private_completed:
        query += ("JOIN sessions s USING (session_id) WHERE t.state='completed' "
                  "AND NOT coalesce(json_extract(s.data,'$.config.public'),0) "
                  "AND NOT coalesce(json_extract(s.data,'$.config.semi_public'),0) "
                  "AND NOT coalesce(json_extract(s.data,'$.config.ephemeral'),0) "
                  "AND NOT coalesce(json_extract(s.data,'$.config.observation'),0) ")
    else:
        query += "WHERE t.state!='presenting' "
    query += 'AND t.finished IS NOT NULL AND (t.finished,t.rowid)>(?,?)'
    args = (finished, rowid)
    if session_id:
        query += ' AND t.session_id=?'
        args += (session_id,)
    with _reader(database) as db:
        return [dict(r) for r in db.execute(query+' ORDER BY t.finished,t.rowid', args)]


def input_session_for_native_message(database, session_pattern, native_id, *, timeout=1.5):
    with _reader(database, timeout=timeout) as db:
        row = db.execute("""SELECT session_id FROM inbox WHERE session_id LIKE ?
            AND (json_extract(source_context,'$.message_ts')=? OR json_extract(source_context,'$.thread_ts')=?)
            LIMIT 1""", (session_pattern, native_id, native_id)).fetchone()
    return row[0] if row else None


def active_lease_contexts(database, session_id, task_id):
    with _reader(database, timeout=3) as db:
        return [row[0] for row in db.execute(
            'SELECT context FROM leases WHERE session_id=? AND task_id=? AND active=1', (session_id, task_id))]


def foreign_native_binding(database, native_id, session_id):
    with _reader(database) as db:
        found = db.execute(
            'SELECT 1 FROM turns WHERE native_session_id=? AND session_id!=? '
            "UNION ALL SELECT 1 FROM sessions WHERE json_extract(data,'$.native_session_id')=? "
            'AND session_id!=? LIMIT 1', (native_id, session_id, native_id, session_id)).fetchone()
    return found is not None


def persisted_session_payload(database, session_id, *, timeout=5):
    with _reader(database, timeout=timeout) as db:
        row = db.execute('SELECT data FROM sessions WHERE session_id=?', (session_id,)).fetchone()
    return row[0] if row else None


def has_unovertaken_display(database, session_id, turn_id, platform, channel, option):
    with _reader(database) as db:
        row = db.execute("""SELECT 1 FROM deliveries d
            WHERE d.source_session=? AND d.mode='display' AND d.state='delivered'
              AND json_extract(d.request,'$.source_turn_id')=?
              AND json_extract(d.request,?)=1
              AND json_extract(d.target,'$.platform')=?
              AND json_extract(d.target,'$.channel')=?
              AND json_extract(d.target,'$.thread') IS NULL
              AND NOT EXISTS(SELECT 1 FROM inbox i WHERE i.session_id=d.source_session
                AND i.turn_id=? AND i.kind='user' AND i.created>d.created)
            LIMIT 1""", (session_id, turn_id, '$.'+option, platform, channel, turn_id)).fetchone()
    return row is not None


def retained_turn_and_owner(database, turn_id):
    with _reader(database) as db:
        turn = db.execute('SELECT * FROM turns WHERE turn_id=?', (turn_id,)).fetchone()
        if turn is None:
            raise ValueError('original turn not found')
        owner = db.execute('SELECT * FROM runtime_owners WHERE session_id=?', (turn['session_id'],)).fetchone()
    return dict(turn), dict(owner) if owner else None


def original_input_alias(database, source, item_id):
    with _reader(database) as db:
        row = db.execute("SELECT min(source_id) FROM imports WHERE source=? AND kind IN ('input','live-input') "
                         'AND dest_id=?', (source, item_id)).fetchone()
    return row[0]


def live_input_source_ids(database, source):
    with _reader(database) as db:
        return {row[0] for row in db.execute("SELECT source_id FROM imports WHERE source=? AND kind='live-input'", (source,))}


def retained_thread_bindings(database, platform, channel, thread):
    with _reader(database) as db:
        rows = db.execute("""SELECT data FROM sessions
            WHERE json_extract(data,'$.target.platform')=? AND json_extract(data,'$.target.channel')=?
              AND json_extract(data,'$.target.thread')=?""", (platform, channel, thread))
        return [json.loads(row[0]) for row in rows]


def control_history_receipts(database, session_pattern, operation):
    with _reader(database) as db:
        sources = [r[0] for r in db.execute(
            "SELECT source_key FROM inbox WHERE session_id GLOB ? AND json_extract(control,'$.operation')=?",
            (session_pattern, operation))]
        receipts = [row[0] for row in db.execute(
            "SELECT p.receipt FROM deliveries d JOIN delivery_parts p USING(delivery_id) "
            "WHERE d.source_session GLOB ? AND d.request_key GLOB 'control:*'", (session_pattern,))]
    return sources, receipts


def observation_custody(database, observations, *, platform, channel):
    """One read snapshot for pending observation tasks and their effects."""
    found = {}
    with _reader(database, timeout=0.1) as db:
        db.execute('BEGIN')
        for session_id, source_key in observations:
            turn = db.execute("SELECT turn_id,state,finished FROM turns WHERE session_id=? ORDER BY started DESC LIMIT 1",
                              (session_id,)).fetchone()
            queued, receipts, output = None, (), False
            if not turn:
                queued = db.execute('SELECT state FROM inbox WHERE session_id=? AND source_key=?',
                                    (session_id, source_key)).fetchone()
            elif turn['finished'] and turn['state']!='running':
                receipts = db.execute("""SELECT state,updated FROM deliveries
                    WHERE source_session=? AND json_extract(target,'$.platform')=?
                      AND json_extract(target,'$.channel')=? AND mode='display'
                      AND request_key NOT GLOB 'turn-error:*' AND request_key NOT GLOB 'worker-lost:*'
                    ORDER BY updated""", (session_id, platform, channel)).fetchall()
                if not any(part['state'] not in {'delivery_failed', 'cancelled'} for part in receipts):
                    output = db.execute('SELECT 1 FROM outputs WHERE turn_id=?', (turn['turn_id'],)).fetchone() is not None
            found[session_id, source_key] = turn, queued, receipts, output
    return found


def retained_input_query(item_ids):
    """Stable read-only query for an operator's recovery transcript."""
    ids = ','.join("'" + item_id.replace("'", "''") + "'" for item_id in item_ids)
    return 'SELECT item_id,kind,parts,source_context FROM inbox WHERE item_id IN (' + ids + ') ORDER BY created,rowid'


def mutate_consumed_contexts(database, session_id, turn_id, item_ids, transform, *, timeout=15):
    """Update history marks only for inputs already bound to this Core turn."""
    with _material_writer(database, timeout=timeout, immediate=False) as db:
        session = db.execute('SELECT data FROM sessions WHERE session_id=?', (session_id,)).fetchone()
        current = json.loads(session[0]) if session and session[0] else {}
        for item in item_ids:
            row = db.execute('SELECT source_key,source_context FROM inbox WHERE item_id=? AND turn_id=?',
                             (item, turn_id)).fetchone()
            if row is None:
                continue
            context = json.loads(row['source_context'] or '{}')
            transform(current, row['source_key'], context)
            db.execute('UPDATE inbox SET source_context=? WHERE item_id=? AND turn_id=?',
                       (json.dumps(context, ensure_ascii=False), item, turn_id))


def set_history_pending(database, item_id, records, *, timeout=15):
    with _material_writer(database, timeout=timeout, immediate=False) as db:
        row = db.execute('SELECT source_context FROM inbox WHERE item_id=?', (item_id,)).fetchone()
        if row is None:
            return
        data = json.loads(row[0] or '{}')
        data['history_pending'] = records
        db.execute('UPDATE inbox SET source_context=? WHERE item_id=?',
                   (json.dumps(data, ensure_ascii=False), item_id))


def conversation_admission_history(database, session_id, *, timeout=15):
    with _reader(database, timeout=timeout) as db:
        return db.execute('''SELECT i.item_id,i.kind,i.state,i.created,i.source_key,i.source_context,t.native_session_id
            FROM inbox i LEFT JOIN turns t ON t.turn_id=i.turn_id WHERE i.session_id=?''',
            (session_id,)).fetchall()


def delivered_external_receipts(database, session_id, platform, channel, *, since, thread=None):
    constraint = ("""AND (json_extract(d.target,'$.thread')=?
                    OR (json_extract(d.target,'$.thread') IS NULL AND instr(dp.receipt,?)>0))""" if thread else '')
    args = (since, session_id, platform, channel) + ((thread, thread) if thread else ())
    with _reader(database, timeout=10) as db:
        return [row[0] for row in db.execute("""SELECT dp.receipt FROM deliveries d JOIN delivery_parts dp USING(delivery_id)
            WHERE d.mode='display' AND d.updated>=? AND d.source_session!=?
              AND d.request_key NOT LIKE 'turn:%' AND d.request_key NOT LIKE 'goal:%'
              AND d.request_key NOT LIKE 'progress:%' AND d.request_key NOT LIKE 'thread-runtime:%'
              AND d.request_key NOT LIKE 'announce:%' AND d.request_key NOT LIKE 'control:%'
              AND json_extract(d.target,'$.platform')=? AND json_extract(d.target,'$.channel')=?
              AND dp.state='delivered' """ + constraint, args)]


def session_delivery_receipts(database, session_id, *, timeout=15):
    with _reader(database, timeout=timeout) as db:
        return [row[0] for row in db.execute("""SELECT dp.receipt FROM deliveries d JOIN delivery_parts dp USING(delivery_id)
            WHERE d.source_session=?""", (session_id,))]


def turn_and_input_time_bounds(database, session_id, excluded_turn, *, timeout=15):
    with _reader(database, timeout=timeout) as db:
        turns = db.execute("""SELECT min(started),max(started) FROM turns
            WHERE session_id=? AND turn_id!=? AND state IN ('running','presenting','completed')""",
            (session_id, excluded_turn)).fetchone()
        first = db.execute("SELECT min(created) FROM inbox WHERE session_id=? AND kind IN ('user','c2c')",
                           (session_id,)).fetchone()[0]
    return turns[0], turns[1], first


def has_previous_turn(database, session_id, excluded_turn, *, unbound_only=False, timeout=15):
    with _reader(database, timeout=timeout) as db:
        constraint = ' AND native_session_id IS NULL' if unbound_only else ''
        return db.execute("SELECT 1 FROM turns WHERE session_id=? AND turn_id!=? "
                          "AND state IN ('running','presenting','completed')"+constraint+' LIMIT 1',
                          (session_id, excluded_turn)).fetchone() is not None


def consumed_contexts(database, session_id, *, timeout=15):
    with _reader(database, timeout=timeout) as db:
        return [row[0] for row in db.execute(
            "SELECT source_context FROM inbox WHERE session_id=? AND state IN ('processing','completed')",
            (session_id,))]


def input_content(database, item_id):
    with _reader(database) as db:
        row = db.execute('SELECT parts,source_context FROM inbox WHERE item_id=?', (item_id,)).fetchone()
        return (row['parts'], row['source_context']) if row else None


def record_input_material(database, item_id, transform):
    """Atomically replace an input's material and optional delivery pointer."""
    with _material_writer(database) as db:
        row = db.execute('SELECT parts,source_context FROM inbox WHERE item_id=?', (item_id,)).fetchone()
        if row is None:
            raise ValueError('voice input is unavailable')
        parts, context = json.loads(row['parts']), json.loads(row['source_context'] or '{}')
        changed, pointer = transform(parts, context)
        if not changed:
            return
        db.execute('UPDATE inbox SET parts=?,source_context=? WHERE item_id=?',
                   (json.dumps(parts, ensure_ascii=False), json.dumps(context, ensure_ascii=False), item_id))
        if pointer is not None:
            db.execute('INSERT OR IGNORE INTO imports VALUES(?,?,?,?)', pointer)


@contextmanager
def _material_writer(database, *, timeout=15, immediate=True):
    db = sqlite3.connect(database, timeout=timeout)
    db.row_factory = sqlite3.Row
    try:
        with db:
            if immediate:
                db.execute('BEGIN IMMEDIATE')
            yield db
    finally:
        db.close()


def import_external_history(root, source, core=None):
    """Run the local IO import action without reserving a model worker."""
    from azimuthd.tools import local_config
    from azimuthd.tools.history import history_path
    from azimuthd.tools.history.importers import import_all

    core_path = Path(core) if core else local_config.core_db()
    return import_all(history_path(core_path.parent if core else None), core_path, source, [root])
