"""Task authority lives once per task; turns and queued obligations carry its key."""
from dataclasses import replace
import json
import time

from azimuthd.core.authority.model import TaskAuthority, level_at_least

VERSION = 22


def installed(db):
    return db.execute("""SELECT count(*) FROM sqlite_schema WHERE type='table'
                      AND name IN ('task_authority','turn_task_authority','subscription_task_authority',
                                   'wakeup_task_authority')
                      """).fetchone()[0] == 4


def migrate(db):
    """Add v22 without rewriting v21 work or inferring authority from history."""
    db.execute("""CREATE TABLE IF NOT EXISTS task_authority (
        task_id TEXT PRIMARY KEY,
        origin_actor TEXT NOT NULL,
        origin_field TEXT NOT NULL,
        writer_session_id TEXT NOT NULL,
        revision INTEGER NOT NULL CHECK(revision >= 1),
        determined_level TEXT NOT NULL,
        allowed_target_fields_json TEXT,
        intent_summary TEXT NOT NULL,
        source_message_refs_json TEXT NOT NULL,
        updated_at REAL NOT NULL,
        last_plan_ref TEXT
    )""")
    db.execute("""CREATE TABLE IF NOT EXISTS turn_task_authority (
        turn_id TEXT PRIMARY KEY REFERENCES turns(turn_id) ON DELETE CASCADE,
        task_id TEXT NOT NULL REFERENCES task_authority(task_id)
    )""")
    db.execute("CREATE INDEX IF NOT EXISTS turn_task_authority_task ON turn_task_authority(task_id)")
    db.execute("CREATE INDEX IF NOT EXISTS task_authority_writer ON task_authority(writer_session_id)")
    db.execute("""CREATE TABLE IF NOT EXISTS subscription_task_authority (
        subscription_id TEXT PRIMARY KEY REFERENCES event_subscriptions(id) ON DELETE CASCADE,
        task_id TEXT NOT NULL REFERENCES task_authority(task_id)
    )""")
    db.execute("""CREATE TABLE IF NOT EXISTS wakeup_task_authority (
        wakeup_id TEXT PRIMARY KEY REFERENCES wakeups(wakeup_id) ON DELETE CASCADE,
        task_id TEXT NOT NULL REFERENCES task_authority(task_id)
    )""")
    import_v21_obligations(db)
    db.execute("INSERT OR IGNORE INTO cortex_schema VALUES (?)", (VERSION,))


def import_v21_obligations(db):
    """Convert captured v21 identities only; no recipient/history promotion."""
    from azimuthd.core.policy.routes.route_view import configured_field_access, migrate_route_access

    queries = (
        ("subscription", """SELECT e.id, e.armed_principal, s.data FROM event_subscriptions e
          JOIN sessions s ON s.session_id=e.manager
          WHERE e.state IN ('active','ready','held') OR e.id IN
            (SELECT json_extract(source_context,'$.event_subscription') FROM inbox
             WHERE state IN ('queued','preparing','staged','processing'))"""),
        ("wakeup", """SELECT w.wakeup_id, json_extract(w.runtime_state,'$.armed_principal'), s.data
          FROM wakeups w JOIN sessions s ON s.session_id=w.session_id
          WHERE w.state='armed' OR w.wakeup_id IN
            (SELECT json_extract(source_context,'$.wakeup_id') FROM inbox
             WHERE state IN ('queued','preparing','staged','processing'))"""),
        ("turn", """SELECT t.turn_id, t.trust_lineage, s.data
          FROM turns t JOIN sessions s ON s.session_id=t.session_id WHERE t.state IN ('running','presenting')"""),
    )
    for kind, query in queries:
        for key, actor, raw in db.execute(query):
            if actor != "owner" and not (actor and actor.startswith("service:")):
                continue
            data = json.loads(raw)
            cfg = dict(data.get("config") or {})
            migrate_route_access(cfg)
            if actor == "owner" and (configured_field_access(cfg) != "private"
                                     or cfg.get("observation") or cfg.get("companion")):
                continue
            task_id = f"v21:{kind}:{key}"
            addr = data["target"]
            if get(db, task_id) is None:
                create(db, TaskAuthority(task_id, actor, f"{addr['platform']}:{addr['channel']}",
                                         data["session_id"] if kind == "turn" else task_id,
                                         determined_level="full"))
            table = {"turn": "turn_task_authority", "wakeup": "wakeup_task_authority",
                     "subscription": "subscription_task_authority"}[kind]
            db.execute(f"INSERT OR IGNORE INTO {table} VALUES (?,?)", (key, task_id))
    for key, raw, target, source_raw in db.execute("""SELECT d.delivery_id, d.request, d.source_target, s.data
          FROM deliveries d LEFT JOIN sessions s ON s.session_id=d.source_session
          WHERE d.mode='c2c' AND (d.state IN ('pending','sending','retrying','delivery_unknown')
            OR d.target_item IN (SELECT item_id FROM inbox
                                 WHERE state IN ('queued','preparing','staged','processing')))"""):
        request = json.loads(raw or "{}")
        if not isinstance(request, dict) or not target:
            continue
        provenance, service = request.get("c2c_provenance"), request.get("caller_service")
        if provenance == "owner" and not service:
            if request.get("source_public"):
                continue
            if source_raw:
                cfg = dict(json.loads(source_raw).get("config") or {})
                migrate_route_access(cfg)
                if configured_field_access(cfg) != "private" or cfg.get("observation") or cfg.get("companion"):
                    continue
            actor = "owner"
        elif provenance == "service" and service:
            actor = f"service:{service}"
        else:
            continue
        task_id = f"v21:delivery:{key}"
        addr = json.loads(target)
        if get(db, task_id) is None:
            create(db, TaskAuthority(task_id, actor, f"{addr['platform']}:{addr['channel']}", task_id,
                                     determined_level="full"))


def get(db, task_id, *, include_intent=True):
    intent_column = "intent_summary" if include_intent else "''"
    row = db.execute(f"""SELECT task_id,origin_actor,origin_field,writer_session_id,revision,determined_level,
                         allowed_target_fields_json,{intent_column},source_message_refs_json
                         FROM task_authority WHERE task_id=?""", (task_id,)).fetchone()
    if row is None:
        return None
    values = list(row)
    values[6] = None if values[6] is None else json.loads(values[6])
    values[8] = json.loads(values[8])
    return TaskAuthority(*values)


def turn(db, session_id, turn_id, *, include_intent=True):
    row = db.execute("""SELECT a.task_id FROM turn_task_authority a JOIN turns t ON t.turn_id=a.turn_id
                        WHERE t.turn_id=? AND t.session_id=?""", (turn_id, session_id)).fetchone()
    return get(db, row[0], include_intent=include_intent) if row else None


def create(db, task):
    db.execute("""INSERT INTO task_authority (task_id,origin_actor,origin_field,writer_session_id,revision,
                  determined_level,allowed_target_fields_json,intent_summary,source_message_refs_json,updated_at)
                  VALUES (?,?,?,?,?,?,?,?,?,?)""",
               (task.task_id, task.origin_actor, task.origin_field, task.writer_session_id, task.revision,
                task.determined_level,
                None if task.allowed_target_fields is None else json.dumps(task.allowed_target_fields),
                task.intent_summary, json.dumps(task.source_message_refs), time.time()))
    return task


def get_or_create(db, task):
    """Reuse a captured binding; callers serialize this with the obligation write."""
    if not db.in_transaction:
        raise RuntimeError("task_authority_capture_requires_transaction")
    return get(db, task.task_id) or create(db, task)


def import_native_identities(db):
    """Recover platform IDs from exact native input references, never the receiving room."""
    db.execute("""WITH proven AS MATERIALIZED (
        SELECT a.task_id, substr(a.origin_field,1,instr(a.origin_field,':')) || min(i.actor) AS actor
        FROM task_authority a CROSS JOIN json_each(a.source_message_refs_json) refs
        CROSS JOIN inbox i INDEXED BY inbox_source_key ON i.source_key=refs.value
        WHERE a.origin_actor='owner' AND i.kind='user' AND i.mode!='passive'
          AND i.actor IS NOT NULL AND i.actor!=''
          AND json_extract(i.target,'$.platform') || ':' || json_extract(i.target,'$.channel')=a.origin_field
        GROUP BY a.task_id HAVING count(DISTINCT i.actor)=1)
        UPDATE task_authority SET origin_actor=proven.actor FROM proven
        WHERE proven.task_id=task_authority.task_id""")
    # Pre-ledger local and attached turns may have neither an identity nor
    # a task. Keep in-flight custody without borrowing a passive sender.
    for tid, sid, data in db.execute("""SELECT t.turn_id,t.session_id,s.data FROM turns t
        JOIN sessions s USING(session_id) LEFT JOIN turn_task_authority b USING(turn_id)
        WHERE t.state IN ('running','presenting') AND b.task_id IS NULL""").fetchall():
        target = json.loads(data)['target']
        task = create(db, TaskAuthority('legacy-turn:' + tid, 'unverified',
            target['platform'] + ':' + target['channel'], sid))
        bind_turn(db, tid, task)


def bind_turn(db, turn_id, task):
    db.execute("INSERT INTO turn_task_authority VALUES (?,?)", (turn_id, task.task_id))
    return task


def freeze(db, task_id):
    """Materialize the authority at an independently scheduled admission."""
    if not task_id:
        return None
    from uuid import uuid4

    captured = get(db, task_id)
    if captured is None:
        raise KeyError(task_id)
    if captured.task_id == captured.writer_session_id:
        return captured.task_id
    key = 'scheduled:' + uuid4().hex
    create(db, replace(captured, task_id=key, writer_session_id=key))
    return key


def in_flight(db, writer, actor, origin_field):
    """Only a durable outstanding continuation keeps a native task open."""
    row = db.execute("""
        WITH pending(task_id) AS (
            SELECT l.task_id FROM wakeup_task_authority l JOIN wakeups w USING(wakeup_id)
            WHERE w.state='armed' AND w.kind IN ('child_session','systemd_unit')
            UNION SELECT l.task_id FROM subscription_task_authority l JOIN event_subscriptions e ON e.id=l.subscription_id
            WHERE e.state IN ('active','ready','held') AND e.once_only=1
            UNION SELECT l.task_id FROM turn_task_authority l JOIN turns t USING(turn_id)
            WHERE t.session_id!=? AND t.state IN ('running','presenting')
            UNION SELECT json_extract(d.request,'$.task_authority_id') FROM deliveries d
            WHERE d.state IN ('pending','sending','retrying','delivery_unknown') AND d.mode='c2c'
            UNION SELECT json_extract(i.source_context,'$.task_authority_id') FROM inbox i
            WHERE i.state IN ('queued','preparing','staged','processing') AND i.kind='c2c'
        )
        SELECT a.task_id FROM pending JOIN task_authority a USING(task_id)
        WHERE a.writer_session_id=? AND a.origin_actor=? AND a.origin_field=?
        ORDER BY a.updated_at DESC LIMIT 1
    """, (writer, writer, actor, origin_field)).fetchone()
    return get(db, row[0]) if row else None


def revise(db, task_id, writer, *, expected_revision, actor, message_ref, maximum_level, plan=False, **changes):
    """Compare-and-swap of a host-verified author update under the existing Store transaction."""
    current = get(db, task_id)
    if not current or current.writer_session_id != writer or current.origin_actor != actor:
        raise PermissionError("task_authority_readonly")
    if current.revision != expected_revision:
        raise ValueError("task_authority_stale")
    previous_plan = db.execute("SELECT last_plan_ref FROM task_authority WHERE task_id=?", (task_id,)).fetchone()[0]
    if (not message_ref or (plan and (message_ref == previous_plan or not current.source_message_refs
                                    or message_ref != current.source_message_refs[-1]))
            or (not plan and message_ref in current.source_message_refs)):
        raise PermissionError("task_authority_requires_new_input")
    writable = {"allowed_target_fields", "intent_summary"}
    if not plan:
        writable.add("determined_level")  # Host admission of a new native input only.
    if changes.keys() - writable:
        raise ValueError("invalid_task_authority_change")
    refs = current.source_message_refs if plan else (*current.source_message_refs, message_ref)
    updated = replace(current, **changes, revision=current.revision + 1, source_message_refs=refs)
    if not level_at_least(maximum_level, updated.determined_level):
        raise PermissionError("task_authority_level_exceeds_field_policy")
    result = db.execute("""UPDATE task_authority
        SET revision=?, determined_level=?, allowed_target_fields_json=?, intent_summary=?,
            source_message_refs_json=?, updated_at=?, last_plan_ref=?
        WHERE task_id=? AND revision=? AND writer_session_id=?""",
        (updated.revision, updated.determined_level,
         None if updated.allowed_target_fields is None else json.dumps(updated.allowed_target_fields),
         updated.intent_summary, json.dumps(updated.source_message_refs), time.time(), message_ref if plan else previous_plan,
         task_id, expected_revision, writer))
    if result.rowcount != 1:
        raise ValueError("task_authority_stale")
    return updated


def transfer_writer(db, previous, successor):
    """Called only after the existing host lead-handoff validates the successor."""
    db.execute("""UPDATE task_authority SET writer_session_id=?, updated_at=?
                  WHERE writer_session_id=?""", (successor, time.time(), previous))


def subscription(db, key):
    row = db.execute("SELECT task_id FROM subscription_task_authority WHERE subscription_id=?", (key,)).fetchone()
    return row[0] if row else None


def bind_subscription(db, key, task_id):
    if task_id is None:
        db.execute("DELETE FROM subscription_task_authority WHERE subscription_id=?", (key,))
    else:
        db.execute("""INSERT INTO subscription_task_authority VALUES (?,?)
                      ON CONFLICT(subscription_id) DO UPDATE SET task_id=excluded.task_id""", (key, task_id))


def wakeup(db, wakeup_id):
    row = db.execute("SELECT task_id FROM wakeup_task_authority WHERE wakeup_id=?", (wakeup_id,)).fetchone()
    return row[0] if row else None


def bind_wakeup(db, wakeup_id, task_id):
    db.execute("INSERT INTO wakeup_task_authority VALUES (?,?)", (wakeup_id, task_id))
