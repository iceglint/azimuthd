"""Event state lives in the same transaction and database as Inbox."""
DDL = """
CREATE TABLE IF NOT EXISTS event_subscriptions(
 id TEXT PRIMARY KEY, platform TEXT NOT NULL, channel TEXT NOT NULL,
 manager TEXT NOT NULL, manager_public INTEGER NOT NULL, session_id TEXT NOT NULL,
 type TEXT NOT NULL, source TEXT, subject TEXT, filters TEXT NOT NULL,
 mode TEXT NOT NULL, busy TEXT NOT NULL, cooldown REAL NOT NULL,
 coalesce TEXT NOT NULL, once_only INTEGER NOT NULL, expires REAL, mutex TEXT,
 created REAL NOT NULL, updated REAL NOT NULL, state TEXT NOT NULL,
 last_admitted REAL, revision INTEGER NOT NULL DEFAULT 1);
CREATE INDEX IF NOT EXISTS event_subscriptions_match
 ON event_subscriptions(type,source,subject) WHERE state='active';
CREATE INDEX IF NOT EXISTS event_subscriptions_scope ON event_subscriptions(platform,channel,created);
CREATE INDEX IF NOT EXISTS event_subscriptions_target ON event_subscriptions(session_id) WHERE state='active';
CREATE INDEX IF NOT EXISTS event_subscriptions_expiry ON event_subscriptions(expires) WHERE state='active';
CREATE TABLE IF NOT EXISTS events(
 source TEXT NOT NULL, event_id TEXT NOT NULL, type TEXT NOT NULL, subject TEXT NOT NULL,
 payload TEXT, public_payload TEXT, scope TEXT, occurred REAL NOT NULL, accepted REAL NOT NULL,
 retry_until REAL, primary_items TEXT NOT NULL,
 PRIMARY KEY(source,event_id));
CREATE INDEX IF NOT EXISTS events_retry_until ON events(retry_until) WHERE retry_until IS NOT NULL;
CREATE INDEX IF NOT EXISTS events_payload ON events(accepted) WHERE payload IS NOT NULL;
CREATE TABLE IF NOT EXISTS event_matches(
 source TEXT NOT NULL, event_id TEXT NOT NULL, subscription TEXT NOT NULL, revision INTEGER NOT NULL,
 state TEXT NOT NULL, item_id TEXT, due REAL, ancestry TEXT,
 PRIMARY KEY(source,event_id,subscription),
 FOREIGN KEY(source,event_id) REFERENCES events(source,event_id) ON DELETE CASCADE);
CREATE INDEX IF NOT EXISTS event_matches_pending
 ON event_matches(subscription,due) WHERE state='pending';
CREATE INDEX IF NOT EXISTS event_matches_due ON event_matches(due) WHERE state='pending';
CREATE INDEX IF NOT EXISTS event_matches_item ON event_matches(item_id) WHERE item_id IS NOT NULL;
CREATE TABLE IF NOT EXISTS event_native_pending(
 seq INTEGER PRIMARY KEY, event_id TEXT NOT NULL, type TEXT NOT NULL, subject TEXT NOT NULL,
 payload TEXT NOT NULL, scope TEXT, cause_turn TEXT, captured REAL NOT NULL, subscribers TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS event_immediate_wakeups(
 session_id TEXT NOT NULL, request_key TEXT NOT NULL, generation TEXT NOT NULL,
 source TEXT NOT NULL, event_id TEXT NOT NULL, wakeup_id TEXT NOT NULL, item_id TEXT,
 created REAL NOT NULL, PRIMARY KEY(session_id,request_key,generation),
 UNIQUE(source,event_id));
CREATE INDEX IF NOT EXISTS event_immediate_old_wakeup ON event_immediate_wakeups(wakeup_id);
"""


def _progress(db):
    # Draining and rollback writers use positional INSERTs into event_runs.
    db.execute("""CREATE TABLE IF NOT EXISTS event_run_progress(
        run_id TEXT PRIMARY KEY REFERENCES event_runs(run_id) ON DELETE CASCADE,
        payload TEXT NOT NULL)""")


def install(db, *, progress_only=False, obligations_only=False):
    if progress_only:
        return _progress(db)
    if obligations_only:
        columns = {row[1] for row in db.execute('PRAGMA table_info(event_subscriptions)')}
        if 'claim_task_id' not in columns:
            db.execute('ALTER TABLE event_subscriptions ADD COLUMN claim_task_id TEXT')
        return
    for statement in DDL.split(';'):
        if statement.strip():
            db.execute(statement)
    _upgrade(db)
    for table, upon, when, prefix, obj, scope, turn in (
        ('turns', 'INSERT', "NEW.state='running'", 'turn', 'NEW.turn_id', 'NEW.target', 'NEW.turn_id'),
        ('turns', 'UPDATE OF state', 'OLD.state!=NEW.state', 'turn', 'NEW.turn_id', 'NEW.target', 'NEW.turn_id'),
        ('deliveries', 'INSERT', "NEW.state='pending'", 'delivery', 'NEW.delivery_id',
         'NEW.source_target', "json_extract(NEW.request,'$.source_turn_id')"),
        ('deliveries', 'UPDATE OF state', 'OLD.state!=NEW.state',
         'delivery', 'NEW.delivery_id', 'NEW.source_target', "json_extract(NEW.request,'$.source_turn_id')"),
        ('inbox', 'UPDATE OF state', "NEW.kind='c2c' AND OLD.state!=NEW.state AND NEW.state IN "
         "('processing','completed','interrupted','failed','unknown')", 'c2c.consumption', 'NEW.item_id', 'NEW.target', 'NEW.turn_id'),
    ):
        op = 'insert' if upon == 'INSERT' else 'update'
        event_type = f"('{prefix}.' || NEW.state)"
        selector = f"""((barrier=0 AND type={event_type} AND (source IS NULL OR source='cortex')
            AND (subject IS NULL OR subject={obj})) OR (barrier=1 AND EXISTS (
            SELECT 1 FROM event_subscription_members b WHERE b.subscription_id=event_subscriptions.id
            AND b.state='pending' AND (b.source IS NULL OR b.source='cortex') AND (b.subject IS NULL OR b.subject={obj})
            AND {event_type} IN (SELECT value FROM json_each(b.type_list_json)))))"""
        db.execute(f"DROP TRIGGER IF EXISTS event_capture_{table}_{op}")
        # Future facts only, and no extra row for a lifecycle type nobody subscribes to.
        db.execute(f"""
        CREATE TRIGGER event_capture_{table}_{op} AFTER {upon} ON {table}
        WHEN ({when}) AND EXISTS(
          SELECT 1 FROM event_subscriptions WHERE state='active' AND {selector})
        BEGIN
          INSERT INTO event_native_pending(event_id,type,subject,payload,scope,cause_turn,captured,subscribers)
          VALUES({obj} || ':' || NEW.state || ':' || lower(hex(randomblob(16))),
                 {event_type},{obj},json_object('state',NEW.state),{scope},{turn},
                 (julianday('now') - 2440587.5)*86400.0,
                 (SELECT json_group_object(id,revision) FROM event_subscriptions WHERE state='active' AND {selector}
                  AND (expires IS NULL OR expires>(julianday('now') - 2440587.5)*86400.0)));
        END
        """)

def _upgrade(db):
    for table, columns in {
        'events': 'terminal INTEGER NOT NULL DEFAULT 0, retain_until REAL, waitpoint_id TEXT, run_id TEXT, owner_sid TEXT, digest TEXT',
        'event_subscriptions': """wait_mode TEXT DEFAULT 'standing', combinator TEXT DEFAULT 'one',
            fail_fast INTEGER DEFAULT 0, fail_types_json TEXT DEFAULT '[]', auto_cancel_rest INTEGER DEFAULT 1,
            remaining_count INTEGER DEFAULT 1, timeout_at REAL, wait_key TEXT, selector_digest TEXT,
            claim_mode TEXT DEFAULT 'async', claim_generation INTEGER DEFAULT 0, claim_task_id TEXT, run_id TEXT,
            result_json TEXT, barrier INTEGER DEFAULT 0""",
        'turns': 'run_id TEXT, suspected_false_positive INTEGER DEFAULT 0, event_error_code TEXT',
        'deliveries': 'event_run_id TEXT',
    }.items():
        present = {r[1] for r in db.execute('PRAGMA table_info('+table+')')}
        for column in columns.split(','):
            if column.split()[0] not in present:
                db.execute(f'ALTER TABLE {table} ADD COLUMN {column}')
    for statement in """
    CREATE TABLE IF NOT EXISTS event_waitpoints(
      waitpoint_id TEXT PRIMARY KEY, owner_session_id TEXT, owner_route_id TEXT, audience_scope TEXT,
      kind TEXT, subject TEXT, allowed_publisher TEXT, token_hash TEXT UNIQUE, state TEXT,
      terminal_event_id TEXT, canonical_digest TEXT, monitor_instance_json TEXT,
      created_at REAL, expires_at REAL, resolved_at REAL, copy_parent INTEGER);
    CREATE TABLE IF NOT EXISTS event_subscription_members(
      subscription_id TEXT, member_key TEXT, type_list_json TEXT, source TEXT, subject TEXT,
      filters_json TEXT, state TEXT, matched_event_id TEXT, matched_source TEXT,
      matched_payload_json TEXT, settled_at REAL, PRIMARY KEY(subscription_id,member_key));
    CREATE INDEX IF NOT EXISTS match_by_subscription ON event_matches(subscription,revision);
    CREATE INDEX IF NOT EXISTS event_live_blockers ON event_subscriptions(session_id,run_id) WHERE wait_mode='blocking';
    CREATE INDEX IF NOT EXISTS event_turn_inputs ON inbox(turn_id) WHERE actor='cortex:event';
    CREATE INDEX IF NOT EXISTS open_monitors ON event_waitpoints(expires_at) WHERE state='open';
    CREATE INDEX IF NOT EXISTS held_sessions ON event_subscriptions(subject) WHERE state='held';
    CREATE INDEX IF NOT EXISTS member_lookup ON event_subscription_members(subject,source) WHERE state='pending';
    CREATE INDEX IF NOT EXISTS member_pin ON event_subscription_members(matched_source,matched_event_id);
    CREATE INDEX IF NOT EXISTS latch_lookup ON events(subject,type,accepted DESC) WHERE terminal=1;
    CREATE INDEX IF NOT EXISTS barrier_timeout ON event_subscriptions(timeout_at) WHERE state='active';
    CREATE UNIQUE INDEX IF NOT EXISTS wait_identity ON event_subscriptions(manager,run_id,wait_key) WHERE wait_key IS NOT NULL;
    CREATE TABLE IF NOT EXISTS event_runs(run_id TEXT PRIMARY KEY,session_id TEXT,state TEXT,started REAL,finished REAL);
    CREATE UNIQUE INDEX IF NOT EXISTS open_run ON event_runs(session_id) WHERE finished IS NULL;
    CREATE INDEX IF NOT EXISTS run_turns ON turns(run_id,started);
    CREATE INDEX IF NOT EXISTS run_deliveries ON deliveries(event_run_id) WHERE mode='c2c';
    CREATE TABLE IF NOT EXISTS event_dirty(sid TEXT PRIMARY KEY);
    CREATE TABLE IF NOT EXISTS event_turns(turn_id TEXT PRIMARY KEY, payload TEXT);
    CREATE TABLE IF NOT EXISTS event_quarantine(subscription_id TEXT, reason TEXT, created REAL);
    INSERT OR IGNORE INTO event_subscription_members(subscription_id,member_key,type_list_json,source,subject,filters_json,state)
      SELECT id,'0',json_array(type),source,subject,filters,'pending' FROM event_subscriptions WHERE state='active';
    INSERT OR IGNORE INTO event_runs(run_id,session_id,state,started,finished) SELECT lower(hex(randomblob(16))),session_id,'running',started,NULL
      FROM turns WHERE state IN ('running','presenting');
    UPDATE turns SET run_id=(SELECT run_id FROM event_runs r WHERE r.session_id=turns.session_id AND finished IS NULL)
      WHERE state IN ('running','presenting') AND run_id IS NULL
    """.split(';'):
        db.execute(statement)
    _progress(db)
    for table, ops, key in (
        ('turns', ('INSERT','UPDATE OF state'), 'session_id'),
        ('inbox', ('INSERT','UPDATE OF state,session_id','DELETE'), 'session_id'),
        ('event_subscriptions', ('INSERT','UPDATE OF state,session_id,wait_mode','DELETE'), 'session_id'),
        ('deliveries', ('UPDATE OF state,target_item',), 'source_session'),
    ):
        for op in ops:
            name = 'event_dirty_'+table+'_'+op.split()[0]
            db.execute('DROP TRIGGER IF EXISTS '+name)
            body = ''
            if op != 'INSERT':
                body += f'INSERT OR IGNORE INTO event_dirty VALUES(OLD.{key});'
            if op != 'DELETE':
                body += f'INSERT OR IGNORE INTO event_dirty VALUES(NEW.{key});'
            if table == 'inbox' and op == 'INSERT':
                body += """UPDATE event_subscription_members SET state='settled',settled_at=NEW.created
                    WHERE NEW.kind='user' AND subscription_id IN (SELECT id FROM event_subscriptions
                    WHERE session_id=NEW.session_id AND state='active' AND type='user.replied'
                    AND wait_mode='blocking' AND combinator='one' AND claim_mode='async'
                    AND (subject IS NULL OR subject=NEW.session_id));
                    UPDATE event_subscriptions SET state='completed',remaining_count=0
                    WHERE NEW.kind='user' AND session_id=NEW.session_id AND state='active'
                    AND type='user.replied' AND wait_mode='blocking' AND combinator='one' AND claim_mode='async'
                    AND (subject IS NULL OR subject=NEW.session_id);"""
            if table == 'turns' and op == 'INSERT':
                body += """INSERT OR IGNORE INTO event_runs VALUES(lower(hex(randomblob(16))),NEW.session_id,'running',NEW.started,NULL);
                  UPDATE turns SET run_id=(SELECT run_id FROM event_runs WHERE session_id=NEW.session_id AND finished IS NULL)
                  WHERE turn_id=NEW.turn_id;"""
            if table == 'turns' and op.startswith('UPDATE'):
                body += """INSERT OR IGNORE INTO event_turns SELECT NEW.turn_id,
                  json_object('session_id',NEW.session_id,'turn_id',NEW.turn_id,'run_id',NEW.run_id,
                  'state',NEW.state,'error_code',NEW.event_error_code)
                  WHERE OLD.state!=NEW.state AND NEW.state IN ('completed','failed','unknown','interrupted');"""
            when = "WHEN NEW.mode='c2c'" if table=='deliveries' else ''
            db.execute(f'CREATE TRIGGER {name} AFTER {op} ON {table} {when} BEGIN {body} END')
    db.execute('DROP TRIGGER IF EXISTS event_retire_members')
    db.execute("""CREATE TRIGGER event_retire_members AFTER UPDATE OF state ON event_subscriptions
        WHEN NEW.state IN ('expired','cancelled','quarantined','paused')
        BEGIN
          UPDATE event_subscription_members SET state='cancelled',matched_payload_json=NULL WHERE subscription_id=NEW.id;
          UPDATE event_matches SET state=NEW.state,due=NULL,ancestry=NULL WHERE subscription=NEW.id
            AND state IN ('held','claimed','pending');
          UPDATE event_subscriptions SET result_json=NULL WHERE id=NEW.id AND result_json IS NOT NULL;
        END""")
    db.execute('DROP TRIGGER IF EXISTS event_bind_delivery')
    db.execute("""CREATE TRIGGER event_bind_delivery AFTER INSERT ON deliveries WHEN NEW.mode='c2c'
        BEGIN UPDATE deliveries SET event_run_id=(SELECT run_id FROM event_runs
        WHERE session_id=NEW.source_session AND finished IS NULL) WHERE delivery_id=NEW.delivery_id; END""")
