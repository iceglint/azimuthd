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


def install(db):
    for statement in DDL.split(';'):
        if statement.strip():
            db.execute(statement)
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
        # Future facts only, and no extra row for a lifecycle type nobody subscribes to.
        db.execute(f"""
        CREATE TRIGGER IF NOT EXISTS event_capture_{table}_{op} AFTER {upon} ON {table}
        WHEN ({when}) AND EXISTS(
          SELECT 1 FROM event_subscriptions WHERE state='active' AND type={event_type}
          AND (source IS NULL OR source='cortex') AND (subject IS NULL OR subject={obj}))
        BEGIN
          INSERT INTO event_native_pending(event_id,type,subject,payload,scope,cause_turn,captured,subscribers)
          VALUES({obj} || ':' || NEW.state || ':' || lower(hex(randomblob(16))),
                 {event_type},{obj},json_object('state',NEW.state),{scope},{turn},
                 (julianday('now') - 2440587.5)*86400.0,
                 (SELECT json_group_object(id,revision) FROM event_subscriptions WHERE state='active' AND type={event_type}
                  AND (source IS NULL OR source='cortex') AND (subject IS NULL OR subject={obj})
                  AND (expires IS NULL OR expires>(julianday('now') - 2440587.5)*86400.0)));
        END
        """)
