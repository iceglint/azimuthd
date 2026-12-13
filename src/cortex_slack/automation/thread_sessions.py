"""Read and recover historical explicit-thread reservations."""
import json


def install(db):
    db.executescript('''
    create table if not exists thread_requests(
      event_id text primary key, team text not null, input text not null,
      has_input integer not null, state text not null default 'pending',
      root_ts text, conversation text);
    create unique index if not exists thread_request_conversation
      on thread_requests(conversation) where conversation is not null;
    create index if not exists thread_request_root on thread_requests(root_ts);
    create index if not exists thread_request_state on thread_requests(state);
    ''')
    columns = {row[1] for row in db.execute('pragma table_info(thread_requests)')}
    if 'root_mode' not in columns:
        # Already-created bot roots and their sessions must retain their IDs.
        db.execute("alter table thread_requests add column root_mode text not null default 'bot'")
    for row in db.execute("select event_id from thread_requests where state='pending' and root_mode='bot'").fetchall():
        key = json.dumps(['thread_session', row[0], 'root'])
        if db.execute('select 1 from deliveries where event_id=?', (key,)).fetchone() is None:
            # A queued v1 command with no external send can adopt the new behavior.
            db.execute("update thread_requests set root_mode='message' where event_id=?", (row[0],))
    # Preparing a root does not submit model input. Reconcile the durable send
    # receipt after a crash; the delivery layer refuses to repeat unknown sends.
    db.execute("""update tasks set status='queued',error=null where status='running'
        and event_id in (select event_id from thread_requests where state='pending')""")
    # A bare command's ready reply has no model side effect. Its ordinary
    # delivery receipts determine whether a crashed send can be reconciled.
    db.execute("""update tasks set status='ready',error=null where status='running'
        and event_id in (select event_id from thread_requests where state='prepared'
            and root_mode='message' and has_input=0)""")


def route(db, channel, root):
    row = db.execute('''select r.conversation from thread_requests r join tasks t using(event_id)
        where t.channel=? and r.root_ts=? and r.state='prepared' ''', (channel, root)).fetchone()
    return row[0] if row else None


