"""Thread views and their ordered outbox, owned by the receiver event loop."""
import hashlib
import json
import time


def install(db):
    db.executescript('''
    create table if not exists thread_views(
      view_key text primary key, purpose text not null, conversation text not null,
      native_id text not null, parent_id text not null, event_id text not null,
      team text not null, channel text not null, source_ts text not null,
      root_ts text, label text not null, cycle text not null, state text not null,
      origin_turn text not null,
      snapshot integer not null default 0,
      unique(purpose,conversation,native_id));
    create table if not exists thread_outbox(
      id integer primary key, view_key text not null, delivery_key text unique not null,
      kind text not null, body text not null, state text not null default 'pending',
      created real not null, error text);
    create index if not exists thread_outbox_pending on thread_outbox(state,id);
    create table if not exists thread_native_items(
      conversation text not null, sender text not null, turn_id text not null,
      item_id text not null, stage text not null, content_hash text not null,
      primary key(conversation,sender,turn_id,item_id,stage,content_hash));
    ''')
    # Reconcile through the ordinary delivery ledger. Confirmed sends are skipped;
    # unknown sends are never retried. No native task is rerun here.
    db.execute("update thread_outbox set state='pending' where state='sending'")
    db.commit()


def key(conversation, native_id):
    return json.dumps(['subagent', conversation, native_id], ensure_ascii=False)


def enqueue(db, view_key, kind, body, cycle=''):
    token = hashlib.sha256((cycle + '\0' + kind + '\0' + body).encode()).hexdigest()
    delivery_key = json.dumps(['thread_view', view_key, token], ensure_ascii=False)
    db.execute('''insert or ignore into thread_outbox
        (view_key,delivery_key,kind,body,created) values(?,?,?,?,?)''',
        (view_key, delivery_key, kind, body, time.time()))
    db.commit()
    return delivery_key


def source_link(team, channel, ts):
    return f'https://app.slack.com/client/{team}/{channel}/thread/{channel}-{ts}'
