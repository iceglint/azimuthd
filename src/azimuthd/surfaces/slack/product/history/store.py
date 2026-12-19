"""Adapter-owned metadata writes; readers never construct the recovering Ledger."""
import json
import time
from pathlib import Path
import sqlite3
from contextlib import contextmanager

from azimuthd.surfaces.slack.product.history.core import fingerprint, timestamp


@contextmanager
def readonly(path):
    from azimuthd.surfaces.slack.transport.state import connect
    db = connect(path)
    db.row_factory = sqlite3.Row
    try:
        yield db
    finally:
        db.close()


def exists(db, table):
    return bool(db.execute("select 1 from (select name from sqlite_master where type in ('table','view') union all select name from sqlite_temp_master where type in ('table','view')) where name=?", (table,)).fetchone())


def install(db):
    db.executescript('''
    create table if not exists history_outputs(
      delivery_key text primary key, event_id text, conversation text, session_id text,
      turn_id text, phase text, expected_parts integer, text_hash text);
    create index if not exists history_output_event on history_outputs(event_id);
    create table if not exists history_anchors(
      event_id text primary key, channel text, scope text, scope_thread text,
      session_id text, turn_id text, reply_ts text, confirmed_at real);
    create index if not exists history_anchor_scope on history_anchors(channel,scope,scope_thread);
    create table if not exists history_contexts(
      event_id text primary key, session_id text, manifest text, status text,
      turn_id text, created real);
    create table if not exists history_seen(
      session_id text, message_id text, version text, event_id text,
      primary key(session_id,message_id,version));
    create table if not exists history_ingress(event_id text primary key, text_hash text);
    ''')
    columns = {r[1] for r in db.execute('pragma table_info(history_ingress)')}
    for column in ('scope', 'scope_thread'):
        if column not in columns:
            db.execute(f'alter table history_ingress add column {column} text')
    db.commit()


def record_ingress(db, event_id, raw_text, scope='channel', scope_thread=''):
    db.execute('insert or ignore into history_ingress(event_id,text_hash,scope,scope_thread) values(?,?,?,?)',
               (event_id, fingerprint(raw_text), scope, scope_thread))


def record_output(db, task, session_id, turn_id, key, phase, text, expected_parts=None):
    if expected_parts is None:
        expected_parts = (len(text) + 3499) // 3500
    db.execute('insert or ignore into history_outputs values(?,?,?,?,?,?,?,?)',
               (key, task['event_id'], task['conversation'], session_id, turn_id, phase,
                expected_parts, fingerprint(text)))
    db.commit()


def confirmed_parts(db, key, expected=None):
    rows = db.execute('select part,status,slack_ts from deliveries where event_id=? order by part', (key,)).fetchall()
    if not rows or (expected is not None and len(rows) != expected):
        return None
    if [r[0] for r in rows] != list(range(len(rows))):
        return None
    if any(r[1] != 'confirmed' or not r[2] for r in rows):
        return None
    try:
        for row in rows:
            timestamp(row[2])
    except ValueError:
        return None
    return [r[2] for r in rows]


def finish_turn(db, task, session_id, turn_id, scope='channel', scope_thread=''):
    outputs = db.execute("select delivery_key,expected_parts from history_outputs where event_id=? and turn_id=? and phase='final_answer'",
                         (task['event_id'], turn_id)).fetchall()
    if not outputs:
        return False
    sent = []
    for key, count in outputs:
        parts = confirmed_parts(db, key, count)
        if parts is None:
            return False
        sent.extend(parts)
    last = max(sent, key=timestamp)
    db.execute('insert or ignore into history_anchors values(?,?,?,?,?,?,?,?)',
               (task['event_id'], task['channel'], scope, scope_thread, session_id, turn_id, last, time.time()))
    db.commit()
    return True


def deliveries_for(db, event_id):
    return [dict(r) if isinstance(r, sqlite3.Row) else dict(zip(('event_id','part','status','slack_ts'), r))
            for r in db.execute('''select event_id,part,status,slack_ts from deliveries
            where event_id=? or case when json_valid(event_id) then json_extract(event_id,'$[0]') end=?
            order by event_id,part''', (event_id, event_id))]


def legacy_anchor(db, channel, before, scope, scope_thread):
    """Recover only protocol-proven finals from completed legacy tasks, never guess bot text."""
    if not exists(db, 'audit'):
        return None
    extra = ' and reply_thread=?' if scope == 'thread' else ''
    params = [channel] + ([scope_thread] if scope == 'thread' else [])
    candidates = db.execute("select event_id,conversation,result from tasks where channel=? and status='completed'" +
                            extra + ' order by created desc limit 30', params).fetchall()
    best = None
    for event, conversation, result in candidates:
        receipts = deliveries_for(db, event)
        if not receipts or any(r['status'] != 'confirmed' for r in receipts):
            continue
        keys = {}
        for row in receipts:
            try:
                event_key, turn, item = json.loads(row['event_id'])
            except (ValueError, TypeError):
                continue
            if event_key == event:
                keys[(turn, item)] = row['event_id']
        finals = {}
        session = db.execute('select thread_id from sessions where conversation=?', (conversation,)).fetchone()
        if not session:
            continue
        for turn in {key[0] for key in keys}:
            rows = db.execute('''select payload from audit where kind='codex.server'
              and json_extract(payload,'$.params.threadId')=?
              and (json_extract(payload,'$.params.turnId')=? or json_extract(payload,'$.params.turn.id')=?)
              and json_extract(payload,'$.method') in ('item/completed','turn/completed') order by id''',
                              (session[0], turn, turn)).fetchall()
            for row in rows:
                packet = json.loads(row[0]); p = packet.get('params', {})
                items = [p['item']] if 'item' in p else p.get('turn', {}).get('items', [])
                for item in items:
                    key = (turn, item.get('id'))
                    if key in keys and item.get('type') == 'agentMessage' and item.get('phase') == 'final_answer':
                        finals[key] = item.get('text', '')
        if not finals or '\n\n'.join(x for x in finals.values() if x.strip()) != result:
            continue
        stamps = []
        for key, text in finals.items():
            recorded = (db.execute('select expected_parts from history_outputs where delivery_key=?',
                                  (keys[key],)).fetchone() if exists(db, 'history_outputs') else None)
            expected = recorded[0] if recorded else (len(text) + 3499) // 3500
            parts = confirmed_parts(db, keys[key], expected)
            if parts is None:
                stamps = [];break
            stamps.extend(parts)
        if not stamps:
            continue
        last = max(stamps, key=timestamp)
        if timestamp(last) < timestamp(before) and (best is None or timestamp(last) > timestamp(best['reply_ts'])):
            best = {'event_id': event, 'reply_ts': last, 'scope': scope, 'scope_thread': scope_thread,
                    'proof': 'legacy_protocol_and_confirmed_delivery'}
    return best


def find_anchor(db, channel, before, scope='channel', scope_thread=''):
    best = None
    if exists(db, 'history_anchors'):
        for event, ts in db.execute('select event_id,reply_ts from history_anchors where channel=? and scope=? and scope_thread=?',
                                   (channel, scope, scope_thread)):
            if timestamp(ts) < timestamp(before) and (best is None or timestamp(ts) > timestamp(best['reply_ts'])):
                best = {'event_id': event, 'reply_ts': ts, 'scope': scope, 'scope_thread': scope_thread,
                        'proof': 'completed_final_delivery'}
    if best is not None:
        return best
    return legacy_anchor(db, channel, before, scope, scope_thread)


def seen_records(db, session_id):
    if not exists(db, 'history_seen'):
        return set()
    return {tuple(r) for r in db.execute('select message_id,version from history_seen where session_id=?', (session_id,))}


def metadata(pack):
    result = dict(pack)
    for field in ('messages', 'structural_context'):
        result[field] = [{k: m[k] for k in ('id','ts','thread_ts','author_id','version','text_hash')}
                         for m in pack.get(field, [])]
    if 'questionnaires' in pack:
        result['questionnaires'] = [{k: q[k] for k in
            ('id', 'version', 'questionnaire_id', 'ts', 'thread_ts', 'author_id', 'status', 'submitted_at')}
            for q in pack['questionnaires']]
    return result


def prepared(db, task, session_id, pack):
    db.execute('insert or replace into history_contexts values(?,?,?,?,?,?)',
               (task['event_id'], session_id, json.dumps(metadata(pack), ensure_ascii=False), 'prepared', None, time.time()))
    db.commit()


def submitted(db, task, session_id, turn_id, pack, team):
    if pack is not None:
        db.execute("update history_contexts set status='submitted',turn_id=? where event_id=?", (turn_id, task['event_id']))
        for msg in pack['messages'] + pack.get('structural_context', []) + pack.get('questionnaires', []):
            db.execute('insert or ignore into history_seen values(?,?,?,?)',
                       (session_id, msg['id'], msg['version'], task['event_id']))
    raw = db.execute('select text_hash from history_ingress where event_id=?', (task['event_id'],)).fetchone()
    if raw:
        db.execute('insert or ignore into history_seen values(?,?,?,?)',
                   (session_id, f"{team}:{task['channel']}:{task['message_ts']}", 'text:' + raw[0], task['event_id']))
    from azimuthd.surfaces.slack.product.audio.integration import submitted as audio_submitted
    audio_submitted(db, task, session_id)
    db.commit()


def submission_unknown(db, event):
    db.execute("update history_contexts set status='unknown' where event_id=?", (event,))
    db.commit()


def trace(db, channel, *, event_id=None, message_ts=None):
    clause, value = ('event_id', event_id) if event_id else ('message_ts', message_ts)
    row = db.execute(f'select * from tasks where channel=? and {clause}=?', (channel, value)).fetchone()
    if row is None:
        return {'ok': True, 'found': False, 'channel_id': channel}
    task = dict(row)
    result = {'ok': True, 'found': True, 'task': task, 'deliveries': deliveries_for(db, task['event_id'])}
    if exists(db, 'history_contexts'):
        context = db.execute('select manifest,status,turn_id from history_contexts where event_id=?', (task['event_id'],)).fetchone()
        if context:
            result['context'] = {'manifest': json.loads(context[0]), 'status': context[1], 'turn_id': context[2]}
    return result
