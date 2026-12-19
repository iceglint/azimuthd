"""Writes only through the receiver's existing connection; history uses read-only access."""
import json
import time


def exists(db):
    return bool(db.execute("select 1 from (select name from sqlite_master where type in ('table','view') union all select name from sqlite_temp_master where type in ('table','view')) where name='audio_inputs'").fetchone())


def install(db):
    db.executescript('''
        create table if not exists audio_inputs(
            event_id text primary key, team text, channel text, message_ts text,
            settings text, message text, files text);
        create index if not exists audio_source on audio_inputs(team,channel,message_ts);
        create table if not exists audio_results(
            event_id text, file_id text, result text, completed real,
            primary key(event_id,file_id));
    ''')


def record(db, event_id, team, event, settings, files):
    from azimuthd.surfaces.slack.product.history.core import normalize
    db.execute('insert into audio_inputs values(?,?,?,?,?,?,?)',
               (event_id, team, event['channel'], event['ts'], json.dumps(settings),
                json.dumps(normalize(team, event['channel'], event), ensure_ascii=False),
                json.dumps(files, ensure_ascii=False)))


def result_for(db, event, file):
    row = db.execute('select result from audio_results where event_id=? and file_id=?', (event, file)).fetchone()
    return json.loads(row[0]) if row else None


def save(db, event, file, result):
    db.execute('insert or replace into audio_results values(?,?,?,?)',
               (event, file, json.dumps(result, ensure_ascii=False), time.time()))
    db.commit()
