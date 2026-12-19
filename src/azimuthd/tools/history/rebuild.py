"""Rebuild a clean QA snapshot without renumbering existing human events."""
from contextlib import closing
import json
from pathlib import Path
import sqlite3

from . import copy_snapshot, event, index, now_ms, ro, write_lease, writer
from .profiles import profiles
from .project import (
    core_conversation, delivery_turn, historical_owner, human_session, metadata,
    obj, project, replay_human_session, substantial_display,
)
from . import voice


FIELDS = ('turn_no','input_modality','actor','actor_role','is_owner','c2c_provenance','harness',
          'model','text_source','text_revision','attachments_json','native_ref')
CONV_FIELDS = ('origin','source_kind','trust_scope','channel_id','thread_id','profile_name','workspace',
               'repo_key','title','native_session_id','source_locator','created_at','updated_at')


def eligible(core, row):
    if row['kind']=='user':
        return True  # Legacy human rows can be media-only without an available caption.
    if row['kind']=='final':
        return bool(row['text'].strip() or row['attachments_json']!='[]')
    if (row['kind']!='display' or not row['turn_no']
            or not substantial_display(row['text'],obj(row['attachments_json'],[]))):
        return False
    delivery = core.execute('SELECT * FROM deliveries WHERE delivery_id=?',
                            (row['source_event_key'].removeprefix('delivery:'),)).fetchone()
    # The old projector only assigned a positive turn number when the source
    # turn actually belonged to this session. Core can have pruned old locators.
    return delivery is None or bool(delivery_turn(core,delivery))


def update_owner(db, row, data, config, scope):
    if row['kind']=='user' and scope=='owner_private':
        role = historical_owner(data,config,row['actor'],row['actor_role'])
        if role != row['actor_role']:
            db.execute('UPDATE qa_events SET actor_role=?,is_owner=? WHERE event_id=?',
                       (role,int(role=='owner'),row['event_id']))


def refresh_conversation(db, sid):
    db.execute("""UPDATE conversations SET
        first_event_ts=(SELECT min(event_ts) FROM qa_events WHERE conv_id=:sid),
        last_event_ts=(SELECT max(event_ts) FROM qa_events WHERE conv_id=:sid),
        io_bytes=(SELECT sum(length(CAST(text AS BLOB))) FROM qa_events WHERE conv_id=:sid),
        turn_count=(SELECT max(turn_no) FROM qa_events WHERE conv_id=:sid),
        title=coalesce((SELECT substr(text,1,240) FROM qa_events
             WHERE conv_id=:sid AND kind='user' ORDER BY event_id LIMIT 1),''),
        first_user_preview=coalesce((SELECT substr(text,1,240) FROM qa_events
             WHERE conv_id=:sid AND kind='user' ORDER BY event_id LIMIT 1),''),
        latest_final_preview=coalesce((SELECT substr(text,1,240) FROM qa_events
             WHERE conv_id=:sid AND kind='final' ORDER BY event_ts DESC,event_id DESC LIMIT 1),'')
        WHERE conv_id=:sid""", dict(sid=sid))


def reindex_event(db, event_id):
    row = db.execute('SELECT * FROM qa_events WHERE event_id=?',(event_id,)).fetchone()
    db.execute('DELETE FROM qa_fts WHERE rowid=?',(event_id,))
    first_user = row['kind']=='user' and not db.execute(
        "SELECT 1 FROM qa_events WHERE conv_id=? AND kind='user' AND event_id<?",
        (row['conv_id'],event_id)).fetchone()
    index(db,event_id,row['kind'],row['text'],row['text'][:240] if first_user else '')


def highwater(db):
    return tuple(db.execute("""SELECT
        coalesce((SELECT seq FROM sqlite_sequence WHERE name='qa_events'),0),
        max(coalesce((SELECT max(text_revision) FROM qa_events),0),
            coalesce((SELECT CAST(value AS INTEGER) FROM meta WHERE key='text_revision_floor'),0))
        """).fetchone())


def clean(core_path, candidate, names):
    with writer(candidate) as db, closing(ro(core_path)) as core:
        core.execute('BEGIN')
        bound = highwater(db)
        # The shadow will be reindexed. Clearing once first avoids writing
        # tombstones for every removed posting only to discard them later.
        db.execute("INSERT INTO qa_fts(qa_fts) VALUES ('delete-all')")
        for conv in db.execute('SELECT * FROM conversations').fetchall():
            sid = conv['conv_id']
            if conv['origin']=='imported_harness':
                continue
            scope = conv['trust_scope']
            rows = db.execute('SELECT * FROM qa_events WHERE conv_id=? ORDER BY event_id',(sid,)).fetchall()
            if not (any(r['kind']=='user' and eligible(core,r) for r in rows) or human_session(core,sid)):
                rows_kept = []
            else:
                rows_kept = [r for r in rows if eligible(core,r)]
            if not rows_kept:
                db.execute('DELETE FROM turn_numbers WHERE conv_id=?',(sid,))
                db.execute('DELETE FROM conversations WHERE conv_id=?',(sid,))
                continue
            keep = {r['event_id'] for r in rows_kept}
            db.executemany('DELETE FROM qa_events WHERE event_id=?',
                           ((r['event_id'],) for r in rows if r['event_id'] not in keep))
            data, config = metadata(core,sid)
            if data:
                core_conversation(db,core,sid,names)
            if names.get(conv['channel_id']):
                db.execute('UPDATE conversations SET profile_name=? WHERE conv_id=?',
                           (names[conv['channel_id']],sid))
            for row in rows_kept:
                update_owner(db,row,data,config,scope)
            refresh_conversation(db,sid)
        db.execute('INSERT OR REPLACE INTO meta VALUES (?,?)',('text_revision_floor',str(bound[1])))
        users = set()
        for row in db.execute('''SELECT event_id,conv_id,kind,text FROM qa_events ORDER BY event_id'''):
            first = row['kind']=='user' and row['conv_id'] not in users
            if first:
                users.add(row['conv_id'])
            index(db,row['event_id'],row['kind'],row['text'],row['text'][:240] if first else '')
        db.execute("INSERT INTO qa_fts(qa_fts) VALUES ('optimize')")
        return bound


def merge_late(core_path, live, candidate, bound, names):
    """Preserve published IDs and ASR revisions that arrived during rebuild."""
    with writer(candidate) as db, closing(ro(live)) as old, closing(ro(core_path)) as core:
        old.execute('BEGIN')
        core.execute('BEGIN')
        high_id,high_rev = highwater(old)
        # Candidate-only revisions may have used numbers that live QA
        # published while we were building. Move those above the live
        # frontier before merging the definitive live events/revisions.
        rev = max(high_rev, highwater(db)[1])
        for (eid,) in db.execute('SELECT event_id FROM qa_events WHERE text_revision>? ORDER BY text_revision',
                                 (bound[1],)).fetchall():
            rev += 1
            db.execute('UPDATE qa_events SET text_revision=? WHERE event_id=?', (rev, eid))
        db.execute('INSERT OR REPLACE INTO meta VALUES (?,?)',('text_revision_floor',str(rev)))
        voice_ready = voice.available(core)
        # Move unpublished provisional IDs above the live frontier. Existing
        # consumers must never see a different event at a known sequence ID.
        if high_id>bound[0]:
            seq = max(high_id,highwater(db)[0])
            for (eid,) in db.execute('SELECT event_id FROM qa_events WHERE event_id>? ORDER BY event_id',
                                     (bound[0],)).fetchall():
                seq += 1
                db.execute('DELETE FROM qa_fts WHERE rowid=?',(eid,))
                db.execute('UPDATE qa_events SET event_id=? WHERE event_id=?',(seq,eid))
                reindex_event(db,seq)
            db.execute("UPDATE sqlite_sequence SET seq=? WHERE name='qa_events'",(seq,))
        touched = set()
        promoted = {sid for (sid,) in old.execute(
            "SELECT DISTINCT conv_id FROM qa_events WHERE event_id>? AND kind='user'",(bound[0],))
            if human_session(core,sid) and not db.execute(
                "SELECT 1 FROM qa_events WHERE conv_id=? AND kind='user' LIMIT 1",(sid,)).fetchone()}
        # Old QA may already have a published ID for a final discarded by
        # candidate cleanup. Preserve it for a newly promoted conversation;
        # subsequent Core replay restores anything that was never published.
        late = old.execute('SELECT * FROM qa_events WHERE event_id>? OR text_revision>? '
                           'OR conv_id IN (SELECT value FROM json_each(?)) ORDER BY event_id',
                           (*bound,json.dumps(sorted(promoted))))
        for row in late:
            sid = row['conv_id']
            old_conv = old.execute('SELECT * FROM conversations WHERE conv_id=?',(sid,)).fetchone()
            imported = old_conv['origin']=='imported_harness'
            known = db.execute('SELECT trust_scope FROM conversations WHERE conv_id=?',(sid,)).fetchone()
            if not imported and (not eligible(core,row) or not (known or human_session(core,sid))):
                continue
            if not known:
                db.execute(f"""INSERT INTO conversations(conv_id,{','.join(CONV_FIELDS)})
                    VALUES ({','.join('?' for _ in range(len(CONV_FIELDS)+1))})""",
                    (sid,*(old_conv[k] for k in CONV_FIELDS)))
            if old_conv['trust_scope']=='restricted':
                db.execute("UPDATE conversations SET trust_scope='restricted' WHERE conv_id=?",(sid,))
            data, config = metadata(core,sid) if not imported else ({},{})
            if data:
                core_conversation(db,core,sid,names)
            present = db.execute('SELECT * FROM qa_events WHERE conv_id=? AND source_event_key=?',
                                 (sid,row['source_event_key'])).fetchone()
            # Core may have admitted this event on the candidate first.
            # Preserve the candidate's turn pairing, but use the live ID.
            fields = {k:row[k] for k in FIELDS}
            if present:
                fields['turn_no'] = present['turn_no']
                db.execute('DELETE FROM qa_events WHERE event_id=?',(present['event_id'],))
            event(db,sid,row['source_event_key'],row['kind'],row['text'],row['event_ts'],
                  event_id=row['event_id'],**fields)
            scope = db.execute('SELECT trust_scope FROM conversations WHERE conv_id=?',(sid,)).fetchone()[0]
            update_owner(db,row,data,config,scope)
            if voice_ready and not imported and row['kind']=='user' and row['source_event_key'].startswith('inbox:'):
                # A live correction can overwrite the candidate's earlier
                # materialization. Reconcile this item, not the full stream.
                voice.reconcile(db, core, row['source_event_key'].removeprefix('inbox:'))
            touched.add(sid)
        # Writing the first user via direct QA merge bypasses _consume's
        # first-user hook. Replay this session before advancing the swap.
        for sid in promoted:
            db.executemany('INSERT OR IGNORE INTO turn_numbers VALUES (?,?,?)',
                           old.execute('SELECT * FROM turn_numbers WHERE conv_id=? ORDER BY turn_no',(sid,)))
            replay_human_session(db,core,sid,names,{},{},now_ms()//1000,voice_ready)
        for sid in touched:
            refresh_conversation(db,sid)
        # Native retirement can happen during the shadow build.
        db.executemany('INSERT OR IGNORE INTO retired_native_sessions VALUES (?,?)',
                       old.execute('SELECT * FROM retired_native_sessions'))
        db.executemany('INSERT OR IGNORE INTO managed_native_sessions VALUES (?,?,?)',
                       old.execute('SELECT * FROM managed_native_sessions'))


def rebuild(core_path, source, candidate, *, install=False, preference_file=None):
    core_path,source,candidate = (Path(p).resolve() for p in (core_path,source,candidate))
    if len({core_path,source,candidate})!=3 or any(core_path.samefile(p) for p in (source,) if p.exists()):
        raise ValueError('Core, old QA and candidate must be separate databases')
    names = {k:v[0] for k,v in profiles(preference_file).items()}
    copy_snapshot(source,candidate)
    bound = clean(core_path,candidate,names)
    added = project(core_path,candidate,backfill=True,preference_file=preference_file)
    with closing(sqlite3.connect(candidate)) as db:
        db.execute('VACUUM')
        if db.execute('PRAGMA quick_check').fetchone()[0]!='ok':
            raise ValueError('QA candidate integrity check failed')
    if install:
        with write_lease(source,exclusive=True):
            merge_late(core_path,source,candidate,bound,names)
            project(core_path,candidate,drain=True,preference_file=preference_file)
            # Online Backup commits the new pages in one destination write
            # transaction. Existing WAL readers keep their old snapshots.
            # No unlink/rename of any file in an active SQLite family.
            with closing(ro(candidate)) as db, closing(sqlite3.connect(source,timeout=5)) as live:
                db.backup(live)
    return {'candidate':str(candidate),'projected_events':added,'installed':install}
