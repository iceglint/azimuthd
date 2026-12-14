from contextlib import closing
import json
from pathlib import Path
import sqlite3
import time

import pytest

from azimuthd.core.context_rebuild import fetch_cards
from azimuthd.core.contracts import Part, Session, Target, TurnResult
from azimuthd.core.egress import Egress
from azimuthd.core.events.routing import publish
from azimuthd.core.events.subscriptions import change
from azimuthd.core.maintenance import Maintenance
from azimuthd.core.store import Store
from azimuthd.tools.history import fill_voice, history_path, ro
from azimuthd.tools.history.cli import main as history_main
from azimuthd.tools.history.importers import import_all
from azimuthd.tools.history.project import project
from azimuthd.tools.trace_search import main as search
from azimuthd.tools.trace_view import main as view


@pytest.fixture
def ledger(tmp_path):
    with closing(Store(tmp_path/'core.sqlite3')) as store:
        yield store, history_path(tmp_path)


def add_turn(store, session, key, parts, final='verified response'):
    store.put_session(session)
    item = store.ingest(session.session_id,key,parts,actor='alice',source_context={'actor_role':'owner'})
    box = store.take_box(session.session_id)
    store.consumed(box.turn_id,[item])
    return item,box,lambda: Egress(store).finish(box.turn_id, TurnResult((Part('text',text=final),)))


@pytest.mark.asyncio
async def test_voice_late_terminal_projection_and_real_io_commands(ledger,tmp_path,monkeypatch,capsys):
    store,qa = ledger
    prefs = tmp_path/'profiles.json'
    prefs.write_text(json.dumps({'profiles':{'C12345678':{'name':'dev-room'}}}))
    monkeypatch.setenv('AZIMUTH_PROFILE_PREFERENCES_FILE',str(prefs))
    monkeypatch.setenv('AZIMUTH_DATA_DIR',str(tmp_path))
    for key in ("AZIMUTH_PLUGIN_WORKSPACE","CORTEX_PLUGIN_WORKSPACE","AZIMUTH_PUBLIC_SESSION",
                "CORTEX_PUBLIC_SESSION","AZIMUTH_SEMI_PUBLIC_SESSION","CORTEX_SEMI_PUBLIC_SESSION"):
        monkeypatch.delenv(key,raising=False)
    session = Session('voice',Target('mock','C12345678','thread'),str(tmp_path),native_session_id='owned')
    audio = tmp_path/'retained.ogg'
    audio.write_bytes(b'media')
    item,box,finish = add_turn(store,session,'input',(Part('audio',path=str(audio)),))
    assert project(Path(store.path),qa) == 0
    delivery = finish()
    store.set_delivery(delivery,'delivered')
    tail = await fetch_cards(session,store.path)
    assert [r['kind'] for r in tail] == ['view_header','user','final']
    assert project(Path(store.path),qa) == 2
    assert project(Path(store.path),qa) == 0
    with closing(ro(qa)) as db:
        row = db.execute("SELECT * FROM qa_events WHERE kind='user'").fetchone()
        assert row['input_modality']=='voice' and row['text']==''
        assert json.loads(row['attachments_json'])[0]['path']==str(audio)
        assert {
            r[0] for r in db.execute('SELECT turn_no FROM qa_events')} == {1}
        event_id = row['event_id']
        assert db.execute('PRAGMA auto_vacuum').fetchone()[0]==2
        assert db.execute('PRAGMA journal_mode').fetchone()[0]=='wal'
    assert qa.stat().st_mode & 0o777 == 0o600
    assert fill_voice(qa,item,0,'unique transcription')
    assert not fill_voice(qa,item,0,'must not replace')
    assert search(['query','unique','--channel','dev-room','--human-only','--include-archived','--json'])==0
    result = json.loads(capsys.readouterr().out)["hits"]
    assert result[0]['event_id']==event_id and result[0]['text_revision']==1
    assert view(['--channel','#dev-room','--turn','1','--preset','io','--include-archived',
                 '--archive-index',str(tmp_path/'nonexistent'),'--max-bytes','0'])==0
    visible = capsys.readouterr().out
    assert 'unique transcription' in visible and visible.count('verified response') == 1
    seq = max(c['event_id'] for c in (await fetch_cards(session,store.path))[1:])
    monkeypatch.setenv('AZIMUTH_PUBLIC_SESSION', '0')
    monkeypatch.setenv('AZIMUTH_SEMI_PUBLIC_SESSION', '0')
    assert history_main(['export','--since-seq',str(seq),'--since-text-revision','0','--scope','owner_private'])==0
    exported = [json.loads(s) for s in capsys.readouterr().out.splitlines()]
    assert exported[0]['event_id']==event_id and exported[-1]['next_text_revision']==1
    assert store.db.execute('SELECT max(version) FROM cortex_schema').fetchone()[0]==18


@pytest.mark.parametrize(('key', 'value'), [
    ('AZIMUTH_PUBLIC_SESSION', '1'),
    ('AZIMUTH_SEMI_PUBLIC_SESSION', '1'),
    ('CORTEX_PUBLIC_SESSION', '1'),
    ('CORTEX_SEMI_PUBLIC_SESSION', '1'),
    ('AZIMUTH_PLUGIN_WORKSPACE', 'example-plugin'),
])
def test_history_cli_rejects_restricted_environment(monkeypatch, capsys, key, value):
    for suffix in ('PUBLIC_SESSION', 'SEMI_PUBLIC_SESSION', 'PLUGIN_WORKSPACE'):
        for prefix in ('AZIMUTH_', 'CORTEX_'):
            monkeypatch.delenv(prefix + suffix, raising=False)
    monkeypatch.setenv(key, value)
    assert history_main(['query', 'example']) == 1
    captured = capsys.readouterr()
    assert captured.out == ''
    assert captured.err == 'Operation unavailable\n'


def test_release_requires_exact_confirmed_old_record(ledger,tmp_path):
    store,qa = ledger
    session = Session('attached',Target('surface','ide','owned'),str(tmp_path), native_session_id='owned')
    item,box,_ = add_turn(store,session,'input',(Part('text',text='question'),))
    old = time.time()-40*86400
    store.db.execute('UPDATE inbox SET created=?,state=? WHERE item_id=?',(old,'completed',item))
    store.db.execute("UPDATE turns SET started=?,finished=?,state='completed',owner_mode='attached',result=? "
                     "WHERE turn_id=?",(old,old+1,json.dumps({'parts':[{'kind':'text','text':'only attached result'}]}),box.turn_id))
    maintenance = Maintenance(store)
    maintenance._compact_cycle(time.time(),False,maintenance._timings())
    assert 'only attached result' in store.db.execute('SELECT result FROM turns').fetchone()[0]
    assert maintenance.once()==0
    assert 'body_released' in store.db.execute('SELECT result FROM turns').fetchone()[0]
    assert store.db.execute('SELECT parts FROM inbox').fetchone()[0]=='[]'
    with closing(ro(qa)) as db:
        assert {r[0] for r in db.execute('SELECT text FROM qa_events')}=={'question','only attached result'}
        assert db.execute('SELECT origin FROM conversations').fetchone()[0]=='core_surface'


def test_explicit_import_all_repeat_and_remove(ledger,tmp_path):
    import shutil
    import subprocess

    store,qa = ledger
    source = tmp_path/'sources'
    source.mkdir()
    stamp = '2025-01-01T00:00:00.000Z'
    def jsonl(path, records):
        path.parent.mkdir(parents=True,exist_ok=True)
        path.write_text(''.join(json.dumps({'timestamp':stamp,**r})+'\n' for r in records))
    def codex(cid):
        jsonl(source/f'rollout-{cid}.jsonl', [
            {'type':'session_meta','payload':{'id':cid,'cwd':str(source)}},
            {'type':'response_item','payload':{'type':'message','role':'user','content':'Codex input'}},
            {'type':'response_item','payload':{'type':'message','role':'assistant','phase':'commentary','content':'not IO'}},
            {'type':'response_item','payload':{'type':'message','role':'assistant','content':'Codex final'}},
        ])
    codex('external')
    codex('managed')
    store.put_session(Session('managed-core',Target('mock','room'),str(source),native_session_id='managed'))
    jsonl(source/'claude-project'/'claude.jsonl',[
        {'type':'queue-operation'},
        {'type':'user','uuid':'q','sessionId':'claude-id','cwd':str(source),'message':{'content':'Claude input'}},
        {'type':'assistant','uuid':'a','message':{'content':[{'type':'text','text':'Claude final'}]}},
    ])
    agy = source/'brain'/'agysession'/'.system_generated'/'logs'/'transcript.jsonl'
    jsonl(agy,[{'type':'USER_INPUT','content':'short','step_index':0},
              {'type':'PLANNER_RESPONSE','content':'AGY final','step_index':1}])
    native = source/'conversations'/'agysession.db'
    native.parent.mkdir()
    with closing(sqlite3.connect(native)) as db:
        db.execute('CREATE TABLE steps(idx,step_type,step_payload)')
        db.execute('INSERT INTO steps VALUES(0,14,?)',(b'\x9a\x01\x10\x12\x0eAGY full input',))
        db.commit()
    dsh = source/'dsh'/'id'/'session.v4.jsonl.zstd'
    if not shutil.which('zstd'):
        pytest.skip('zstd CLI not installed')
    dsh.parent.mkdir(parents=True)
    records = [{'type':'session','cwd':str(source)},
               *({'type':f'{role}/message','data':{'message':{'content':[{'type':'text','text':body}]}}}
                 for role,body in [('user','DSH input'),('assistant','DSH final')])]
    subprocess.run(['zstd','-q','-o',str(dsh)],input=''.join(json.dumps({'timestamp':stamp,**r})+'\n' for r in records).encode(),
                   check=True)
    with closing(sqlite3.connect(source/'opencode.db')) as db:
        db.executescript("""
         CREATE TABLE session_v2(id,directory,title,parent_id,time_updated);
         CREATE TABLE session_message(id,seq,type,data,time_created,time_updated,session_id);
         CREATE TABLE session_part(message_id,ordinal,type,data,call_id,time_updated,session_id);
         INSERT INTO session_v2 VALUES('opencode','repo','title',NULL,1735689600000);
         INSERT INTO session_message VALUES('u',1,'user','{"text":"OC input"}',1735689600000,1735689600000,'opencode'),
          ('p',2,'assistant','{}',1735689600050,1735689600050,'opencode'),
          ('t',3,'assistant','{}',1735689600100,1735689600100,'opencode'),
          ('a',4,'assistant','{"finish":"stop"}',1735689600200,1735689600200,'opencode');
         INSERT INTO session_part VALUES('p',0,'text','{"text":"not IO: separate pre-tool note"}',NULL,1735689600050,'opencode'),('t',0,'text','{"text":"not IO"}',NULL,1735689600100,'opencode'),
          ('t',1,'tool','{}',NULL,1735689600100,'opencode'),
          ('a',0,'text','{"text":"OC final"}',NULL,1735689600200,'opencode');
        """)
    result = import_all(qa,Path(store.path),roots=[source])
    assert result['imported_events']==10 and result['managed_skipped']==1
    assert import_all(qa,Path(store.path),roots=[source])['imported_events']==0
    shutil.rmtree(source)
    assert import_all(qa,Path(store.path),roots=[source])['imported_events']==0
    with closing(ro(qa)) as db:
        rows = db.execute('SELECT source_kind,e.* FROM qa_events e JOIN conversations USING(conv_id)').fetchall()
        assert len(rows)==10 and {r['turn_no'] for r in rows}=={1}
        assert all(r['event_ts']>0 and 'not IO' not in r['text'] for r in rows)
        assert 'AGY full input' in [r['text'] for r in rows]
        assert db.execute("SELECT workspace FROM conversations WHERE source_kind='claude'").fetchone()[0]==str(source)


@pytest.mark.parametrize('platform', ['slack','qq'])
def test_display_routes_without_inbox(ledger,tmp_path,platform):
    store,_ = ledger
    room = Target(platform,'room','thread')
    session = Session('feed',room,str(tmp_path))
    store.put_session(session)
    change(store,session,session,{'type':'mission.milestone','sink':'surface_display','coalesce':'merge'})
    for i in range(2):
        report = publish(store,source='build',event_id=str(i),type='mission.milestone',subject='job',
                         payload={'title': 'Release', 'summary':f'complete {i}',
                                  'provenance':[{'quote':'Looks good','label':'original',
                                                 'url':'https://app.slack.com/archives/room/p123'}]})
        assert report['matches'][0]['state'] in ('display_queued','display_merged')
    assert not store.db.execute('SELECT 1 FROM inbox').fetchone()
    delivery = store.db.execute('SELECT * FROM deliveries').fetchall()
    assert len(delivery)==1
    body = json.loads(delivery[0]['parts'])[0]['text']
    assert 'complete 0' in body and 'complete 1' in body and 'Looks good' in body
    assert ('slack.com' in body) == (platform=='slack')


def test_guarded_managed_retirement_and_sqlite_snapshot(ledger,tmp_path):
    import os

    from azimuthd.core.native_lock import lock_path
    from azimuthd.tools.history import copy_snapshot
    from azimuthd.tools.history.retention import retire

    store,qa = ledger
    sid = Session('archive',Target('mock','room'),str(tmp_path),native_session_id='native')
    item,box,finish = add_turn(store,sid,'q',(Part('text',text='survives raw trace deletion'),))
    delivery = finish()
    store.set_delivery(delivery,'delivered')
    old = time.time()-31*86400
    for table, fields in [('inbox',('created',)),('turns',('started','finished')),('deliveries',('created','updated'))]:
        store.db.execute(f"UPDATE {table} SET " + ','.join(f'{k}=?' for k in fields),(old,)*len(fields))
    managed = tmp_path/'codex-home'/'sessions'/'rollout-native.jsonl'
    external = tmp_path/'.codex'/'sessions'/'rollout-native.jsonl'
    for file in (managed,external):
        file.parent.mkdir(parents=True)
        file.write_text(json.dumps({'type':'session_meta','payload':{'id':'native'}})+'\n')
        os.utime(file,(old,old))
    assert retire(Path(store.path),qa,tmp_path,lock_path)==0 and managed.is_file()
    assert project(Path(store.path),qa,backfill=True)==2
    assert retire(Path(store.path),qa,tmp_path,lock_path)==1
    assert not managed.exists() and external.exists()
    copy_snapshot(qa,tmp_path/'backup.sqlite3')
    restored = tmp_path/'restored'/'qa.sqlite3'
    copy_snapshot(tmp_path/'backup.sqlite3',restored)
    with closing(ro(restored)) as db:
        assert db.execute("SELECT text FROM qa_events WHERE kind='user'").fetchone()[0]=='survives raw trace deletion'


def test_display_shared_scope_uses_independent_public_projection(ledger,tmp_path):
    from azimuthd.core.actor_trust import turn_lineage
    from azimuthd.core.grants import write_task

    store,_ = ledger
    target = Target('mock','shared')
    session = Session('shared',target,str(tmp_path),config={'semi_public':True, 'owner_user_id':'owner'})
    store.put_session(session)
    store.ingest('shared', 'native-input', (Part('text', text='ordinary fixture'),),
                 actor='owner', source_context={'actor_role':'owner'})
    box = store.take_box('shared')
    assert turn_lineage(store, 'shared', box.turn_id) == 'external'
    with pytest.raises(PermissionError, match='grant_owner_required'):
        write_task(store, 'shared', box.turn_id, summary='not a private owner turn')
    change(store,session,session,{'type':'policy.changed','sink':'surface_display'})
    payload = {'title':'Secret','before':'private preference','provenance':[{'quote':'private original'}]}
    receipt = publish(store,source='test',event_id='private',type='policy.changed',subject='test',payload=payload)
    assert not receipt['matches']
    projected = {'title':'Update','summary':'Visible','provenance':[{'quote':'private original'}]}
    receipt = publish(store,source='test',event_id='public',type='policy.changed',subject='test',
                      scope=target,payload=payload,public_payload=projected)
    body = store.delivery(receipt['matches'][0]['item_id'])['parts'][0]['text']
    assert 'Visible' in body and 'private' not in body and 'Secret' not in body
    assert store.db.execute('SELECT count(*) FROM inbox').fetchone()[0] == 1


def test_display_quiet_items_roll_into_next_card(ledger,tmp_path):
    store,_ = ledger
    target = Target('mock','feed')
    session = Session('display',target,str(tmp_path))
    store.put_session(session)
    change(store,session,session,{'type':'change','sink':'surface_display'})
    def post(key,payload):
        return publish(store,source='tests',event_id=key,type='change',subject='policy',payload=payload)
    quiet = post('q',{'significance':'low','summary':'This detail should not create a post'})
    assert quiet['matches'][0]['state']=='display_quiet_private'
    assert not store.db.execute('SELECT 1 FROM deliveries').fetchone()
    hit = post('h',{'significance':'high','title':'Material change','after':'New policy'})
    visible = store.delivery(hit['matches'][0]['item_id'])['parts'][0]['text']
    assert 'Material change' in visible and '另有 1 条' in visible
    assert 'This detail' not in visible


def test_delivery_scan_does_not_authorize_removing_only_final(ledger,tmp_path):
    from azimuthd.tools.history import writer
    from azimuthd.tools.history.retention import _settled
    store,qa = ledger
    core = Path(store.path)
    sid = Session('old',Target('mock','room'),str(tmp_path))
    _,first,_ = add_turn(store,sid,'first',(Part('text',text='first'),))
    Egress(store).finish(first.turn_id,TurnResult(disposition='no_reply'))
    _,second,finish = add_turn(store,sid,'second',(Part('text',text='second'),),final='only surviving answer')
    delivery = finish()
    store.set_delivery(delivery,'delivered')
    old = time.time() - 40*86400
    store.db.execute("UPDATE turns SET started=?,finished=?",(old,old))
    store.db.execute("UPDATE inbox SET created=?",(old,))
    store.db.execute("UPDATE deliveries SET released=1,created=?,updated=?",(old,old))
    store.db.execute("UPDATE turns SET result=? WHERE turn_id=?",
        (json.dumps(dict(parts=[],summary=dict(body_released=True,part_count=1))),second.turn_id))
    project(core,qa,batch=1)
    maintenance = Maintenance(store)
    assert maintenance._confirmed('core_deliveries',delivery,old)
    maintenance._compact_queue()
    assert 'only surviving answer' in store.db.execute("SELECT parts FROM deliveries").fetchone()[0]

    # Simulate confirmations written by the previous scan-only implementation.
    with writer(qa) as db:
        item = store.db.execute("SELECT item_id FROM inbox WHERE turn_id=?",(second.turn_id,)).fetchone()[0]
        db.execute("INSERT OR REPLACE INTO projection_confirmed VALUES('core_inbox',?,?)",(item,old))
        db.execute("INSERT OR REPLACE INTO projection_confirmed VALUES('core_turns',?,?)",(second.turn_id,old))
        for stream,key in [('core_inbox',max(r[0] for r in store.db.execute("SELECT item_id FROM inbox"))),
                           ('core_turns',max(first.turn_id,second.turn_id))]:
            db.execute("UPDATE projection_cursors SET cursor_id=? WHERE stream_name=?",(key,stream))
    with closing(ro(qa)) as db:
        assert not _settled(store.db,db,sid.session_id,'native',old+1,time.time())

    project(core,qa,batch=1,backfill=True)
    with closing(ro(qa)) as db:
        assert _settled(store.db,db,sid.session_id,'native',old+1,time.time())
        assert db.execute("SELECT text FROM qa_events WHERE source_event_key=?",('turn:'+second.turn_id,)).fetchone()[0]=='only surviving answer'
    maintenance._compact_queue()
    assert store.db.execute("SELECT parts FROM deliveries").fetchone()[0]=='[]'


def test_rebuild_checks_both_streams_in_same_snapshot(ledger,tmp_path,monkeypatch):
    from azimuthd.tools.history import conversation, writer
    from azimuthd.tools.history import read
    store,qa = ledger
    core = Path(store.path)
    sid = Session('race',Target('mock','room'),str(tmp_path))
    items = []
    for i in range(3):
        item,_,finish = add_turn(store,sid,str(i),(Part('text',text=f'question {i}'),))
        items.append(item)
        finish()
    with writer(qa) as db:
        conversation(db,sid.session_id,origin='core_im',source_kind='mock',trust_scope='owner_private')
    events = read.events

    def interleave(*args):
        snapshot = events(*args)
        project(core,qa)
        return snapshot

    with monkeypatch.context() as m:
        m.setattr(read,'events',interleave)
        with pytest.raises(RuntimeError,match='not caught up'):
            read.rebuild_cards(qa,core,sid.session_id)
    assert len(read.rebuild_cards(qa,core,sid.session_id)[1:])==6
    # Turns are fully projected, but the oldest input is absent from QA.
    with writer(qa) as db:
        db.execute("DELETE FROM qa_events WHERE source_event_key=?",('inbox:'+items[0],))
    with pytest.raises(RuntimeError,match='not caught up'):
        read.rebuild_cards(qa,core,sid.session_id)


def test_opencode_incremental_requires_completion(ledger,tmp_path):
    store,qa = ledger
    source = tmp_path/'opencode.db'
    with sqlite3.connect(source) as db:
        db.executescript("""
         CREATE TABLE session_v2(id,directory,title,parent_id,time_updated);
         CREATE TABLE session_message(id,seq,type,data,time_created,time_updated,session_id);
         CREATE TABLE session_part(message_id,ordinal,type,data,call_id,time_updated,session_id);
         INSERT INTO session_v2 VALUES('session','repo','title',NULL,1735689600000);
         INSERT INTO session_message VALUES('u',1,'user','{"text":"Question"}',1735689600000,1735689600000,'session'),
          ('p',2,'assistant','{}',1735689600100,1735689600100,'session');
         INSERT INTO session_part VALUES('p',0,'text','{"text":"checking..."}',NULL,1735689600100,'session');
        """)
        assert import_all(qa,Path(store.path),'opencode',[source])['imported_events']==1
        with closing(ro(qa)) as q:
            assert q.execute("SELECT json_extract(cursor_json,'$.pending_message') FROM import_cursors").fetchone()[0]=='p'
        db.executescript("""
          INSERT INTO session_part VALUES('p',1,'tool','{}',NULL,1735689600200,'session');
          INSERT INTO session_message VALUES('a',3,'assistant','{"finish":"stop"}',1735689600300,1735689600300,'session');
          INSERT INTO session_part VALUES('a',0,'text','{"text":"Answer"}',NULL,1735689600300,'session');
        """)
    assert import_all(qa,Path(store.path),'opencode',[source])['imported_events']==1
    fresh = tmp_path/'fresh.sqlite3'
    assert import_all(fresh,Path(store.path),'opencode',[source])['imported_events']==2
    with closing(ro(qa)) as a, closing(ro(fresh)) as b:
        query = "SELECT source_event_key,kind,text,turn_no FROM qa_events ORDER BY event_id"
        actual = [tuple(r) for r in a.execute(query)]
        assert actual == [tuple(r) for r in b.execute(query)]
        assert actual[-1] == ('ext:a','final','Answer',1)


def test_backdated_turn_gets_new_stable_number(ledger,tmp_path):
    store,qa = ledger
    core = Path(store.path)
    sid = Session('late',Target('mock','room'),str(tmp_path))
    _,first,finish = add_turn(store,sid,'1',(Part('text',text='first'),))
    finish()
    project(core,qa)
    _,second,finish = add_turn(store,sid,'2',(Part('text',text='late'),))
    finish()
    store.db.execute("UPDATE turns SET started=1 WHERE turn_id=?",(second.turn_id,))
    project(core,qa)
    project(core,qa,backfill=True)
    with closing(ro(qa)) as db:
        assert dict(db.execute("SELECT turn_id,turn_no FROM turn_numbers"))=={first.turn_id:1,second.turn_id:2}
        assert [tuple(r) for r in db.execute("SELECT turn_no,count(*) FROM qa_events GROUP BY turn_no")]==[(1,2),(2,2)]


def test_quiet_cannot_replace_queued_material_card(ledger,tmp_path):
    store,_ = ledger
    session = Session('replace',Target('mock','feed'),str(tmp_path))
    store.put_session(session)
    change(store,session,session,{'type':'change','sink':'surface_display','coalesce':'replace'})
    high = publish(store,source='tests',event_id='high',type='change',subject='policy',
                   payload={'title':'Keep this important card','significance':'high'})
    low = publish(store,source='tests',event_id='low',type='change',subject='policy',
                  payload={'title':'Quiet metadata','significance':'low'})
    key = high['matches'][0]['item_id']
    assert low['matches'][0]['item_id']==key
    text = store.delivery(key)['parts'][0]['text']
    assert 'Keep this important card' in text and '另有 1 条' in text and 'Quiet metadata' not in text


def test_rebuild_sources_only_include_confirmed_window_evidence(ledger, tmp_path):
    from azimuthd.tools.history import writer
    from azimuthd.tools.history.read import rebuild_cards

    store, qa = ledger
    session = Session('window', Target('mock', 'room'), str(tmp_path), native_session_id='unseen')
    item, first, finish = add_turn(store, session, 'first', (Part('text', text='prior input'),))
    finish()
    store.db.execute("UPDATE turns SET native_session_id='prior', started=10, finished=11 WHERE turn_id=?",
                     (first.turn_id,))
    store.db.execute("UPDATE inbox SET created=10 WHERE item_id=?", (item,))
    now = time.time()
    store.ingest(session.session_id, 'silence', (), kind='automatic')
    second = store.take_box(session.session_id)
    Egress(store).finish(second.turn_id, TurnResult(disposition='no_reply', native_session_id='silent'))
    core = Path(store.path)
    assert project(core, qa, backfill=True) == 2
    # A reprojection repairs IDs on v1 events, without creating duplicate IO.
    with writer(qa) as db:
        db.execute("UPDATE qa_events SET native_ref=''")
    assert project(core, qa, backfill=True) == 0
    assert rebuild_cards(qa, core, session.session_id)[0]['sources'] == [
        {'conversation_id': 'prior'}, {'conversation_id': 'silent'}]
    cards = rebuild_cards(qa, core, session.session_id, since=now)
    assert cards == [{'kind': 'view_header', 'session_id': 'window', 'sources': [{'conversation_id': 'silent'}]}]
