from contextlib import closing
import json
from pathlib import Path
import sqlite3
import time

import pytest

from azimuthd.core.cognition.projection.context_rebuild import fetch_cards
from azimuthd.core.edge.ports.contracts import Part, Session, Target, TurnResult
from azimuthd.core.custody.outbox import Egress
from azimuthd.core.events.bus.routing import publish
from azimuthd.core.events.bus.subscriptions import change
from azimuthd.core.host.lifecycle.maintenance import Maintenance
from azimuthd.core.host.composition.ledger import Store
from azimuthd.tools.history import fill_voice, history_path, ro
from azimuthd.tools.history.cli import main as history_main
from azimuthd.tools.history.importers import import_all
from azimuthd.tools.history.project import project
from azimuthd.tools.history.trace_search import main as search
from azimuthd.tools.history.trace_view import main as view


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
    assert store.db.execute('SELECT max(version) FROM cortex_schema').fetchone()[0]==Store.schema_version


def test_history_cli_rejects_restricted_environment(monkeypatch, capsys):
    monkeypatch.setenv('AZIMUTH_HOST_OPS', '0')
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


def test_guarded_managed_retirement_and_sqlite_snapshot(ledger,tmp_path,monkeypatch):
    import os
    import subprocess

    from azimuthd.core.runtime.sessions.native_lock import lock_path
    from azimuthd.tools.history import copy_snapshot
    from azimuthd.tools.history.retention import retire

    store,qa = ledger
    native = '019bd847-e312-7359-9834-123456781234'
    sid = Session('archive',Target('mock','room'),str(tmp_path),native_session_id=native)
    item,box,finish = add_turn(store,sid,'q',(Part('text',text='survives raw trace deletion'),))
    delivery = finish()
    store.set_delivery(delivery,'delivered')
    old = time.time()-31*86400
    store.db.execute("UPDATE native_leases SET acquired=?, heartbeat=?", (old,old))
    for table, fields in [('inbox',('created',)),('turns',('started','finished')),('deliveries',('created','updated'))]:
        store.db.execute(f"UPDATE {table} SET " + ','.join(f'{k}=?' for k in fields),(old,)*len(fields))
    managed = tmp_path/'codex-home'/'sessions'/f'rollout-2026-01-01T00-00-00-{native}.jsonl'
    external = tmp_path/'.codex'/'sessions'/managed.name
    for file in (managed,external):
        file.parent.mkdir(parents=True)
        file.write_text(json.dumps({'type':'session_meta','payload':{'id':native}})+'\n')
        os.utime(file,(old,old))
    def delete(cmd, **kwargs):
        assert cmd[:4] == ['codex','delete','--force',native]
        assert Path(kwargs['env']['CODEX_HOME']) == managed.parents[1]
        with closing(ro(qa)) as db:
            assert db.execute('SELECT 1 FROM retired_native_sessions WHERE native_session_id=?',(native,)).fetchone()
        managed.unlink()
        return subprocess.CompletedProcess(cmd, 0)
    monkeypatch.setattr(subprocess,'run',delete)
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
    from azimuthd.core.authority.task_authority import grant_for

    store,_ = ledger
    target = Target('mock','shared')
    # D2 authenticates the installation owner independently of this shared route.
    store.plugin_config = {'mock_owner_user_id': 'owner'}
    session = Session('shared',target,str(tmp_path),config={'access':'semi_public'})
    store.put_session(session)
    store.ingest('shared', 'native-input', (Part('text', text='ordinary fixture'),),
                 actor='owner', source_context={'actor_role':'owner'})
    box = store.take_box('shared')
    grant = grant_for(store, session, turn_id=box.turn_id)
    assert grant.allows('host_ops') and not grant.prompt_profile.private_context
    change(store,session,session,{'type':'policy.changed','sink':'surface_display'},
           task_turn=box.turn_id, task_authority_id=box.turn_id, grant=grant, enforce_creator=True)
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
    sid = Session('old',Target('mock','room'),str(tmp_path),native_session_id='native')
    _,first,_ = add_turn(store,sid,'first',(Part('text',text='first'),))
    Egress(store).finish(first.turn_id,TurnResult(disposition='no_reply'))
    _,second,finish = add_turn(store,sid,'second',(Part('text',text='second'),),final='only surviving answer')
    delivery = finish()
    store.set_delivery(delivery,'delivered')
    old = time.time() - 40*86400
    store.db.execute("UPDATE native_leases SET acquired=?, heartbeat=?", (old,old))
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
    for i in range(6):
        item,_,finish = add_turn(store,sid,str(i),(Part('text',text=f'question {i}'),))
        items.append(item)
        finish()
    with writer(qa) as db:
        conversation(db,sid.session_id,origin='core_im',source_kind='mock',trust_scope='owner_private')
    events = read.events

    def interleave(*args):
        snapshot = events(*args)
        project(core,qa)
        # Mimic a concurrent release that is now safe because QA has committed
        # the answer. The pinned Core reader must still see the original.
        store.db.execute("UPDATE turns SET result=NULL")
        return snapshot

    with monkeypatch.context() as m:
        m.setattr(read,'events',interleave)
        cards = read.rebuild_cards(qa,core,sid.session_id)
    assert cards[0]['core_tail_events'] == 12
    assert len(cards[1:]) == 12
    assert len(read.rebuild_cards(qa,core,sid.session_id)[1:])==12
    # The oldest unprojected input still falls back to Core, regardless of age.
    with writer(qa) as db:
        db.execute("DELETE FROM qa_events WHERE source_event_key=?",('inbox:'+items[0],))
    assert read.rebuild_cards(qa,core,sid.session_id)[0]['core_tail_events'] == 1


def test_projection_settles_legacy_backlog_without_releasing_body(ledger, tmp_path, monkeypatch):
    from azimuthd.tools.history import read, writer
    from azimuthd.tools.history.project import TURN_GAPS, UNCERTAIN_RECHECK_SECONDS

    store, qa = ledger
    core = Path(store.path)
    s = Session('legacy', Target('mock','room'), str(tmp_path))
    results = [
        ({'parts': [{'kind': 'diff', 'text': 'patch'}]}, None),
        ({'parts': [{'kind': 'text', 'text': '[[cortex:no-reply]]'}]}, None),
        (None, None),
        (None, 'delivered'),
        ({'parts': [], 'summary': {'body_released': True, 'part_count': 5}}, None),
        (None, 'retrying'),
        (None, 'unknown'),
    ]
    ids = []
    now = int(time.time())
    for i, (result, state) in enumerate(results):
        _, box, finish = add_turn(store, s, str(i), (Part('text', text=f'input {i}'),))
        delivery = finish()
        tid = box.turn_id
        ids.append(tid)
        store.db.execute('UPDATE turns SET result=?,state=?,finished=? WHERE turn_id=?',
                         (json.dumps(result) if result else None,
                          'unknown' if state == 'unknown' else 'completed', now - 86400, tid))
        if state in ('delivered', 'retrying'):
            store.db.execute('UPDATE deliveries SET state=?,parts=? WHERE delivery_id=?', (state, '[]', delivery))
        else:
            store.db.execute("UPDATE deliveries SET state='cancelled',request_key='obsolete:'||request_key "
                             'WHERE delivery_id=?', (delivery,))
    with writer(qa) as db:
        db.executemany("INSERT INTO projection_pending VALUES('core_turns',?)", [(tid,) for tid in ids])
    snapshot = [tuple(row) for row in store.db.execute('SELECT turn_id,result FROM turns ORDER BY turn_id')]
    project(core, qa, batch=2, backfill=True)
    with closing(ro(qa)) as db:
        def marked(stream):
            return {row[0] for row in db.execute('SELECT source_id FROM projection_confirmed WHERE stream_name=?', (stream,))}
        assert marked('core_empty_turns') == set(ids[:2])
        assert marked(TURN_GAPS) == set(ids[2:5])
        assert not marked('core_turns') & set(ids[2:])
        assert [row[0] for row in db.execute("SELECT source_id FROM projection_pending WHERE stream_name='core_turns'")] == [ids[5]]
        due = db.execute("SELECT retry_at FROM projection_deferred WHERE source_id=?", (ids[6],)).fetchone()[0]
    assert [tuple(row) for row in store.db.execute('SELECT turn_id,result FROM turns ORDER BY turn_id')] == snapshot

    # The LIVE delivery settles normally; an explicit Core repair to the
    # unknown turn is seen by direct reads now and by projection at low frequency.
    store.db.execute("UPDATE deliveries SET state='delivered',parts=? WHERE request_key=?",
                     (json.dumps([{'kind': 'text', 'text': 'late final'}]), 'turn:'+ids[5]))
    store.db.execute("UPDATE turns SET state='completed',result=? WHERE turn_id=?",
                     (json.dumps({'parts': [{'kind': 'text', 'text': 'reconciled final'}]}), ids[6]))
    monkeypatch.setattr('azimuthd.tools.history.project.now_ms',
                        lambda: (due - UNCERTAIN_RECHECK_SECONDS + 30) * 1000)
    assert project(core, qa) == 1
    assert {c['text'] for c in read.rebuild_cards(qa, core, s.session_id)[1:] if c['kind'] == 'final'} == {
        'late final', 'reconciled final'}
    monkeypatch.setattr('azimuthd.tools.history.project.now_ms', lambda: due * 1000)
    assert project(core, qa) == 1
    assert project(core, qa) == 0


def test_terminal_failed_delivery_preserves_final_without_hot_polling(ledger, tmp_path):
    from azimuthd.tools.history.project import FAILED_DELIVERY_CONTEXT
    from azimuthd.tools.history.read import rebuild_cards
    store, qa = ledger
    core = Path(store.path)
    session = Session('failed-wire', Target('mock','room'), str(tmp_path))
    _, box, finish = add_turn(store, session, 'q', (Part('text', text='question'),))
    delivery_id = finish()
    store.db.execute('UPDATE turns SET result=NULL WHERE turn_id=?', (box.turn_id,))
    store.db.execute("UPDATE deliveries SET state='delivery_failed' WHERE delivery_id=?", (delivery_id,))
    assert project(core, qa) == 2
    assert project(core, qa) == 0
    with closing(ro(qa)) as db:
        assert db.execute('SELECT count(*) FROM projection_pending').fetchone()[0] == 0
        assert db.execute("SELECT source_id FROM projection_deferred WHERE stream_name='core_deliveries'").fetchone()[0] == delivery_id
    assert rebuild_cards(qa, core, session.session_id)[-1]['text'] == FAILED_DELIVERY_CONTEXT + '\nverified response'
    assert store.delivery(delivery_id)['state'] == 'delivery_failed'
    assert store.delivery(delivery_id)['parts'][0]['text'] == 'verified response'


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
    assert len(cards) == 1 and cards[0]['sources'] == [{'conversation_id': 'silent'}]
    assert not any(cards[0]['omitted_gaps'].values())


def test_pure_core_lifetime_and_media_promotes(ledger, tmp_path, capsys):
    store, qa = ledger
    sid = Session('handoff',Target('mock','room'),str(tmp_path))
    store.put_session(sid)
    item = store.ingest(sid.session_id,'assigned',(Part('text',text='task dispatch'),),kind='c2c')
    box = store.take_box(sid.session_id)
    store.consumed(box.turn_id,[item])
    old = time.time()-7200
    store.db.execute("UPDATE inbox SET state='completed' WHERE item_id=?",(item,))
    store.db.execute("""UPDATE turns SET state='completed',finished=?,result=? WHERE turn_id=?""",
                     (old,json.dumps({'parts':[{'kind':'text','text':'internal result'}]}),box.turn_id))
    core = Path(store.path)
    assert project(core,qa)==0
    with closing(ro(qa)) as db:
        assert db.execute('SELECT count(*) FROM conversations').fetchone()[0]==0
    maintenance = Maintenance(store)
    maintenance.once()
    assert 'internal result' in store.db.execute('SELECT result FROM turns').fetchone()[0]
    assert view(['--core',str(core),sid.session_id,'--preset','io'])==0
    assert 'internal result' in capsys.readouterr().out
    from azimuthd.core.cognition.projection.context_rebuild import _projection_progress
    assert _projection_progress(store,sid.session_id,time.time()) is None
    # A voice/image-only input still promotes the entire retained QA history.
    audio = tmp_path/'voice.ogg'
    audio.write_bytes(b'voice')
    _,_,done = add_turn(store,sid,'voice',(Part('audio',path=str(audio)),))
    store.set_delivery(done(),'delivered')
    assert project(core,qa)==3
    with closing(ro(qa)) as db:
        assert [tuple(r) for r in db.execute("SELECT kind,text FROM qa_events ORDER BY kind,text")]==[
            ('final','internal result'),('final','verified response'),('user','')]
    maintenance.once()
    assert 'body_released' in store.db.execute('SELECT result FROM turns WHERE turn_id=?',
                                               (box.turn_id,)).fetchone()[0]


def test_expired_pure_core_results_do_not_require_qa(ledger,tmp_path):
    store,qa = ledger
    sess = Session('expired-c2c',Target('slack','C12345678'),str(tmp_path))
    store.put_session(sess)
    item = store.ingest(sess.session_id,'dispatch',(Part('text',text='old task'),),kind='c2c')
    box = store.take_box(sess.session_id)
    store.consumed(box.turn_id,[item])
    old = time.time()-31*86400
    store.db.execute("UPDATE inbox SET state='completed',created=? WHERE item_id=?",(old,item))
    store.db.execute("""UPDATE turns SET state='completed',started=?,finished=?,result=? WHERE turn_id=?""",
                     (old,old+10,json.dumps({'parts':[{'kind':'text','text':'old result'}]}),box.turn_id))
    Maintenance(store).once()
    assert 'body_released' in store.db.execute('SELECT result FROM turns').fetchone()[0]
    assert store.db.execute('SELECT parts FROM inbox').fetchone()[0]=='[]'
    with closing(ro(qa)) as db:
        assert db.execute('SELECT count(*) FROM conversations').fetchone()[0]==0


def test_qa_search_recalls_identifiers_prefix_and_short_chinese(tmp_path):
    from azimuthd.tools.history import conversation, event, writer
    from azimuthd.tools.history.read import search as read_search
    from azimuthd.tools.history.terms import snippet
    qa = history_path(tmp_path)
    first = '中文' * 500 + ' 查 qa.sqlite3 然后退卡'
    with writer(qa) as db:
        for sid in ('first','second'):
            conversation(db,sid,origin='core_im',source_kind='slack',trust_scope='owner_private')
        for sid,key,body,turn in [
            ('first','a',first,1),('first','b','qa.sqlite3 v0.8.0 sqlite3',2),
            ('first','c','qa.sqlite3',0),('first','d','qa.sqlite3',0),
            ('second','a','qa 不是 sqlite3 或 v0.8.1',1),
        ]:
            event(db,sid,key,'user',body,int(time.time()*1000),turn_no=turn)
    with closing(ro(qa)) as db:
        assert [r['conv_id'] for r in read_search(db,'qa.sqlite3',threads=True)]==['first']
        assert read_search(db,'v0.8.0')[0]['source_event_key']=='b'
        assert read_search(db,'sqlite')[0]['match_tier']==1
        assert read_search(db,'卡')[0]['text']==first
        assert 'qa.sqlite3' in snippet(first,'qa.sqlite3')
        card = read_search(db,'qa.sqlite3 absentzzz',threads=True,expand=2)[0]
        assert card['match_tier']==2 and card['hits']==4
        assert len(card['turn'])==2
        assert len(read_search(db,threads=True,recent=True))==2


def test_qa_rebuild_keeps_compacted_human_answer_and_active_wal_reader(ledger,tmp_path,monkeypatch):
    from azimuthd.tools.history import writer
    from azimuthd.tools.history import rebuild as recipe
    store,qa = ledger
    core = Path(store.path)
    session = Session('human',Target('slack','C12345678'),str(tmp_path),config={'owner_user_id':'alice'})
    item,turn,done = add_turn(store,session,'input',(Part('text',text='historic input'),),final='historic final')
    delivery = done()
    store.set_delivery(delivery,'delivered')
    assert project(core,qa)==2
    store.db.execute("UPDATE turns SET result=? WHERE turn_id=?",
        (json.dumps(dict(parts=[],summary=dict(body_released=True,part_count=1))),turn.turn_id))
    store.db.execute("UPDATE deliveries SET parts='[]' WHERE delivery_id=?",(delivery,))
    store.db.execute("UPDATE inbox SET source_context='{}' WHERE item_id=?",(item,))
    with writer(qa) as db:
        from azimuthd.tools.history import event
        event(db,session.session_id,'delivery:notice','display','pollution',int(time.time()*1000))
    real_project = recipe.project
    touched = False

    def insert_during_projection(core_path, candidate, **kwargs):
        nonlocal touched
        if not touched:
            touched = True
            _,_,complete = add_turn(store,session,'late',(Part('text',text='arrived during rebuild'),))
            store.set_delivery(complete(),'delivered')
            real_project(core,qa)
        return real_project(core_path,candidate,**kwargs)

    monkeypatch.setattr(recipe,'project', insert_during_projection)
    with closing(ro(qa)) as old_reader:
        old_reader.execute('BEGIN')
        old = old_reader.execute('SELECT event_id,text FROM qa_events ORDER BY event_id').fetchall()
        result = recipe.rebuild(core,qa,tmp_path/'fresh.sqlite3',install=True)
        assert result['installed']
        assert old_reader.execute('SELECT event_id,text FROM qa_events ORDER BY event_id').fetchall()==old
        with closing(ro(qa)) as db:
            rows = [tuple(r) for r in db.execute('SELECT event_id,text FROM qa_events ORDER BY event_id')]
            assert rows[:2]==[tuple(r) for r in old[:2]]
            assert [r[1] for r in rows]==['historic input','historic final','arrived during rebuild','verified response']
            assert db.execute("SELECT is_owner FROM qa_events WHERE text='historic input'").fetchone()[0]==1
            assert db.execute('PRAGMA quick_check').fetchone()[0]=='ok'


def test_role_backfill_uses_verified_actor_and_existing_scope():
    from azimuthd.tools.history.project import historical_owner

    slack = {'target': {'platform':'slack'}}
    qq = {'target': {'platform':'qq'}}
    assert historical_owner(slack,{'owner_user_id':'alice'},'alice','')=='owner'
    assert historical_owner(slack,{'owner_user_id':'alice'},'bob','')==''
    assert historical_owner(slack,{'owner_user_id':'alice','semi_public':True},'alice','')==''
    assert historical_owner(slack,{'owner_user_id':'alice'},'alice','collaborator')=='collaborator'
    assert historical_owner(qq,{'qq_owner_user_id':123456},'123456','')=='owner'


def test_image_only_supplement_survives_queue_release_and_rebuild(ledger,tmp_path):
    from azimuthd.tools.history.read import rebuild_cards
    from azimuthd.tools.history.rebuild import rebuild

    store,qa = ledger
    core = Path(store.path)
    session = Session('media-thread',Target('mock','room'),str(tmp_path))
    _,turn,done = add_turn(store,session,'input',(Part('text',text='show me a diagram'),))
    store.set_delivery(done(),'delivered')
    image = tmp_path/'diagram.png'
    image.write_bytes(b'fixture image')
    delivery = Egress(store).send(session.session_id,'diagram',session.target,
                                 (Part('image',path=str(image)),),request={'source_turn_id':turn.turn_id})
    store.set_delivery(delivery,'delivered')
    then = time.time()-31*86400
    store.db.execute('UPDATE deliveries SET created=?,updated=?,released=1 WHERE delivery_id=?',
                     (then,then,delivery))
    key = 'delivery:'+delivery
    assert project(core,qa)==3
    with closing(ro(qa)) as db:
        before = db.execute('SELECT event_id,text,attachments_json FROM qa_events WHERE source_event_key=?',
                            (key,)).fetchone()
        assert before['text']=='' and json.loads(before['attachments_json'])[0]['path']==str(image)
    Maintenance(store)._compact_queue()
    assert store.db.execute('SELECT parts FROM deliveries WHERE delivery_id=?',(delivery,)).fetchone()[0]=='[]'
    candidate = tmp_path/'rebuilt.sqlite3'
    rebuild(core,qa,candidate)
    with closing(ro(candidate)) as db:
        assert db.execute('SELECT event_id,text,attachments_json FROM qa_events WHERE source_event_key=?',
                          (key,)).fetchone()==before
    result = [r for r in rebuild_cards(candidate,core,session.session_id)[1:] if r['source_event_key']==key]
    assert len(result)==1 and json.loads(result[0]['attachments_json'])[0]['path']==str(image)


def test_late_first_human_during_publish_replays_pure_history(ledger,tmp_path,monkeypatch):
    from azimuthd.tools.history import conversation, event, writer
    from azimuthd.tools.history import rebuild as recipe
    from azimuthd.tools.history.read import search as read_search

    store,qa = ledger
    core = Path(store.path)
    session = Session('newly-human',Target('mock','room'),str(tmp_path))
    store.put_session(session)
    item = store.ingest(session.session_id,'assigned',(Part('text',text='agent job'),),kind='c2c')
    turn = store.take_box(session.session_id)
    store.consumed(turn.turn_id,[item])
    store.set_delivery(Egress(store).finish(
        turn.turn_id,TurnResult((Part('text',text='early project report'),))),'delivered')
    # One final was published by the old pure-inclusive projector; the
    # second exists only in Core. Neither is newer than the cutover cursors.
    with writer(qa) as db:
        conversation(db,session.session_id,origin='core_im',source_kind='mock',trust_scope='owner_private')
        old_id = event(db,session.session_id,'turn:'+turn.turn_id,'final','early project report',
                       int(time.time()*1000),turn_no=1)
        db.execute('INSERT INTO turn_numbers VALUES (?,?,?)',(turn.turn_id,session.session_id,1))
    next_item = store.ingest(session.session_id,'follow',(Part('text',text='agent job continues'),),kind='c2c')
    second = store.take_box(session.session_id)
    store.consumed(second.turn_id,[next_item])
    store.set_delivery(Egress(store).finish(
        second.turn_id,TurnResult((Part('text',text='previous unpublished result'),))),'delivered')
    # Inject just before lock acquisition: the live projected late input
    # must release its shared writer lease before install holds exclusive.
    actual_lease = recipe.write_lease
    from contextlib import contextmanager

    @contextmanager
    def late_arrival(path, **kwargs):
        if kwargs.get('exclusive'):
            with closing(ro(tmp_path/'candidate.sqlite3')) as db:
                assert db.execute('SELECT count(*) FROM qa_events').fetchone()[0]==0
            item,_,done = add_turn(store,session,'human-joins',(Part('text',text='human arrives'),))
            store.set_delivery(done(),'delivered')
            # Write only the new user as in the failing interleaving, leaving
            # old published IDs and older unprojected Core results untouched.
            with writer(qa) as db:
                event(db,session.session_id,'inbox:'+item,'user','human arrives',int(time.time()*1000))
        with actual_lease(path,**kwargs):
            yield

    monkeypatch.setattr(recipe,'write_lease',late_arrival)
    recipe.rebuild(core,qa,tmp_path/'candidate.sqlite3',install=True)
    with closing(ro(qa)) as db:
        rows = read_search(db,'early project report')
        assert len(rows)==1 and rows[0]['event_id']==old_id
        assert db.execute("SELECT count(*) FROM qa_events WHERE source_event_key=?",
                          ('turn:'+second.turn_id,)).fetchone()[0]==1
        assert db.execute("SELECT count(*) FROM qa_events WHERE kind='user'").fetchone()[0]==1


@pytest.fixture
def voice_archive(ledger):
    store, _ = ledger
    store.db.execute("""CREATE TABLE voice_archive (
        seq INTEGER PRIMARY KEY AUTOINCREMENT, item_id TEXT NOT NULL, part_index INTEGER NOT NULL,
        path TEXT NOT NULL, status TEXT NOT NULL, transcript TEXT NOT NULL DEFAULT '',
        source TEXT NOT NULL DEFAULT 'asr', engine TEXT NOT NULL DEFAULT '', UNIQUE(item_id,part_index)
    )""")

    def record(item, index, path, text='', *, status='ok', source='asr', engine='synthetic'):
        store.db.execute("""INSERT OR REPLACE INTO voice_archive
             (item_id,part_index,path,status,transcript,source,engine) VALUES (?,?,?,?,?,?,?)""",
                         (item,index,path,status,text,source,engine))
    return record


def _voice_event(qa, item):
    with closing(ro(qa)) as db:
        return dict(db.execute("SELECT * FROM qa_events WHERE source_event_key=?", ('inbox:'+item,)).fetchone())


def test_voice_archive_audit_outside_qa(ledger, voice_archive, tmp_path, capsys):
    store, qa = ledger
    store.put_session(Session('audit', Target('mock', 'room'), str(tmp_path)))
    failed = store.ingest('audit', 'one', (Part('text', text='note'), Part('audio', path='/original')))
    unknown = store.ingest('audit', 'two', (Part('text', text='note'),),
                           source_context={'audio_files': [{'id': 'F123'}]})
    store.db.execute("UPDATE inbox SET state=CASE source_key WHEN 'one' THEN 'failed' ELSE 'unknown' END")
    voice_archive(failed, 1, '/original', '山峰 Ivory')
    voice_archive(unknown, 0, '', '山峰 Copper')
    args = ['--core', str(store.path), 'audit-voice']
    assert history_main(args + ['山峰']) == 0
    hits = [json.loads(line) for line in capsys.readouterr().out.splitlines()]
    assert {(h['state'], h['item_id'], h['source_key'], h['part_index'], h['reference']) for h in hits} == {
        ('failed', failed, 'one', 1, '/original'), ('unknown', unknown, 'two', 0, 'F123')}
    assert history_main(args + ['ivory', '--conversation', 'audit']) == 0
    assert json.loads(capsys.readouterr().out)['transcript'] == '山峰 Ivory'
    assert not qa.exists()
    assert project(Path(store.path), qa) == 0
    with closing(ro(qa)) as db:
        assert not db.execute('SELECT 1 FROM qa_events').fetchone()
    store.db.execute("UPDATE inbox SET disposition='event_authority_changed' WHERE item_id=?", (failed,))
    store.db.execute("UPDATE inbox SET state='completed' WHERE item_id=?", (unknown,))
    assert history_main(args + ['山峰']) == 0
    assert not capsys.readouterr().out
    assert project(Path(store.path), qa, backfill=True) == 1
    assert 'Copper' in _voice_event(qa, unknown)['text']


@pytest.mark.parametrize('early', [True, False])
def test_voice_archive_rejected_steer_after_failed_projection(ledger, voice_archive, tmp_path, capsys, early):
    store, qa = ledger
    core = Path(store.path)
    session = Session('retry', Target('mock', 'room'), str(tmp_path))
    _, box, _ = add_turn(store, session, 'entry', (Part('text', text='entry'),))
    audio = store.ingest('retry', 'extra', (Part('audio', path='/clip'),), actor='alice', mode='steer')
    assert [i.item_id for i in store.stage_steers(box.turn_id)] == [audio]
    store.consumed(box.turn_id, [audio])
    assert store.fail_turn(box.turn_id, {'code': 'turn_failed'})
    if early:
        voice_archive(audio, 0, '/clip', '橡树山峰')
    project(core, qa)
    query = ['--core', str(core), 'audit-voice', '橡树山峰']
    assert history_main(query) == 0
    before = capsys.readouterr().out
    assert (json.loads(before)['item_id'] == audio) if early else not before
    assert store.defer_rejected_steers(box.turn_id, (audio,)) == 1
    retry = store.take_box('retry')
    assert [i.item_id for i in retry.items] == [audio]
    store.consumed(retry.turn_id, [audio])
    delivery = Egress(store).finish(retry.turn_id, TurnResult((Part('text', text='done'),)))
    store.set_delivery(delivery, 'delivered')
    if not early:
        project(core, qa)
        voice_archive(audio, 0, '/clip', '橡树山峰')
    assert history_main(query) == 0
    assert not capsys.readouterr().out
    assert search(['--db', str(qa), 'query', '橡树山峰', '--core', str(core),
                   '--sync', '--human-only', '--json']) == 0
    assert len(json.loads(capsys.readouterr().out)['hits']) == 1
    assert _voice_event(qa, audio)['text'] == '橡树山峰'


def test_voice_archive_late_fts_and_revision_retry(ledger, voice_archive, tmp_path, monkeypatch, capsys):
    from azimuthd.core.cognition.state.dream_job import Claim, DreamJob
    from azimuthd.tools.history import voice
    store, qa = ledger
    core = Path(store.path)
    session = Session('ordered', Target('slack', 'C12345678'), str(tmp_path))
    item, _, _ = add_turn(store, session, 'input', (
        Part('audio', path='/synthetic/front.ogg'), Part('text', text='typed note'),
        Part('audio', path='/synthetic/back.ogg')))
    store.db.execute("UPDATE inbox SET state='completed' WHERE item_id=?", (item,))
    assert project(core, qa) == 1
    old = _voice_event(qa, item)

    voice_archive(item, 2, '/synthetic/back.ogg', '尾段归档关键词', source='platform')
    assert project(core, qa) == 0
    late = _voice_event(qa, item)
    assert late['text'] == 'typed note\n\n尾段归档关键词'
    assert late['text_revision'] > old['text_revision']
    voice_archive(item, 0, '/synthetic/front.ogg', status='failed')
    assert project(core, qa) == 0
    failed = _voice_event(qa, item)
    assert failed['text'] == late['text']
    assert json.loads(failed['attachments_json'])[0]['transcription'] == 'failed'
    voice_archive(item, 0, '/synthetic/front.ogg', '首段恢复口令')
    untouched = store.db.execute('SELECT * FROM inbox WHERE item_id=?', (item,)).fetchone()

    # Fail after preparing the FTS/body/cursor writes; both the event and
    # consumer cursor must come back to the old committed state.
    consume_batch = voice.consume_batch
    def crash(*args):
        consume_batch(*args)
        raise RuntimeError('synthetic crash')
    with monkeypatch.context() as patch:
        patch.setattr(voice, 'consume_batch', crash)
        with pytest.raises(RuntimeError, match='synthetic crash'):
            project(core, qa)
    assert _voice_event(qa, item) == failed
    assert project(core, qa) == 0
    new = _voice_event(qa, item)
    assert new['text'] == '首段恢复口令\n\ntyped note\n\n尾段归档关键词'
    assert new['text_source'] == 'typed' and new['input_modality'] == 'mixed'
    for k in ('event_id', 'event_ts', 'turn_no', 'actor_role', 'is_owner'):
        assert new[k] == old[k]
    assert json.loads(new['attachments_json'])[1] == dict(
        kind='audio', part_index=2, path='/synthetic/back.ogg', name='', mime='', transcription='ok',
        transcription_origin='archive', text_source='platform', engine='synthetic', transcript='尾段归档关键词')
    assert voice.inbox_text_matches(untouched, new)
    assert not voice.inbox_text_matches(untouched, new | {'text': 'some unrelated typed claim'})
    assert store.db.execute('SELECT * FROM inbox WHERE item_id=?', (item,)).fetchone() == untouched
    assert project(core, qa, backfill=True) == 0
    assert _voice_event(qa, item) == new
    query = ['--db', str(qa), 'query', '首段恢复口令', '--human-only', '--fields', 'full']
    assert history_main(query) == 0
    assert json.loads(capsys.readouterr().out)['event_id'] == old['event_id']
    assert history_main(['--db', str(qa), 'export', '--since-seq', str(old['event_id']),
                         '--since-text-revision', str(failed['text_revision']), '--human-only']) == 0
    row, cursor = map(json.loads, capsys.readouterr().out.splitlines())
    assert row['text'] == new['text'] and cursor == dict(
        next_seq=old['event_id'], next_text_revision=new['text_revision'])
    batch, seq, revision, more = DreamJob(None, qa, core).batch(
        Claim('slack:C12345678', 'memory', 'auto', 1, '', 0, old['event_id'], failed['text_revision']))
    assert [(r['event_id'], r['text'], r['text_revision']) for r in batch] == [
        (old['event_id'], new['text'], new['text_revision'])]
    assert (seq, revision, more) == (old['event_id'], new['text_revision'], False)
    voice_archive(item, 2, '/synthetic/back.ogg', '后段替换资料')
    assert search(['--db', str(qa), 'query', '后段替换资料', '--core', str(core),
                   '--sync', '--human-only', '--json']) == 0
    assert [r['event_id'] for r in json.loads(capsys.readouterr().out)['hits']] == [old['event_id']]
    assert history_main(['--db', str(qa), 'query', '尾段归档关键词']) == 0
    assert capsys.readouterr().out == ''


def test_voice_archive_early_only_for_eligible_input_and_exact_reference(ledger, voice_archive, tmp_path):
    store, qa = ledger
    core = Path(store.path)
    session = Session('early', Target('slack', 'room'), str(tmp_path))
    store.put_session(session)
    def insert(key, parts, **kw):
        return store.ingest(session.session_id, key, parts, **kw)

    voice = insert('voice', (Part('audio', path='/synthetic/v.ogg'),))
    voice_archive(voice, 0, '/synthetic/v.ogg', 'early platform text', source='platform')
    assert project(core, qa, batch=1, drain=True) == 0
    # The result cursor passed this still-queued event; completing it reads
    # the latest outcomes during normal inbox insertion.
    store.db.execute("UPDATE inbox SET state='interrupted' WHERE item_id=?", (voice,))
    pointer = insert('pointer', (Part('text', text='with reference'),),
                     source_context={'audio_files': [{'id': 'synthetic-ID'}]})
    mismatch = insert('mismatch', (Part('audio', path='/synthetic/m.ogg'),),
                      source_context={'audio_files': [{'id': 'not-a-pointer'}]})
    agent = insert('handoff', (Part('audio', path='/synthetic/c.ogg'),), kind='c2c')
    gated = insert('gated', (Part('audio', path='/synthetic/g.ogg'),),
                   source_context={'provider_gate': True})
    failed = insert('failed', (Part('audio', path='/synthetic/f.ogg'),))
    voice_archive(pointer, 0, '', 'pointer recovered', source='platform')
    voice_archive(mismatch, 0, '', 'must not use pointer if real audio exists')
    voice_archive(agent, 0, '/synthetic/c.ogg', 'excluded c2c')
    voice_archive(gated, 0, '/synthetic/g.ogg', 'excluded gate')
    voice_archive(failed, 0, '/synthetic/f.ogg', 'excluded failed inbox')
    store.db.executemany("UPDATE inbox SET state='completed' WHERE item_id=?", [(i,) for i in
                                                                                (pointer, mismatch, agent, gated)])
    store.db.execute("UPDATE inbox SET state='failed' WHERE item_id=?", (failed,))
    assert project(core, qa, batch=1, drain=True) == 3
    early = _voice_event(qa, voice)
    assert (early['text'], early['text_source'], early['text_revision']) == ('early platform text', 'platform', 0)
    assert _voice_event(qa, pointer)['text'] == 'with reference\n\npointer recovered'
    assert _voice_event(qa, mismatch)['text'] == ''
    voice_archive(mismatch, 0, '/synthetic/wrong.ogg', 'wrong original')
    assert project(core, qa) == 0
    assert _voice_event(qa, mismatch)['text_revision'] == 0
    voice_archive(mismatch, 0, '/synthetic/m.ogg', status='no_speech')
    assert project(core, qa) == 0
    silent = _voice_event(qa, mismatch)
    assert silent['text_revision'] > 0 and silent['text'] == ''
    assert json.loads(silent['attachments_json'])[0]['transcription'] == 'no_speech'


def test_voice_archive_late_references_after_cursor_and_compaction(ledger, voice_archive, tmp_path):
    store, qa = ledger
    core = Path(store.path)
    store.put_session(Session('old', Target('slack', 'room'), str(tmp_path)))
    context = {'audio_files': [{'id': 'a'}, {'id': 'b'}]}
    mixed = store.ingest('old', 'mixed', (Part('text', text='typed'),), source_context=context)
    empty = store.ingest('old', 'empty', ())
    store.db.execute("UPDATE inbox SET state='completed'")
    assert project(core, qa, drain=True) == 1
    before = _voice_event(qa, mixed)
    # Simulate a legacy acknowledgement without a QA event and an input
    # whose typed prefix was compacted after projection.
    store.db.execute("UPDATE inbox SET parts='[]',source_context=?", (json.dumps(context),))
    for i, text in [(1, 'last'), (0, 'first')]:
        for item in (empty, mixed):
            voice_archive(item, i, '', text)
        project(core, qa, drain=True)
    assert _voice_event(qa, empty)['text'] == 'first\n\nlast'
    after = _voice_event(qa, mixed)
    assert after['event_id'] == before['event_id']
    assert after['text'] == 'typed\n\nfirst\n\nlast'


def test_voice_archive_rebuild_merges_live_fill_and_candidate_revision(ledger, voice_archive, tmp_path, monkeypatch):
    from azimuthd.tools.history import rebuild as rb
    store, qa = ledger
    core = Path(store.path)
    session = Session('rebuild-voice', Target('slack', 'room'), str(tmp_path))
    store.put_session(session)
    keep = store.ingest(session.session_id, 'both', (
        Part('audio', path='/synthetic/manual.ogg'), Part('audio', path='/synthetic/background.ogg')))
    other = store.ingest(session.session_id, 'other', (Part('audio', path='/synthetic/other.ogg'),))
    prepared = store.ingest(session.session_id, 'prepared', (
        Part('audio', path='/synthetic/prepared.ogg'),
        Part('text', text='[成功语音转写]\nprepared once', source='audio:synthetic:0')),
        source_context={'prepared_audio': [{'part_index': 1, 'ordinal': 0, 'status': 'ok'}]})
    store.db.execute("UPDATE inbox SET state='completed'")
    assert project(core, qa) == 3
    prior = {i: _voice_event(qa, i) for i in (keep, other, prepared)}
    voice_archive(keep, 0, '/synthetic/manual.ogg', 'background must not overwrite')
    voice_archive(keep, 1, '/synthetic/background.ogg', 'background second')
    voice_archive(other, 0, '/synthetic/other.ogg', 'new third')
    voice_archive(prepared, 0, '/synthetic/prepared.ogg', 'duplicate prepared output')

    candidate_project = rb.project
    def project_then_edit(core_path, qa_path, **kw):
        projected = candidate_project(core_path, qa_path, **kw)
        if kw.get('backfill'):
            assert fill_voice(qa, keep, 0, 'manual correction', source='model_note')
        return projected

    monkeypatch.setattr(rb, 'project', project_then_edit)
    result = rb.rebuild(core, qa, tmp_path/'rebuilt.sqlite3', install=True)
    assert result['installed']
    kept, another, reused = (_voice_event(qa, i) for i in (keep, other, prepared))
    assert kept['text'] == 'manual correction\n\nbackground second'
    assert another['text'] == 'new third'
    assert min(kept['text_revision'], another['text_revision']) > 1
    assert kept['text_revision'] != another['text_revision']
    assert reused == prior[prepared]
    assert [kept['event_id'], another['event_id']] == [prior[i]['event_id'] for i in (keep, other)]
    assert project(core, qa) == 0 and _voice_event(qa, keep) == kept


def test_manual_fill_after_archive_is_not_overwritten_and_still_matches_input(ledger, voice_archive, tmp_path):
    from azimuthd.tools.history.voice import inbox_text_matches
    store, qa = ledger
    core = Path(store.path)
    session = Session('manual', Target('slack', 'room'), str(tmp_path))
    store.put_session(session)
    item = store.ingest(session.session_id, 'two', (
        Part('audio', path='/synthetic/manual.ogg'), Part('text', text='between'),
        Part('audio', path='/synthetic/auto.ogg')))
    store.db.execute("UPDATE inbox SET state='completed'")
    voice_archive(item, 2, '/synthetic/auto.ogg', 'successful archive')
    assert project(core, qa) == 1
    assert fill_voice(qa, item, 0, 'manual first attachment')
    filled = _voice_event(qa, item)
    assert filled['text'] == 'between\n\nsuccessful archive\n\nmanual first attachment'
    inbox = store.db.execute('SELECT * FROM inbox WHERE item_id=?', (item,)).fetchone()
    assert inbox_text_matches(inbox, filled)
    voice_archive(item, 0, '/synthetic/manual.ogg', 'must not replace')
    assert project(core, qa) == 0
    assert _voice_event(qa, item) == filled
    voice_archive(item, 2, '/synthetic/auto.ogg', 'background revised')
    assert project(core, qa) == 0
    revised = _voice_event(qa, item)
    assert revised['text'] == 'manual first attachment\n\nbetween\n\nbackground revised'
    assert inbox_text_matches(inbox, revised)
