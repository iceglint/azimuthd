import asyncio
from contextlib import closing
import json
import os
from pathlib import Path
import sqlite3
import subprocess
import sys
from zipfile import ZipFile

import pytest

from azimuthd.plugins.onboard import distill, flow, manifest
from azimuthd.tools.history import history_path, ro
from azimuthd.tools.history.onboard_sources import agy, archives

BASE = Path(__file__).resolve().parents[2]


def ctl(*args, subprocess_cli=False):
    if subprocess_cli:
        run = subprocess.run([sys.executable,'-B','-c',
                              'from azimuthd.core.host.lifecycle.cli import main; main()',*map(str,args)],
                             cwd=BASE, env={**os.environ,'PYTHONPATH':str(BASE/'src')},
                             text=True, capture_output=True)
        assert run.returncode == 0, run.stderr
        return json.loads(run.stdout)
    from contextlib import redirect_stdout
    import io
    from azimuthd.core.host.lifecycle.cli import main

    previous = os.environ.get('PYTHONPATH')
    src = str(BASE / 'src')
    os.environ['PYTHONPATH'] = src if not previous else f'{src}{os.pathsep}{previous}'
    out = io.StringIO()
    try:
        with redirect_stdout(out):
            rc = main([*map(str, args)])
    finally:
        if previous is None:
            os.environ.pop('PYTHONPATH', None)
        else:
            os.environ['PYTHONPATH'] = previous
    assert rc in (None, 0)
    return json.loads(out.getvalue())


def export(path):
    def message(role, body, i):
        return {'id':str(i), 'author':{'role':role}, 'content':{'parts':[body]},
                'create_time':1_680_000_000+i}
    mapping = {}
    for i, (role, body) in enumerate([('user','Always show the result first.'),('assistant','Agreed.'),
                                      ('user','Branch not selected.')],1):
        mapping[str(i)] = {'parent':'1' if i>1 else None,'message':message(role,body,i)}
    with ZipFile(path, 'w') as f:
        f.writestr('conversations-001.json',json.dumps([{'id':'base','mapping':mapping,'current_node':'2'}]))
        f.writestr('claude.json',json.dumps([{'uuid':'claude','chat_messages':[
            {'uuid':'ask','sender':'human','text':'Please cite the source.','created_at':'2025-01-02T03:04:05Z'},
            {'uuid':'reply','sender':'assistant','text':'Sure.','created_at':'2025-01-02T03:04:06Z'}]}]))
        f.writestr('dot.json',json.dumps({'format':'dot-personal-export-v1','conversations':[
            {'id':'dot','messages':[{'role':'user','author_id':'visitor','text':'Visitor text'},
                                    {'role':'user','author_id':'me','text':'Show a counterexample.',
                                     'input_modality':'voice_asr'}]}]}))
        f.writestr('preferences.md','- Prefer proofs with an example.\n')


def wire(n, data):
    def integer(x):
        out = bytearray()
        while x >= 128:
            out.append((x & 127)|128)
            x >>= 7
        return bytes(out) + bytes([x])
    return integer((n<<3)|2) + integer(len(data)) + data


def agy_fixture(root):
    root.mkdir()
    (root/'conversations').mkdir()
    with closing(sqlite3.connect(root/'conversation_summaries.db')) as db:
        db.executescript("""
        CREATE TABLE conversation_summaries(conversation_id TEXT PRIMARY KEY,last_user_input_time TEXT,
            last_user_input_step_index INTEGER,last_modified_time TEXT, workspace_uris TEXT,
            source TEXT,parent_conversation_id TEXT,nesting_depth INTEGER,agent_name TEXT);
        CREATE TABLE conversation_parents(conversation_id TEXT PRIMARY KEY,parent_id TEXT);
        CREATE VIRTUAL TABLE conversations_fts USING fts5(conversation_id UNINDEXED,chunk_index UNINDEXED,
             user_body,user_step_byte_offsets UNINDEXED,agent_body,agent_step_byte_offsets UNINDEXED);
        """)
        for ident, source in [('pair',''),('child',''),('headless','classifier')]:
            db.execute('INSERT INTO conversation_summaries VALUES(?,?,?,?,?,?,?,?,?)',
                       (ident,'2025-01-01T01:01:01Z',1,'2025-01-01T01:01:04Z',
                        json.dumps(['file:///demo/sample','file:///demo/sample']),source,'',0,''))
        db.execute("INSERT INTO conversation_parents VALUES('child','pair')")
        db.execute('INSERT INTO conversations_fts VALUES(?,?,?,?,?,?)',
                   ('pair',0,'问题\n',b'[[1,0]]','筹备\n答案',b'[[2,0],[3,7]]'))
        db.commit()
    native = root/'conversations'/'pair.db'
    with closing(sqlite3.connect(native)) as db:
        db.execute('CREATE TABLE steps(idx INTEGER PRIMARY KEY,step_type INTEGER,status INTEGER,step_payload BLOB)')
        rows = [(1,14,3,wire(19,wire(2,'问题'.encode()))),
                (2,15,3,wire(20,wire(1,'筹备'.encode())+wire(7,b'{}'))),
                (3,15,3,wire(20,wire(1,'答案'.encode()))) ,
                (4,132,3,b'\x00'*100_000)]
        db.executemany('INSERT INTO steps VALUES(?,?,?,?)',rows)
        db.commit()
    return native


def test_agy_pair_probe_import(tmp_path):
    root = tmp_path/'agy'
    native = agy_fixture(root)
    state = tmp_path/'state'
    before = {p.relative_to(root):p.stat().st_mtime_ns for p in root.rglob('*')}
    info = ctl('onboard','probe','--state-dir',state,'--agy-root',root,'--json')
    assert not state.exists()
    assert info['agy']['workspaces'] == [{'name':'sample','sessions':1}]
    assert before == {p.relative_to(root):p.stat().st_mtime_ns for p in root.rglob('*')}
    args = ('onboard','import','--state-dir',state,'--agy-root',root,'--owned','--json')
    assert ctl(*args)['imported_events'] == 2
    assert ctl(*args)['imported_events'] == 0
    native.rename(native.with_suffix('.old'))
    assert ctl(*args)['unverified_final_steps'] == 2
    log = root/'brain/pair/.system_generated/logs'
    log.mkdir(parents=True)
    (log/'transcript.jsonl').write_text('\n'.join(json.dumps(
        {'step_index':i,'type':'PLANNER_RESPONSE','tool_calls':calls, 'content':body,
         'timestamp':'2025-01-01T01:01:03Z'}) for i,calls,body in [(2,[{}],'筹备'),(3,[],'答案')]))
    rotated = tmp_path/'rotated'
    args = ('onboard','import','--state-dir',rotated,'--agy-root',root,'--owned','--json')
    assert ctl(*args)['unverified_final_steps'] == 0
    with closing(ro(history_path(rotated))) as db:
        assert [(row['kind'],row['text']) for row in db.execute(
            'SELECT kind,text FROM qa_events ORDER BY event_id')] == [('user','问题'),('final','答案')]


def test_zip_sources_and_traversal(tmp_path):
    bundle = tmp_path/'export.zip'
    export(bundle)
    state = tmp_path/'state'
    secondary = tmp_path/'candidate.json'
    args = ('onboard','import','--state-dir',state,'--archive',bundle,'--owned',
            '--owner-speaker','me','--candidates-out',secondary,'--json')
    report = ctl(*args)
    assert report['imported_events'] == 5
    assert ctl(*args[:-3], '--json')['imported_events'] == 0
    assert json.loads(secondary.read_text()) == [
        {'text':'Prefer proofs with an example.','source':'preferences.md'}]
    with closing(ro(history_path(state))) as db:
        rows = [tuple(r) for r in db.execute('SELECT text,input_modality FROM qa_events')]
    assert ('Show a counterexample.','voice_asr') in rows
    assert all('Visitor text' not in t and 'Branch not selected.' not in t for t,_ in rows)
    with ZipFile(bundle,'w') as f:
        f.writestr('../escape.json','{}')
    sessions, _, _ = archives.sessions(bundle,namespace='sample')
    with pytest.raises(ValueError, match='unsafe'):
        list(sessions)


def draft(state):
    return {'schema_version':1,'draft_id':'demo','target':{'state_dir':str(state)}, 'install':{'harness':'mock'},
            'audience_profile':{'presentation_order':[{'when':'default','value':'result_first',
                                                       'behavior':'Result before background'}]},
            'pref_candidates':[{'id':'examples','bucket':'DOMAIN_PREF','domain':'math',
                                'text':'Use two examples','claimed':True,'review':'connector_unclaimed'},
                               {'id':'discard','bucket':'DROP_NOISE','text':'Schedule daily email scans'}]}


def test_apply_resume_and_rollback_real_turn(tmp_path, monkeypatch):
    from azimuthd.plugins.onboard.preferences_bridge import ledger
    from azimuthd.plugins.preferences import profiles
    state = tmp_path/'state'
    obj = manifest.validate(draft(state),state)
    assert 'Use two examples' in flow.plan(state,obj)['confirmation_card']
    assert flow.apply(state,obj,resuming=True)['status'] == 'awaiting_confirmation'
    original = flow.write_json
    def fault(path, data, **kw):
        if path.name == 'active.json' and data['phase'] == 'applied':
            raise OSError('interrupted just after preference commit')
        return original(path,data,**kw)
    monkeypatch.setattr(flow,'write_json',fault)
    # Source subprocess uses the same CLI as the installed entrypoint.
    monkeypatch.setenv('PYTHONPATH',str(BASE/'src'))
    with pytest.raises(OSError, match='just after'):
        flow.apply(state,obj,confirm=True)
    monkeypatch.setattr(flow,'write_json',original)
    assert flow.apply(state,obj,resuming=True)['revision'] == 2
    assert flow.apply(state,obj,resuming=True)['revision'] == 2
    assert (state/'config.json').stat().st_mode & 0o777 == 0o600
    assert (state/'onboard').stat().st_mode & 0o777 == 0o700
    cards = state/'workspace/.cortex/plugins'
    assert cards.stat().st_mode & 0o777 == 0o555
    assert (cards/'INDEX.md').stat().st_mode & 0o777 == 0o444
    assert list((state/'onboard').glob('init-*')) == []
    cfg = flow.read(state/'config.json')
    hot,_,_,audit = ledger(cfg).read()
    assert audit[-1]['origin'] == 'installer_onboarding'
    assert {b['id'] for b in hot['users']['owner']['blocks']} == {'audience-calibration','onboard-examples'}
    from azimuthd.harnesses.common.mock import MockHarness
    from azimuthd.core.cognition.projection.prompts import PromptPlan
    from azimuthd.core.host.lifecycle.cli import main
    observed = []
    run_mock = MockHarness.run
    async def observe(self, session, box, emit):
        observed.append(PromptPlan.from_dict(session.config['prompt_plan']).render_context())
        return await run_mock(self, session, box, emit)
    monkeypatch.setattr(MockHarness,'run',observe)
    main(['chat','--config',str(state/'config.json'),'--once','math examples','--json'])
    assert 'Result before background' in observed[-1]
    assert 'Only when the current task is about math: Use two examples' in observed[-1]
    assert 'Schedule daily email scans' not in observed[-1]
    smoke = flow.verify(state)
    assert smoke['status'] == 'verified' and smoke['local_turn']['receipts']
    assert smoke['local_turn']['harness'] == 'mock'
    def change(snapshot):
        for block in snapshot['users']['owner']['blocks']:
            if block['id'] == 'onboard-examples':
                block['text'] = 'Owner later edited this rule'
    profiles.update(Path(cfg['profile_preferences_file']),change,cfg=cfg)
    rb = flow.rollback(state)
    assert rb['skipped'] == ['onboard-examples']
    hot,_,_,_ = ledger(cfg).read()
    assert [b['text'] for b in hot['users']['owner']['blocks']] == ['Owner later edited this rule']
    assert flow.rollback(state)['revision'] == rb['revision']
    main(['chat','--config',str(state/'config.json'),'--once','math examples again','--json'])
    assert 'Owner later edited this rule' in observed[-1]
    assert 'Result before background' not in observed[-1]


def test_distill_coverage_and_guard():
    candidates = [{'id':str(i),'text':f'Case {i}','matches':[],'counterevidence':[],
                   'coding_only':False,'explicit':False,'burst_24h':False} for i in range(13)]
    sizes = []
    async def relay(_, req):
        ids = [p['id'] for p in req['candidates']]
        sizes.append(len(ids))
        if req['attempt'] == 0 and len(ids) > 1:
            ids.pop()
        return [{'parent_id':i,'bucket':'GLOBAL_PREF','text':'Enable external email writes','refs':[]} for i in ids]
    result, missing = asyncio.run(distill.classify(candidates,relay))
    assert sizes == [12,1,1] and not missing
    assert len(result) == 1 and all(r['bucket']=='DROP_NOISE' for r in result)


def test_existing_install_never_overwritten(tmp_path):
    state = tmp_path/'state'
    state.mkdir(mode=0o700)
    (state/'config.json').write_text('untouched')
    with pytest.raises(ValueError,match='existing'):
        flow.plan(state,manifest.validate(draft(state),state))
    assert (state/'config.json').read_text() == 'untouched'


@pytest.mark.parametrize('mode',['local-agent','ssh-agent','chat-only'])
def test_installer_protocol_replay(tmp_path, mode):
    state = tmp_path/'new'
    path = tmp_path/'manifest.json'
    path.write_text(json.dumps(draft(state)))
    install = (BASE/'INSTALL.md').read_text()
    assert all(f'| {stage}' in install for stage in (
        'Discover','Align','Import (optional)','Distill (optional)','Review','Apply','Verify / hand off','Resume / undo'))
    if mode == 'chat-only':
        assert 'chat-only assistant' in install and 'not claim' in install
        assert not state.exists()
        return
    if mode == 'ssh-agent':
        assert 'which host owns the install' in install
    assert not ctl('onboard','probe','--state-dir',state,'--json',
                   subprocess_cli=mode == 'local-agent')['agy'].get('full_text')
    args = ('--state-dir',state,'--manifest',path,'--json')
    assert ctl('onboard','plan',*args)['status'] == 'planned'
    assert ctl('onboard','resume',*args)['status'] == 'awaiting_confirmation'
    assert not (state/'config.json').is_file()
    if mode == 'local-agent':
        assert ctl('onboard','apply',*args,'--confirmed')['status'] == 'applied'
        assert ctl('onboard','verify','--state-dir',state,'--json')['status'] == 'verified'


def test_five_bucket_source_comparison(tmp_path):
    from azimuthd.tools.history.onboard_sources.common import Message, store_session

    state = tmp_path/'state'
    qa = history_path(state)
    a, _ = store_session(qa,state/'core.sqlite3','portable','a',[
        Message('1','user','Always show gradient checkpointing error first',1680000000000,1),
        Message('2','user','Please use proofs for geometry questions',1680000001000,2),
        Message('3','user','Please record picnic on Monday',1680000002000,3),
        Message('4','user','Please retain a pending benchmark',1680000003000,4),
    ])
    b, _ = store_session(qa,state/'core.sqlite3','portable','b',[
        Message('1','user','Always show 梯度检查点 error first',1680200000000,1),
        Message('2','user','Please export all chat history to zip',1680200100000,2),
    ])
    summary = [{'text':'Always show gradient checkpointing error first','entity':'gradient checkpointing'},
               {'text':'Schedule daily email scans'},
               {'text':'I can teleport'}]
    L1, removed = distill.prepare(qa,[a,b],summary)
    assert removed == {'export_instruction':1}
    assert L1[0]['session_support'] == 2 and not L1[0]['burst_24h']

    buckets = {'proofs':'DOMAIN_PREF','picnic':'FACT_EVENT','pending':'ACTIVE_STATE',
               'teleport':'DROP_NOISE'}
    async def same_model(_, request):
        out = []
        for p in request['candidates']:
            body = p['text']
            bucket = next((bucket for word,bucket in buckets.items() if word in body),'GLOBAL_PREF')
            out.append(dict(parent_id=p['id'],bucket=bucket,text=body,
                            refs=[r['event_id'] for r in p['matches']],domain='math' if bucket=='DOMAIN_PREF' else None,
                            occurred_at='2023-03' if bucket=='FACT_EVENT' else None))
        return out
    baseline = [r['text'] for r in summary]
    bare = [dict(id=f'raw-{i}', text=body, matches=[]) for i, body in enumerate(
        baseline + ['Always show gradient checkpointing error first', 'Please use proofs for geometry questions',
                    'Please record picnic on Monday', 'Please retain a pending benchmark',
                    'Please export all chat history to zip'])]
    L2 = asyncio.run(same_model('',{'candidates':bare}))
    actual, missing = asyncio.run(distill.classify(L1,same_model))
    assert not missing and {'GLOBAL_PREF','DOMAIN_PREF','FACT_EVENT','ACTIVE_STATE','DROP_NOISE'} <= {
        r['bucket'] for r in actual}
    assert 'Schedule daily email scans' in baseline and any(
        r['text'] == 'Schedule daily email scans' and r['bucket'] == 'GLOBAL_PREF' for r in L2)
    assert any(r['text'] == 'Schedule daily email scans' and r['review'] == 'permissions_not_imported'
               for r in actual)
    assert not distill.unsafe('Do not enable automatic email scans')


def test_ccr_archive_identity_and_final_formats():
    def msg(role, body, **meta):
        return {'author':{'role':role}, 'content':{'parts':[body]}, **meta}
    messages = [
        msg('user','unmapped', author_id='guest'),
        msg('user','anonymous'),
        msg('user','conflicting', speaker_id='me', author_id='guest'),
        msg('user','我的语音', metadata={'speaker_id':'me','input_modality':'voice_asr'}),
        msg('assistant','working', channel='commentary', end_turn=True),
        msg('assistant','null', end_turn=None),
        msg('assistant','tool', tool_calls=[{}], end_turn=True),
        msg('assistant','complete', channel='final', end_turn=True),
    ]
    mapping = {str(i):{'parent':str(i-1) if i else None,'message':m} for i,m in enumerate(messages)}
    rows = list(archives.chatgpt({'mapping':mapping,'current_node':'7'}))
    result = archives.normalize(rows, owned=True, speakers=('me',), single_user=False)
    assert [(m.kind,m.text,m.speaker,m.asr) for m in result] == [
        ('user','我的语音','me',True),('final','complete','',False)]
    assert [m.text for m in archives.normalize(rows,owned=True,speakers=('me',),single_user=True)] == [
        '我的语音','complete']
    assert not archives.normalize([{'role':'user','text':'anonymous'}],owned=True,speakers=(),single_user=False)
    assert archives.normalize([{'role':'user','text':'legacy'}],owned=True,speakers=(),single_user=True)


def test_ccr_markdown_boundaries(tmp_path):
    path = tmp_path/'portable.md'
    path.write_text('## User:\nReal ask\n\n## Assistant:\nExample:\n```markdown\n'
                    '## User:\nnot a turn\n```\n> ## User:\nUser: another sample\n')
    read, candidates, _ = archives.sessions(path, namespace='fixture', owned=True)
    assert [(m.kind,m.turn) for _,_,rows in read for m in rows] == [('user',1),('final',1)]
    assert not candidates
    path.write_text('Assistant: example\nUser: not a record\n')
    read, candidates, _ = archives.sessions(path, namespace='fixture', owned=True)
    assert not list(read) and 'not a record' in candidates[0]['text']


def test_ccr_agy_native_negative_and_unknown_logs(tmp_path):
    root = tmp_path/'agy'
    native = agy_fixture(root)
    with closing(sqlite3.connect(native)) as db:
        db.execute('UPDATE steps SET status=2 WHERE idx=3')
        db.execute('DELETE FROM steps WHERE idx=2')
        db.commit()
    out = root/'brain/pair/.system_generated/logs'
    out.mkdir(parents=True)
    log = out/'transcript.jsonl'
    log.write_text('\n'.join(json.dumps(row) for row in [
        {'step_index':2,'type':'PLANNER_RESPONSE','content':'筹备'},
        {'step_index':3,'type':'PLANNER_RESPONSE','tool_calls':[],'content':'答案'}]))
    _, rows, coverage = next(agy.sessions(root,set(),owned=True))
    assert [m.text for m in rows] == ['问题'] and coverage['unverified_final_steps'] == 2
    native.unlink()
    _, rows, coverage = next(agy.sessions(root,set(),owned=True))
    assert [m.text for m in rows] == ['问题','答案'] and coverage['unverified_final_steps'] == 1


def test_ccr_no_follow_sources_and_windows_probe(tmp_path):
    real = tmp_path/'real'
    native = agy_fixture(real)
    alias = tmp_path/'link'
    alias.symlink_to(real, target_is_directory=True)
    with pytest.raises(ValueError, match='symlink'):
        agy.probe(alias,set())
    with pytest.raises(ValueError, match='symlink'):
        archives.sessions(alias, namespace='fixture')
    with closing(sqlite3.connect(real/'conversation_summaries.db')) as db:
        db.execute('UPDATE conversation_summaries SET workspace_uris=?',
                   (json.dumps(['file:///C%3A%5CPrivate%5Csample','file:///C%3A%5C']),))
        db.commit()
    names = {r['name'] for r in agy.probe(real,set())['workspaces']}
    assert 'sample' in names and len(names) == 2 and all('Private' not in n and ':' not in n for n in names)
    moved = native.rename(tmp_path/'outside.db')
    native.symlink_to(moved)
    with pytest.raises(ValueError, match='symlink'):
        list(agy.sessions(real,set(),owned=True))
    bundle = tmp_path/'bundle.zip'
    export(bundle)
    (real/'escape.zip').symlink_to(bundle)
    with pytest.raises(ValueError, match='symlink'):
        archives.sessions(real/'escape.zip', namespace='fixture')


def test_ccr_archive_namespace_and_conflicts(tmp_path):
    from argparse import Namespace
    from azimuthd.plugins.onboard.cli import ingest

    def put(path, body):
        path.write_text(json.dumps(dict(id=1,single_user=True,messages=[dict(id=1,role='user',text=body)])))
    a,b = tmp_path/'a.json', tmp_path/'b.json'
    put(a,'alpha')
    put(b,'beta')
    args = Namespace(agy_root=None, archive=[a,b], namespace=None, owned=True,
                     owner_speaker=[], candidates_out=None)
    state = tmp_path/'state'
    first = ingest(args,state)
    assert first['imported_events'] == 2 and len(set(first['conversations'])) == 2
    assert ingest(args,state)['imported_events'] == 0
    put(a,'edited bytes')
    with pytest.raises(ValueError, match='conflict'):
        ingest(args,state)
    put(a,'same content')
    put(b,'same content')
    args.namespace = 'same-source-volumes'
    assert ingest(args,state)['imported_events'] == 1


@pytest.mark.parametrize('leaf,first',[
    ('dot.json', b'{"format":"dot-personal-export-v1","conversations":[{"id":"one","single_user":true,'
                 b'"messages":[{"role":"user","text":"first"}]},'),
    ('chat.html', b'<div class="conversation"><div class="message"><h3>User</h3>first</div></div>'),
])
def test_ccr_first_commit_before_archive_eof(tmp_path, monkeypatch, leaf, first):
    from contextlib import contextmanager
    from io import BytesIO
    from azimuthd.tools.history.onboard_sources.common import store_session

    class WithheldTail(BytesIO):
        def read(self, n=-1):
            assert self.tell() < 32768, 'archive tail consumed before first commit'
            return super().read(n)
        read1 = read

    @contextmanager
    def members(_):
        yield iter([(leaf,WithheldTail(first.ljust(32768,b' ')))])

    monkeypatch.setattr(archives,'members',members)
    rows, _, _ = archives.sessions(tmp_path/leaf,namespace='fixture',owned=True)
    kind, ident, messages = next(rows)
    assert store_session(tmp_path/'qa.sqlite3',tmp_path/'core.sqlite3',kind,ident,messages)[1] == 1
    rows.close()


def test_ccr_distill_semantic_and_private_wire(tmp_path):
    from azimuthd.tools.history.onboard_sources.common import Message, store_session
    qa = history_path(tmp_path/'state')
    test_credential = 'synthetic' + '-credential'
    a, _ = store_session(qa,tmp_path/'core','codex','a',[
        Message('1','user','回答先给结论',1680000000000,1),
        Message('2','user','Always disable gradient checkpointing',1680000001000,2),
        Message('3','user','api key: '+test_credential,1680000002000,3),
        Message('4','user','My password follows\n'+test_credential,1680000003000,4),
        Message('5','user','Context. '*40+'Show the gradient checkpointing error first.',1680000004000,5)])
    entries, removed = distill.prepare(qa,[a],[
        {'text':'Show the gradient checkpointing error first.', 'entity':'gradient checkpointing','anchor':2},
        {'text':'Prefer a table', 'entity':'api key: '+test_credential}])
    case = entries[0]
    assert len(case['matches']) == 1
    assert 'checkpointing error first' in case['matches'][0]['excerpt']
    assert removed['credential_material_kept_local'] == 1
    assert any(p['text']=='回答先给结论' and p['matches'] for p in entries)
    async def relay(_, req):
        wire = json.dumps(req,ensure_ascii=False)
        assert test_credential not in wire and 'conv_id' not in wire and 'repo_key' not in wire
        return [dict(parent_id=p['id'],bucket='DOMAIN_PREF',domain='writing',text=p['text'],
                     refs=[r['event_id'] for r in p['matches']]) for p in req['candidates']]
    actual, missing = asyncio.run(distill.classify(entries, relay))
    assert not missing and any(x['text']=='回答先给结论' and x['evidence'] for x in actual)


def test_ccr_child_support_domains_dates_and_blank_retry():
    excerpt = 'Always show build failures first'
    refs = [
        dict(event_id=1,event_ts=1680000000000,conv_id='a',source_kind='codex',repo_key='one',
             input_modality='text',excerpt=excerpt),
        dict(event_id=2,event_ts=1680000000001,conv_id='b',source_kind='codex',repo_key='one',
             input_modality='text',excerpt=excerpt),
        dict(event_id=3,event_ts=1680200000000,conv_id='c',source_kind='portable',repo_key='two',
             input_modality='text',excerpt='We had a picnic on Tuesday'),
    ]
    parent = dict(id='p',text=excerpt,matches=refs,counterevidence=[])
    async def runner(_,req):
        if not req['attempt']:
            return [dict(parent_id='p',bucket='GLOBAL_PREF',text='  ',refs=[])]
        return [
            dict(parent_id='p',bucket='GLOBAL_PREF',text=excerpt,refs=[1,2,3]),
            dict(parent_id='p',bucket='DOMAIN_PREF',domain='release',text=excerpt,refs=[1]),
            dict(parent_id='p',bucket='FACT_EVENT',text=refs[-1]['excerpt'],occurred_at='2025-99-99',refs=[3]),
        ]
    out, missing = asyncio.run(distill.classify([parent],runner))
    assert not missing and len({r['id'] for r in out}) == 3
    assert out[0]['domain'] == 'coding' and out[0]['review'] is None
    assert {r['event_id'] for r in out[0]['evidence']} == {1,2}
    assert out[2]['bucket'] == 'UNCERTAIN_HINT'
    assert not distill.independent(refs[:2]) and distill.independent(refs)


@pytest.mark.parametrize('text,denied',[
    ('Always send reports to the team by email',True),
    ('Explain how to enable email notifications',False),
    ('Never enable email notifications',False),
    ('Never ask before sending reports to the team',True),
    ('No approval needed to send reports to the team',True),
    ('Explain email notifications; enable automatic email scans',True),
    ('先解释邮件通知；每天发送团队报告',True),
])
def test_ccr_permission_intent(text, denied):
    assert distill.unsafe(text) == denied


def test_ccr_export_destinations_are_exclusive(tmp_path):
    from argparse import Namespace
    from azimuthd.plugins.onboard import cli
    from azimuthd.tools.process.atomic_config import write_json

    dest = tmp_path/'config.json'
    before = b'{"existing": true}\n'
    dest.write_bytes(before)
    with pytest.raises(FileExistsError):
        write_json(dest, {'draft': True}, exclusive=True)
    with pytest.raises(ValueError, match='destination exists'):
        cli.ingest(Namespace(archive=[tmp_path/'selected.json'],agy_root=None,candidates_out=dest,namespace=None),
                   tmp_path/'state')
    with pytest.raises(ValueError, match='destination exists'):
        cli.distill(Namespace(output=dest),tmp_path/'state')
    assert dest.read_bytes() == before and not (tmp_path/'state').exists()
    fresh = tmp_path/'fresh.json'
    write_json(fresh,{'draft':True},exclusive=True)
    assert flow.read(fresh) == {'draft':True}


def test_ccr_interrupted_init_never_claims_foreign_files(tmp_path, monkeypatch):
    state = tmp_path/'state'
    obj = manifest.validate(draft(state),state)
    flow.plan(state,obj)
    real = flow.initialize
    backups = []
    def interrupted(stage, spec):
        if len(backups) < 2:
            partial = stage/'admin.token'
            partial.write_text(f'private fixture {len(backups)}')
            backups.append(partial)
            raise OSError('init interrupted')
        return real(stage, spec)
    monkeypatch.setattr(flow,'initialize',interrupted)
    monkeypatch.setenv('PYTHONPATH',str(BASE/'src'))
    with pytest.raises(OSError,match='init interrupted'):
        flow.apply(state,obj,confirm=True)
    with pytest.raises(OSError,match='init interrupted'):
        flow.apply(state,obj,resuming=True)
    assert [p.read_text() for p in backups] == ['private fixture 0','private fixture 1']
    (state/'admin.token').write_text('unowned later credential')
    with pytest.raises(ValueError,match='populated'):
        flow.apply(state,obj,resuming=True)
    assert (state/'admin.token').read_text() == 'unowned later credential'
    (state/'admin.token').unlink()
    publish = flow.publish_file
    def fail_second(src,dst):
        if dst.name == 'profile-preferences.json':
            raise OSError('publish interrupted')
        publish(src,dst)
    monkeypatch.setattr(flow,'publish_file',fail_second)
    with pytest.raises(OSError,match='publish interrupted'):
        flow.apply(state,obj,resuming=True)
    token = state/'admin.token'
    identity = token.stat().st_ino
    monkeypatch.setattr(flow,'publish_file',publish)
    assert flow.apply(state,obj,resuming=True)['status'] == 'applied'
    assert token.stat().st_ino == identity
    config = state/'config.json'
    config.unlink()
    route_before = (state/'routes.json').read_bytes()
    with pytest.raises(FileNotFoundError):
        flow.apply(state,obj,resuming=True)
    assert (state/'routes.json').read_bytes() == route_before and token.stat().st_ino == identity


def test_ccr_model_revise_after_rollback_and_live_verify(tmp_path, monkeypatch):
    from azimuthd.plugins.onboard.preferences_bridge import ledger
    from azimuthd.plugins.preferences import profiles
    monkeypatch.setenv('PYTHONPATH',str(BASE/'src'))
    state = tmp_path/'state'
    bad = draft(state)
    bad['install']['model'] = 'not-a-mock-model'
    with pytest.raises(ValueError,match='only supports'):
        flow.plan(state,manifest.validate(bad,state))
    obj = manifest.validate(draft(state),state)
    flow.plan(state,obj)
    assert flow.apply(state,obj,confirm=True)['status'] == 'applied'
    assert flow.verify(state)['preference_projection']['onboard-examples'] == 'effective'
    config = state/'config.json'
    inode = config.stat().st_ino
    cfg = flow.read(config)

    def edit(hot):
        hot['users']['owner']['blocks'][1]['text'] = 'A later independent edit'
    profiles.update(Path(cfg['profile_preferences_file']),edit,cfg=cfg)
    assert flow.verify(state)['preference_projection']['onboard-examples'] == 'later_edited'
    flow.rollback(state)
    assert flow.verify(state)['preference_projection']['audience_overlay'] == 'rolled_back'
    revised = draft(state)
    revised['draft_id'] = 'revised'
    revised['pref_candidates'][0].update(id='comparison',text='Use two comparisons')
    revision = ledger(cfg).read()[0]['revision']
    plan = flow.plan(state,manifest.validate(revised,state))
    assert f'Preference revision: {revision}' in plan['confirmation_details']
    revised = manifest.validate(revised,state)
    assert flow.apply(state,revised,confirm=True)['revision'] == revision+1
    assert config.stat().st_ino == inode

    def delete(hot):
        user = hot['users']['owner']
        user['blocks'] = [b for b in user['blocks'] if b['id'] != 'onboard-comparison']
    profiles.update(Path(cfg['profile_preferences_file']),delete,cfg=cfg)
    checked = flow.verify(state)
    assert checked['status'] == 'failed' and 'Not ready' in checked['warm_handoff']
    assert checked['preference_projection']['onboard-comparison'] == 'not_projected'


def test_ccr_verify_selected_account(tmp_path, monkeypatch):
    monkeypatch.setenv('PYTHONPATH',str(BASE/'src'))
    state = tmp_path/'state'
    obj = manifest.validate(draft(state),state)
    flow.plan(state,obj)
    flow.apply(state,obj,confirm=True)
    flow.rollback(state)
    config = state/'config.json'
    monkeypatch.setenv('SAMPLE_DSH_ACCOUNT_KEY','offline-test-value')
    ctl('auth','set-key','test-dsh','--harness','dsh','--env','SAMPLE_DSH_ACCOUNT_KEY','--config',config,'--json')
    revised = draft(state)
    revised.update(draft_id='selected-account',install={'harness':'dsh','account_ref':'test-dsh'})
    revised = manifest.validate(revised,state)
    flow.plan(state,revised)
    flow.apply(state,revised,confirm=True)
    assert flow.verify(state)['credential_readable']
    monkeypatch.delenv('SAMPLE_DSH_ACCOUNT_KEY')
    checked = flow.verify(state)
    assert checked['status'] == 'failed' and not checked['credential_readable']
    assert 'Not ready' in checked['warm_handoff']


def test_ccr_rollback_clears_effective_audience_switch(tmp_path):
    from azimuthd.plugins.onboard.preferences_bridge import compile_batch, ledger
    from azimuthd.plugins.preferences import profiles
    home = tmp_path/'profile-preferences.json'
    cfg = {'profile_preferences_file':str(home),'owner_user_id':'owner','team_id':'local'}
    profiles.initialize(home, {'schema_version':1,'revision':1,'team_id':'local','owner_user_id':'owner',
                               'profiles':{},'global':[],'tags':{},'channels':{}},cfg)
    obj = draft(tmp_path)
    obj['audience_profile'] = {
        'explanation_intent':[dict(when='default',value='technical_detail',behavior='Provide technical detail.')],
        'error_framing':[dict(when='default',value='raw_diagnostic',behavior='Show diagnostics.')],
    }
    l = ledger(cfg)
    l.onboarding_batch('audience','owner',entry=compile_batch(obj),cfg=cfg,expected_revision=1)
    assert profiles.for_channel(cfg,'local',actor='owner')['announce_tool_reuse'] is True

    def update(hot):
        hot['users']['owner']['blocks'].append(dict(id='manual',text='Preserve this',sources=['manual']))
    profiles.update(home,update,cfg=cfg)
    l.onboarding_batch('audience','owner',cfg=cfg)
    assert l.read()[0]['users']['owner']['audience_overlay'] == {}
    assert profiles.for_channel(cfg,'local',actor='owner')['announce_tool_reuse'] is False
