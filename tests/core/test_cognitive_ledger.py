from contextlib import closing, contextmanager
import json
from pathlib import Path
import subprocess
import sys

import pytest

from azimuthd.core.cognition.projection.cognitive_projection import Audience, facets
from azimuthd.core.cognition.state.cognitive_store import CognitiveStore, record_revision
from azimuthd.core.edge.ports.contracts import AuthorInput, Part, Session, Target
from azimuthd.core.host.composition.ledger import Store
from azimuthd.core.cognition.state.dream_job import Delta, DreamJob, Evidence
from azimuthd.plugins.preferences import cognitive_backend, profiles
from azimuthd.plugins.preferences.cold_ledger import empty_ledger, rule_key
from azimuthd.tools.history import conversation, writer


def test_shadow_cutover_revisions_and_no_resurrection(tmp_path):
    path = tmp_path / 'profile-preferences.json'
    hot = {'schema_version': 1, 'revision': 1, 'team_id': 'team', 'owner_user_id': 'owner',
           'profiles': {'C123': {'name': 'sample', 'aliases': [], 'tags': []}},
           'global': [{'id': 'withdrawn', 'text': 'old', 'sources': ['legacy']}],
           'tags': {}, 'channels': {}}
    path.write_text(json.dumps(hot))
    path.with_name('profile-preferences-cold.json').write_text(json.dumps(empty_ledger(1)))
    log = path.with_name('preference-changelog.jsonl')
    log.write_text('{"action":')
    with pytest.raises(ValueError):
        cognitive_backend.migrate(path, tmp_path, 'cutover')
    assert not cognitive_backend.marker(path).exists()
    log.write_text('{"action":"import"}\n')
    assert cognitive_backend.migrate(path, tmp_path, 'shadow-verify')['shadow_diff'] == 0
    assert not cognitive_backend.marker(path).exists()
    assert cognitive_backend.migrate(path, tmp_path, 'cutover')['shadow_diff'] == 0
    with CognitiveStore(tmp_path).connect(write=True) as db:
        record_revision(db, 'memory', 'update', 'unrelated')
    assert profiles.load(path)['revision'] == 1

    def withdraw(data):
        data['global'].clear()
        data['rule_history'] = {rule_key('global', None, 'withdrawn'): {'removed': True, 'sources': ['legacy']}}

    profiles.update(path, withdraw, expected_revision=1)
    with pytest.raises(ValueError, match='revision changed'):
        profiles.update(path, withdraw, expected_revision=1)
    assert cognitive_backend.rollback(path, 1)['visible_revision'] == 3
    assert profiles.load(path)['global'] == []
    assert json.loads(path.read_text()) == hot


@pytest.fixture
def dream(tmp_path):
    store = CognitiveStore(tmp_path)
    store.initialize()
    qa = tmp_path / 'qa.sqlite3'
    core_path = tmp_path / 'core.sqlite3'
    target = Target('qq', 'room')
    core = Store(core_path)
    core.put_session(Session('s', target, str(tmp_path), config={'access': 'semi_public'}))
    item = core.ingest('s', 'qq:room:one', (Part('text', text='visible text quoted content'),),
                       kind='user', actor='member', target=target,
                       author_input=AuthorInput('visible text revised text', 'quoted content'))
    box = core.take_box('s')
    core.consumed(box.turn_id, [item])
    core.db.execute("UPDATE inbox SET state='completed' WHERE item_id=?", (item,))
    core.db.execute("UPDATE turns SET state='completed' WHERE turn_id=?", (box.turn_id,))
    core.close()
    with writer(qa) as db:
        conversation(db, 's', origin='core_im', source_kind='qq', channel_id='room',
                     trust_scope='restricted')
        db.execute("""INSERT INTO qa_events(conv_id,source_event_key,kind,actor,event_ts,event_ts_iso,ingested_at,text)
                      VALUES('s',?,'user','member',1,'',1,'visible text quoted content')""", ('inbox:' + item,))
    job = DreamJob(store, qa, core_path, lease_seconds=60)
    job.initialize()
    job.configure('qq:room', 'memory', 'auto')
    return store, qa, job


def candidate(rows, secret='private'):
    return tuple(Delta('assert_state', 'single_event',
                 Evidence(r['event_id'], r['text_revision'], 'member', r['text'].split(' quoted content')[0]),
                 'slot', entity=secret, internal_disambiguation=secret) for r in rows)


def test_dream_coalesce_revision_retry_and_off(dream):
    store, qa, job = dream
    for source in ('watermark', 'schedule', 'event', 'on_demand'):
        assert job.wake('qq:room', 'memory', source)
    claim = job.claim('qq:room', 'memory')
    assert job.claim('qq:room', 'memory') is None
    rows, seq, rev, _ = job.batch(claim)
    with pytest.raises(ValueError, match='evidence'):
        job.commit(claim, rows, (*candidate(rows), Delta('add_event','single_event',
                   Evidence(9, 0, 'other', 'bad'), 'other')), seq, rev)
    with store.connect() as db:
        assert db.execute('SELECT count(*) FROM dream_receipts').fetchone()[0] == 0
        assert db.execute('SELECT count(*) FROM memory_states').fetchone()[0] == 0
    assert job.consume('qq:room', 'memory', candidate) == 1
    assert job.commit(claim, rows, candidate(rows), seq, rev) == 0
    with writer(qa) as db:
        db.execute("UPDATE qa_events SET text_revision=1,text='revised text'")
    job.wake('qq:room', 'memory', 'event')
    assert job.consume('qq:room', 'memory', candidate) == 2
    job.wake('qq:room', 'memory', 'on_demand')
    claim = job.claim('qq:room', 'memory')
    rows, seq, rev, _ = job.batch(claim)
    job.configure('qq:room', 'memory', 'off')
    assert job.commit(claim, rows, candidate(rows), seq, rev) == 0
    with store.connect() as db:
        assert db.execute('SELECT count(*) FROM dream_receipts').fetchone()[0] == 2


def test_projection_changes_only_with_visible_input_and_rejects_old_acl(dream):
    store, qa, job = dream
    job.wake('qq:room', 'memory', 'event')
    assert job.consume('qq:room', 'memory', candidate) == 1
    viewer = Audience('semi_public', frozenset(), 'qq:room', 'member')
    with store.connect(write=True) as db:
        prior = facets(db, viewer, 1)
        db.execute("UPDATE memory_states SET entity_ref='different private annotation'")
        after = facets(db, viewer, 1, searchable=True)
        assert prior.read(viewer, lambda _: 1) == after.read(viewer, lambda _: 1)
        assert b'visible text' in after.content
        assert b'private' not in after.content
        assert after.search(viewer, lambda _: 1, 'visible') == ['visible text']
        assert after.search(viewer, lambda _: 1, 'private') == []
        with pytest.raises(PermissionError):
            after.search(viewer, lambda _: 2, 'visible')
        with pytest.raises(PermissionError):
            prior.read(viewer, lambda _: 2)
        assert not facets(db, Audience('owner_private', frozenset(), 'qq:room', 'member'), 1).content


def test_dream_rejects_quoted_evidence_in_memory_and_preferences(dream):
    store, qa, job = dream
    job.wake('qq:room', 'memory', 'event')

    def quoted(rows):
        return [Delta('assert_state', 'single_event',
                      Evidence(rows[0]['event_id'], 0, 'member', 'quoted content'), 'slot')]

    with pytest.raises(ValueError, match='evidence'):
        job.consume('qq:room', 'memory', quoted)
    from azimuthd.core.cognition.state.cognitive_store import digest
    proof = {'event_id': 1, 'text_revision': 0, 'speaker': 'member', 'platform': 'qq', 'channel': 'room'}
    for text in ('quoted content', 'visible text'):
        op = {'scope': 'channel', 'target': 'room', 'hot_text': text,
              'qa_evidence': {**proof, 'excerpt': text, 'excerpt_hash': digest(text)}}
        # A member is valid evidence for their own in-domain memory, but
        # neither quoted text nor an ungranted author can train the registry.
        with pytest.raises(ValueError, match='QA evidence'):
            cognitive_backend.verify_background_evidence(qa, job.core, op)


def test_dream_live_revocation_before_commit_and_publish(dream, tmp_path):
    from azimuthd.tools.process.config_guard import config_lock
    store, qa, job = dream
    route = tmp_path / 'route.json'
    route.write_text('auto')
    job.wake('qq:room', 'memory', 'event')

    @contextmanager
    def authorize(claim):
        with config_lock(route):
            yield route.read_text() == claim.mode

    def extract(rows):
        # This happens after claim and outside the admission lock. Do not
        # touch the persisted job generation: the route editor is the revoker.
        with config_lock(route):
            route.write_text('observe')
        return candidate(rows)

    assert job.consume('qq:room', 'memory', extract, admission=authorize) == 0
    with store.connect() as db:
        assert not db.execute('SELECT * FROM dream_progress').fetchall()
        assert not db.execute('SELECT * FROM memory_states').fetchall()
    route.write_text('auto')
    job.wake('qq:room', 'memory', 'event')
    assert job.consume('qq:room', 'memory', candidate, admission=authorize) == 1
    route.write_text('off')

    @contextmanager
    def publish_admission(domain, name):
        assert (domain, name) == ('qq:room', 'memory')
        with config_lock(route):
            yield route.read_text() == 'auto'

    from contextlib import closing
    with closing(Store(job.core)) as core:
        job.publish(core, publish_admission)
        assert not core.db.execute("SELECT * FROM events WHERE type='dream.memory.changed'").fetchall()
        route.write_text('auto')
        job.publish(core, publish_admission)
        job.publish(core, publish_admission)
        assert core.db.execute("SELECT count(*) FROM events WHERE type='dream.memory.changed'").fetchone()[0] == 1


def test_dream_zero_deltas_still_invalidates_edited_evidence(dream):
    store, qa, job = dream
    job.wake('qq:room', 'memory', 'event')
    assert job.consume('qq:room', 'memory', candidate) == 1
    with writer(qa) as db:
        db.execute("UPDATE qa_events SET text_revision=1,text='revised text'")
    job.wake('qq:room', 'memory', 'watermark')
    assert job.consume('qq:room', 'memory', lambda rows: []) == 1
    with store.connect() as db:
        assert db.execute('SELECT status FROM memory_states').fetchone()[0] == 'demoted'
        assert not facets(db, Audience('semi_public', frozenset(), 'qq:room', 'member'), 1).content
        assert tuple(db.execute('SELECT text_revision,valid FROM memory_dependencies').fetchone()) == (1, 0)


async def test_dream_maintenance_consumes_persisted_scoped_event(dream, tmp_path, monkeypatch):
    import asyncio
    from types import SimpleNamespace
    from azimuthd.core.cognition.state import dream_job
    from azimuthd.core.events.bus.settlement import configure_dream_watch
    from azimuthd.core.events.bus.routing import publish

    state, qa, fixture = dream
    policy = {'dream_jobs': {'memory':'off'}}
    monkeypatch.setattr('azimuthd.core.policy.routes.route_view.require_enabled_route',lambda *args: policy)
    monkeypatch.setattr('azimuthd.core.edge.ports.components.load',lambda key: candidate)
    initialized = []
    original_initialize = dream_job.DreamJob.initialize
    def initialize(job):
        initialized.append(job)
        return original_initialize(job)
    monkeypatch.setattr(dream_job.DreamJob,'initialize',initialize)
    with closing(Store(fixture.core)) as core:
        cfg = {'state_dir':str(tmp_path),'cognitive':{'enabled':True,'qa_path':str(qa),'poll_interval':.1,
               'dream_jobs':[dict(domain='qq:room',job='memory',mode='auto',event_source='cortex',
                                  event_type='session.settled',extractor='deterministic')]}}
        task = asyncio.create_task(dream_job.maintain(cfg,core,SimpleNamespace(path=tmp_path/'routes.json')))
        try:
            await asyncio.sleep(.2)
            publish(core,source='cortex',subject='s',type='session.settled',event_id='off',payload={},scope=Target('qq','room'))
            assert not initialized
            assert not core.db.execute("SELECT 1 FROM event_matches WHERE state='dream_pending'").fetchone()
            policy['dream_jobs']['memory'] = 'observe'
            async with asyncio.timeout(3):
                while not core.db.execute("SELECT 1 FROM event_subscriptions WHERE mode='dream_internal' AND state='active'").fetchone():
                    await asyncio.sleep(.02)
                publish(core,source='cortex',subject='s',type='session.settled',event_id='observe',payload={},scope=Target('qq','room'))
                while True:
                    with state.connect() as db:
                        if db.execute('SELECT count(*) FROM dream_observations').fetchone()[0]:
                            assert not db.execute('SELECT 1 FROM memory_states').fetchone()
                            break
                    await asyncio.sleep(.02)
            policy['dream_jobs']['memory'] = 'auto'
            # Retain a pending event even when the host consumer isn't running.
            task.cancel()
            await asyncio.gather(task,return_exceptions=True)
            configure_dream_watch(core,'qq:room','memory','cortex','session.settled',True)
            publish(core,source='cortex',subject='s',type='session.settled',event_id='restart',payload={},scope=Target('qq','room'))
            assert core.db.execute("SELECT 1 FROM event_matches WHERE event_id='restart' AND state='dream_pending'").fetchone()
            task = asyncio.create_task(dream_job.maintain(cfg,core,SimpleNamespace(path=tmp_path/'routes.json')))
            async with asyncio.timeout(3):
                while True:
                    with state.connect() as db:
                        if db.execute('SELECT count(*) FROM memory_states').fetchone()[0]:
                            assert db.execute("SELECT count(*) FROM dream_receipts WHERE mode='auto'").fetchone()[0] == 1
                            break
                    await asyncio.sleep(.02)
            assert core.db.execute("SELECT state FROM event_matches WHERE event_id='restart'").fetchone()[0]=='consumed'
        finally:
            task.cancel()
            await asyncio.gather(task,return_exceptions=True)
            core.close()


def test_dream_budget_tail_resumes_without_another_wake(dream):
    state,qa,job = dream
    with closing(Store(job.core)) as core, writer(qa) as db:
        # Two ~5 KB QA rows; each fits, together they exceed the default 8192 B.
        first, second = 'A'*4800, 'B'*4800
        i = core.db.execute("SELECT item_id FROM inbox WHERE session_id='s'").fetchone()[0]
        core.db.execute("UPDATE inbox SET author_input=? WHERE item_id=?",(json.dumps({'author_text':first}),i))
        db.execute("UPDATE qa_events SET text=?",(first,))
        second_id = core.ingest('s','second',(Part('text',text=second),),actor='member',
                                 target=Target('qq', 'room'), author_input=AuthorInput(second,''))
        box = core.take_box('s')
        core.consumed(box.turn_id, [second_id])
        core.db.execute("UPDATE inbox SET state='completed' WHERE item_id=?",(second_id,))
        db.execute("""INSERT INTO qa_events(conv_id,source_event_key,kind,actor,event_ts,event_ts_iso,ingested_at,text)
                     VALUES('s',?,'user','member',2,'',2,?)""",('inbox:'+second_id,second))
    assert job.wake('qq:room','memory','event')
    batches = []
    def extract(rows):
        batches.append(len(rows))
        return tuple(Delta('assert_state','single_event',Evidence(r['event_id'],r['text_revision'],'member',r['text'][:8]),
                           f"slot-{r['event_id']}",entity='fixture') for r in rows)
    job.consume('qq:room','memory',extract)
    assert batches==[1,1]
    with state.connect() as db:
        assert db.execute('SELECT count(*) FROM dream_receipts').fetchone()[0]==2
    assert job.consume('qq:room','memory',extract) is None


@pytest.mark.parametrize('revoke_at',['wake-return','crash-after-watch-cancel'])
async def test_dream_off_fences_launch_and_rearm(dream,tmp_path,monkeypatch,revoke_at):
    import asyncio
    import time
    from types import SimpleNamespace
    from azimuthd.core.cognition.state import dream_job
    from azimuthd.core.events.bus.settlement import configure_dream_watch
    from azimuthd.core.events.bus.routing import publish

    state,qa,fixture = dream
    policy = {'dream_jobs':{'memory':'auto'}}
    extracts = []
    def extract(rows):
        extracts.append(1)
        return candidate(rows)
    monkeypatch.setattr('azimuthd.core.policy.routes.route_view.require_enabled_route',lambda *_:policy)
    monkeypatch.setattr('azimuthd.core.edge.ports.components.load',lambda _:extract)
    cfg = {'state_dir':str(tmp_path),'cognitive':{'enabled':True,'qa_path':str(qa),'poll_interval':.04,
           'dream_jobs':[dict(domain='qq:room',job='memory',mode='auto',event_source='cortex',
                             event_type='session.settled',extractor='fixture')]}}
    with closing(Store(fixture.core)) as core:
        watch_args = core,'qq:room','memory','cortex','session.settled'
        watch = configure_dream_watch(*watch_args,True)
        def fact(label):
            publish(core,source='cortex',subject='s',type='session.settled',event_id=label,payload={},scope=Target('qq','room'))
        fact('before-off')
        if revoke_at=='crash-after-watch-cancel':
            fixture.wake('qq:room','memory','event')
            assert fixture.claim('qq:room','memory')
            with state.connect(write=True) as db:
                db.execute("UPDATE dream_jobs SET lease_until=?,pending=1",(time.time()-1,))
            configure_dream_watch(*watch_args,False)
        else:
            original = dream_job.DreamJob.wake
            def wake(self,*args):
                ret = original(self,*args)
                if ret:
                    policy['dream_jobs']['memory']='off'
                return ret
            monkeypatch.setattr(dream_job.DreamJob,'wake',wake)
        task = asyncio.create_task(dream_job.maintain(cfg,core,SimpleNamespace(path=tmp_path/'routes.json')))
        try:
            async with asyncio.timeout(3):
                expected = 'cancelled' if revoke_at=='wake-return' else 'active'
                while core.db.execute('SELECT state FROM event_subscriptions WHERE id=?',(watch,)).fetchone()[0]!=expected:
                    await asyncio.sleep(.015)
            await asyncio.sleep(.12)
            assert not extracts
            with state.connect() as db:
                assert tuple(db.execute('SELECT pending,lease FROM dream_jobs').fetchone())==(0,None)
                assert not db.execute('SELECT 1 FROM dream_receipts').fetchone()
            if revoke_at=='crash-after-watch-cancel':
                fact('fresh-after-rearm')
                async with asyncio.timeout(3):
                    while not extracts:
                        await asyncio.sleep(.015)
                assert extracts==[1]
        finally:
            task.cancel()
            await asyncio.gather(task,return_exceptions=True)
