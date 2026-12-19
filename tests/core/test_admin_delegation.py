"""Scoped role gates, native dispatch, policy CAS and extension registration."""
from dataclasses import asdict
import json
import time

import httpx
import pytest

from azimuthd.core.authority.identity import actor_roles
from azimuthd.core.authority.model import FieldPolicy
from azimuthd.core.authority import field_operations as delegation
from azimuthd.core.host.composition.message_app import create_app
from azimuthd.core.edge.ports.contracts import Part, Session, Target
from azimuthd.core.custody.outbox import Delivery
from azimuthd.core.custody.outbox.service import Egress
from azimuthd.core.policy.routes.hot_document import DocumentConflictError
from azimuthd.core.policy.routes.live_policy import LivePolicy, PolicyWriter
from azimuthd.core.host.composition.route_bindings import RouteTable
from azimuthd.core.host.composition.ledger import Store


OPS = ['history.read', 'policy.read', 'policy.write', 'overlay.read', 'overlay.write',
       'schedules.manage', 'member_override.read', 'member_override.write', 'directory.read']


@pytest.fixture
def env(tmp_path):
    store = Store(tmp_path/'core.db')
    src = Session('admin', Target('slack','CSOURCE'), str(tmp_path), config={'access':'semi_public'})
    store.put_session(src)
    store.put_session(Session('dest', Target('slack','B'), str(tmp_path), config={'access':'public'}))
    groups = {k: {'workspace':str(tmp_path), 'access':'public'} for k in 'BCD'}
    groups['CSOURCE'] = dict(workspace=str(tmp_path), access='semi_public', actor_roles={'U':['dept_admin']})
    path = tmp_path/'routes.json'
    rules = []

    def refresh(**kw):
        groups['CSOURCE'].update(kw)
        path.write_text(json.dumps({'platforms':{'slack':{'channels':groups}}, 'authority_policy':{'rules':rules}}))
    refresh()
    table = RouteTable(path, store=store)
    policy = LivePolicy(tmp_path/'policy.json')
    PolicyWriter(policy,store.db).publish({'slack:'+k:dict(notice_projection="user_summary")
                                         for k in ('CSOURCE','B','C','D')}, expected_version=0)

    def grant(dest='B', level='admin'):
        rules.append(dict(user='slack:U', field='slack:'+dest, level=level, operations=OPS))
        refresh()
        table.reload(force=True)

    def turn(actors=('U',), *, kind='user', prefix='slack:CSOURCE', message=0):
        for n, actor in enumerate(actors, start=message):
            store.ingest('admin', f'{prefix}:{n}.1', (Part('text',text='original'),), kind=kind,
                         actor=actor, target=src.target, source_context={'message_ts':f'{n}.1'})
        tid = store.take_box('admin').turn_id
        return {'session_id':'admin','task_id':tid,'context':{}}

    yield store, table, policy, refresh, grant, turn
    store.close()


def client(store, table, policy, delivery=None, binds=None):
    app = create_app(store, delivery or Delivery(store, {}, live_policy=policy),
                     session_bindings=binds, route_table=table, run_delivery=False,
                     service_config=getattr(store, "plugin_config", None))
    return httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url='http://test')


def headers(store, ctx):
    return {'X-Azimuth-Task':store.issue_lease(ctx['session_id'], ctx['task_id'],context={
        'default_target':asdict(store.session(ctx['session_id']).target)})}


def call(api, auth, operation, dest='B', **body):
    return api.post('/v1/delegate/'+operation, headers=auth,
                    json={'target':{'platform':'slack','channel':dest}, **body})


@pytest.mark.asyncio
@pytest.mark.parametrize("args", [dict(prefix="fake"), dict(kind="c2c"),
                                  dict(kind='observation')])
async def test_bad_turn(env, args):
    store, table, policy, _, grant, turn = env
    grant()
    auth = headers(store, turn(**args))
    async with client(store, table, policy) as api:
        assert (await call(api,auth,'policy.read')).status_code == 403


@pytest.mark.asyncio
async def test_target_read_and_admin_are_independent(env):
    store, table, policy, refresh, grant, turn = env
    # A native speaker with a displayed admin role but no field delegation
    # cannot administer another field or gain new actions mid-turn.
    ctx = turn()
    auth = headers(store, ctx)
    async with client(store,table,policy) as api:
        assert (await call(api,auth,'policy.read')).status_code == 403
        grant('B', level='read')
        assert (await call(api,auth,'policy.read')).status_code == 403
    from azimuthd.core.edge.ports.contracts import TurnResult
    store.consumed(ctx['task_id'], [row[0] for row in store.db.execute(
        'SELECT item_id FROM inbox WHERE turn_id=?', (ctx['task_id'],))])
    Egress(store).finish(ctx['task_id'], TurnResult(disposition='no_reply'))
    grant('D')
    auth = headers(store, turn(message=1))
    async with client(store,table,policy) as api:
        assert (await call(api,auth,'policy.read')).status_code == 200
        write = dict(expected_version=1,patch={'notice_projection':'local_only'})
        assert (await call(api,auth,'policy.write','D',**write)).status_code == 200
        assert (await call(api,auth,'overlay.write','D',expected_version=2,set={'notes':'test'})).status_code == 422
        assert (await call(api,auth,'policy.write',**write)).status_code == 403


@pytest.mark.asyncio
async def test_rbac_timeout_and_drift(env,monkeypatch):
    store, table, _, refresh, _, turn = env
    ctx = turn()
    session = store.session('admin')
    monkeypatch.setattr(actor_roles, '_resolvers', {})
    actor_roles.register('directory', lambda *a, **kw: ['team_admin','owner'])
    async def check():
        return await actor_roles.verify_clean_turn(store, table, session, ctx)
    assert (await check()).roles == {'dept_admin','team_admin'}
    actor_roles.register('bad', lambda *a, **kw: 1/0)
    assert not (await check()).roles
    actor_roles._resolvers.clear()
    actor_roles.register('slow', lambda *a, **kw: time.sleep(.1))
    assert not await actor_roles.resolve_actor_roles(table, {'actor_roles':{'U':['admin']}},
                                                     session.target,'U',timeout=.01)
    actor_roles._resolvers.clear()
    actor_roles.register('drift', lambda *a, **kw: refresh(actor_roles={}) or [])
    with pytest.raises(PermissionError):
        await check()
    actor_roles._resolvers.clear()
    async def steer(*a, **kw):
        store.db.execute("UPDATE inbox SET actor='V'")
        return ['dept_admin']
    actor_roles.register('steer',steer)
    with pytest.raises(PermissionError):
        await check()


@pytest.mark.asyncio
async def test_extensions_policy_overlay(env,monkeypatch):
    store, table, policy, refresh, grant, turn = env
    refresh(session_mode='per_request')
    grant()
    monkeypatch.setattr(delegation.operations, '_operations', delegation.operations._operations.copy())
    def member(ctx,body):
        assert ctx.target_domain == "slack:B" and ctx.authority.origin_actor == "slack:U"
        if not ctx.readonly and body['expected_version'] != 1:
            raise DocumentConflictError()
        return {'version':1 if ctx.readonly else 2}
    for op in OPS[-3:]:
        delegation.register(op, readonly=op.endswith('.read'), handler=member)
    auth = headers(store, turn())
    async with client(store,table,policy) as api:
        for op in ('directory.read','member_override.read'):
            assert (await call(api,auth,op)).json()=={'version':1}
        data = dict(member='M',governance_layer='group',op='set')
        assert (await call(api,auth,'member_override.write',expected_version=1,**data)).status_code==200
        assert (await call(api,auth,'member_override.write',expected_version=0,**data)).status_code==409
        assert (await call(api,auth,'member_override.write',caller={},**data)).status_code==403
        missing = await call(api,auth,'unknown')
        assert missing.status_code == 501 and missing.json()['detail']['code'] == 'operation_not_registered'
        # A registered operation not delegated to this actor remains forbidden.
        assert (await call(api, auth, 'runtime.read')).status_code == 403
        assert (await call(api, auth, 'unknown', 'D')).status_code == 403
        assert (await call(api,auth,'policy.read')).json()=={'version':1,'policy':{'notice_projection':'user_summary'}}
        for k in ('access','capabilities','owner','sandbox','workspace','overlay','model'):
            assert (await call(api,auth,'policy.write',patch={k:True},expected_version=1)).status_code==403
        assert (await call(api,auth,'policy.write',patch={'notice_projection':'local_only'},expected_version=1)).json()['version']==2
        rule = dict(id='r',title='title',body='test',enabled=True)
        for invalid in [{'rules':[rule]*33},{'rules':[rule,rule]},{'rules':[dict(rule,body='x'*2001)]},
                        {'notes':'x'*16385},{'workspace':'unsafe'},{'rules':[dict(rule,owner=True)]}]:
            assert (await call(api,auth,'overlay.write',set=invalid,expected_version=2)).status_code==422
        assert (await call(api,auth,'overlay.read')).json()=={'version':2,'overlay':{}}
        refused = await call(api,auth,'overlay.write',expected_version=2,set={'rules':[rule]})
        assert refused.status_code == 422
        assert (await call(api,auth,'overlay.read')).json()=={'version':2,'overlay':{}}
        assert (await call(api,auth,'policy.read')).json()['policy']=={'notice_projection':'local_only'}
        assert policy.explain(Target('slack','D'))['values']['notice_projection']=='user_summary'
        assert (await call(api,auth,'policy.read','D')).status_code==403


@pytest.mark.asyncio
async def test_audience_history(env):
    store, table, policy, _, grant, turn = env
    grant()
    auth = headers(store, turn())
    target = Target('slack','B')
    parts = (Part('text',text='hello'),Part('image',path='/tmp/private.png'))
    store.ingest('dest','slack:B:1',parts,target=target,actor='human',source_context={'secret':'hidden'})
    for n,kw in enumerate([dict(kind='c2c'),dict(kind='user'),dict(target=Target('slack','D'))]):
        store.ingest('dest',str(n),(Part('text',text='hidden'),),actor='x',**{'target':target,**kw})
    store.take_box('dest')
    store.db.execute("UPDATE inbox SET mode='passive' WHERE source_key='1'")
    did = Egress(store).send('dest','reply',target,(Part('text',text='answer /tmp/private'),))
    store.db.execute("UPDATE deliveries SET state='delivered' WHERE delivery_id=?",(did,))
    async with client(store,table,policy) as api:
        rows = (await call(api,auth,'history.read')).json()['history']
        assert [r['role'] for r in rows] == ['user','assistant']
        assert rows[0]['actor']=='human' and rows[0]['text']==['hello','[image]']
        assert not any(word in str(rows) for word in ('hidden','private','/tmp'))
        assert (await call(api,auth,'history.read',before=rows[1]['time'])).json()['history']==rows[:1]


@pytest.mark.asyncio
async def test_ledger_history_never_silently_drops_filters(env, tmp_path):
    store, table, policy, _, grant, turn = env
    grant()
    auth = headers(store, turn())
    for actor, when in [('alice', 10), ('bob', 20)]:
        target = Target('slack', 'B', thread=f'{when}.1')
        store.put_session(Session(actor, target, str(tmp_path), config={'access':'public'}))
        source = f'slack:B:{when}.2'
        store.ingest(actor, source, (Part('text', text=f'{actor} sample'),), target=target, actor=actor)
        store.take_box(actor)
        store.db.execute('UPDATE inbox SET created=? WHERE source_key=?', (when, source))

    async with client(store, table, policy) as api:
        default = await call(api, auth, 'history.read')
        assert [row['actor'] for row in default.json()['history']] == ['alice', 'bob']
        for body, expected in [
            ({'sender': 'alice'}, 'invalid_history_filter'),
            ({'limit': False}, 'invalid_history_limit'),
            ({'limit': 1.5}, 'invalid_history_limit'),
            ({'after': True}, 'invalid_history_after'),
            ({'before': None}, 'invalid_history_before'),
            ({'before': 10**400}, 'invalid_history_before'),
        ]:
            response = await call(api, auth, 'history.read', **body)
            assert response.status_code == 422, response.text
            assert response.json() == {'detail': {'code': expected}}
        for body, actor in [({'before': 20}, 'alice'), ({'after': 10.5}, 'bob'), ({'limit': 1}, 'bob')]:
            response = await call(api, auth, 'history.read', **body)
            assert [row['actor'] for row in response.json()['history']] == [actor]
        denied = await call(api, auth, 'history.read', 'D', sender='alice', limit=False)
        assert denied.status_code == 403 and denied.json()['detail']['code'] == 'field_authority_denied'



@pytest.mark.parametrize('bad', [
    dict(user=''), dict(field=''), dict(user='service:claimed'),
    dict(level='unknown'), dict(operations='policy.write'), dict(operations=['']),
])
def test_invalid_field_selectors(bad):
    rule = dict(user='slack:U', field='slack:B', level='admin', operations=OPS)
    with pytest.raises(ValueError):
        FieldPolicy.from_runtime_config({}, {'rules':[{**rule, **bad}]})


@pytest.mark.asyncio
async def test_delegate_cli_loopback(env, monkeypatch):
    import asyncio
    import socket
    import sys
    from pathlib import Path
    import uvicorn

    store, table, policy, refresh, grant, turn = env
    refresh(session_mode='per_request')
    grant()
    monkeypatch.setattr(delegation.operations, '_operations', delegation.operations._operations.copy())
    delegation.register('directory.read',readonly=True,handler=lambda ctx, body: {'domain':ctx.target_domain})
    token = headers(store,turn())['X-Azimuth-Task']
    app = create_app(store,Delivery(store,{},live_policy=policy),route_table=table,run_delivery=False)
    server = uvicorn.Server(uvicorn.Config(app,log_level='error',lifespan='off'))
    with socket.socket() as sock:
        sock.bind(('127.0.0.1',0))
        endpoint = f'http://127.0.0.1:{sock.getsockname()[1]}'
        task = asyncio.create_task(server.serve(sockets=[sock]))
        try:
            async with asyncio.timeout(10):
                while not server.started:
                    await asyncio.sleep(.01)
            root = Path(__file__).resolve().parents[2]
            executable = root/'bin'/'azimuth-task'
            command = ([sys.executable,str(executable)] if executable.is_file() else
                       [sys.executable,'-c','from azimuthd.core.host.lifecycle.task_cli import main; raise SystemExit(main())'])
            async def invoke(op, **body):
                args = dict(target={'platform':'slack','channel':'B'}, **body)
                proc = await asyncio.create_subprocess_exec(*command,'delegate',op,'--json',json.dumps(args),
                    env=dict(AZIMUTH_TASK_API_URL=endpoint,AZIMUTH_TASK_TOKEN=token,PYTHONPATH=str(root/'src')),
                    stdout=asyncio.subprocess.PIPE,stderr=asyncio.subprocess.PIPE)
                out, err = await proc.communicate()
                assert proc.returncode == 0, err
                return json.loads(out)
            current = await invoke('policy.read')
            assert await invoke('policy.write',expected_version=current['version'],
                                patch={'notice_projection':'local_only'}) == {
                    'version':2, 'changed':['notice_projection'],
                    'consumers':{'notice_projection':'core.notices'}, 'effect':'next_consumer_read'}
            assert (await invoke('policy.read'))['policy']['notice_projection'] == 'local_only'
            assert (await invoke('overlay.read'))['overlay'] == {}
            assert await invoke('directory.read') == {'domain':'slack:B'}
        finally:
            server.should_exit = True
            await task


@pytest.mark.asyncio
async def test_real_member_override_cas_and_isolation(env, tmp_path, monkeypatch):
    from azimuthd.core.cognition.state.cognitive_store import CognitiveStore
    from azimuthd.core.cognition.state.member_cognitive import register_overrides

    store, table, policy, refresh, grant, turn = env
    refresh(session_mode='per_request')
    grant()
    routes = json.loads(table.path.read_bytes())
    routes['platforms']['slack']['channels']['B']['member_preferences'] = {
        'axes': {'length': {'value_schema': {'type': 'string', 'enum': ['brief', 'long']}}}}
    table.path.write_text(json.dumps(routes))
    assert table.declared_route('slack', 'B').get('member_preferences'), table.last_error
    store.plugin_config = {'state_dir': str(tmp_path), 'cognitive': {'enabled': True}}
    ledger = CognitiveStore(tmp_path)
    ledger.initialize()
    with ledger.connect(write=True) as db:
        db.execute("INSERT INTO member_self VALUES('slack:B','M','length','','original')")
    monkeypatch.setattr(delegation.operations, '_operations', delegation.operations._operations.copy())
    register_overrides()
    auth = headers(store,turn())
    key = dict(member='M', governance_layer='group')
    data = dict(**key, op='set', expected_version=0, preferences=[dict(axis='length', value='brief')])
    async with client(store, table, policy) as api:
        assert (await call(api, auth, 'member_override.read', **key)).json() == {'version': 0, 'preferences': []}
        assert (await call(api, auth, 'member_override.write', **data, quote='not theirs')).status_code == 422
        assert (await call(api, auth, 'member_override.write', **data)).json()['version'] == 1
        assert (await call(api, auth, 'member_override.write', **data)).status_code == 409
        assert (await call(api, auth, 'member_override.read', **key)).json()['preferences'][0]['value'] == 'brief'
        assert (await call(api, auth, 'member_override.write', **key, op='clear', expected_version=1)).json() == {
            'version': 2, 'preferences': []}
        with ledger.connect() as db:
            assert db.execute('SELECT record FROM member_self').fetchone()[0] == 'original'
        ledger.path.rename(ledger.path.with_suffix('.offline'))
        assert (await call(api, auth, 'member_override.write', **key, op='clear', expected_version=2)).status_code == 403
