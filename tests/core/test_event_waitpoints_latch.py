import time
import pytest
import httpx
from fastapi import FastAPI
from event_support import bus, subscribe, emit, start, done
from azimuthd.core.host.composition.ledger import Store
from azimuthd.core.events.bus.http import mount
from azimuthd.core.events.bus.settlement import prune
from azimuthd.core.events.bus.points import create, read_ref


def test_upgrade_and_keep(bus):
    db = bus.db
    db.execute("DELETE FROM cortex_schema WHERE version=19")
    db.execute("DROP TRIGGER event_capture_turns_update")
    db.execute("CREATE TRIGGER event_capture_turns_update AFTER UPDATE ON turns BEGIN SELECT 1; END")
    other = Store(bus.path)
    other.close()
    assert (
        "event_native_pending"
        in db.execute("SELECT sql FROM sqlite_master WHERE name='event_capture_turns_update'").fetchone()[0]
    )
    done(bus, start(bus, "c"))
    prune(bus, now=time.time() + 100)
    assert subscribe(bus, type="session.turn.completed", subject="c")["settled_immediately"]
    assert "run_id" in bus.take_box("p").items[0].parts[0].text


async def test_dual_endpoint(bus):
    from azimuthd.core.edge.http._task_api.authority import service_access

    bus.plugin_config = {"services": {"runner": {
        "credential": "fixture", "events": {"job.completed": {}},
    }}}
    _, service_principal, service_context, _ = service_access(bus, None, bus.plugin_config)
    owner = bus.session("p")
    point = create(bus, owner, kind="job", subject="j", allowed_publisher="runner")
    key = point["waitpoint_id"]
    app = FastAPI()
    mount(
        app,
        bus,
        service_principal=service_principal,
        service_context=service_context,
        lease=None,
        permitted=None,
    )
    body = dict(event_id="done", subject="j", type="job.completed", payload={"exit_code": 0})
    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://test") as client:
        url = "/cortex/v1/waitpoints/" + key + "/resolve"
        assert (await client.post(url, json=body)).status_code == 404
        headers = {"X-Callback-Token": point["callback_token"]}
        response = await client.post(url, headers=headers, json=body)
        assert response.status_code == 200
        second = await client.post("/cortex/v1/events", headers={"X-Azimuth-Service": "fixture"},
                                   json=dict(body, waitpoint_id=key))
        assert second.status_code == 200 and second.json() == response.json()
        assert (await client.post(url, headers=headers, json=dict(body, payload={}))).status_code == 409
        with pytest.raises(KeyError):
            read_ref(bus, bus.session("other"), response.json()["source"], "done")
        assert not subscribe(bus, "other", type="job.completed", subject="j")["settled_immediately"]
        assert subscribe(bus, type="job.completed", subject="j")["settled_immediately"]


def test_incremental_cost(bus):
    costs = []
    for n in (32, 64, 128, 256):
        keys = [f"{n}-{k}" for k in range(n)]
        subscribe(bus, combinator="all", members=[dict(type="job.completed", subject=k) for k in keys])
        ticks = []
        bus.db.set_progress_handler(lambda: ticks.append(1), 100)
        try:
            for k in keys:
                emit(bus, k)
        finally:
            bus.db.set_progress_handler(None, 0)
        costs.append(len(ticks))
    assert costs[-1] < costs[0] * 11, costs


async def test_external_adapters_bound_terminal_and_rollback_shape(bus):
    from azimuthd.core.edge.http.external_tasks import mount as adapters, MCPTaskBridge
    from azimuthd.core.events.bus.points import open_external
    app = FastAPI()
    adapters(app,bus)
    owner = bus.session('p')
    base = dict(tenant='local-test',peer='example-peer',task_id='test-task',expires_at=time.time()+120)
    from event_support import start
    from azimuthd.core.storage.task_authority import turn as task_for_turn
    task = task_for_turn(bus.db, 'p', start(bus)).task_id
    a2a = open_external(bus,owner,{**base,'protocol':'a2a','version':'1.0','context_id':'context'}, task_authority_id=task)
    mcp = open_external(bus,owner,{**base,'protocol':'mcp','version':'2026-07-28'}, task_authority_id=task)
    descriptor = bus.db.execute("SELECT monitor_instance_json,allowed_publisher,token_hash FROM event_waitpoints WHERE waitpoint_id=?",
                                (a2a['waitpoint_id'],)).fetchone()
    assert tuple(descriptor[:2]) == (None,None) and descriptor['token_hash'].startswith('external:')
    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app),base_url='http://test') as client:
        async def send(protocol,point,msg,tenant='local-test',token=None):
            return await client.post('/v1/adapters/'+protocol+'/'+tenant+'/example-peer/'+point['waitpoint_id'],
                                     headers={'Authorization':'Bearer '+(token or point['callback_token'])},json=msg)
        def status(value):
            return dict(statusUpdate=dict(taskId='test-task',contextId='context',status={'state':value}))
        assert (await send('a2a',a2a,status('working'))).json() == {'state':'pending'}
        assert (await send('a2a',a2a,status('completed'),tenant='wrong')).status_code == 404
        assert (await send('a2a',a2a,status('completed'),token='wrong')).status_code == 404
        assert (await send('a2a',a2a,status('completed'))).json()['state'] == 'completed'
        assert (await send('a2a',a2a,status('completed'))).json()['state'] == 'completed'
        assert (await send('a2a',a2a,status('failed'))).status_code == 409

        async def get(method,args):
            assert method=='tasks/get' and args=={'taskId':'test-task'}
            return {'taskId':'test-task','status':'completed'}
        bridge = MCPTaskBridge('test-task','2026-07-28',get,lambda packet:send('mcp-tasks',mcp,packet))
        assert (await bridge.notify(dict(jsonrpc='2.0',method='notifications/tasks',
                                         params={'taskId':'test-task','status':'working'}))).json()=={'state':'pending'}
        assert (await bridge.reconcile()).json()['state']=='completed'


@pytest.mark.parametrize("audience", ["private", "semi_public"])
async def test_three_local_cli_jobs_join_through_the_actual_task_api(bus, tmp_path, audience):
    import asyncio
    from dataclasses import replace
    import os
    import socket
    import sys
    import json
    import uvicorn
    from event_support import start, done
    from azimuthd.core.host.composition.message_app import create_app
    from azimuthd.core.custody.outbox.delivery import Delivery

    (tmp_path/'data-workspace').mkdir(exist_ok=True)
    parent = bus.session('p')
    bus.put_session(replace(parent, config={**parent.config, 'access': audience}))
    turn = start(bus)
    token = bus.issue_lease('p',turn)
    app = create_app(bus,Delivery(bus,{}),run_delivery=False)
    with socket.socket() as sock:
        sock.bind(('127.0.0.1',0))
        url = 'http://127.0.0.1:'+str(sock.getsockname()[1])
        server = uvicorn.Server(uvicorn.Config(app,lifespan='off',access_log=False,log_level='error'))
        running = asyncio.create_task(server.serve(sockets=[sock]))
        try:
            async with asyncio.timeout(10):
                while not server.started:
                    assert not running.done()
                    await asyncio.sleep(.01)
            env = {k:v for k,v in os.environ.items() if k not in ('AZIMUTH_PLUGIN_WORKSPACE','AZIMUTH_TASK_HTTP_PROXY')}
            env['AZIMUTH_TASK_TOKEN'] = token
            async def submit(i):
                # The latch release files are test fixtures, not passed as private capabilities.
                flag = tmp_path/f'flag-{i}'
                code = 'from pathlib import Path\nimport sys,time\np=Path(sys.argv[1])\nwhile not p.exists(): time.sleep(.01)'
                child = await asyncio.create_subprocess_exec(sys.executable,'-m','azimuthd.core.host.lifecycle.cli',
                           'job','submit','--api-url',url,'--request-key',f'job-{i}','--',
                           sys.executable,'-c',code,str(flag),env=env,
                           stdout=asyncio.subprocess.PIPE,stderr=asyncio.subprocess.PIPE)
                out,err = await child.communicate()
                assert child.returncode == 0,err
                return json.loads(out)
            jobs = await asyncio.gather(*(submit(i) for i in range(3)))
            again = await submit(0)
            assert again['replayed'] and again['invocation_id']==jobs[0]['invocation_id']
            async with httpx.AsyncClient(base_url=url,headers={'X-Azimuth-Task':token}) as client:
                spec = dict(wait_key='join',combinator='all',members=[
                           dict(types=['job.completed','job.failed','job.publisher_lost'],subject=j['subject'],
                                source=j['source'],waitpoint_id=j['waitpoint_id']) for j in jobs])
                result = await client.post('/cortex/v1/subscriptions',json=spec)
                assert result.status_code==201,result.text
                from azimuthd.core.storage import task_authority as ledger
                task = ledger.turn(bus.db, 'p', turn)
                captured = ledger.subscription(bus.db, result.json()['id'])
                assert ledger.get(bus.db, captured).origin_actor == task.origin_actor
                replay = await client.post('/cortex/v1/subscriptions', json=spec)
                assert replay.json()['replayed'] and replay.json()['id'] == result.json()['id']
                refused = await client.post('/cortex/v1/subscriptions', json={**spec, 'armed_principal': 'owner'})
                assert refused.status_code == 422
                print('local job handle:', jobs[0], 'join mode:', result.json()['combinator'])
                def wake_count():
                    return bus.db.execute("SELECT count(*) FROM inbox WHERE actor='cortex:event' AND session_id='p'").fetchone()[0]
                done(bus,turn)
                counts = [wake_count()]
                for i,j in enumerate(jobs):
                    (tmp_path/f'flag-{i}').touch()
                    async with asyncio.timeout(8):
                        while bus.db.execute("SELECT state FROM event_waitpoints WHERE waitpoint_id=?",
                                             (j['waitpoint_id'],)).fetchone()[0] != 'resolved':
                            await asyncio.sleep(.02)
                    counts.append(wake_count())
                assert counts == [0,0,0,1]
                continuation = bus.take_box('p')
                assert len(continuation.items)==1
                assert ledger.turn(bus.db, 'p', continuation.turn_id).task_id == captured
                settled = json.loads(continuation.items[0].parts[0].text)['settled']
                assert [member['payload']['exit_code'] for member in settled]==[0,0,0]
        finally:
            for i in range(3):
                (tmp_path/f'flag-{i}').touch()
            server.should_exit=True
            await running


async def test_external_protocol_parser_and_registration_refuse_impossible_bindings(bus):
    from azimuthd.core.edge.http.external_tasks import mount as adapters, MCPTaskBridge
    from event_support import start
    turn = start(bus)
    app = FastAPI()
    async def permit(*args, **kwargs):
        pass
    mount(app,bus,service_principal=None,lease=bus.lease,permitted=permit)
    adapters(app,bus)
    base = dict(tenant='test-tenant',peer='test-peer',task_id='expected',expires_at=time.time()+120)
    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app),base_url='http://test',
                                 headers={'X-Azimuth-Task': bus.issue_lease('p', turn)}) as client:
        endpoint = '/cortex/v1/waitpoints/external'
        bad = await client.post(endpoint,json=base|dict(protocol='mcp',version='2026-07-28',context_id='impossible'))
        assert bad.status_code==422 and bad.json()['detail']['code']=='mcp_context_id_not_supported'
        assert not bus.db.execute('SELECT 1 FROM event_waitpoints').fetchone()
        async def opened(proto, version, **kw):
            reply = await client.post(endpoint,json=base|dict(protocol=proto,version=version,**kw))
            assert reply.status_code==201,reply.text
            return reply.json()
        async def callback(kind,point,packet):
            return await client.post(f"/v1/adapters/{kind}/test-tenant/test-peer/{point['waitpoint_id']}",
                                     headers={'Authorization':'Bearer '+point['callback_token']},json=packet)
        def pending(point):
            return bus.db.execute('SELECT state FROM event_waitpoints WHERE waitpoint_id=?',(point['waitpoint_id'],)).fetchone()[0]=='open'
        for version in ('1.0','0.3'):
            point = await opened('a2a',version,context_id='ctx')
            def task(**ids):
                content = ids | dict(contextId='ctx',status={'state':'completed'})
                return {'task':content} if version=='1.0' else content
            for packet in (task(id='foreign',taskId='expected'),task(taskId='expected'),
                           task(id='expected') | ({'statusUpdate':{}} if version=='1.0' else {'taskId':'foreign'})):
                assert (await callback('a2a',point,packet)).status_code==422
                assert pending(point)
            assert (await callback('a2a',point,task(id='expected'))).json()['state']=='completed'
            assert (await callback('a2a',point,task(id='expected'))).json()['state']=='completed'
        for version, method in (('2026-07-28','notifications/tasks'),('2025-11-25','notifications/tasks/status')):
            for via in ('notify','get'):
                point = await opened('mcp',version)
                send = lambda packet: callback('mcp-tasks',point,packet)
                for status in ('rejected','canceled','auth-required',None):
                    r = await send({'taskId':'expected','status':status})
                    assert r.status_code==422 and pending(point)
                async def get(method, params):
                    assert method=='tasks/get'
                    return {'taskId':params['taskId'],'status':'cancelled'}
                bridge = MCPTaskBridge('expected',version,get,send)
                reply = (await bridge.notify(dict(jsonrpc='2.0',method=method,params=dict(taskId='expected',status='cancelled')))
                         if via=='notify' else await bridge.reconcile())
                assert reply.json()['state']=='cancelled' and not pending(point)
                assert bus.db.execute('SELECT count(*) FROM events WHERE source=?',(point['source'],)).fetchone()[0]==1


async def test_waiting_tree_is_invariant_to_hidden_edges_and_raw_state(bus):
    import json
    from azimuthd.core.edge.http.external_tasks import waiting_tree
    from azimuthd.core.events.bus.subscriptions import change
    from azimuthd.core.authority.task_authority import context_task, grant_for
    from event_support import start
    owner = bus.session('p')
    turn = start(bus)
    other_turn = start(bus, 'other')
    ctx = bus.lease(bus.issue_lease('p', turn))
    other = bus.session('other')
    other_ctx = bus.lease(bus.issue_lease('other', other_turn))
    binding = {'task_authority_id': context_task(bus, ctx).task_id, 'grant': grant_for(bus, owner, context=ctx)}
    point = create(bus,owner,kind='job',subject='visible', **binding)
    hidden = create(bus,other,kind='job',subject='hidden', task_authority_id=context_task(bus, other_ctx).task_id,
                    grant=grant_for(bus, other, context=other_ctx))
    member = dict(type='job.completed',waitpoint_id=point['waitpoint_id'])
    first,second = [change(bus,owner,owner,dict(combinator='all',members=[member]), **binding) for _ in range(2)]
    async def allow(*args,**kw):
        pass
    async def response():
        ready = await waiting_tree(bus,ctx,owner,first['run_id'],allow,limit=1,after=None)
        tail = await waiting_tree(bus,ctx,owner,first['run_id'],allow,limit=1,after=ready['next'])
        return ready,tail
    prior = await response()
    assert prior[0]['next'] and prior[0]['waits'][0]['pending']==1
    db = bus.db
    db.execute("""INSERT INTO event_subscription_members
                 (subscription_id,member_key,type_list_json,filters_json,state) VALUES(?,?,?,?,?)""",
               (first['id'],'extra','["job.completed"]',json.dumps({'waitpoint_id':hidden['waitpoint_id']}),'pending'))
    db.execute("UPDATE event_subscriptions SET state='held',remaining_count=2 WHERE id=?",(first['id'],))
    db.execute("UPDATE event_runs SET state='waiting' WHERE run_id=?",(first['run_id'],))
    assert await response()==prior
    db.execute("UPDATE event_waitpoints SET owner_session_id='p' WHERE waitpoint_id=?",(hidden['waitpoint_id'],))
    assert await response()!=prior
    db.execute("UPDATE event_waitpoints SET owner_session_id='other' WHERE waitpoint_id=?",(hidden['waitpoint_id'],))
    assert await response()==prior
