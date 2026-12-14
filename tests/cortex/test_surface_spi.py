import asyncio
import json
import os
import time

import httpx
import pytest

from cortex.api import create_app
from cortex.contracts import Part, Session, Target
from cortex.egress import Delivery, Egress
from cortex.store import Store


@pytest.fixture
async def surface(tmp_path):
    token_file = tmp_path / 'surface.token'
    token_file.write_text('secret')
    token_file.chmod(0o600)
    store = Store(tmp_path / 'core.db')
    delivery = Delivery(store, {}, max_attempts=1)
    app = create_app(store, delivery, run_delivery=False,
                     service_config={'state_dir': str(tmp_path), 'surface_lease_ttl': 20})
    transport = httpx.ASGITransport(app=app, client=('127.0.0.1', 1000))
    async with httpx.AsyncClient(transport=transport, base_url='http://core',
                                 headers={'X-Cortex-Surface': 'secret'}) as client:
        yield store, delivery, client, token_file
    store.close()


def attach_body(tmp_path, instance='one'):
    return {'surface_instance_id': instance, 'harness': 'dsh', 'native_session_id': 'native',
            'workspace': str(tmp_path)}


async def attach(client, tmp_path, instance='one'):
    response = await client.post('/cortex/v1/surfaces/web/attach', json=attach_body(tmp_path, instance))
    assert response.status_code == 200, response.text
    return response.json()


@pytest.mark.asyncio
async def test_auth_attach_begin_claim_and_settlement(surface, tmp_path):
    store, delivery, client, token_file = surface
    path = '/cortex/v1/surfaces/web'
    assert (await client.post(path+'/attach', headers={'X-Cortex-Surface': 'wrong'}, json={})).status_code == 403
    token_file.chmod(0o640)
    assert (await client.post(path+'/attach', json={})).status_code == 403
    token_file.chmod(0o600)
    first = await attach(client, tmp_path)
    second = await attach(client, tmp_path)
    assert first['session_id'] == second['session_id'] and first['lease_token'] == second['lease_token']
    sid, token = first['session_id'], first['lease_token']
    assert store.session(sid).config['execution_owner'] == 'surface'
    item = store.ingest(sid, 'inbox-1', (Part('text', text='message'),))
    body = {'surface_instance_id': 'one', 'lease_token': token, 'native_turn_key': 'turn-1', 'claimed_inbox_ids': [item]}
    started = await client.post(path+'/turns/begin', json=body)
    assert started.status_code == 200, started.text
    result = started.json()
    duplicate = await client.post(path+'/turns/begin', json=body)
    assert duplicate.json()['turn_id'] == result['turn_id']
    assert duplicate.json()['task_token'] == result['task_token']
    assert isinstance(result['static_sections'], list) and isinstance(result['runtime_context'], list)
    assert store.lease(result['task_token'])['task_id'] == result['turn_id']
    second_item = store.ingest(sid, 'inbox-2', (Part('text', text='steer'),))
    claim = {'surface_instance_id': 'one', 'lease_token': token, 'inbox_ids': [second_item]}
    endpoint = path+'/turns/'+result['turn_id']
    assert (await client.post(endpoint+'/claim', json=claim)).json()['claimed_inbox_ids'] == [second_item]
    assert (await client.post(endpoint+'/claim', json=claim)).status_code == 200
    finished = {'surface_instance_id': 'one', 'lease_token': token, 'outcome': 'completed',
                'consumed_inbox_ids': [item, second_item], 'assistant_text': 'finished'}
    assert (await client.post(endpoint+'/end', json=finished)).status_code == 200
    assert (await client.post(endpoint+'/end', json=finished)).status_code == 200
    assert store.db.execute('SELECT count(*) FROM inbox WHERE state="completed"').fetchone()[0] == 2
    assert store.db.execute('SELECT count(*) FROM deliveries').fetchone()[0] == 0
    assert json.loads(store.db.execute('SELECT result FROM turns').fetchone()[0])['parts'][0]['text'] == 'finished'
    with pytest.raises(PermissionError):
        store.lease(result['task_token'])


@pytest.mark.asyncio
async def test_expiry_generation_fence_and_live_reconcile(surface, tmp_path):
    store, _, client, _ = surface
    path = '/cortex/v1/surfaces/web'
    first = await attach(client, tmp_path)
    old = {'surface_instance_id': 'one', 'lease_token': first['lease_token']}
    start = (await client.post(path+'/turns/begin', json={**old, 'native_turn_key': 'long'})).json()
    store.db.execute('UPDATE native_leases SET expires=?', (time.time()-1,))
    store.db.execute('UPDATE turns SET lease_expires=?', (time.time()-1,))
    replacement = await attach(client, tmp_path, 'two')
    assert (await client.post(path+'/heartbeat', json={'surface_instance_id': 'one', 'lease_tokens': [old['lease_token']]})).status_code == 403
    assert (await client.post(path+'/attach', json=attach_body(tmp_path, 'one'))).status_code == 403
    request = {'surface_instance_id': 'two', 'sessions': [{'native_session_id': 'native',
               'lease_token': replacement['lease_token'], 'live_turn_key': 'long'}]}
    restored = (await client.post(path+'/reconcile', json=request)).json()['sessions'][0]
    assert restored['turn_id'] == start['turn_id'] and restored['uncertain'] is False
    assert restored['task_token'] != start['task_token']
    with pytest.raises(PermissionError):
        store.lease(start['task_token'])
    assert store.lease(restored['task_token'])['task_id'] == start['turn_id']
    assert store.db.execute('SELECT count(*) FROM turns').fetchone()[0] == 1


@pytest.mark.asyncio
async def test_core_and_surface_atomic_exclusion(surface, tmp_path):
    store, _, client, _ = surface
    core = Session('core', Target('test', 'x'), str(tmp_path), 'dsh', 'native')
    store.put_session(core)
    store.ingest('core', 'core-1', (Part('text', text='core work'),))
    box = store.take_box('core')
    assert box
    blocked = await client.post('/cortex/v1/surfaces/web/attach', json=attach_body(tmp_path))
    assert blocked.status_code == 409 and blocked.json()['detail']['code'] == 'native_session_busy'
    store.db.execute("UPDATE turns SET state='completed' WHERE turn_id=?", (box.turn_id,))
    first = await attach(client, tmp_path)
    store.ingest('core', 'core-2', (Part('text', text='more'),))
    assert store.take_box('core') is None
    concurrent = await client.post('/cortex/v1/surfaces/web/attach', json=attach_body(tmp_path, 'two'))
    assert concurrent.status_code == 409 and concurrent.json()['detail']['code'] == 'native_session_busy'
    assert first['lease_token']


@pytest.mark.asyncio
async def test_offline_delivery_remains_retryable_and_ack(surface, tmp_path):
    store, delivery, client, _ = surface
    first = await attach(client, tmp_path)
    sid = first['session_id']
    target = store.session(sid).target
    delivery_id = Egress(store).send(sid, 'display', target, (Part('text', text='hello'),), mode='display')
    assert await delivery.once()
    row = store.delivery(delivery_id)
    assert row['state'] == 'retrying' and row['error']['code'] == 'surface_offline'
    ack = {'surface_instance_id': 'one', 'lease_token': first['lease_token'], 'confirmed': True,
           'receipt': {'event_seq': 7}}
    result = await client.post(f'/cortex/v1/surfaces/web/outbox/{delivery_id}/parts/0/ack', json=ack)
    assert result.status_code == 200, result.text
    assert store.delivery(delivery_id)['due'] <= time.time()
    assert await delivery.once()
    assert store.delivery(delivery_id)['state'] == 'delivered'


@pytest.mark.asyncio
async def test_real_sse_reconnect_replays_inbox_and_outbox(tmp_path):
    import socket
    import uvicorn

    token_file = tmp_path/'surface.token'
    token_file.write_text('secret')
    token_file.chmod(0o600)
    store = Store(tmp_path/'core.db')
    delivery = Delivery(store, {}, max_attempts=1)
    app = create_app(store, delivery, run_delivery=False, service_config={'state_dir': str(tmp_path)})
    server = uvicorn.Server(uvicorn.Config(app, log_level='error', access_log=False))
    sock = socket.socket()
    sock.bind(('127.0.0.1', 0))
    sock.listen()
    port = sock.getsockname()[1]
    server_task = asyncio.create_task(server.serve(sockets=[sock]))
    try:
        for _ in range(100):
            if server.started:
                break
            await asyncio.sleep(.01)
        assert server.started
        async with httpx.AsyncClient(base_url=f'http://127.0.0.1:{port}',
                                     headers={'X-Cortex-Surface': 'secret'}, timeout=5) as client:
            session = await attach(client, tmp_path)
            sid = session['session_id']
            item = store.ingest(sid, 'offline', (Part('text', text='queued'),))
            delivery_id = Egress(store).send(sid, 'out', store.session(sid).target,
                                               (Part('text', text='display'),), mode='display')
            assert await delivery.once()
            assert store.delivery(delivery_id)['error']['code'] == 'surface_offline'
            async with client.stream('GET', '/cortex/v1/surfaces/web/stream',
                                     params={'surface_instance_id': 'one'}) as response:
                assert response.status_code == 200
                events = {}
                kind = None
                async for line in response.aiter_lines():
                    if line.startswith('event: '):
                        kind = line.removeprefix('event: ')
                    elif line.startswith('data: '):
                        events[kind] = json.loads(line.removeprefix('data: '))
                        if {'inbox_wakeup', 'outbox_delivery'} <= events.keys():
                            break
                assert events['inbox_wakeup']['item']['item_id'] == item
                assert events['outbox_delivery']['delivery_id'] == delivery_id
                ack = {'surface_instance_id': 'one', 'lease_token': session['lease_token'],
                       'confirmed': True, 'receipt': {'seq': 3}}
                assert (await client.post(f'/cortex/v1/surfaces/web/outbox/{delivery_id}/parts/0/ack', json=ack)).status_code == 200
            assert await delivery.once()
            assert store.delivery(delivery_id)['state'] == 'delivered'
    finally:
        server.should_exit = True
        await asyncio.wait_for(server_task, 10)
        store.close()


@pytest.mark.asyncio
async def test_reservation_blocks_surface_until_worker_admission_finishes(surface, tmp_path):
    from cortex.dispatch import Dispatcher

    store, _, client, _ = surface
    store.put_session(Session('core', Target('test', 'x'), str(tmp_path), 'dsh', 'native'))
    store.ingest('core', 'work', (Part('text', text='hello'),))
    entered, release = asyncio.Event(), asyncio.Event()

    class Pool:
        async def acquire(self, session, **kwargs):
            entered.set()
            await release.wait()
            return None

        async def retire_idle(self):
            pass

    dispatcher = Dispatcher(store, Pool())
    tick = asyncio.create_task(dispatcher.tick())
    await asyncio.wait_for(entered.wait(), 2)
    response = await client.post('/cortex/v1/surfaces/web/attach', json=attach_body(tmp_path))
    assert response.status_code == 409 and response.json()['detail']['code'] == 'native_session_busy'
    release.set()
    await tick
    assert (await client.post('/cortex/v1/surfaces/web/attach', json=attach_body(tmp_path))).status_code == 200


@pytest.mark.asyncio
async def test_reconcile_settles_persisted_evidence_and_preserves_unknown(surface, tmp_path):
    store, _, client, _ = surface
    path = '/cortex/v1/surfaces/web'
    first = await attach(client, tmp_path)
    sid = first['session_id']
    item = store.ingest(sid, 'to-consume', (Part('text', text='consume'),))
    start = (await client.post(path+'/turns/begin', json={'surface_instance_id': 'one',
        'lease_token': first['lease_token'], 'native_turn_key': 'key', 'claimed_inbox_ids': [item]})).json()
    store.db.execute('UPDATE native_leases SET expires=0')
    replacement = await attach(client, tmp_path, 'two')
    request = {'surface_instance_id': 'two', 'sessions': [{'native_session_id': 'native'}]}
    result = (await client.post(path+'/reconcile', json=request)).json()['sessions'][0]
    assert result['uncertain'] is True
    assert store.active_turn(sid)['turn_id'] == start['turn_id']
    assert store.db.execute('SELECT state FROM inbox WHERE item_id=?', (item,)).fetchone()[0] == 'staged'
    request['sessions'][0]['settled_turns'] = [{'native_turn_key': 'key', 'outcome': 'completed',
        'consumed_inbox_ids': [item], 'assistant_text': 'done'}]
    result = (await client.post(path+'/reconcile', json=request)).json()['sessions'][0]
    assert result['uncertain'] is False and store.active_turn(sid) is None
    assert store.db.execute('SELECT state FROM inbox WHERE item_id=?', (item,)).fetchone()[0] == 'completed'
    assert store.db.execute('SELECT count(*) FROM deliveries').fetchone()[0] == 0
    assert replacement['session_id'] == sid


@pytest.mark.asyncio
async def test_each_turn_refreshes_context_and_includes_native_input(surface, tmp_path, monkeypatch):
    from dataclasses import replace

    store, _, client, _ = surface
    captured = []
    monkeypatch.setattr('cortex.continuity.for_turn', lambda session, box: captured.append(box.items[0].parts[0].text) or 'pulse')
    path = '/cortex/v1/surfaces/web'
    first = await attach(client, tmp_path)
    sid, token = first['session_id'], first['lease_token']
    instructions = tmp_path/'.agents'/'instructions'
    instructions.mkdir(parents=True)
    (instructions/'developer-instructions.md').write_text('Workspace developer guidance')
    base = {'surface_instance_id': 'one', 'lease_token': token, 'native_input': [{'kind': 'text', 'text': 'current user message'}]}
    for key, context in (('a', 'policy A'), ('b', 'policy B')):
        session = store.session(sid)
        store.put_session(replace(session, config={**session.config, 'context': context}))
        response = await client.post(path+'/turns/begin', json={**base, 'native_turn_key': key})
        assert response.status_code == 200, response.text
        result = response.json()
        text = '\n'.join(x['text'] for x in result['static_sections'] + result['runtime_context'])
        assert context in text
        assert 'Workspace developer guidance' in text
        assert ('policy B' if key == 'a' else 'policy A') not in text
        assert 'pulse' in text
        end = {'surface_instance_id': 'one', 'lease_token': token, 'outcome': 'completed', 'consumed_inbox_ids': []}
        assert (await client.post(path+'/turns/'+result['turn_id']+'/end', json=end)).status_code == 200
    assert captured == ['current user message', 'current user message']


@pytest.mark.asyncio
async def test_worker_holds_same_native_lock_as_attached_surface(tmp_path):
    from cortex.media import file_lock
    from cortex.native_lock import CoreNativeGuard, lock_path

    store = Store(tmp_path/'core.db')
    session = Session('core', Target('test', 'x'), str(tmp_path), 'dsh', 'native')
    store.put_session(session)
    store.db.execute("INSERT INTO turns(turn_id,session_id,box_id,state,started) VALUES('turn','core','box','running',0)")
    started = asyncio.Event()
    async def run():
        async with CoreNativeGuard(store, tmp_path, session, 'turn'):
            started.set()
    path = lock_path(tmp_path, 'dsh', 'native')
    async with file_lock(path):
        task = asyncio.create_task(run())
        await asyncio.sleep(.1)
        assert not started.is_set()
    await asyncio.wait_for(task, 2)
    assert started.is_set()
    store.close()


@pytest.mark.asyncio
async def test_attach_waits_for_new_session_creation_and_binding(surface, tmp_path):
    from cortex.native_lock import CoreNativeGuard

    store, _, client, _ = surface
    session = Session('core', Target('test', 'x'), str(tmp_path), 'dsh')
    store.put_session(session)
    store.db.execute("INSERT INTO turns(turn_id,session_id,box_id,state,started) VALUES('turn','core','box','running',0)")
    async with CoreNativeGuard(store, tmp_path, session, 'turn') as guard:
        async with guard.creating():
            attaching = asyncio.create_task(client.post('/cortex/v1/surfaces/web/attach', json=attach_body(tmp_path)))
            await asyncio.sleep(.1)
            assert not attaching.done()
            await guard.bind('native')
        response = await asyncio.wait_for(attaching, 2)
    assert response.status_code == 409
    assert response.json()['detail']['code'] == 'native_session_busy'


@pytest.mark.asyncio
async def test_fallback_attempt_reserves_selected_and_new_native_ids(tmp_path):
    from cortex.contracts import CortexError, HarnessEvent, InputBox, InputItem, TurnResult
    from cortex.native_lock import CoreNativeGuard
    from cortex_harness import FallbackHarness

    store = Store(tmp_path/'core.db')
    session = Session('core', Target('test', 'x'), str(tmp_path), 'codex', None,
                      {'fallback_harnesses': ['dsh'], 'native_sessions': {'dsh': 'selected'}})
    store.put_session(session)
    store.db.execute("INSERT INTO turns(turn_id,session_id,box_id,state,started) VALUES('turn','core','box','running',0)")
    seen = []

    class Harness:
        side_effects = output_seen = False
        async def close(self):
            pass
        async def run(self, chosen, box, emit):
            if chosen.harness == 'codex':
                raise CortexError('capacity_unavailable', category='harness')
            assert store.db.execute("SELECT owner_kind FROM native_leases WHERE harness='dsh' AND native_session_id='selected'").fetchone()[0] == 'core_worker'
            await emit(HarnessEvent('started', native_session_id='actual', data={'harness': 'dsh'}))
            assert store.db.execute("SELECT owner_kind FROM native_leases WHERE harness='dsh' AND native_session_id='actual'").fetchone()[0] == 'core_worker'
            seen.append('submitted')
            return TurnResult(native_session_id='actual')

    harness = FallbackHarness(session, factories={'codex': Harness, 'dsh': Harness})
    harness.native_guard = lambda chosen, turn: CoreNativeGuard(store, tmp_path, chosen, turn)
    async def emit(event):
        pass
    box = InputBox('box', 'turn', 'core', (InputItem('item', 'user', 'steer', (Part('text', text='hello'),)),))
    await harness.run(session, box, emit)
    assert seen == ['submitted']
    await harness.close()
    store.close()


@pytest.mark.asyncio
async def test_real_profile_and_policy_refresh_for_each_surface_turn(tmp_path):
    from cortex_plugins.preferences import profiles

    pref = tmp_path/'preferences.json'
    cfg = {'profile_preferences_file': str(pref), 'team_id': 'T1', 'owner_user_id': 'U1'}
    data = {'schema_version': 1, 'revision': 1, 'team_id': 'T1', 'owner_user_id': 'U1',
            'profiles': {}, 'tags': {}, 'channels': {},
            'global': [{'id': 'policy-pack-selection', 'text': 'en: execution-closure', 'sources': ['T1:C1:1']},
                       {'id': 'sample', 'text': 'preference A', 'sources': ['T1:C1:2']}]}
    profiles.initialize(pref, data, cfg)
    token_file = tmp_path/'surface.token'
    token_file.write_text('secret')
    token_file.chmod(0o600)
    store = Store(tmp_path/'core.db')
    app = create_app(store, Delivery(store, {}), run_delivery=False,
                     service_config={'state_dir': str(tmp_path), 'components': {'surface': cfg}})
    transport = httpx.ASGITransport(app=app, client=('127.0.0.1', 1000))
    async with httpx.AsyncClient(transport=transport, base_url='http://core', headers={'X-Cortex-Surface': 'secret'}) as client:
        attached = await attach(client, tmp_path)
        common = {'surface_instance_id': 'one', 'lease_token': attached['lease_token'],
                  'native_input': [{'kind': 'text', 'text': 'hello'}]}
        for index, expected in enumerate(('preference A', 'preference B')):
            if index:
                data['revision'] = 2
                data['global'][1]['text'] = expected
                pref.write_text(json.dumps(data))
            response = await client.post('/cortex/v1/surfaces/web/turns/begin',
                                         json={**common, 'native_turn_key': str(index)})
            assert response.status_code == 200, response.text
            result = response.json()
            text = '\n'.join(section['text'] for section in result['static_sections'])
            assert expected in text and '# Working together' in text
            assert 'execution-closure' not in text  # Legacy selectors choose, but are not injected.
            end = {**common, 'outcome': 'completed', 'consumed_inbox_ids': []}
            assert (await client.post('/cortex/v1/surfaces/web/turns/'+result['turn_id']+'/end', json=end)).status_code == 200
    store.close()


@pytest.mark.asyncio
async def test_native_input_and_result_are_persisted_without_attributing_owner(tmp_path):

    token_file = tmp_path/'surface.token'
    token_file.write_text('secret')
    token_file.chmod(0o600)
    store = Store(tmp_path/'core.db')
    app = create_app(store, Delivery(store, {}), run_delivery=False,
                     service_config={'state_dir': str(tmp_path), 'owner_user_id': 'U1'})
    transport = httpx.ASGITransport(app=app, client=('127.0.0.1', 1000))
    async with httpx.AsyncClient(transport=transport, base_url='http://core', headers={'X-Cortex-Surface': 'secret'}) as client:
        attached = await attach(client, tmp_path)
        body = {'surface_instance_id': 'one', 'lease_token': attached['lease_token'], 'native_turn_key': 'native-turn',
                'native_input': [{'kind': 'text', 'text': 'surface question'}]}
        begin = await client.post('/cortex/v1/surfaces/web/turns/begin', json=body)
        assert begin.status_code == 200, begin.text
        repeated = await client.post('/cortex/v1/surfaces/web/turns/begin', json=body)
        assert repeated.json()['turn_id'] == begin.json()['turn_id']
        mismatch = await client.post('/cortex/v1/surfaces/web/turns/begin',
                                     json={**body, 'native_input': [{'kind': 'text', 'text': 'different'}]})
        assert mismatch.status_code == 409
        assert store.db.execute("SELECT count(*) FROM inbox WHERE disposition='surface_native'").fetchone()[0] == 1
        end = {'surface_instance_id': 'one', 'lease_token': attached['lease_token'], 'outcome': 'completed',
               'consumed_inbox_ids': [], 'assistant_text': 'surface answer'}
        assert (await client.post('/cortex/v1/surfaces/web/turns/'+begin.json()['turn_id']+'/end', json=end)).status_code == 200
        row = store.db.execute("SELECT actor,parts FROM inbox WHERE source_key='surface-native:native-turn'").fetchone()
        assert row['actor'] is None and 'surface question' in row['parts']
        turn = store.db.execute('SELECT result FROM turns WHERE turn_id=?', (begin.json()['turn_id'],)).fetchone()
        assert 'surface answer' in turn['result']
    store.close()


@pytest.mark.asyncio
async def test_private_native_input_does_not_assert_managed_owner(tmp_path):
    token_file = tmp_path/'surface.token'
    token_file.write_text('secret')
    token_file.chmod(0o600)
    store = Store(tmp_path/'core.db')
    config = {'state_dir': str(tmp_path), 'owner_user_id': 'U1',
              'components': {'surface': {'managed_capabilities': {'owner': ['history.read']}}}}
    app = create_app(store, Delivery(store, {}), run_delivery=False, service_config=config)
    transport = httpx.ASGITransport(app=app, client=('127.0.0.1', 1000))
    async with httpx.AsyncClient(transport=transport, base_url='http://core', headers={'X-Cortex-Surface': 'secret'}) as client:
        attached = await attach(client, tmp_path)
        body = {'surface_instance_id': 'one', 'lease_token': attached['lease_token'], 'native_turn_key': 'managed',
                'native_input': [{'kind': 'text', 'text': 'hello'}], 'input_principal': {'kind': 'owner'}}
        response = await client.post('/cortex/v1/surfaces/web/turns/begin', json=body)
        assert response.status_code == 200, response.text
        origin = store.lease(response.json()['task_token'])['context']['origin_lease']
        assert origin['turn_origin'] == 'collaborator' and origin['subject'] == 'unverified'
        assert 'history.read' not in origin['capabilities']
    store.close()


@pytest.mark.asyncio
async def test_trusted_surface_owner_flows_to_managed_lease_and_pulse(tmp_path):
    from cortex.continuity import _route_a_pulse

    token_file = tmp_path/'surface.token'
    token_file.write_text('secret')
    token_file.chmod(0o600)
    store = Store(tmp_path/'core.db')
    config = {'state_dir': str(tmp_path), 'owner_user_id': 'U1',
              'surfaces': {'web': {'trusted_owner_principal': True}},
              'components': {'surface': {'managed_capabilities': {'owner': ['history.read']}}}}
    app = create_app(store, Delivery(store, {}), run_delivery=False, service_config=config)
    transport = httpx.ASGITransport(app=app, client=('127.0.0.1', 1000))
    async with httpx.AsyncClient(transport=transport, base_url='http://core', headers={'X-Cortex-Surface': 'secret'}) as client:
        attached = await attach(client, tmp_path)
        body = {'surface_instance_id': 'one', 'lease_token': attached['lease_token'], 'native_turn_key': 'managed',
                'native_input': [{'kind': 'text', 'text': 'owner question'}], 'input_principal': {'kind': 'owner'}}
        response = await client.post('/cortex/v1/surfaces/web/turns/begin', json=body)
        assert response.status_code == 200, response.text
        origin = store.lease(response.json()['task_token'])['context']['origin_lease']
        assert origin['turn_origin'] == 'owner' and origin['subject'] == 'U1'
        assert 'history.read' in origin['capabilities']
        changed = await client.post('/cortex/v1/surfaces/web/turns/begin',
                                    json={**body, 'input_principal': {'kind': 'collaborator', 'subject': 'U1'}})
        assert changed.status_code == 409
        end = {'surface_instance_id': 'one', 'lease_token': attached['lease_token'], 'outcome': 'completed',
               'consumed_inbox_ids': [], 'assistant_text': 'owner answer'}
        assert (await client.post('/cortex/v1/surfaces/web/turns/'+response.json()['turn_id']+'/end', json=end)).status_code == 200
        pulse, _ = _route_a_pulse('other', tmp_path/'core.db', {'U1'}, {}, time.time())
        assert any('owner question' in str(item) and 'owner answer' in str(item) for item in pulse)
        guest_body = {**body, 'native_turn_key': 'guest',
                      'native_input': [{'kind': 'text', 'text': 'guest question'}],
                      'input_principal': {'kind': 'collaborator', 'subject': 'U1'}}
        guest = await client.post('/cortex/v1/surfaces/web/turns/begin', json=guest_body)
        assert guest.status_code == 200, guest.text
        origin = store.lease(guest.json()['task_token'])['context']['origin_lease']
        assert origin['turn_origin'] == 'collaborator' and origin['subject'] == 'surface:web:U1'
        assert 'history.read' not in origin['capabilities']
        pulse, _ = _route_a_pulse('other', tmp_path/'core.db', {'U1'}, {}, time.time())
        assert not any(item['is_running'] for item in pulse)
        assert (await client.post('/cortex/v1/surfaces/web/turns/'+guest.json()['turn_id']+'/end',
                                  json={**end, 'assistant_text': 'guest answer'})).status_code == 200
        pulse, _ = _route_a_pulse('other', tmp_path/'core.db', {'U1'}, {}, time.time())
        assert all('guest question' not in str(item) and 'guest answer' not in str(item) for item in pulse)
        assert any('owner answer' in str(item) for item in pulse)
        target = Target('web', 'channel', 'thread')
        store.put_session(Session('core-inbound', target, str(tmp_path), 'dsh', config={'owner_user_id': 'U1'}))
        inbound = {'target': {'platform': 'web', 'channel': 'channel', 'thread': 'thread'},
                   'session_id': 'core-inbound', 'source_key': 'owner-message',
                   'parts': [{'kind': 'text', 'text': 'hello'}], 'input_principal': {'kind': 'owner'}}
        accepted = await client.post('/cortex/v1/surfaces/web/inbound', json=inbound)
        assert accepted.status_code == 200, accepted.text
        row = store.db.execute('SELECT actor,source_context FROM inbox WHERE item_id=?', (accepted.json()['item_id'],)).fetchone()
        assert row['actor'] == 'U1' and json.loads(row['source_context'])['actor_role'] == 'owner'
        accepted = await client.post('/cortex/v1/surfaces/web/inbound', json={**inbound, 'source_key': 'guest-message',
            'input_principal': {'kind': 'collaborator', 'subject': 'U1'}})
        row = store.db.execute('SELECT actor,source_context FROM inbox WHERE item_id=?', (accepted.json()['item_id'],)).fetchone()
        assert row['actor'] == 'surface:web:U1' and json.loads(row['source_context'])['actor_role'] == 'collaborator'
    store.close()


@pytest.mark.asyncio
async def test_native_steer_changes_turn_authority_and_invalidates_old_token(tmp_path):
    token_file = tmp_path / 'surface.token'
    token_file.write_text('secret')
    token_file.chmod(0o600)
    store = Store(tmp_path / 'core.db')
    config = {'state_dir': str(tmp_path), 'owner_user_id': 'U1',
              'surfaces': {'web': {'trusted_owner_principal': True}},
              'components': {'surface': {'managed_capabilities': {'owner': ['history.read'], 'collaborator': []}}}}
    app = create_app(store, Delivery(store, {}), run_delivery=False, service_config=config)
    transport = httpx.ASGITransport(app=app, client=('127.0.0.1', 1000))
    async with httpx.AsyncClient(transport=transport, base_url='http://core', headers={'X-Cortex-Surface': 'secret'}) as client:
        attached = await attach(client, tmp_path)
        path = '/cortex/v1/surfaces/web'
        assert (await client.get(path + '/sessions')).json()['native_session_ids'] == ['native']
        started = (await client.post(path + '/turns/begin', json={'surface_instance_id': 'one',
            'lease_token': attached['lease_token'], 'native_turn_key': 'turn',
            'native_input': [{'kind': 'text', 'text': 'owner'}], 'input_principal': {'kind': 'owner'}})).json()
        claim = {'surface_instance_id': 'one', 'lease_token': attached['lease_token'], 'inbox_ids': [],
                 'native_messages': [{'id': 'm1', 'parts': [{'kind': 'text', 'text': 'guest'}],
                                      'input_principal': {'kind': 'collaborator', 'subject': 'viewer'}}]}
        result = await client.post(path + '/turns/' + started['turn_id'] + '/claim', json=claim)
        assert result.status_code == 200, result.text
        with pytest.raises(PermissionError):
            store.lease(started['task_token'])
        origin = store.lease(result.json()['task_token'])['context']['origin_lease']
        assert origin['turn_origin'] == 'collaborator' and not origin['capabilities']
        repeated = await client.post(path + '/turns/' + started['turn_id'] + '/claim', json=claim)
        assert repeated.status_code == 200
        assert store.db.execute('SELECT count(*) FROM inbox WHERE turn_id=?', (started['turn_id'],)).fetchone()[0] == 2
        altered = {**claim, 'native_messages': [{**claim['native_messages'][0], 'parts': [{'kind': 'text', 'text': 'changed'}]}]}
        assert (await client.post(path + '/turns/' + started['turn_id'] + '/claim', json=altered)).status_code == 409
    store.close()


def test_surface_input_principal_policy_matrix(tmp_path):
    from cortex.surface_protocol import SurfaceProtocol

    store = Store(tmp_path/'core.db')
    session = Session('s', Target('surface', 'dsh-web', 'native'), str(tmp_path), 'dsh',
                      config={'owner_user_id': 'U1'})
    owner = {'kind': 'owner'}
    collaborator = {'kind': 'collaborator', 'subject': 'U1'}
    default = SurfaceProtocol(store, {'dsh_web': {'enabled': True}})
    assert default.input_identity('dsh-web', session, owner)[0] == 'U1'
    assert default.input_identity('other', session, owner)[0] is None
    assert default.input_identity('other', session, collaborator) == (None, {'surface_native': True})
    assert default.input_identity('dsh-web', session, collaborator)[0] == 'surface:dsh-web:U1'
    assert default.input_identity('dsh-web', session, {'kind': 'owner', 'subject': 'U1'})[0] is None
    disabled = SurfaceProtocol(store, {'dsh_web': {'enabled': True},
                                       'surfaces': {'dsh-web': {'trusted_owner_principal': False}}})
    assert disabled.input_identity('dsh-web', session, owner)[0] is None
    assert disabled.input_identity('dsh-web', session, collaborator) == (None, {'surface_native': True})
    disabled.config['surfaces']['dsh-web']['trusted_owner_principal'] = None
    assert disabled.input_identity('dsh-web', session, owner)[0] is None
    from dataclasses import replace
    for flag in ('public', 'semi_public', 'bridge', 'bridged'):
        assert default.input_identity('dsh-web', replace(session, config={**session.config, flag: True}), owner)[0] is None
    store.close()


@pytest.mark.asyncio
async def test_core_driven_inbound_and_activity(surface, tmp_path):
    store, _, client, _ = surface
    target = Target('web', 'channel', 'thread')
    store.put_session(Session('core-inbound', target, str(tmp_path), 'dsh'))
    body = {'target': {'platform': 'web', 'channel': 'channel', 'thread': 'thread'},
            'session_id': 'core-inbound', 'source_key': 'message-1', 'parts': [{'kind': 'text', 'text': 'hello'}]}
    response = await client.post('/cortex/v1/surfaces/web/inbound', json=body)
    assert response.status_code == 200, response.text
    assert response.json()['state'] == 'accepted'
    duplicate = await client.post('/cortex/v1/surfaces/web/inbound', json=body)
    assert duplicate.json()['item_id'] == response.json()['item_id']
    assert store.take_box('core-inbound').items[0].parts[0].text == 'hello'
    assert (await client.post('/cortex/v1/surfaces/other/inbound', json=body)).status_code == 403
    spoofed = await client.post('/cortex/v1/surfaces/web/inbound', json={**body, 'source_key': 'message-2',
        'actor': 'U1', 'source_context': {'actor_role': 'owner', 'c2c_provenance': 'owner'}})
    row = store.db.execute('SELECT actor,source_context FROM inbox WHERE item_id=?', (spoofed.json()['item_id'],)).fetchone()
    assert row['actor'] is None and json.loads(row['source_context']) == {'surface_native': True}

    attached = await attach(client, tmp_path)
    identity = {'surface_instance_id': 'one', 'lease_token': attached['lease_token']}
    begin = await client.post('/cortex/v1/surfaces/web/turns/begin', json={**identity, 'native_turn_key': 'activity'})
    turn_id = begin.json()['turn_id']
    response = await client.post(f'/cortex/v1/surfaces/web/turns/{turn_id}/activity',
                                 json={**identity, 'event': {'kind': 'commentary', 'text': 'working'}})
    assert response.status_code == 200 and response.json()['text'] == 'working'


@pytest.mark.asyncio
async def test_concurrent_attach_uses_sqlite_atomic_admission(tmp_path):
    import threading
    from cortex.surface_protocol import SurfaceError, SurfaceProtocol

    path = tmp_path/'core.db'
    store = Store(path)
    store.close()
    barrier = threading.Barrier(2)

    def try_attach(instance):
        candidate = Store(path)
        try:
            protocol = SurfaceProtocol(candidate, {'state_dir': str(tmp_path)})
            barrier.wait()
            try:
                protocol.attach('web', attach_body(tmp_path, instance))
                return 'attached'
            except SurfaceError as exc:
                return exc.code
        finally:
            candidate.close()

    results = await asyncio.gather(asyncio.to_thread(try_attach, 'one'), asyncio.to_thread(try_attach, 'two'))
    assert sorted(results) == ['attached', 'native_session_busy']


@pytest.mark.asyncio
async def test_lock_discovery_cannot_retire_an_expired_physical_writer(surface, tmp_path):
    import fcntl

    store, _, client, _ = surface
    path = '/cortex/v1/surfaces/web'
    first = await attach(client, tmp_path)
    identity = {'surface_instance_id': 'one', 'lease_token': first['lease_token']}
    started = (await client.post(path+'/turns/begin', json={**identity, 'native_turn_key': 'original'})).json()
    with open(first['native_lock_path'], 'a') as writer:
        fcntl.flock(writer, fcntl.LOCK_EX | fcntl.LOCK_NB)
        store.db.execute('UPDATE native_leases SET expires=0')
        before = dict(store.db.execute('SELECT * FROM native_leases').fetchone())
        response = await client.post(path+'/lock-path', json=attach_body(tmp_path, 'two'))
        assert response.status_code == 200
        with open(response.json()['native_lock_path'], 'a') as contender:
            with pytest.raises(BlockingIOError):
                fcntl.flock(contender, fcntl.LOCK_EX | fcntl.LOCK_NB)
        assert dict(store.db.execute('SELECT * FROM native_leases').fetchone()) == before
        renewed = await attach(client, tmp_path)
        assert renewed['active_turn_summary']['turn_id'] == started['turn_id']
        settled = await client.post(path+'/turns/'+started['turn_id']+'/end', json={
            'surface_instance_id': 'one', 'lease_token': renewed['lease_token'],
            'outcome': 'completed', 'consumed_inbox_ids': []})
        assert settled.status_code == 200, settled.text
        assert store.active_turn(first['session_id']) is None


@pytest.mark.asyncio
@pytest.mark.parametrize('committed', [False, True])
@pytest.mark.parametrize('terminal', [False, True])
async def test_recovery_submits_unconfirmed_identity_before_authority_or_settlement(tmp_path, committed, terminal):
    token_file = tmp_path/'surface.token'
    token_file.write_text('secret')
    token_file.chmod(0o600)
    store = Store(tmp_path/'core.db')
    config = {'state_dir': str(tmp_path), 'owner_user_id': 'U1',
              'surfaces': {'web': {'trusted_owner_principal': True}},
              'components': {'surface': {'managed_capabilities': {'owner': ['history.read'], 'collaborator': []}}}}
    app = create_app(store, Delivery(store, {}), run_delivery=False, service_config=config)
    transport = httpx.ASGITransport(app=app, client=('127.0.0.1', 1000))
    async with httpx.AsyncClient(transport=transport, base_url='http://core', headers={'X-Cortex-Surface': 'secret'}) as client:
        path = '/cortex/v1/surfaces/web'
        attached = await attach(client, tmp_path)
        identity = {'surface_instance_id': 'one', 'lease_token': attached['lease_token']}
        started = (await client.post(path+'/turns/begin', json={**identity, 'native_turn_key': 'native:1',
            'native_input': [{'kind': 'text', 'text': 'owner'}], 'input_principal': {'kind': 'owner'}})).json()
        messages = [{'id': 'stable-guest-id', 'parts': [{'kind': 'text', 'text': 'steer'}],
                     'input_principal': {'kind': 'collaborator', 'subject': 'guest'}}]
        if committed:
            assert (await client.post(path+'/turns/'+started['turn_id']+'/claim', json={**identity, 'native_messages': messages})).status_code == 200
        entry = {**identity, 'native_session_id': 'native'}
        if terminal:
            entry['settled_turns'] = [{'native_turn_key': 'native:1', 'outcome': 'completed',
                                      'consumed_inbox_ids': [], 'native_messages': messages}]
        else:
            entry.update(live_turn_key='native:1', native_messages=messages)
        recovered = await client.post(path+'/reconcile', json={'surface_instance_id': 'one', 'sessions': [entry]})
        assert recovered.status_code == 200, recovered.text
        with pytest.raises(PermissionError):
            store.lease(started['task_token'])
        assert store.db.execute('SELECT count(*) FROM inbox WHERE turn_id=?', (started['turn_id'],)).fetchone()[0] == 2
        if terminal:
            assert store.active_turn(attached['session_id']) is None
            assert (await client.post(path+'/turns/begin', json={**identity, 'native_turn_key': 'native:2'})).status_code == 200
        else:
            lease = store.lease(recovered.json()['sessions'][0]['task_token'])
            assert lease['context']['origin_lease']['turn_origin'] == 'collaborator'
            assert not lease['context']['origin_lease']['capabilities']
    store.close()
