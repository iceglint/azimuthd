"""An idle QQ group may admit an observation without publishing its private thought."""
import asyncio
import socket
import time
from pathlib import Path

import httpx
import pytest
import uvicorn

from azimuthd.core.custody.outbox import Delivery, Egress
from azimuthd.core.edge.http.activity_auth import provision
from azimuthd.core.edge.ports.contracts import Part, TurnResult
from azimuthd.core.host.composition.message_app import create_app
from azimuthd.core.host.composition.worker_dispatch import Dispatcher
from azimuthd.core.runtime.sessions.budget import ProcessBudget
from azimuthd.core.runtime.sessions.pool import WorkerPool
from azimuthd.surfaces.qq.gateway.protocol.internal_api import create_internal_app
from azimuthd.surfaces.qq.product.business_migration import BusinessMigration
from azimuthd.surfaces.qq.product.media_store import MediaStore
from azimuthd.surfaces.qq.product.proactive import GroupActivityRunner
from im_protocol_fixture import wire
from route_test_support import route_config


@pytest.mark.parametrize('agent,orphaned', [
    pytest.param('codex', False, id='codex'), pytest.param('agy', False, id='agy'),
    pytest.param('agy', True, id='agy-orphaned'),
])
async def test_idle_group_observation_uses_core_admission_and_can_stay_silent(
        config, runtime_ledger, tmp_path, wire, agent, orphaned):
    gateway, messages = wire
    route, _, root = route_config(config, tmp_path, agent=agent)
    route['configuration']['qqbot_base_url'] = gateway
    gid = route['group_id']
    messages['qq'].append({'chat_id': gid, 'message_id': '456', 'sender_id': '42',
                           'content': 'Latest discussion', 'timestamp': time.time()})
    store = runtime_ledger.open()
    BusinessMigration(store)
    Path(root["state_dir"]).mkdir()
    provision(root)

    app = create_app(store, Delivery(store, {}), run_delivery=False, service_config=root)
    with socket.socket() as listener:
        listener.bind(('127.0.0.1', 0))
        listener.listen(16)
        url = 'http://127.0.0.1:%d/cortex' % listener.getsockname()[1]
        server = uvicorn.Server(uvicorn.Config(app, lifespan='off', log_level='error'))
        running = asyncio.create_task(server.serve(sockets=[listener]))
        runner = GroupActivityRunner(group_id=gid, route_entry=route, core_config=root,
                                     api_base_url=url, qq_public_url=gateway, settle_seconds=0)
        try:
            async with asyncio.timeout(10):
                while not server.started:
                    await asyncio.sleep(.01)
            runtime_ledger.session(store, 'active', 'qq', gid)
            store.ingest('active', 'direct', (Part('text', text='Direct user input'),))
            assert not await runner.try_admit_observation('window', task_id='busy')
            direct = store.take_box('active')
            store.consumed(direct.turn_id, [direct.items[0].item_id])
            Egress(store).finish(direct.turn_id, TurnResult(disposition='no_reply'))

            # Use the same inbound event path that records the current group anchor.

            await runner.receive_message('example-source', {'message_id': '456', 'sender_id': '42',
                                         'timestamp': time.time(), 'metadata': {}})
            assert await runner.try_admit_observation('window', task_id='idle')
            assert not await runner.try_admit_observation('window', task_id='busy-again')
            session = store.session('qq:obs:idle')
            assert session.harness == agent and session.config['native_binding_authority'] == 'cortex'
            assert session.config['observation_details']['latest_message_id'] == '456'
            assert 'observation.finish' in session.config['developer_instructions']
            assert 'mcp_stdio' not in session.config
            observed = store.take_box(session.session_id)
            item, = observed.items
            assert '[[cortex:no-reply]]' in item.parts[0].text
            assert runner.audit_store.get_task(item.item_id)['origin'] == 'trigger:observation'

            from azimuthd.surfaces.qq.product.task_grant import authorize
            token = store.issue_lease(session.session_id, observed.turn_id)

            def authorized_task(task_id):
                lease, current, grant = authorize(store, token)
                assert (lease['task_id'], current.session_id) == (observed.turn_id, session.session_id)
                task = runner.audit_store.get_task(task_id)
                return {**task, '_grant': grant} if task_id == item.item_id else None

            internal = create_internal_app(MediaStore(runner.audit_store), runner.qq,
                bot_qq_id=runner.bot_qq_id, public_group_ids=frozenset({gid}),
                authorized_task=authorized_task)
            async with httpx.AsyncClient(transport=httpx.ASGITransport(app=internal), base_url='http://test') as client:
                history = await client.post('/internal/mcp/history', json={'task_id': item.item_id, 'limit': 5},
                                            headers={'X-QQ-Agent-Bound-Group': gid})
                assert history.status_code == 200, history.text
                assert history.json()['messages'][0]['message_id'] == '456'
            store.consumed(observed.turn_id, [item.item_id])
            if orphaned:
                pool = WorkerPool(None, Path(root['state_dir']), store=store, budget=ProcessBudget())
                dispatcher = Dispatcher(store, pool)
                try:
                    # After process loss Core still owns a running turn with
                    # durable consumption evidence, but no live Worker owner.
                    await dispatcher.tick()
                    assert store.active_turn(session.session_id) is None
                    incident = store.db.execute('SELECT code FROM incidents WHERE incident_key=?',
                                                ('turn:' + observed.turn_id,)).fetchone()
                    assert incident and incident['code'] == 'worker_lost'
                finally:
                    await dispatcher.close()
            else:
                assert Egress(store).finish(observed.turn_id, TurnResult(
                    (Part('text', text='[[cortex:no-reply]]'),))) is None
            assert not store.db.execute('SELECT 1 FROM deliveries').fetchone()
        finally:
            await runner.qq.close()
            await runner.media.close()
            server.should_exit = True
            await running


@pytest.mark.parametrize('body,owns_turn', [
    ({'content': '[CQ:at,qq=42] hi'}, True),
    ({'reply_to': 'bot-message', 'content': 'reply'}, True),
    ({'content': 'ordinary chat'}, False),
])
def test_observation_yields_to_direct_bot_input(body, owns_turn):
    from azimuthd.surfaces.qq.product.proactive import _message_targets_bot
    assert _message_targets_bot(body, '42', {'bot-message'}) is owns_turn


def test_legacy_observation_does_not_auto_publish_raw_thought(runtime_ledger):
    store = runtime_ledger.open()
    runtime_ledger.session(store, 'legacy', 'qq', '42', config={'public': True, 'observation': True})
    item = store.ingest('legacy', 'observation', (Part('text', text='observe'),), kind='observation')
    box = store.take_box('legacy')
    store.consumed(box.turn_id, [item])
    assert Egress(store).finish(box.turn_id, TurnResult((Part('text', text='internal thought'),))) is None
    assert not store.db.execute('SELECT 1 FROM deliveries').fetchone()
