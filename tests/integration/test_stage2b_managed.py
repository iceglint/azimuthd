"""Run an authenticated synthetic IM through actual Core components."""
import asyncio
from dataclasses import replace
import json

import httpx
import pytest

from azimuthd.core.host.composition.message_app import create_app
from azimuthd.im.interaction.archive import Archive, ArchiveEvent
from azimuthd.core.edge.ports.contracts import Part, Session, Target, TurnResult
from azimuthd.core.custody.outbox.commentary import CommentaryProjection
from azimuthd.core.custody.outbox.delivery import Delivery
from azimuthd.core.custody.outbox.service import Egress
from azimuthd.im.interaction.inbound import Inbound
from azimuthd.core.custody.inbox.messages import MessageIntake
from azimuthd.core.policy.routes.live_policy import LivePolicy, PolicyWriter
from azimuthd.core.host.lifecycle.maintenance import Maintenance
from azimuthd.core.authority.grants.managed_actions import ManagedOperation
from azimuthd.core.cognition.state.memory_domain import Address, Edit, Plan, PreferenceTransaction
from azimuthd.core.runtime.turns.observer import lock_observer_session
from azimuthd.core.edge.ports.platform_registry import PlatformAdapter, register
from azimuthd.core.cognition.projection.prompts import PromptPlan, _section_block, make_task_api_block
from azimuthd.core.edge.http.control_server import Control, register as admit_worker, process_birth
from azimuthd.core.host.composition.ledger import Store


from azimuthd.core.edge.http.task_mcp import TaskTools, server


@pytest.mark.asyncio
async def test_ingress_socket_operation_mcp_outbox_and_wire_revocation(tmp_path, monkeypatch):
    import os
    from azimuthd.core.edge.ports import platform_registry

    monkeypatch.setattr(platform_registry, '_registry', dict(platform_registry._registry))
    store = Store(tmp_path/'core.db')
    store.plugin_config = {'example_owner_user_id': 'human'}
    target = Target('example', 'room', 'thread')
    session = Session('test', target, str(tmp_path), config={
        'managed_capabilities': {'owner': ['display', 'search']}, 'owner_user_id': 'human',
        'input_parts_retention': 'source'})
    pause = asyncio.Event()
    resume = asyncio.Event()
    native = {}

    class Transport:
        async def send_managed(self, destination, part, key, receipt, checkpoint, check_commit):
            if part.text == 'revoke during transport preparation':
                pause.set()
                await resume.wait()
            check_commit()
            native[key] = (destination, part.text)
            result = {'confirmed': True, 'message_id': key}
            checkpoint(result)
            return result

        async def inspect(self, destination, part, key, receipt):
            if key in native:
                return {'confirmed': True, 'message_id': key}

    archive = Archive(tmp_path/'archive.db')
    policy = LivePolicy(tmp_path/'policy.json')
    writer = PolicyWriter(policy, store.db)
    grants = lambda caps: {'example:room': {'notice_projection': 'local_only',
                                           'capabilities': {'owner': {'human': caps}}}}
    writer.publish(grants(['display', 'search']), expected_version=0)
    delivery = Delivery(store, {'example': Transport()}, live_policy=policy)
    register(PlatformAdapter('example', task_operations=lambda _store, _session: {
        'plugin.search': ManagedOperation('search', lambda _ctx, body: archive.reader().search(body['args'][0]),
                                          readonly=True),
        'announce': ManagedOperation('display', lambda ctx, body: {
            'delivery_id': ctx.enqueue(body['key'], (Part('text', text=body['text']),))}),
    }))
    intake = Inbound(MessageIntake(store, lambda *_: session),
                     archive_for=lambda t: archive if t == Target('example', 'room') else None,
                     should_reply=lambda t, event, evidence: bool(evidence.get('mentioned')))
    assert await intake.receive(target, ArchiveEvent('unmentioned', '1', 'message_new', '青山水'),
                                actor='human', admission={'actor_role': 'owner'}) is None
    assert archive.reader().search('青山') == [{'id': '1', 'body': '青山水'}]
    item = await intake.receive(target, ArchiveEvent('mention', '2', 'message_new', '讨论'),
                                actor='human', admission={'actor_role': 'owner', 'mentioned': True})
    assert item == await intake.receive(target, ArchiveEvent('mention', '2', 'message_new', '讨论'),
                                        actor='human', admission={'actor_role': 'owner', 'mentioned': True})
    box = store.take_box(session.session_id)
    control = Control(store, tmp_path/'control.sock', api_base_url='http://localhost')
    pid = os.getpid()
    store.db.execute('INSERT INTO workers(session_id,generation,pid,birth,state,updated) VALUES(?,?,?,?,?,?)',
                     (session.session_id, 'test', pid, process_birth(pid), 'running', 0))
    await control.start()
    try:
        admission = await admit_worker(control.path, session.session_id, box.turn_id)
        assert admission['turn_origin'] == 'owner'
        assert (await admit_worker(control.path, session.session_id, box.turn_id)) == admission
        token = admission['task_token']
        headers = {'X-Azimuth-Task': token}
        block = make_task_api_block(admission, generation='')
        assert token not in json.dumps(block.variants)
        app = create_app(store, delivery, run_delivery=False)
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url='http://localhost',
                                     headers=headers) as client:
            endpoint = '/v1/operation'
            async def operation(name, payload=None):
                return await client.post(endpoint, json={'operation': name, 'payload': payload or {}})

            assert (await client.get('/v1/history')).status_code == 403
            assert (await client.post('/v1/send', json={})).status_code == 403
            assert (await operation('plugin.search', {'args': ['青山'], 'channel': 'other'})).json()[0]['id'] == '1'
            assert (await operation('plugin.unknown', {'args': []})).status_code == 403
            assert {row['operation'] for row in (await operation('catalog')).json()['operations']} == {
                'plugin.search', 'announce'}
            tools = TaskTools(store.path, session.session_id, 'http://localhost',
                              generation=admission['execution_generation'])
            # Run the actual managed MCP plugin dispatcher through ASGI without
            # starting an HTTP listener or exposing a real IM transport.
            loop = asyncio.get_running_loop()
            def request(method, path, body=None, *, lease=None):
                active = tools.lease() if lease is None else lease
                call = client.request(method, path, json=body, headers={'X-Azimuth-Task': active['token']})
                response = asyncio.run_coroutine_threadsafe(call, loop).result(5)
                return response.text, response.is_error
            monkeypatch.setattr(tools, 'request', request)
            mcp = server(tools)
            # Native schemas persist across turns. Check the actual denied calls,
            # including tools that used to be removed from a managed schema.
            assert set(mcp.tools) == {'help', 'request', 'plugin', 'view_image', 'preference_read',
                                      'input_images', 'published_service'}
            with pytest.raises(PermissionError, match='Task inputs unavailable'):
                await asyncio.to_thread(mcp.tools['input_images'][0])
            with pytest.raises(PermissionError, match='Service unavailable'):
                await mcp.tools['published_service'][0]('/service/query')
            denied = await asyncio.to_thread(mcp.tools['preference_read'][0], 'sample', 1)
            assert denied.isError and 'task_capability_denied' in denied.content[0].text
            result = await mcp.tools['plugin'][0]('search', ['青山'])
            assert not result.isError and json.loads(result.content[0].text)[0]['id'] == '1', result
            assert (await mcp.tools['plugin'][0]('unknown', [])).isError

            async def enqueue(key, text):
                response = await operation('announce', {'key': key, 'text': text, 'target': {'channel': 'other'}})
                assert response.status_code == 200
                return response.json()['delivery_id']

            first = await enqueue('first', 'confirmed result')
            assert await enqueue('first', 'confirmed result') == first
            assert (await operation('announce', {'key': 'first', 'text': 'changed'})).status_code == 422
            assert await delivery.once()
            assert store.delivery(first)['state'] == 'delivered'
            assert list(native.values()) == [(target, 'confirmed result')]

            second = await enqueue('second', 'revoke during transport preparation')
            attempt = asyncio.create_task(delivery.once())
            await asyncio.wait_for(pause.wait(), 3)
            writer.publish(grants(['search']), expected_version=1)
            resume.set()
            assert await attempt
            assert store.delivery(second)['error']['code'] == 'task_capability_denied'
            assert len(native) == 1
            assert (await operation('announce', {'key': 'third', 'text': 'rejected'})).status_code == 403
            assert (await operation('plugin.search', {'args': ['青山']})).status_code == 200

            # A fresh registration must not restore the revoked display capability.
            store.consumed(box.turn_id, (item,))
            Egress(store).finish(box.turn_id, TurnResult(disposition='no_reply'))
            following = await intake.receive(target, ArchiveEvent('next', '3', 'message_new', '继续'),
                                             actor='human', admission={'actor_role': 'owner', 'mentioned': True})
            next_box = store.take_box(session.session_id)
            assert [i.item_id for i in next_box.items] == [following]
            renewed = await admit_worker(control.path, session.session_id, next_box.turn_id)
            assert renewed['task_token'] != token
            assert (await operation('catalog')).status_code == 410
            with pytest.raises(ValueError, match='No active task lease'):
                tools.lease()
            client.headers.update({'X-Azimuth-Task': renewed['task_token']})
            assert {row['operation'] for row in (await operation('catalog')).json()['operations']} == {'plugin.search'}
            assert (await operation('announce', {'key': 'fourth', 'text': 'still rejected'})).status_code == 403
            assert (await operation('plugin.search', {'args': ['青山']})).json()[0]['id'] == '1'
            assert not await delivery.once()
            assert list(native.values()) == [(target, 'confirmed result')]

            policy.path.write_text('{')
            assert policy.behavior(target) == {'notice_projection': 'local_only'}
            assert (await operation('plugin.search', {'args': ['青山']})).status_code == 403
            assert store.session(session.session_id).native_session_id == session.native_session_id
            assert archive.reader().search('青山')
    finally:
        await control.close()
        store.close()


def test_unbound_mcp_is_schema_only_and_context_revision_reuses_native_session(tmp_path):
    unbound = server(None)
    assert {'request', 'help', 'plugin', 'input_images', 'view_image'} <= set(unbound.tools)
    assert not any(name.startswith('qq_') for name in unbound.tools)
    with pytest.raises(ValueError, match='bound task'):
        unbound.tools['request'][0](method='POST', path='/v1/operation')
    domain = PreferenceTransaction(tmp_path/'audience', scopes=('one', 'two'))
    domain.commit([Plan((Edit(Address('one', 'sample'), '甲'),))], expected_revision=0, reason='first')
    def render(seen=None):
        section = domain.section('one', key='example-guidance', render=lambda hot: hot.get('sample', ''))
        plan = PromptPlan('conversation', 'example', 'room', 'codex', '', (_section_block(section, 0, ''),))
        return plan.render_context(continuation=seen is not None, seen=seen), plan.receipt_blocks(task_api_variant='native-tools')
    assert render()[0] == '甲'
    seen = render()[1]
    domain.commit([Plan((Edit(Address('two', 'sample'), '乙'),))], expected_revision=1, reason='other scope')
    assert render(seen)[0] == '[example-guidance unchanged]'
    domain.commit([Plan((Edit(Address('one', 'sample'), '丙'),))], expected_revision=2, reason='current scope')
    assert render(seen)[0] == '丙'


@pytest.mark.asyncio
async def test_source_evidence_survives_maintenance_and_rerouting(tmp_path):
    store = Store(tmp_path/'core.db')
    session = Session('source', Target('example', 'room'), str(tmp_path),
                      config={'input_parts_retention': 'source'})
    try:
        item = await MessageIntake(store, lambda *_: session).accept(
            platform='example', channel='room', thread=None, source_key='one', text='source evidence')
        box = store.take_box(session.session_id)
        store.consumed(box.turn_id, (item,))
        Egress(store).finish(box.turn_id, TurnResult(disposition='no_reply'))
        store.put_session(replace(session, config={}))
        Maintenance(store)._compact_inbox(float('inf'))
        row = store.db.execute('SELECT parts FROM inbox WHERE item_id=?', (item,)).fetchone()
        assert json.loads(row[0])[0]['text'] == 'source evidence'
    finally:
        store.close()


@pytest.mark.asyncio
async def test_projection_retracts_full_coverage_only_and_preserves_provenance():
    visible = {}
    class Sink:
        async def upsert(self, source, text):
            visible[source] = text
        async def retract(self, source):
            visible.pop(source)

    p = CommentaryProjection('session', 'turn', Sink(), enabled=lambda: True)
    async def observe(text, seq, **extra):
        await p.observe({'session_id': 'session', 'turn_id': 'turn', 'kind': 'commentary',
                         'sequence': seq, 'text': text, **extra})
    await observe('处理完一半', 1)
    await observe('处理完一半', 1)
    await observe('另有一处待核验', 2)
    await observe('tool output', 3, kind='tool_activity')
    assert len(visible) == 2
    await p.finish('阶段小结：处理完一半，最后已经完成。')
    assert [(s.session_id, s.turn_id, s.sequence, s.key, t) for s,t in visible.items()] == [
        ('session', 'turn', 2, 'commentary:["session","turn",2]', '另有一处待核验')]


def test_observer_binding_disables_writable_paths(tmp_path):
    from contextlib import closing
    from azimuthd.core.authority.task_authority import grant_for

    s = Session('obs', Target('example', 'report'), str(tmp_path), config={
        'managed_origin': 'observer', 'managed_capabilities': {'observer': ['search']},
        'observer_result_consumer': 'example:consume', 'sandbox': 'danger-full-access',
        'codex_permission_profile': 'host-write', 'native_mcp_servers': [{'name': 'write'}],
        'fallback_harnesses': ['dsh']})
    with closing(Store(tmp_path / 'core.db')) as store:
        store.put_session(s)
        store.ingest(s.session_id, 'observe:1', (Part('text', text='观察'),), kind='observation')
        box = store.take_box(s.session_id)
        grant = grant_for(store, s, turn_id=box.turn_id)
        assert grant.managed_origin == 'observer' and grant.allows('search') and not grant.allows('display')
        locked = lock_observer_session(replace(s, config={**s.config, 'turn_grant': grant.to_dict()}))
    assert locked.config['sandbox'] == 'read-only'
    assert 'codex_permission_profile' not in locked.config
    assert locked.config['fallback_harnesses'] == locked.config['native_mcp_servers'] == []


@pytest.mark.asyncio
async def test_observer_persists_result_before_cursor_and_uses_single_outbox(tmp_path, monkeypatch):
    from azimuthd.core.edge.ports import components
    from azimuthd.core.authority.grants.managed_actions import make_lease
    from azimuthd.core.runtime.turns.observer import Observer

    store = Store(tmp_path/'core.db')
    archive = Archive(tmp_path/'archive.db')
    report = Target('example', 'backend')
    session = Session('observation-worker', Target('example', 'never-send-here'), str(tmp_path), config={
        'managed_origin': 'observer', 'managed_capabilities': {'observer': ['search', 'display']},
        'observer_result_consumer': 'example:observe'})
    observer = Observer(archive, domain='frontend', consumer='preset', report_target=report)
    archive.append(ArchiveEvent('event', 'item', 'message_new', '原始记录'))
    batch = observer.pending()
    store.put_session(session)
    row_id = store.ingest(session.session_id, 'observe:1', (Part('text', text='观察'),), kind='observation')
    box = store.take_box(session.session_id)
    store.consumed(box.turn_id, (row_id,))
    lease = make_lease(store, session, box.turn_id)
    assert lease.turn_origin == 'observer'
    policy = LivePolicy(tmp_path/'policy.json')
    PolicyWriter(policy, store.db).publish({'example:never-send-here': {
        'capabilities': {'observer': {'observer': ['search', 'display']}}}}, expected_version=0)
    policy.require(lease, 'search', readonly=True)
    with pytest.raises(PermissionError):
        policy.require(lease, 'display')

    def consume(_store, _session, _turn, parts):
        observer.record(batch, ''.join(p.text for p in parts))
    monkeypatch.setattr(components, 'load', lambda name: consume)
    with archive._write() as db:
        db.execute("""CREATE TRIGGER fail_observation BEFORE INSERT ON observation_results
                   BEGIN SELECT RAISE(ABORT,'fail observation'); END""")
    import sqlite3
    result = TurnResult(parts=(Part('text', text='需后台核对'),))
    try:
        with pytest.raises(sqlite3.IntegrityError, match='fail observation'):
            Egress(store).finish(box.turn_id, result)
        assert observer.pending() == batch
        assert store.active_turn(session.session_id)
        with archive._write() as db:
            db.execute('DROP TRIGGER fail_observation')
        assert Egress(store).finish(box.turn_id, result) is None
        assert observer.pending() is None
        assert not store.db.execute('SELECT 1 FROM deliveries').fetchone()

        async def admit(target, text, key):
            Egress(store).send(session.session_id, key, target, (Part('text', text=text),))
        await observer.flush(admit)
        await observer.flush(admit)
        ((address, parts),) = store.db.execute('SELECT target, parts FROM deliveries').fetchall()
        assert json.loads(address)['channel'] == report.channel
        assert json.loads(parts)[0]['text'] == '需后台核对'
    finally:
        store.close()


def test_policy_projection_failure_does_not_restore_old_grant(tmp_path):
    import sqlite3
    from contextlib import closing
    from azimuthd.core.policy.routes.live_policy import OriginLease, PolicyProjectionPending

    policy = LivePolicy(tmp_path/'policy.json')
    actor = OriginLease('owner', 'example', 'room', 'human', ('display',))
    with closing(sqlite3.connect(tmp_path/'db', isolation_level=None)) as db:
        writer = PolicyWriter(policy, db)
        writer.publish({'example:room': {'capabilities': {'owner': {'human': ['display']}}}},
                       expected_version=0)
        old_bytes = policy.path.read_bytes()
        policy.require(actor, 'display')
        with pytest.raises(ValueError, match='protected'):
            writer.publish({'example:room': {'sandbox': 'danger-full-access'}}, expected_version=1)
        db.execute("""CREATE TRIGGER broken_projection BEFORE INSERT ON live_policy_commits
                   WHEN new.version=2 BEGIN SELECT RAISE(ABORT,'broken projection'); END""")
        with pytest.raises(PolicyProjectionPending) as exc:
            writer.publish({}, expected_version=1)
        assert exc.value.version == 2
        assert db.execute('SELECT max(version) FROM live_policy_commits').fetchone() == (1,)
        with pytest.raises(PermissionError, match='task_capability_denied'):
            policy.require(actor, 'display')
        version_2 = policy.path.read_bytes()
        policy.path.write_bytes(old_bytes)
        with pytest.raises(PermissionError, match='task_policy_unavailable'):
            policy.require(actor, 'display')
        policy.path.write_bytes(version_2)
        db.execute('DROP TRIGGER broken_projection')
        assert writer.reconcile() == 2
        assert db.execute('SELECT max(version) FROM live_policy_commits').fetchone() == (2,)


def test_managed_fifo_does_not_mix_distinct_verified_speakers(tmp_path):
    from azimuthd.core.authority.grants.managed_actions import make_lease
    store = Store(tmp_path/'core.db')
    target = Target('example', 'room')
    session = Session('test', target, str(tmp_path), config={'public': True,
        'managed_capabilities': {'public_frontend': ['reply.final']}})
    try:
        store.put_session(session)
        def incoming(actor):
            return store.ingest(session.session_id, actor, (Part('text', text=actor),),
                                actor=actor, target=target, source_context={'actor_role': 'collaborator'})
        first, second = incoming('one'), incoming('two')
        a = store.take_box(session.session_id)
        assert [item.item_id for item in a.items] == [first]
        assert make_lease(store, session, a.turn_id).subject == 'one'
        assert store.stage_steers(a.turn_id) == ()
        store.consumed(a.turn_id, (first,))
        Egress(store).finish(a.turn_id, TurnResult(disposition='no_reply'))
        b = store.take_box(session.session_id)
        assert [item.item_id for item in b.items] == [second]
        assert make_lease(store, session, b.turn_id).subject == 'two'
    finally:
        store.close()

def test_audience_context_layers_common_and_group_at_the_same_revision(tmp_path):
    from azimuthd.core.cognition.state.memory_domain import Address, Edit, Plan, PreferenceTransaction
    domain = PreferenceTransaction(tmp_path, scopes=('common', 'group:a', 'group:b'))
    domain.commit((Plan((Edit(Address('common', 'guidance'), 'common reply'),
                         Edit(Address('group:a', 'guidance'), 'group a reply'))),),
                  expected_revision=0, reason='initial audience settings')
    assert domain.snapshot('group:a', common_scope='common')[:2] == (1, {'guidance': 'group a reply'})
    assert domain.snapshot('group:b', common_scope='common')[:2] == (1, {'guidance': 'common reply'})
    with pytest.raises(PermissionError):
        domain.snapshot('group:b', common_scope='private')
