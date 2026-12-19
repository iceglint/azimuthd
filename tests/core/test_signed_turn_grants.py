"""End-to-end ledger admission, using the real Store transaction and Surface SPI."""
from dataclasses import replace
import sqlite3

import pytest

from azimuthd.core.authority import task_authority as auth
from azimuthd.core.authority.model import TaskAuthority
from azimuthd.core.edge.http.surface_protocol import SurfaceError, SurfaceProtocol
from azimuthd.core.edge.ports.contracts import Part, Session, Target
from azimuthd.core.host.composition.ledger import Store
from azimuthd.core.storage import task_authority as ledger
from im_protocol_fixture import wire
from task_api_fixture import slack_task_host


@pytest.fixture
def core(tmp_path):
    store = Store(tmp_path / 'core.db')
    store.plugin_config = {'authority_policy': {'aliases': {'room:A': 'owner', 'surface:A': 'owner'}}}
    store.put_session(Session('s', Target('room', 'chat'), str(tmp_path), config={'access': 'semi_public'}))
    try:
        yield store
    finally:
        store.close()


def start(store, who='A', source='first'):
    session = store.session('s')
    store.ingest('s', source, (Part('text', text='payload'),), actor=who, target=session.target)
    turn = store.take_box('s')
    token = store.issue_lease('s', turn.turn_id, context={'turn_grant': {'allowed_actions': ['*']}})
    return session, turn, token


def test_native_role_bound_to_one_event_and_steer(core, tmp_path):
    import time
    from azimuthd.core.storage.turn_grants import seal_native_roles

    session = Session('group', Target('qq', '111'), str(tmp_path), config={'access': 'public'})
    core.put_session(session)

    def fact(mid):
        return seal_native_roles(core, dict(actor='7', field='qq:111', source_key=f'qq:111:{mid}',
                                            roles=['group_owner'], checked_at=time.time()))

    def ingest(mid, actor, role):
        core.ingest('group', f'qq:111:{mid}', (Part('text', text='approve'),), actor=actor,
                    target=session.target, mode='steer',
                    source_context={'source_message_id': mid, 'native_role_fact': role,
                                    'metadata': {'sender_role': 'owner', 'verified_roles': ['group_owner']}})

    ingest('10', '7', fact('10'))
    box = core.take_box('group')
    token = core.issue_lease('group', box.turn_id)
    grant = auth.grant_for(core, session, context=core.lease(token))
    assert grant.allows('qq.governance')
    assert not grant.allows('host_ops') and not grant.allows('control.model')
    assert not auth.grant_for_task(core, session, ledger.turn(core.db, 'group', box.turn_id)).allows('qq.governance')
    core.consumed(box.turn_id, [box.items[0].item_id])
    assert auth.live_grant_for(core, session, context=core.lease(token)).allows('qq.governance')
    ingest('11', '7', fact('11'))
    (steer,) = core.stage_steers(box.turn_id)
    core.consumed(box.turn_id, [steer.item_id])
    ingest('12', '7', fact('10'))
    assert not core.stage_steers(box.turn_id)
    core.interrupt(box.turn_id, [box.items[0].item_id, steer.item_id])
    for mid, actor, role in [('12', '7', None), ('13', '8', fact('13')),
                             ('14', '7', {**fact('14'), 'signature': ''}),
                             ('15', '7', {**fact('15'), 'field': 'qq:222'})]:
        if role is not None:
            ingest(mid, actor, role)
        current = core.take_box('group')
        assert not auth.grant_for(core, session, turn_id=current.turn_id).allows('qq.governance')
        core.interrupt(current.turn_id, [current.items[0].item_id])


def test_live_operation_only_contracts_the_original_lease(core):
    session, box, token = start(core)
    ctx = core.lease(token)
    signed = auth.grant_for(core, session, context=ctx)
    assert signed.allows('host_ops')
    core.plugin_config['authority_policy']['aliases'].clear()
    current = auth.live_grant_for(core, session, context=ctx)
    assert current.allows('qq.history') and not current.allows('host_ops')
    assert auth.grant_for(core, session, context=ctx) == signed
    core.interrupt(box.turn_id, [box.items[0].item_id])
    with pytest.raises(PermissionError):
        auth.live_grant_for(core, session, context=ctx)
    _, _, token = start(core, source='second')
    core.plugin_config['authority_policy']['aliases']['room:A'] = 'owner'
    assert not auth.live_grant_for(core, session, context=core.lease(token)).allows('host_ops')


def test_pointer_retry_retains_authority_without_reintroducing_trigger(core):
    session, box, _ = start(core)
    actor, full, origins = auth.prompt_facts(core, session, box.turn_id)
    assert 'Task intent: "payload"' in full
    pointer = auth.prompt_facts(core, session, box.turn_id, include_intent=False)
    assert pointer == (actor, full.partition('\nTask intent:')[0], origins)
    assert 'payload' not in pointer[1]


def test_reopen_narrow_revoke_and_history(core):
    s, box, token = start(core)
    ctx = core.lease(token)
    assert 'turn_grant' not in ctx['context']
    assert auth.grant_for(core, s, context=ctx).allows('host_ops')
    with pytest.raises(PermissionError):
        auth.grant_for(core, s)
    with pytest.raises(PermissionError):
        core.issue_lease('s', 'not-a-turn')
    with pytest.raises(PermissionError):
        auth.grant_for(core, s, context={**ctx, 'task_id': 'different'})
    core.put_session(replace(s, config={**s.config, 'turn_grant': {'allowed_actions': ['*']}}))
    assert 'turn_grant' not in core.session('s').config
    second = Store(core.path)
    try:
        assert auth.grant_for(second, s, context=ctx).allows_target('room:chat')
        auth.set_plan(core, ctx, 1, {'allowed_target_fields': []})
        assert not auth.grant_for(second, s, context=ctx).allows_target('room:chat')
        core.ingest('s', 'foreign', (Part('text', text='other'),), actor='B', target=s.target)
        assert not core.stage_steers(box.turn_id)
        core.interrupt(box.turn_id, [item.item_id for item in box.items])
        next_box = core.take_box('s')
        assert not auth.grant_for(second, s, turn_id=next_box.turn_id).allows('host_ops')
        with pytest.raises(PermissionError):
            auth.grant_for(second, s, context=ctx)
        with sqlite3.connect('file:' + core.path + '?mode=ro', uri=True) as ro:
            assert auth.historical_grant(ro, 's', box.turn_id).allows('host_ops')
            assert not auth.historical_grant(ro, 's', next_box.turn_id).allows('host_ops')
    finally:
        second.close()


def test_tamper_and_rollback(core):
    with pytest.raises(RuntimeError):
        with core.tx():
            start(core)
            raise RuntimeError('rollback')
    assert not core.db.execute('SELECT 1 FROM turn_grants').fetchone()
    _, box, token = start(core, who='B')
    core.db.execute("UPDATE leases SET context=json_set(context,'$.pid',123)")
    with pytest.raises(PermissionError, match='task_lease_invalid'):
        core.lease(token)
    core.db.execute("UPDATE turn_grants SET grant_json='{}' WHERE turn_id=?", (box.turn_id,))
    with pytest.raises(PermissionError, match='turn_grant_invalid'):
        auth.grant_for(core, core.session('s'), turn_id=box.turn_id)


def test_obligation_and_service(core):
    session = core.session('s')
    low = auth.admit_native(core, session, 'B')
    task = TaskAuthority('scheduled:1', 'room:A', 'room:chat', 'scheduled:1', determined_level='full')
    with core.tx():
        auth.capture_obligation(core, core.db, task, low)
    core.ingest('s', 'scheduled', (Part('text', text='tick'),), kind='automatic',
                source_context={'task_authority_id': task.task_id})
    box = core.take_box('s')
    assert ledger.turn(core.db, 's', box.turn_id) == task
    assert not auth.grant_for(core, session, turn_id=box.turn_id).allows('host_ops')
    core.plugin_config['services'] = {'sample': {'enabled': True}}
    service = auth.ensure_service_session(core, 'sample', session.target, session.workspace)
    with core.tx():
        auth.bind_service(core, service.session_id, 'sample')
    ctx = {'session_id': service.session_id, 'task_id': service.session_id, 'caller_service': 'sample'}
    grant = auth.grant_for(core, service, context=ctx)
    assert grant.allows('host_ops') and not grant.prompt_profile.human_authority
    core.plugin_config['services']['sample']['enabled'] = False
    with pytest.raises(PermissionError):
        auth.grant_for(core, service, context=ctx)


def test_surface_begin_refresh_and_mixed_actor(core, tmp_path):
    protocol = SurfaceProtocol(core, {'surfaces': {'web': {'trusted_owner_principal': True}}, 'owner_user_id': 'A'})
    attached = protocol.attach('web', {'harness': 'dsh', 'native_session_id': 'n',
        'surface_instance_id': 'instance', 'workspace': str(tmp_path)})
    lease = protocol.lease('web', 'instance', attached['lease_token'])
    body = dict(surface_instance_id='instance', lease_token=attached['lease_token'],
                native_turn_key='remote:1', input_principal={'kind': 'owner'})
    sid, tid, token, _ = protocol.begin('web', body, (Part('text', text='hello'),))
    session = core.session(sid)
    assert auth.grant_for(core, session, context=core.lease(token)).allows('host_ops')
    turn = core.active_turn(sid)
    message = {'id': 'next', 'parts': [{'kind': 'text', 'text': 'follow-up'}],
               'input_principal': {'kind': 'owner'}}
    with core.tx():
        new = protocol.claim_native('web', lease, turn, [message])
    with pytest.raises(PermissionError):
        core.lease(token)
    assert auth.grant_for(core, session, context=core.lease(new)).allows('host_ops')
    with pytest.raises(SurfaceError, match='surface_new_turn_required'):
        with core.tx():
            protocol.claim_native('web', lease, turn, [{**message, 'id': 'other',
                'input_principal': {'kind': 'collaborator', 'subject': 'B'}}])
    assert len(ledger.turn(core.db, sid, tid).source_message_refs) == 2


def _pre_signature_ledger(core):
    """Model pre-25 tasks and leases, without a signed snapshot or native alias."""
    with core.tx():
        core.db.execute("UPDATE task_authority SET origin_actor='owner'")
        core.db.execute("UPDATE leases SET context='{}'")
        core.db.execute("DROP TABLE turn_grants")
        core.db.execute("DROP TABLE obligation_grants")
        core.db.execute("ALTER TABLE event_subscriptions DROP COLUMN claim_task_id")
        core.db.execute("DELETE FROM cortex_schema WHERE version=25")


def test_upgrade_restores_exact_actor_and_reseals_existing_token(core):
    s, box, token = start(core)
    _pre_signature_ledger(core)
    with core.tx():
        core.db.execute("""UPDATE sessions SET data=json_set(json_remove(data,'$.config.access'),
            '$.config.semi_public',json('true'))""")
        core.db.execute("CREATE TABLE artifacts(id TEXT PRIMARY KEY, value BLOB)")
        core.db.execute("INSERT INTO artifacts VALUES('historic',x'ff11')")
    for _ in range(2):
        upgraded = Store(core.path)
        try:
            upgraded.plugin_config = core.plugin_config
            assert upgraded.session('s').config['access'] == 'semi_public'
            assert 'claim_task_id' in {r[1] for r in upgraded.db.execute('PRAGMA table_info(event_subscriptions)')}
            upgraded.db.execute('BEGIN')
            upgraded.db.execute('ALTER TABLE archived_v24_artifacts RENAME TO artifacts')
            assert upgraded.db.execute("SELECT hex(value) FROM artifacts WHERE id='historic'").fetchone()[0] == 'FF11'
            upgraded.db.rollback()
            assert ledger.turn(upgraded.db, 's', box.turn_id).origin_actor == 'room:A'
            assert auth.grant_for(upgraded, s, context=upgraded.lease(token)).allows('host_ops')
        finally:
            upgraded.close()


def test_service_disable_invalidates_running_and_historical_trigger(core):
    core.plugin_config['services'] = {'sample': {'enabled': True}}
    service = auth.ensure_service_session(core, 'sample', core.session('s').target, '/tmp')
    with core.tx():
        task = auth.bind_service(core, service.session_id, 'sample')
    core.ingest('s', 'event', (Part('text', text='service'),), kind='automatic',
                source_context={'task_authority_id': task.task_id})
    box = core.take_box('s')
    token = core.issue_lease('s', box.turn_id)
    assert auth.grant_for(core, core.session('s'), context=core.lease(token)).allows('host_ops')
    assert core.extend_lease(box.turn_id)
    core.plugin_config['services']['sample']['enabled'] = False
    assert not core.extend_lease(box.turn_id)
    with pytest.raises(PermissionError):
        core.lease(token)
    with pytest.raises(PermissionError):
        auth.grant_for(core, core.session('s'), turn_id=box.turn_id)


@pytest.mark.asyncio
@pytest.mark.parametrize('edit', ['delete', 'delete-same-root', 'delete-alias', 'disable',
                                  'replace', 'generation', 'default'])
async def test_running_binding_and_waiting_input_on_reopen(slack_task_host, wire, tmp_path, edit):
    import json
    from unittest.mock import AsyncMock
    from azimuthd.core.host.composition.worker_dispatch import Dispatcher
    from azimuthd.core.runtime.sessions.pool import WorkerPool

    root = tmp_path / 'original'
    root.mkdir()
    replacement = tmp_path / 'replacement'
    replacement.mkdir()
    channels = {}
    if edit != 'default':
        channels['C1'] = dict(workspace=str(tmp_path if edit == 'delete-same-root' else root), access='private')
    policy = None
    if edit == 'delete-alias':
        policy = {'field_aliases': {'slack:C1': 'field:work'}, 'fields': {'field:work': {'access': 'private'}}}
    url, _ = wire

    def verify(store):
        assert auth.historical_grant(store.db, sid, tid) == initial
        if edit == 'default':
            assert store.extend_lease(tid)
            assert auth.grant_for(store, session, context=store.lease(token)) == initial
            return
        with pytest.raises(PermissionError, match='inactive_field'):
            auth.grant_for(store, session, turn_id=tid)
        with pytest.raises(PermissionError, match='inactive_field'):
            store.issue_lease(sid, tid)
        with pytest.raises(PermissionError, match='inactive_field'):
            store.lease(token)
        assert not store.extend_lease(tid)
        assert not store.stage_steers(tid)

    async with slack_task_host(url, channels=channels, policy=policy) as host:
        store = host.store
        session = await host.receive('C1', '11.000001', 'first')
        sid = session.session_id
        box = store.take_box(sid)
        tid = box.turn_id
        store.consumed(tid, [item.item_id for item in box.items])
        token = store.issue_lease(sid, tid)
        initial = auth.grant_for(store, session, context=store.lease(token))
        assert initial.allows('host_ops') and store.extend_lease(tid)
        waiting = await host.receive_native('C1', '12.000001', 'follow up', thread=session.target.thread, mode='steer')
        assert store.db.execute('SELECT session_id FROM inbox WHERE item_id=?', (waiting,)).fetchone()[0] == sid
        if edit == 'disable':
            channels['C1']['enabled'] = False
        elif edit in ('replace', 'generation'):
            channels['C1']['workspace'] = str(replacement)
            if edit == 'generation':
                channels['C1'].update(workspace_generation=10, codex_home=str(replacement))
        else:
            channels.clear()
        table = store.event_route_table
        doc = json.loads(table.path.read_text())
        doc['platforms']['slack']['channels'] = channels
        table.path.write_text(json.dumps(doc))
        table.reload_if_changed()
        assert not table.last_error, table.last_error
        verify(store)

    async with slack_task_host(url, channels=channels, policy=policy) as host:
        store = host.store
        verify(store)
        if edit == 'default':
            assert [item.item_id for item in store.stage_steers(tid)] == [waiting]
            store.consumed(tid, [waiting])
            assert auth.grant_for(store, session, context=store.lease(token)).allows('host_ops')
            return
        store.interrupt(tid, [item.item_id for item in box.items])
        pool = AsyncMock(spec=WorkerPool)
        dispatcher = Dispatcher(store, pool, bindings=host.bindings)
        await dispatcher.tick()
        pool.acquire.assert_not_awaited()
        assert not dispatcher.worker_failures and not dispatcher.jobs
        assert store.take_box(sid) is None and not store.active_turn(sid)
        assert store.session(sid).workspace == session.workspace
        if edit == 'disable':
            return
        # A new native root (or a new generation of this same thread) gets
        # today's workspace, without inheriting a waiting item or an old token.
        item = await host.receive_native('C1', '13.000001', 'fresh',
                                         thread=session.target.thread if edit == 'generation' else None)
        new_sid, = store.db.execute('SELECT session_id FROM inbox WHERE item_id=?', (item,)).fetchone()
        current = store.session(new_sid)
        assert new_sid != sid and current.workspace == str(replacement if channels else tmp_path)
        new = store.take_box(new_sid)
        assert [i.item_id for i in new.items] == [item]
        assert auth.grant_for(store, current, turn_id=new.turn_id).allows('host_ops')
        with pytest.raises(PermissionError):
            store.lease(token)


@pytest.mark.asyncio
async def test_host_channel_dispatch_uses_only_the_current_generation(slack_task_host, wire, tmp_path):
    import json
    from dataclasses import asdict
    from azimuthd.core.custody.outbox import Egress

    target = Target('slack', 'C1')
    other = Target('slack', 'C2')
    after = tmp_path / 'current'
    after.mkdir()
    channels = {c: dict(workspace=str(tmp_path), access='private') for c in ('C1', 'C2')}
    async with slack_task_host(wire[0], channels=channels) as host:
        store = host.store
        old = host.bindings.resolve(target)
        parts = (Part('text', text='open the task'),)
        store.ingest(old.session_id, 'before', parts, actor='U1', target=target)
        turn = store.take_box(old.session_id)
        token = store.issue_lease(old.session_id, turn.turn_id)
        table = store.event_route_table
        doc = json.loads(table.path.read_text())
        doc['platforms']['slack']['channels']['C1'].update(
            workspace_generation=21, workspace=str(after), codex_home=str(after))
        table.path.write_text(json.dumps(doc))
        binding = {'target': asdict(target), 'workspace': str(after)}

        def send(key, address=target, **updates):
            request = dict(destination='new_thread', channel_binding=binding)
            return Egress(store).send(old.session_id, key, address, parts,
                                      mode='c2c', request={**request, **updates})

        with pytest.raises(PermissionError):
            send('no-current-root')
        current = host.bindings.resolve(target)
        assert current.session_id != old.session_id and current.workspace == str(after)
        with pytest.raises(PermissionError):
            store.lease(token)
        for key, options in [('old-token', dict(source_turn_id=turn.turn_id)),
                             ('foreign', dict(address=other)),
                             ('wrong-address', dict(channel_binding={**binding, 'target': asdict(other)})),
                             ('old-workspace', dict(channel_binding={**binding, 'workspace': old.workspace})),
                             ('forged', dict(c2c_provenance='owner'))]:
            with pytest.raises(PermissionError):
                send(key, **options)
        assert not store.db.execute('SELECT 1 FROM deliveries').fetchone()
        did = send('native')
        assert store.delivery(did)['source_session'] == current.session_id
        while await host.delivery.once():
            pass
        result = store.delivery(did)
        assert result['state'] == 'delivered' and result['target_item'], result['error']
        child = store.session(json.loads(result['request'])['target_session'])
        assert child.workspace == str(after)
        assert child.config['c2c_parent_session_id'] == current.session_id
        assert store.take_box(child.session_id).items[0].item_id == result['target_item']
        assert store.session(old.session_id).workspace == old.workspace


def test_service_revoked_while_waiting_does_not_block_user(core):
    core.plugin_config['services'] = {'sample': {'enabled': True}}
    service = auth.ensure_service_session(core, 'sample', core.session('s').target, '/tmp')
    with core.tx():
        task = auth.bind_service(core, service.session_id, 'sample')
    core.ingest('s', 'delayed', (Part('text', text='service'),), kind='automatic',
                source_context={'task_authority_id': task.task_id})
    core.plugin_config['services']['sample']['enabled'] = False
    _, box, _ = start(core)
    assert [item.actor for item in box.items] == ['A']
    assert core.db.execute("SELECT state FROM inbox WHERE source_key='delayed'").fetchone()[0] == 'interrupted'


@pytest.mark.parametrize('who,restricted,merged', [('A', False, True), ('B', False, False), ('A', True, False)])
def test_transfer_steer_only_same_person_and_same_ceiling(core, who, restricted, merged):
    from azimuthd.core.runtime.sessions.input_transfer import commit
    target, box, _ = start(core)
    source = replace(target, session_id='from')
    core.put_session(source)
    item_id = core.ingest('from', 'second', (Part('text', text='transfer'),), actor=who, target=target.target)
    source_box = core.take_box('from')
    core.consumed(source_box.turn_id, [item_id])
    if restricted:
        ctx = core.lease(core.issue_lease('from', source_box.turn_id))
        auth.set_plan(core, ctx, 1, {'allowed_target_fields': []})
    with core.tx():
        row = core.db.execute('SELECT * FROM inbox WHERE item_id=?', (item_id,)).fetchone()
        commit(core, row, source, target, {'request_key': 'move'}, parts=row['parts'], identity={})
    staged = core.stage_steers(box.turn_id)
    assert bool(staged) is merged
    if not merged:
        assert core.db.execute("SELECT state FROM inbox WHERE source_key='second' AND session_id='s'").fetchone()[0] == 'queued'


def _routed_worker(core, tmp_path, case='same'):
    from azimuthd.core.authority.grant import DefaultPersonalCompiler
    from route_test_support import install_routes

    # Both rooms permit the dispatch and share a workspace. Only an explicit
    # logical field alias makes the worker's own reply the same local action.
    aliases = {'qq:12': 'field:work', 'slack:C': 'field:other' if case == 'other' else 'field:work'}
    if case == 'limited':
        class Restricted(DefaultPersonalCompiler):
            def compile(self, principal, field, audience, context):
                grant = super().compile(principal, field, audience, context)
                if field != 'qq:12':
                    return grant
                return replace(grant, send_limits=[
                    dict(field=field, mode='display', address='channel'),
                    dict(field='slack:C', mode='c2c', address='thread', key_prefix='work:'),
                ])

        core.policy_compiler = Restricted()
    core.plugin_config = {'authority_policy': {
        'field_aliases': aliases,
        'fields': {key: {'access': 'semi_public'} for key in aliases.values()},
        'rules': [{'user': 'qq:21', 'field': key, 'level': 'member'} for key in set(aliases.values())],
    }}
    cfg = {'access': 'semi_public', 'exposure': {'allowed_c2c_fields': list(aliases)}}
    route = dict(cfg, workspace=str(tmp_path))
    install_routes(core, tmp_path, qq={'12': route}, slack={'C': route})
    source = Session('router', Target('qq', '12'), str(tmp_path), config=cfg)
    worker = Session('worker', Target('slack', 'C', '100.000001'), str(tmp_path), config=cfg)
    core.put_session(source)
    core.put_session(worker)
    parts = (Part('text', text='run'),)
    first = core.ingest('router', 'request', parts, actor='21', target=source.target)
    box = core.take_box('router')
    core.consumed(box.turn_id, [first])
    before = auth.grant_for(core, source, turn_id=box.turn_id)
    assert before.allows('display', 'qq:12') and not before.allows('display', 'slack:C')
    return worker, box.turn_id


@pytest.mark.asyncio
@pytest.mark.parametrize('case', ['same', 'other', 'limited'])
async def test_c2c_local_reply_tracks_field_and_steer(core, tmp_path, case):
    from azimuthd.core.custody.outbox import Delivery, Egress
    from azimuthd.core.exposure.delivery_text import display_target_allowed
    from test_d2_authority import DummySurface

    worker, origin = _routed_worker(core, tmp_path, case)
    delivery = Delivery(core, {'slack': DummySurface()})

    async def dispatch(key):
        parts = (Part('text', text='run'),)
        did = Egress(core).send('router', 'work:' + key, worker.target, parts, mode='c2c',
                                request={'source_turn_id': origin, 'target_session': 'worker',
                                         'original_parts': [{'kind': 'text', 'text': 'run'}]})
        assert await delivery.once()
        row = core.delivery(did)
        assert row['state'] == 'delivered', row['error']
        return row['target_item']

    received = await dispatch('dispatch')
    turn = core.take_box('worker')
    core.consumed(turn.turn_id, [received])
    signed = auth.grant_for(core, worker, turn_id=turn.turn_id)
    assert display_target_allowed(signed, worker.target, worker.target) is (case == 'same')
    if case == 'limited':
        assert signed.allows_text_send('slack:C', 'c2c', 'thread', 'work:next')
        assert not signed.allows_text_send('slack:C', 'c2c', 'thread', 'other:next')
        assert not signed.allows_text_send('slack:C', 'display', 'thread', 'work:next')
    assert not display_target_allowed(signed, worker.target, replace(worker.target, thread='100.000002'))
    assert not signed.allows('host_ops') and not signed.allows('cross_session')
    follow = await dispatch('follow')
    assert [item.item_id for item in core.stage_steers(turn.turn_id)] == [follow]


@pytest.fixture
async def slack_wire(wire):
    from azimuthd.surfaces.slack.transport.provider import SlackHTTP, SlackProvider
    url, state = wire
    provider = SlackProvider(SlackHTTP(base_url=url))
    try:
        yield provider, state
    finally:
        await provider.close()


@pytest.mark.asyncio
@pytest.mark.parametrize('change', ['disable', 'delete'])
async def test_inactive_receipt_never_becomes_worker_input(core, tmp_path, change, slack_wire):
    import httpx
    import json
    from azimuthd.core.custody.outbox import Delivery, Egress
    from azimuthd.core.host.composition.message_app import create_app
    from azimuthd.core.host.composition.worker_dispatch import Dispatcher

    worker, origin = _routed_worker(core, tmp_path)
    table = core.event_route_table
    original = table.path.read_text()
    slack, state = slack_wire
    state['slack_parents'] = [dict(channel='C', ts=worker.target.thread, text='original thread')]
    delivery = Delivery(core, {'slack': slack})
    app = create_app(core, delivery, route_table=table, service_config=core.plugin_config, run_delivery=False)

    def dispatch(key):
        return Egress(core).send('router', key, worker.target, (Part('text', text=key),), mode='c2c',
                                 request={'source_turn_id': origin, 'target_session': 'worker'})

    initial = dispatch('active')
    assert await delivery.once()
    turn = core.take_box('worker')
    core.consumed(turn.turn_id, [core.delivery(initial)['target_item']])
    token = core.issue_lease('worker', turn.turn_id)
    did = dispatch('custody-only')
    doc = json.loads(original)
    channels = doc['platforms']['slack']['channels']
    if change == 'disable':
        channels['C']['enabled'] = False
    else:
        del channels['C']
    table.path.write_text(json.dumps(doc))
    assert await delivery.once()
    result = core.delivery(did)
    assert result['state'] == 'delivered', result['error']
    assert not state['slack']
    item = result['target_item']
    row = core.db.execute('SELECT * FROM inbox WHERE item_id=?', (item,)).fetchone()
    assert row['session_id'] == 'worker' and row['turn_id'] is None
    assert (row['state'], row['disposition']) == ('interrupted', 'route_inactive')
    assert 'custody-only' in row['parts']
    assert auth.incoming_task(core, row) is None
    assert not core.stage_steers(turn.turn_id)
    with pytest.raises(SurfaceError, match='inbox_item_unavailable'):
        SurfaceProtocol(core, {}).claim('worker', turn.turn_id, [item])
    core.interrupt(turn.turn_id, [core.delivery(initial)['target_item']])
    assert 'worker' not in Dispatcher(core, None)._pending_sessions()[0]
    assert core.take_box('worker') is None
    table.path.write_text(original)
    fresh = core.ingest('worker', 'fresh', (Part('text', text='new request'),),
                        actor='U3', target=worker.target)
    next_box = core.take_box('worker')
    assert [i.item_id for i in next_box.items] == [fresh]
    assert ledger.turn(core.db, 'worker', next_box.turn_id).origin_actor == 'slack:U3'
    with pytest.raises(PermissionError, match='task_lease_inactive'):
        core.lease(token)
    core.consumed(next_box.turn_id, [fresh])
    state['slack'].append(dict(channel='C', ts='101.000001', thread_ts=worker.target.thread,
                               user='U3', text='new request'))
    headers = {'X-Azimuth-Task': core.issue_lease('worker', next_box.turn_id)}
    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url='http://worker') as api:
        response = await api.get('/v1/history', params={'view': 'raw'}, headers=headers)
        # The wire fixture treats any bounded GET as a single message lookup.
        # Read each expected native message by its own timestamp as well.
        for ts, text in [(worker.target.thread, 'original thread'), ('101.000001', 'new request')]:
            point = await api.get('/v1/history', params={'view': 'raw', 'message_id': ts}, headers=headers)
            assert point.status_code == 200, point.text
            assert [entry['text'] for entry in point.json()['messages']] == [text]
    assert response.status_code == 200, response.text
    assert 'custody-only' not in response.text
    assert response.json()['messages'][0]['text'] == 'original thread'


@pytest.mark.asyncio
async def test_unconsumable_first_delivery_cannot_create_a_parent(core, tmp_path):
    import json
    from azimuthd.core.custody.outbox import Delivery, Egress
    from azimuthd.core.runtime.sessions.resources import resolve_c2c_parent_session
    from test_d2_authority import DummySurface
    from route_test_support import private_rooms

    source = Session('peer', Target('slack', 'C1', '1.1'), str(tmp_path))
    dest = Session('new', Target('slack', 'C2', '2.2'), str(tmp_path))
    table = private_rooms(core, tmp_path, source, dest)
    parts = (Part('text', text='note'),)
    core.ingest('peer', 'dispatch', parts, actor='OWNER')
    sender = core.take_box('peer')
    did = Egress(core).send('peer', 'before-disable', dest.target, parts, mode='c2c',
                            request={'source_turn_id': sender.turn_id, 'target_session': 'new'})
    original = table.path.read_text()
    doc = json.loads(original)
    doc['platforms']['slack']['channels']['C2']['enabled'] = False
    table.path.write_text(json.dumps(doc))
    assert await Delivery(core, {'slack': DummySurface()}).once()
    result = core.delivery(did)
    assert result['state'] == 'delivered' and result['target_item'], result['error']
    table.path.write_text(original)
    first = core.ingest('new', 'opening', parts, actor='OWNER')
    box = core.take_box('new')
    assert [item.item_id for item in box.items] == [first]
    assert resolve_c2c_parent_session(core, 'new', box.turn_id) is None


@pytest.mark.asyncio
async def test_parent_alert_between_turns_is_post_only(core, tmp_path):
    import json
    from azimuthd.core.custody.outbox import Delivery
    from azimuthd.core.runtime.sessions.resources import notify_parent_c2c_event
    from route_test_support import install_routes
    from test_d2_authority import DummySurface

    install_routes(core, tmp_path, slack={name: {'workspace': str(tmp_path), 'access': 'private'}
                                          for name in ('P', 'C', 'other')})
    parent = Session('parent', Target('slack', 'P', '1.1'), str(tmp_path))
    child = Session('child', Target('slack', 'C', '2.2'), str(tmp_path),
                    config={'c2c_parent_session_id': 'parent'})
    core.put_session(parent)
    core.put_session(child)

    def alert(key, turn_id=None):
        return notify_parent_c2c_event(core, child, turn_id=turn_id, event_kind='child_tool_oom',
                                       request_key=key, text='synthetic counter')

    core.ingest('child', 'member', (Part('text', text='restricted'),), actor='U2')
    turn = core.take_box('child')
    assert alert('denied', turn.turn_id) is None
    core.interrupt(turn.turn_id, [turn.items[0].item_id])
    core.put_session(Session('stranger', Target('slack', 'other', '1.1'), str(tmp_path)))
    core.ingest('child', 'fake', (Part('text', text='not a coordinator'),), kind='c2c',
                source_context={'source_session': 'stranger'})
    did = alert('idle')
    assert did and alert('idle') == did
    request = json.loads(core.delivery(did)['request'])
    assert request['target_session'] == 'parent' and 'source_turn_id' not in request
    source = auth.outgoing_task(core, 'child', request)
    grant = auth.grant_for_task(core, child, source)
    assert source.origin_actor == 'local:automation'
    assert grant.target_fields == {'slack:P'} and grant.allowed_actions == {'c2c_send'}
    assert not grant.prompt_profile.human_authority
    wire = DummySurface()
    assert await Delivery(core, {'slack': wire}).once()
    assert core.delivery(did)['state'] == 'delivered'
    assert core.take_box('stranger') is None
    box = core.take_box('parent')
    received = auth.grant_for(core, parent, turn_id=box.turn_id)
    assert not received.allows('host_ops') and not received.allows('c2c_send')
    core.put_session(replace(parent, config={'access': 'semi_public'}))
    assert alert('private-only') is None
    assert core.db.execute('SELECT count(*) FROM deliveries').fetchone()[0] == 1


def test_asset_quota_and_lease_accounting(core, tmp_path):
    from azimuthd.core.authority.assets import AssetService
    from azimuthd.core.authority.grants.files.authority import MediaAuthority
    from azimuthd.core.authority.grants.files.media_transport import MediaBoundary, media_boundary
    from azimuthd.core.edge.ports.contracts import CortexError
    from azimuthd.core.runtime.sessions.transfers import reserve_delivery, record_media
    session, box, token = start(core)
    source = tmp_path / 'sample'
    source.write_bytes(b'abc')
    session = replace(session, config={'transfer_limit_bytes': 5})
    ctx = core.lease(token)
    grant = auth.grant_for(core, session, context=ctx)
    assets = AssetService.from_config({'asset_catalogs': {'photos': str(tmp_path)}})
    marker = media_boundary.set(MediaBoundary(MediaAuthority(tmp_path), assets, grant, 'room:chat'))
    try:
        request = {'request': '{"source_turn_id":"' + box.turn_id + '"}', 'delivery_id': 'probe'}
        part = Part('file', path='asset://photos/sample')
        assert reserve_delivery(core, session, request, [part]) == [3]
        record_media(core, ctx, session, {'parts': [{'kind': 'file', 'path': str(source)}]})
        assert core.lease(token)['context']['transfer_inputs'][str(source)] == 3
        with pytest.raises(CortexError) as exceeded:
            reserve_delivery(core, session, request, [part])
        assert exceeded.value.code == 'task_transfer_limit'
        for _ in range(2):
            record_media(core, ctx, session, {}, logical={'asset://photos/other@v1': 2})
        assert sum(core.lease(token)['context']['transfer_inputs'].values()) == 5
        with pytest.raises(CortexError):
            record_media(core, ctx, session, {}, logical={'asset://photos/other@v2': 2})
    finally:
        media_boundary.reset(marker)


@pytest.mark.asyncio
async def test_direct_service_dispatch_keeps_authenticated_actor_without_outbox(core, tmp_path):
    import httpx
    from azimuthd.core.custody.outbox import Delivery
    from azimuthd.core.host.composition.message_app import create_app
    from azimuthd.core.host.composition.route_bindings import StoredBindings

    session = Session('direct', Target('slack', 'C1'), str(tmp_path))
    core.put_session(session)
    config = {'services': {'notifier': {'credential': 'fixture-only',
              'default_target': {'platform': 'slack', 'channel': 'C1'}}}}
    app = create_app(core, Delivery(core, {}), run_delivery=False,
                     session_bindings=StoredBindings(core), service_config=config)
    transport = httpx.ASGITransport(app=app, client=('127.0.0.1', 12345))
    async with httpx.AsyncClient(transport=transport, base_url='http://core') as client:
        res = await client.post('/v1/service/sessions/dispatch', headers={'X-Azimuth-Service': 'fixture-only'},
            json={'request_key': 'direct:1', 'session_id': session.session_id,
                  'parts': [{'kind': 'text', 'text': 'background'}]})
        assert res.status_code == 202, res.text
    box = core.take_box(session.session_id)
    assert not box.items[0].source_context.get('delivery_id')
    grant = auth.grant_for(core, session, turn_id=box.turn_id)
    assert grant.prompt_profile.actor == 'service:notifier'
    assert not grant.prompt_profile.human_authority


@pytest.mark.asyncio
async def test_remote_http_claim_and_reconcile(core, tmp_path):
    import httpx
    from azimuthd.core.custody.outbox import Delivery
    from azimuthd.core.host.composition.message_app import create_app
    credential = tmp_path / 'surface.token'
    credential.write_text('local-test')
    credential.chmod(0o600)
    config = {'state_dir': str(tmp_path), 'owner_user_id': 'A',
              'surfaces': {'web': {'trusted_owner_principal': True}}}
    core.plugin_config = {}
    app = create_app(core, Delivery(core, {}), service_config=config, run_delivery=False)
    transport = httpx.ASGITransport(app=app, client=('127.0.0.1', 12345))
    async with httpx.AsyncClient(transport=transport, base_url='http://core',
            headers={'X-Azimuth-Surface': 'local-test'}) as client:
        url = '/v1/surfaces/web'
        res = await client.post(url + '/attach', json={'harness': 'dsh', 'native_session_id': 'test',
            'surface_instance_id': 'i', 'workspace': str(tmp_path)})
        assert res.status_code == 200, res.text
        proof = {'surface_instance_id': 'i', 'lease_token': res.json()['lease_token']}
        res = await client.post(url + '/turns/begin', json={**proof, 'native_turn_key': 'turn',
            'input_principal': {'kind': 'owner'}, 'native_input': [{'kind': 'text', 'text': 'original'}]})
        assert res.status_code == 200, res.text
        start = res.json()
        s = core.session(start['session_id'])
        assert auth.grant_for(core, s, context=core.lease(start['task_token'])).allows('host_ops')
        msg = {'id': '1', 'parts': [{'kind': 'text', 'text': 'follow-up'}], 'input_principal': {'kind': 'owner'}}
        claim = url + '/turns/' + start['turn_id'] + '/claim'
        res = await client.post(claim, json={**proof, 'native_messages': [msg]})
        assert res.status_code == 200, res.text
        renewed = res.json()['task_token']
        with pytest.raises(PermissionError):
            core.lease(start['task_token'])
        other = {**msg, 'id': '2', 'input_principal': {'kind': 'collaborator', 'subject': 'B'}}
        res = await client.post(claim, json={**proof, 'native_messages': [other]})
        assert res.status_code == 409 and res.json()['detail']['code'] == 'surface_new_turn_required'
        res = await client.post(url + '/reconcile', json={'surface_instance_id': 'i', 'sessions': [
            {**proof, 'native_session_id': 'test', 'live_turn_key': 'turn', 'native_messages': [msg]}]})
        assert res.status_code == 200, res.text
        with pytest.raises(PermissionError):
            core.lease(renewed)
        current = core.lease(res.json()['sessions'][0]['task_token'])
        assert auth.grant_for(core, s, context=current).allows('host_ops')


@pytest.fixture(params=[False, True], ids=['default-private', 'shared'])
async def return_job(core, tmp_path, request):
    from azimuthd.core.custody.outbox import Delivery, Egress
    from route_test_support import install_routes
    from test_d2_authority import DummySurface

    shared = request.param
    core.plugin_config = {'authority_policy': {'aliases': {'slack:A': 'owner'}}}
    writer = Session('writer', Target('slack', 'R', '10.000001'), str(tmp_path),
                     config={'access': 'semi_public' if shared else 'private'})
    worker = Session('worker', Target('slack', 'W', '11.000001'), str(tmp_path))
    routes = {name: dict(workspace=worker.workspace, access='private') for name in ('W', 'OTHER')}
    if shared:
        routes['R'] = dict(workspace=writer.workspace, access='semi_public',
                           exposure={'allowed_c2c_fields': ['slack:W']})
    install_routes(core, tmp_path, slack=routes)
    core.put_session(writer)
    core.put_session(worker)
    parts = (Part('text', text='run'),)
    item = core.ingest('writer', 'slack:R:10.000001', parts, actor='A', target=writer.target)
    origin = core.take_box('writer')
    core.consumed(origin.turn_id, [item])
    surface = DummySurface()
    delivery = Delivery(core, {'slack': surface})
    egress = Egress(core)

    async def send(sender, key, recipient):
        did = egress.send(sender.session_id, key, recipient.target, (Part('text', text=key),), mode='c2c',
                          request={'source_turn_id': sender.turn_id, 'target_session': recipient.session_id})
        assert await delivery.once()
        row = core.delivery(did)
        assert row['state'] == 'delivered', row['error']
        return did, row['target_item']

    did, initial = await send(origin, 'work', worker)
    job = core.take_box('worker')
    core.consumed(job.turn_id, [initial])
    return origin, job, did, send, surface


@pytest.mark.asyncio
async def test_signed_return_edge_tracks_the_original_writer(core, return_job):
    from azimuthd.core.custody.outbox import Egress
    from azimuthd.core.edge.ports.contracts import TurnResult
    from azimuthd.core.exposure.delivery_text import display_target_allowed

    origin, job, did, send, surface = return_job
    writer, worker = core.session('writer'), core.session('worker')
    shared = writer.config['access'] == 'semi_public'
    task = ledger.turn(core.db, 'writer', origin.turn_id)
    if not shared:
        assert not auth.grant_for_task(core, worker, task).allows('c2c_send', 'slack:R')
    signed = auth.grant_for(core, worker, turn_id=job.turn_id)
    assert signed.return_edges == {did}
    assert signed.allows('c2c_send', 'slack:R')
    assert not signed.allows('cross_session', 'slack:R')
    assert not signed.allows('display', 'slack:R')
    assert signed.allows('display', 'slack:W')
    if shared:
        assert not signed.allows('c2c_send', 'slack:OTHER')
    check = auth.check_c2c_address
    args = core, worker, job.turn_id
    assert check(*args, writer.target, recipient=writer) is shared
    sibling = replace(writer.target, thread='10.000002')
    for other in ({'recipient': replace(writer, session_id='sibling')},
                  {'requested_target': sibling}, {'new_thread': True}):
        with pytest.raises(PermissionError):
            check(*args, writer.target, **other)
    with pytest.raises(PermissionError):
        check(*args, sibling)
    core.put_session(replace(writer, target=sibling))
    with pytest.raises(PermissionError):
        check(*args, writer.target)
    core.put_session(writer)

    # Additional instructions from the same turn have a new delivery ID but
    # exactly the same address restriction. They should steer the live worker.
    another, follow = await send(origin, 'follow', worker)
    assert another != did
    assert [item.item_id for item in core.stage_steers(job.turn_id)] == [follow]
    core.consumed(job.turn_id, [follow])
    assert auth.grant_for(core, worker, turn_id=job.turn_id) == signed
    with pytest.raises(PermissionError):
        check(*args, sibling)

    surface.sent.clear()
    _, result = await send(job, 'ready', writer)
    if shared:
        assert not surface.sent
    Egress(core).finish(origin.turn_id, TurnResult(disposition='no_reply'))
    response = core.take_box('writer')
    assert [item.item_id for item in response.items] == [result]
    assert response.items[0].parts[-1].text == 'ready'
    reply = auth.grant_for(core, writer, turn_id=response.turn_id)
    assert not reply.return_edges
    assert display_target_allowed(reply, writer.target, writer.target)
    assert not display_target_allowed(reply, writer.target, sibling)


@pytest.mark.asyncio
async def test_new_address_is_not_an_equivalent_steer(core, return_job):
    origin, job, _, send, _ = return_job
    writer = core.session('writer')
    core.put_session(replace(writer, target=replace(writer.target, thread='10.000002')))
    _, follow = await send(origin, 'rebound', core.session('worker'))
    core.put_session(writer)
    assert not core.stage_steers(job.turn_id)
    assert core.db.execute('SELECT state FROM inbox WHERE item_id=?', (follow,)).fetchone()[0] == 'queued'


def test_revoked_worker_cannot_block_the_writers_scope_reduction(core, return_job):
    import json
    origin, job, _, _, _ = return_job
    writer = core.session('writer')
    ctx = core.lease(core.issue_lease('writer', origin.turn_id))
    token = core.issue_lease('worker', job.turn_id)
    before = auth.historical_grant(core.db, 'worker', job.turn_id)
    table = core.event_route_table
    original = table.path.read_text()
    doc = json.loads(original)
    del doc['platforms']['slack']['channels']['W']
    table.path.write_text(json.dumps(doc))
    with pytest.raises(PermissionError, match='inactive_field'):
        auth.grant_for(core, core.session('worker'), turn_id=job.turn_id)
    revised = auth.set_plan(core, ctx, 1, {'allowed_target_fields': ['slack:R']})
    assert revised.revision == 2
    assert not auth.grant_for(core, writer, context=ctx).allows('c2c_send', 'slack:W')
    table.path.write_text(original)
    assert auth.historical_grant(core.db, 'worker', job.turn_id) == before
    with pytest.raises(PermissionError):
        core.lease(token)
    with pytest.raises(PermissionError):
        auth.grant_for(core, core.session('worker'), turn_id=job.turn_id)


@pytest.mark.asyncio
async def test_waiting_return_from_retired_sender_does_not_block_native_input(core, return_job):
    import json
    origin, job, _, send, _ = return_job
    writer = core.session('writer')
    _, item = await send(job, 'received', writer)
    table = core.event_route_table
    doc = json.loads(table.path.read_text())
    del doc['platforms']['slack']['channels']['W']
    table.path.write_text(json.dumps(doc))
    assert not core.stage_steers(origin.turn_id)
    core.interrupt(origin.turn_id, [i.item_id for i in origin.items])
    fresh = core.ingest('writer', 'new', (Part('text', text='new work'),), actor='A', target=writer.target)
    box = core.take_box('writer')
    assert [i.item_id for i in box.items] == [fresh]
    row = core.db.execute('SELECT * FROM inbox WHERE item_id=?', (item,)).fetchone()
    assert row['turn_id'] is None and row['state'] == 'interrupted' and 'received' in row['parts']


@pytest.mark.asyncio
@pytest.mark.parametrize('kind', ['active', 'passive', 'local'])
async def test_removed_source_is_not_replayed_on_a_later_wake(core, tmp_path, kind):
    import json
    from azimuthd.core.custody.outbox import Delivery, Egress
    from azimuthd.core.edge.ports.contracts import TurnResult
    from azimuthd.core.runtime.sessions.resources import resolve_c2c_parent_session
    from route_test_support import install_routes
    from test_d2_authority import DummySurface

    core.plugin_config = {'slack_owner_user_id': 'U1'}
    install_routes(core, tmp_path, slack={c: dict(workspace=str(tmp_path), access='private') for c in ('S', 'T')})
    for sid in ('S', 'T'):
        core.put_session(Session(sid, Target('slack', sid, '11.000001'), str(tmp_path)))
    parts = (Part('text', text='background'),)
    target = core.session('T').target
    request = {'target_session': 'T'}
    if kind != 'local':
        seed = core.ingest('S', 'seed', parts, actor='U1', target=core.session('S').target)
        turn = core.take_box('S')
        core.consumed(turn.turn_id, [seed])
        request['source_turn_id'] = turn.turn_id
    if kind == 'passive':
        request['wake'] = 'next_turn'
    egress = Egress(core)
    did = egress.send('S', 'pending', target, parts, mode='c2c', request=request)
    delivery = Delivery(core, {'slack': DummySurface()})
    assert await delivery.once()
    receipt = core.delivery(did)
    assert receipt['state'] == 'delivered', receipt['error']
    item = receipt['target_item']
    path = core.event_route_table.path
    original = path.read_text()
    doc = json.loads(original)
    del doc['platforms']['slack']['channels']['S']
    path.write_text(json.dumps(doc))
    for key in ('removed', 'restored'):
        if key == 'restored':
            path.write_text(original)
        fresh = core.ingest('T', key, (Part('text', text=key),), actor='U1', target=target)
        box = core.take_box('T')
        assert [i.item_id for i in box.items] == [fresh], key
        core.consumed(box.turn_id, [fresh])
        egress.finish(box.turn_id, TurnResult(disposition='no_reply'))
    row = core.db.execute('SELECT * FROM inbox WHERE item_id=?', (item,)).fetchone()
    assert (row['state'], row['disposition'], row['turn_id']) == ('interrupted', 'source_inactive', None)
    assert 'background' in row['parts']
    assert auth.incoming_task(core, row) is None
    assert resolve_c2c_parent_session(core, 'T', box.turn_id) is None
    parent = Session('P', Target('slack', 'T', '10.000001'), str(tmp_path))
    core.put_session(parent)
    core.put_session(replace(core.session('T'), config={'c2c_parent_session_id': 'P'}))
    assert resolve_c2c_parent_session(core, 'T', box.turn_id).session_id == 'P'


def test_return_after_scope_revision(core, return_job):
    origin, job, did, _, _ = return_job
    writer, worker = core.session('writer'), core.session('worker')
    ctx = core.lease(core.issue_lease('writer', origin.turn_id))
    shared = writer.config['access'] == 'semi_public'
    fields = ['slack:W'] if shared else ['slack:W', 'slack:R']
    auth.set_plan(core, ctx, 1, {'allowed_target_fields': fields})
    revised = auth.grant_for(core, worker, turn_id=job.turn_id)
    assert revised.return_edges == {did} and not revised.allows_target('slack:OTHER')
    if shared:
        assert not revised.allows_target('slack:R')
        with pytest.raises(PermissionError):
            auth.check_c2c_address(core, worker, job.turn_id, writer.target)
    else:
        assert revised.allows('c2c_send', 'slack:R')
        assert not auth.check_c2c_address(core, worker, job.turn_id, writer.target)


@pytest.mark.asyncio
@pytest.mark.parametrize('returned', [False, True], ids=['worker', 'writer'])
async def test_upgrade_reseals_active_dispatch_with_return_restrictions(core, return_job, returned):
    from contextlib import closing
    from azimuthd.core.custody.outbox import Egress
    from azimuthd.core.edge.ports.contracts import TurnResult

    origin, job, did, send, _ = return_job
    finish = Egress(core).finish
    finish(origin.turn_id, TurnResult(disposition='no_reply'))
    if returned:
        _, item = await send(job, 'ready', core.session('writer'))
        finish(job.turn_id, TurnResult(disposition='no_reply'))
        job = core.take_box('writer')
        core.consumed(job.turn_id, [item])
    token = core.issue_lease(job.session_id, job.turn_id)
    before = auth.grant_for(core, core.session(job.session_id), turn_id=job.turn_id)
    _pre_signature_ledger(core)
    with closing(Store(core.path)) as upgraded:
        upgraded.plugin_config = core.plugin_config
        upgraded.event_route_table = core.event_route_table
        current = upgraded.session(job.session_id)
        signed = auth.grant_for(upgraded, current, context=upgraded.lease(token))
        assert signed == before
        if returned:
            assert signed.allows('display', 'slack:R') and not signed.allows('cross_session', 'slack:R')
            return
        assert signed.return_edges == {did}
        writer = upgraded.session('writer')
        assert auth.check_c2c_address(upgraded, current, job.turn_id, writer.target) is (
            writer.config['access'] == 'semi_public')


def test_upgrade_cannot_replace_a_mismatched_delivery_with_a_workspace_grant(core, return_job):
    from contextlib import closing

    _, job, did, _, _ = return_job
    token = core.issue_lease('worker', job.turn_id)
    _pre_signature_ledger(core)
    with core.tx():
        core.db.execute("""UPDATE inbox SET source_context=json_set(source_context,'$.task_authority_id','other')
            WHERE item_id=(SELECT target_item FROM deliveries WHERE delivery_id=?)""", (did,))
    with closing(Store(core.path)) as upgraded:
        upgraded.plugin_config = core.plugin_config
        upgraded.event_route_table = core.event_route_table
        with pytest.raises(PermissionError, match='turn_binding_mismatch'):
            upgraded.lease(token)
        assert upgraded.db.execute('SELECT revision FROM turn_grants WHERE turn_id=?',
                                   (job.turn_id,)).fetchone()[0] == 0


@pytest.mark.asyncio
@pytest.mark.parametrize('state,delivery_state,context_id,needed', [
    ('queued', 'delivered', True, True),
    ('buffered', 'delivered', False, True),
    ('processing', 'delivered', False, True),
    ('unknown', 'failed', True, False),
    ('consumed', 'delivery_failed', True, True),
    ('consumed', 'failed', True, False),
])
async def test_upgrade_keeps_finished_same_task_ancestors_of_live_returns(
        core, return_job, state, delivery_state, context_id, needed):
    from contextlib import closing
    from azimuthd.core.custody.outbox import Egress
    from azimuthd.core.edge.ports.contracts import TurnResult

    origin, job, _, send, _ = return_job
    finish = Egress(core).finish
    finish(origin.turn_id, TurnResult(disposition='no_reply'))
    returned, item = await send(job, 'migration-return', core.session('writer'))
    finish(job.turn_id, TurnResult(disposition='no_reply'))
    _pre_signature_ledger(core)
    with core.tx():
        core.db.execute('UPDATE inbox SET state=? WHERE item_id=?', (state, item))
        core.db.execute('UPDATE deliveries SET state=? WHERE delivery_id=?', (delivery_state, returned))
        if not context_id:
            core.db.execute("UPDATE inbox SET source_context=json_remove(source_context,'$.delivery_id') WHERE item_id=?", (item,))
    with closing(Store(core.path)) as upgraded:
        restored = {row[0] for row in upgraded.db.execute('SELECT turn_id FROM turn_grants')}
        assert restored == ({origin.turn_id, job.turn_id} if needed else set())
