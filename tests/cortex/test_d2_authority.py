"""Regression through durable admission, Task API, Outbox and native Owner reply."""
import asyncio
from dataclasses import asdict

import httpx
import pytest

from azimuthd.core.actor_trust import classify_c2c_provenance_detail, turn_lineage
from azimuthd.core.api import create_app
from azimuthd.core.approvals import ApprovalBroker, receive_reply
from azimuthd.core.contracts import Part, Session, Target, TurnResult
from azimuthd.core.egress import Delivery, Egress
from azimuthd.core.grants import allows, binding, projection, write_standing, write_task
from azimuthd.core.ingress.messages import MessageIntake
from azimuthd.core.store import Store

PARTS = (Part('text', text='owner request'),)


def session(store, tmp_path, sid, *, channel='private', **cfg):
    result = Session(sid, Target('slack', channel, sid), str(tmp_path),
                     config={'owner_user_id': 'U1', 'team_id': 'T1', **cfg})
    store.put_session(result)
    return result


def turn(store, sid, *, key='native-owner'):
    store.ingest(sid, key, PARTS, actor='U1', source_context={'actor_role': 'owner'})
    return store.take_box(sid)


class DummySurface:
    def __init__(self):
        self.sent = []

    async def send(self, target, part, key, receipt, checkpoint):
        self.sent.append((target, part))
        return {'confirmed': True, 'message_id': str(len(self.sent))}

    async def inspect(self, target, part, key, receipt):
        return receipt

    def conversation_target(self, target, receipt):
        return Target(target.platform, target.channel, receipt['message_id'])


@pytest.mark.asyncio
async def test_twelve_formal_lead_handoffs_transfer_write_authority(tmp_path):
    from azimuthd.core.lead_handoff import enqueue
    store = Store(tmp_path / 'd2.sqlite3')
    lead = session(store, tmp_path, 'lead')
    box = turn(store, lead.session_id)
    grant_id = write_task(store, lead.session_id, box.turn_id, summary='Original')['grant_id']
    delivery = Delivery(store, {'slack': DummySurface()})
    old_turns = []
    for n in range(12):
        did = enqueue(store, lead, Target('slack', lead.target.channel), str(n),
                      'Fresh lead', 'handoff', template=lead,
                      choice={'backend':'codex','model':'default'}, source_turn_id=box.turn_id)
        for _ in range(3):
            await delivery.once()
            if store.delivery(did)['state'] == 'delivered':
                break
        assert store.delivery(did)['state'] == 'delivered', store.delivery(did)['error']
        old_turns.append((lead.session_id, box.turn_id))
        lead = store.session(store.session(lead.session_id).config['superseded_by']['session_id'])
        box = store.take_box(lead.session_id)
        assert classify_c2c_provenance_detail(store, lead.session_id, source_turn_id=box.turn_id) == ('owner', None, 0)
        row = write_task(store, lead.session_id, box.turn_id, summary=f'After handoff {n}')
        assert (row['grant_id'], row['rev']) == (grant_id, n+2)
        store.consumed(box.turn_id, [item.item_id for item in box.items])
    for sid, tid in old_turns:
        with pytest.raises(PermissionError, match='grant_readonly'):
            write_task(store, sid, tid, summary='retired writer')
    store.close()


@pytest.mark.asyncio
async def test_reference_revision_narrow_and_constant_lookup(tmp_path):
    store = Store(tmp_path / 'd2.sqlite3')
    parent = session(store, tmp_path, 'parent')
    parent_turn = turn(store, parent.session_id)
    original = write_task(store, parent.session_id, parent_turn.turn_id, summary='Use frozen plan')
    provider = DummySurface()
    delivery = Delivery(store, {'slack': provider})
    source, box = parent, parent_turn
    for n in range(12):
        child = session(store, tmp_path, str(n))
        did = Egress(store).send(source.session_id, 'handoff:'+str(n), child.target, PARTS,
            mode='c2c', request={'source_turn_id': box.turn_id, 'narrow': 'readonly' if n == 0 else None})
        await delivery.once()
        assert store.delivery(did)['state'] == 'delivered', store.delivery(did)['error']
        source, box = child, store.take_box(child.session_id)
        assert binding(store, child.session_id)[1:] == (original['grant_id'], True)
        assert turn_lineage(store, child.session_id, box.turn_id) == 'owner'
    app = create_app(store, delivery, run_delivery=False)
    headers = {'X-Cortex-Task': store.issue_lease(source.session_id, box.turn_id)}
    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url='http://test') as client:
        bad_ref = await client.post('/cortex/v1/grants/current', headers=headers,
                                   json={'grant_id':'substitution','summary':'rewrite'})
        assert bad_ref.status_code == 422
        bad_rev = await client.post('/v1/grants/current', headers=headers, json={'summary':'rewrite'})
        assert bad_rev.status_code == 403 and bad_rev.json()['detail']['code'] == 'grant_readonly'
    trace = []
    store.db.set_trace_callback(trace.append)
    assert classify_c2c_provenance_detail(store, source.session_id, source_turn_id=box.turn_id) == ('owner', None, 0)
    store.db.set_trace_callback(None)
    assert len(trace) == 2 and all('inbox' not in sql.lower() for sql in trace)
    with pytest.raises(PermissionError, match='grant_readonly'):
        write_task(store, source.session_id, box.turn_id, summary='remove narrowing')
    assert write_task(store, parent.session_id, parent_turn.turn_id, summary='New bounds')['rev'] == 2
    assert 'rev=2' in projection(store, source.session_id, box.turn_id)
    write_task(store, parent.session_id, parent_turn.turn_id, revoke=True)
    with pytest.raises(PermissionError, match='task_lease_inactive'):
        store.lease(headers['X-Cortex-Task'])
    assert 'revoked' in projection(store, source.session_id, box.turn_id)
    assert not allows(store, source.session_id, box.turn_id, 'read', readonly=True)
    store.close()


@pytest.mark.asyncio
async def test_semi_public_owner_keeps_audience_at_task_api_and_outbox(tmp_path):
    store = Store(tmp_path / 'd2.sqlite3')
    base = session(store, tmp_path, 'base', channel='shared', semi_public=True)
    intake = MessageIntake(store, None)

    def admit(actor, role):
        return intake.admit_parts(platform=base.target.platform, channel=base.target.channel,
            thread=base.target.thread, source_key=actor, session=base, parts=PARTS,
            actor=actor, source_context={'actor_role': role})

    guest = admit('U2', 'collaborator')
    guest_box = store.take_box(base.session_id)
    assert guest_box.items[0].item_id == guest
    with pytest.raises(PermissionError, match='grant_owner_required'):
        write_task(store, base.session_id, guest_box.turn_id, summary='forged')
    owner = admit('U1', 'owner')
    sid = store.db.execute('SELECT session_id FROM inbox WHERE item_id=?', (owner,)).fetchone()[0]
    assert sid != base.session_id
    box = store.take_box(sid)
    assert [item.item_id for item in box.items] == [owner]
    audience = {**asdict(base.target), 'audience': 'semi_public'}
    grant = write_task(store, sid, box.turn_id, summary='owner scope')
    assert grant['scope']['origin'] == audience
    assert admit('U1', 'owner') == owner
    surface = DummySurface()
    delivery = Delivery(store, {'slack': surface})
    app = create_app(store, delivery, run_delivery=False)
    headers = {'X-Cortex-Task': store.issue_lease(sid, box.turn_id)}
    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url='http://test') as client:
        res = await client.get('/v1/grants/current', headers=headers)
        assert res.status_code == 200 and res.json()['origin'] == audience
    did = Egress(store).finish(box.turn_id, TurnResult((Part('text', text='/private/token'),)))
    await delivery.once()
    assert store.delivery(did)['state'] == 'delivered'
    assert surface.sent == [(base.target, Part('text', text='本次请求已在后台处理。'))]
    store.close()


class DummyHarness:
    async def run(self, broker, session, tid, key):
        return await broker.request(session, tid, key, 'dummy.write', {'path': 'dummy.txt'}, timeout=5)


@pytest.mark.asyncio
@pytest.mark.parametrize('choice,allow', [('同意这一次', True), ('追加任务授权', True), ('长期授权', True),
                                       ('拒绝', False), ('finished', False), (None, False)])
async def test_dummy_harness_surface_reply_and_terminal_failure(tmp_path, choice, allow):
    store = Store(tmp_path / 'd2.sqlite3')
    source = session(store, tmp_path, 'owner')
    box = turn(store, source.session_id)
    grant = write_task(store, source.session_id, box.turn_id, summary='Test scope')
    broker = ApprovalBroker(store)
    future = asyncio.create_task(DummyHarness().run(broker, source, box.turn_id, 'request'))
    await asyncio.sleep(0)
    row = store.db.execute('SELECT * FROM approvals').fetchone()
    assert row is not None
    if choice is None:
        store.set_delivery(row['delivery_id'], 'delivery_failed')
    else:
        surface = DummySurface()
        delivery = Delivery(store, {'slack': surface})
        await delivery.once()
        assert row['code'] in surface.sent[0][1].text
        if choice == 'finished':
            store.fail_turn(box.turn_id, {'code':'cancelled'})
        for actor, text, key in (
                ('U2', '同意这一次 '+row['code'], 'guest'),
                ('U1', row['code']+' 同意这一次 deadbeef', 'conflict'),
                ('U1', ('长期授权' if choice == 'finished' else choice)+' '+row['code'], 'owner'),
                ('U1', '拒绝 '+row['code'], 'late')):
            assert receive_reply(store, source.target, actor=actor, text=text,
                                 source_key=key, namespace='T1')
    assert await future is allow
    captions = {
        '同意这一次': '已收到仅本次同意，等待权限复核及原生会话确认。',
        '拒绝': '已收到本次拒绝，等待原生会话确认。',
        '追加任务授权': '已收到追加任务授权的决定，等待权限复核；尚未写入任务授权。',
        '长期授权': '已收到设为长期授权的决定，等待权限复核；尚未写入长期授权。',
    }
    if choice in captions:
        while await delivery.once():
            pass
        assert surface.sent[3][1].text == captions[choice]
    rev = store.db.execute('SELECT rev FROM grants WHERE grant_id=?', (grant['grant_id'],)).fetchone()[0]
    assert rev == (2 if choice == '追加任务授权' else 1)
    assert store.db.execute('SELECT count(*) FROM standing_grants').fetchone()[0] == (choice == '长期授权')
    if choice is None:
        assert broker.get(row['approval_id'])['cause'] == 'approval_delivery_failed'
    if choice == 'finished':
        assert broker.get(row['approval_id'])['cause'] == 'approval_turn_finished'
    store.close()


def test_named_service_requires_matching_current_standing_grant(tmp_path):
    from azimuthd.core.actor_trust import integration_turn_authority
    store = Store(tmp_path / 'd2.sqlite3')
    owner = session(store, tmp_path, 'issuer')
    worker = session(store, tmp_path, 'worker')
    store.ingest('worker', 'host', PARTS, kind='c2c',
                 source_context={'c2c_provenance': 'service', 'caller_service': 'runner', 'source_session': 'companion:runner'})
    box = store.take_box('worker')
    assert integration_turn_authority(store, worker, box.turn_id) is None
    grant = write_standing(store, owner, 'verified-command', summary='Allow integration',
                           scope={'operations': ['integration'], 'targets': ['slack:private']}, service='runner')
    assert integration_turn_authority(store, worker, box.turn_id) == 'service:runner'
    write_standing(store, owner, 'verified-revoke', grant_id=grant['grant_id'], revoke=True)
    assert integration_turn_authority(store, worker, box.turn_id) is None
    store.close()


def test_schema17_passive_fyi_does_not_anchor_authority(tmp_path):
    from test_wave0_compat import remove_d2_schema
    path = tmp_path / 'd2.sqlite3'
    store = Store(path)
    source = session(store, tmp_path, 'owner')
    store.ingest(source.session_id, 'auto', PARTS, kind='automatic')
    box = store.take_box(source.session_id)
    store.ingest(source.session_id, 'fyi', PARTS, kind='c2c', mode='passive',
                 source_context={'c2c_provenance': 'owner'})
    store.db.execute("UPDATE inbox SET turn_id=?,state='completed' WHERE source_key IN ('auto','fyi')",
                     (box.turn_id,))
    remove_d2_schema(store.db)
    assert store.db.execute('SELECT max(version) FROM cortex_schema').fetchone()[0] == 17
    store.close()
    store = Store(path)
    assert store.db.execute('SELECT trust_lineage FROM sessions WHERE session_id=?',
                            (source.session_id,)).fetchone()[0] == 'external'
    assert turn_lineage(store, source.session_id, box.turn_id) == 'external'
    store.close()


@pytest.mark.asyncio
@pytest.mark.parametrize('choice', ['同意这一次', '长期授权'])
@pytest.mark.parametrize('change', ['revoke', 'operations', 'targets'])
async def test_pending_approval_rechecks_current_grant(tmp_path, choice, change):
    store = Store(tmp_path / 'd2.sqlite3')
    source = session(store, tmp_path, 'owner')
    box = turn(store, source.session_id)
    write_task(store, source.session_id, box.turn_id, summary='Test scope')
    broker = ApprovalBroker(store)
    future = asyncio.create_task(DummyHarness().run(broker, source, box.turn_id, 'request'))
    await asyncio.sleep(0)
    row = store.db.execute('SELECT * FROM approvals').fetchone()
    await Delivery(store, {'slack': DummySurface()}).once()
    if change == 'revoke':
        write_task(store, source.session_id, box.turn_id, revoke=True)
    else:
        scope = {'operations': ['dummy.read']} if change == 'operations' else {'targets': ['slack:other']}
        write_task(store, source.session_id, box.turn_id, summary='Narrowed', scope=scope)
    assert receive_reply(store, source.target, actor='U1', text=choice+' '+row['code'],
                         source_key='owner', namespace='T1')
    assert await future is False
    assert broker.get(row['approval_id'])['cause'] == 'approval_authority_changed'
    assert tuple(store.db.execute('SELECT approvals,rev FROM grants').fetchone()) == ('[]', 2)
    assert store.db.execute('SELECT count(*) FROM standing_grants').fetchone()[0] == 0
    store.close()


@pytest.mark.asyncio
async def test_task_approval_uses_operation_scope_and_exact_parameters(tmp_path):
    store = Store(tmp_path / 'd2.sqlite3')
    source = session(store, tmp_path, 'owner')
    box = turn(store, source.session_id)
    write_task(store, source.session_id, box.turn_id, summary='Write only',
               scope={'operations': ['dummy.write']})
    broker = ApprovalBroker(store)
    harness = DummyHarness()
    future = asyncio.create_task(harness.run(broker, source, box.turn_id, 'request'))
    await asyncio.sleep(0)
    await Delivery(store, {'slack': DummySurface()}).once()
    row = store.db.execute('SELECT * FROM approvals').fetchone()
    assert receive_reply(store, source.target, actor='U1', text='追加任务授权 '+row['code'],
                         source_key='owner', namespace='T1')
    assert await future is True
    assert await harness.run(broker, source, box.turn_id, 'same') is True
    assert await broker.request(source, box.turn_id, 'wrong-operation', 'dummy.read',
                                {'path': 'dummy.txt'}) is False
    assert store.db.execute('SELECT count(*) FROM approvals').fetchone()[0] == 1
    different = asyncio.create_task(broker.request(source, box.turn_id, 'different', 'dummy.write',
                                                   {'path': 'different.txt'}))
    await asyncio.sleep(0)
    row = store.db.execute("SELECT state FROM approvals WHERE native_key='different'").fetchone()
    assert row[0] == 'pending' and not different.done()
    different.cancel()
    with pytest.raises(asyncio.CancelledError):
        await different
    store.close()
