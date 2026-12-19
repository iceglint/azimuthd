"""Source, disclosure and authority survive real Inbox/Outbox transitions."""
from contextlib import closing

import pytest
from im_protocol_fixture import wire
from task_api_fixture import slack_task_host

from azimuthd.core.authority.task_authority import grant_for
from azimuthd.core.custody.outbox.delivery import Delivery
from azimuthd.core.custody.outbox.service import Egress
from azimuthd.core.edge.ports.contracts import Part, Session, Target, TurnResult
from azimuthd.core.host.composition.ledger import Store
from azimuthd.core.storage.task_authority import turn


class Capture:
    def __init__(self):
        self.sent = []

    async def send(self, target, part, key, receipt, checkpoint):
        self.sent.append((target, part))
        return {'confirmed': True, 'message_id': str(len(self.sent))}

    async def inspect(self, target, part, key, receipt):
        return receipt


class Routes:
    data = {'platforms': {'slack': {'channels': {
        'A': {'access': 'private'}, 'B': {'access': 'semi_public'},
        'C': {'access': 'public'}}}, 'qq': {'groups': {'7': {'access': 'private'}}}}}

    def route(self, platform, channel):
        return self.data['platforms'][platform]['groups' if platform == 'qq' else 'channels'][channel]

    declared_route = route


def test_historical_lead_requires_private_unmanaged_context(tmp_path):
    from dataclasses import replace
    from azimuthd.core.authority.grant import TurnGrant
    from azimuthd.core.authority.identity.lead_role import restore_historical_lead

    source = Session('lead', Target('slack', 'A', '11.000001'), str(tmp_path))
    assert restore_historical_lead(source, lambda _: True).session_role == 'lead'
    for veto in ({'managed_capabilities': []}, {'disabled': True}, {'context_profile': 'isolated_review'},
                 {'turn_grant': TurnGrant('private', managed_origin='scheduled').to_dict()},
                 {'turn_grant': TurnGrant('semi_public').to_dict()}):
        restricted = replace(source, config={**veto, 'superseded_by': {'session_id': 'next'}})
        assert restore_historical_lead(restricted, lambda _: True) == restricted
        current = replace(restricted, session_role='lead')
        assert restore_historical_lead(current, None) == current


def publisher(store, mode, address, room='A'):
    from dataclasses import asdict
    from azimuthd.core.authority import task_authority as auth
    rule = dict(field='slack:' + room, mode=mode, address=address, key_prefix='post:')
    spec = dict(allowed_actions=['display', 'cross_session', 'c2c_send'],
                target_fields=['slack:A', 'slack:B'], send_limits=[rule])
    store.plugin_config = {'authority_policy': {'subjects': {'automation:publisher': spec}},
                           'services': {'publisher': {'delegate': 'automation:publisher'}}}
    source = auth.ensure_service_session(store, 'publisher', Target('slack', 'A'), store.session('a').workspace)
    with store.tx():
        task = auth.bind_service(store, source.session_id, 'publisher', task_id='publisher:job')
        auth.capture_obligation(store, store.db, task, auth.grant_for_task(store, source, task))
    return source.session_id, spec, {'caller_service': 'publisher', 'task_authority_id': task.task_id,
                                     'original_parts': [asdict(Part('text', text='report'))]}


@pytest.mark.asyncio
async def test_only_new_thread_survives_binding_and_rejects_internal_overrides(ledger):
    sid, spec, req = publisher(ledger, 'display', 'new_thread')
    target = Target('slack', 'A')
    parts = (Part('text', text='report'),)
    root = dict(req, destination='new_thread', title='Daily')
    send = Egress(ledger).send
    for key, overrides, body in (
        ('post:', {}, parts), ('other:1', {}, parts), ('post:1', {'model': 'custom'}, parts),
        ('post:1', {'reply_to_message_id': '42'}, parts), ('post:1', {'replace_message_id': '42'}, parts),
        ('post:1', {}, (Part('file', path='not-read'),)),
        ('post:1', {'original_parts': [{'kind': 'file', 'path': 'not-read'}]}, parts),
    ):
        with pytest.raises(PermissionError, match='message_capability_denied'):
            send(sid, key, target, body, request=root | overrides)
    assert not ledger.db.execute('SELECT 1 FROM deliveries').fetchone()

    class Thread(Capture):
        def conversation_target(self, target, receipt):
            return Target(target.platform, target.channel, '10.000001')

    provider = Thread()
    did = send(sid, 'post:1', target, parts, request=root)
    spec.pop('send_limits')
    await Delivery(ledger, {'slack': provider}).once()
    row = ledger.delivery(did)
    assert row['state'] == 'delivered', row['error']
    assert [(t.thread, p.text) for t, p in provider.sent] == [(None, 'Daily'), ('10.000001', 'report')]
    assert send(sid, 'post:1', target, parts, request=root) == did
    with pytest.raises(PermissionError, match='message_capability_denied'):
        send(sid, 'post:2', Target(**row['target']), parts, request=req)


@pytest.mark.asyncio
async def test_hidden_prepared_c2c_rechecks_limits_before_inbox(ledger):
    sid, spec, req = publisher(ledger, 'c2c', 'thread', 'B')
    target = Target('slack', 'B', '11.000002')
    ledger.put_session(Session('shared', target, ledger.session('b').workspace, config={'access': 'semi_public'}))
    did = Egress(ledger).send(sid, 'post:1', target, (Part('text', text='report'),),
        mode='c2c', request=dict(req, target_session='shared'), prepared=True)
    spec['send_limits'] = []
    provider = Capture()
    await Delivery(ledger, {'slack': provider}).once()
    row = ledger.delivery(did)
    assert row['state'] == 'delivery_failed' and row['error']['code'] == 'message_capability_denied', row['error']
    assert not provider.sent and not row['target_item'] and ledger.take_box('shared') is None


@pytest.mark.asyncio
async def test_service_interrupt_requires_a_signed_stop_for_this_exact_target(ledger):
    from dataclasses import replace
    from azimuthd.core.authority import task_authority as auth
    from azimuthd.core.edge.ports.contracts import IngressContext, InterruptTurn, service_obligation_key
    from azimuthd.core.host.composition.ingress import Ingress

    sid, spec, _ = publisher(ledger, 'c2c', 'thread')
    spec['allowed_actions'] += ['control.stop']
    session = ledger.session('a')
    request = InterruptTurn(target=session.target, session_id='a', expected_turn_id='')
    key = service_obligation_key(sid, 'control.stop', session.target, ('a', 'once', '', False))
    context = IngressContext(source_key='companion-interrupt:publisher:once', actor=sid, kind='c2c',
        source_context={'caller_service': 'publisher', 'source_session': sid,
                        'request_key': 'once', 'task_authority_id': key})
    ingress = Ingress(ledger)
    with ledger.tx():
        source = ledger.session(sid)
        principal = auth.bind_service(ledger, sid, 'publisher')
        cap = auth.grant_for_task(ledger, source, principal)
    fake = await ingress.submit(request, context=context)
    assert fake.item_id is None and fake.result.code == 'interrupt_forbidden'
    with ledger.tx():
        auth.capture_obligation(ledger, ledger.db, replace(principal, task_id=key, writer_session_id=key), cap)
    for altered in (replace(request, force=True), replace(request, expected_turn_id='other'),
                    replace(request, session_id='t', target=ledger.session('t').target)):
        denied = await ingress.submit(altered, context=context)
        assert denied.item_id is None and denied.result.code == 'interrupt_forbidden'
    assert not ledger.db.execute('SELECT 1 FROM inbox').fetchone()
    accepted = await ingress.submit(request, context=context)
    assert accepted.item_id and accepted.result.code == 'already_idle'


@pytest.mark.asyncio
async def test_prepared_display_rechecks_the_native_address_on_retry(ledger):
    from azimuthd.surfaces.slack.transport.provider import SlackProvider

    speak(ledger, 'c', '9', actor='member')
    box = ledger.take_box('c')
    assert grant(ledger, box).allows('display', 'slack:C')
    assert not grant(ledger, box).allows('cross_session', 'slack:C')
    capture = Capture()
    capture.normalize_target = SlackProvider.normalize_target
    runner = Delivery(ledger, {'slack': capture})
    # Already prepared before the address policy changed. A service name
    # on a user request does not turn it into a direct service delivery.
    for thread in ('102.000001', 'main'):
        did = Egress(ledger).send('c', thread, Target('slack', 'C', thread), (Part('text', text='result'),),
                                  prepared=True, request={'source_turn_id': box.turn_id, 'caller_service': 'publisher'})
        for attempt in range(2):
            if attempt:
                assert ledger.retry_delivery(did)
            assert await runner.once()
            row = ledger.delivery(did)
            assert row['state'] == 'delivery_failed' and row['error']['code'] == 'delivery_target_outside_scope', row
            assert not capture.sent


@pytest.mark.asyncio
async def test_direct_service_display_uses_signed_destination_without_cross_session(ledger):
    sid, spec, req = publisher(ledger, 'display', 'thread')
    spec['allowed_actions'].remove('cross_session')
    target = Target('slack', 'A', '33.000001')
    did = Egress(ledger).send(sid, 'post:1', target, (Part('text', text='report'),), request=req)
    capture = Capture()
    assert await Delivery(ledger, {'slack': capture}).once()
    assert ledger.delivery(did)['state'] == 'delivered'
    assert [(t, p.text) for t, p in capture.sent] == [(target, 'report')]


@pytest.mark.asyncio
async def test_revoked_prefix_blocks_native_commit_and_new_attempt(ledger):
    sid, spec, req = publisher(ledger, 'display', 'thread')
    target = Target('slack', 'A', '33.000001')
    did = Egress(ledger).send(sid, 'post:1', target, (Part('text', text='report'),), request=req)

    class Revoke(Capture):
        async def send_managed(self, target, part, key, receipt, checkpoint, before_write):
            before_write()
            spec['send_limits'][0]['key_prefix'] = 'other:'
            before_write()
            return await self.send(target, part, key, receipt, checkpoint)

    provider = Revoke()
    runner = Delivery(ledger, {'slack': provider})
    assert await runner.once()
    row = ledger.delivery(did)
    assert row['state'] == 'delivery_failed' and row['error']['code'] == 'message_capability_denied', row['error']
    assert spec['send_limits'][0]['key_prefix'] == 'other:'
    assert ledger.retry_delivery(did) and await runner.once()
    assert ledger.delivery(did)['error']['code'] == 'message_capability_denied'
    assert not provider.sent


def test_c2c_only_turn_settles_without_automatic_display(ledger):
    sid, _, req = publisher(ledger, 'c2c', 'thread')
    ledger.ingest(sid, 'scheduled', (Part('text', text='tick'),), kind='automatic',
                  source_context={'task_authority_id': req['task_authority_id']})
    box = ledger.take_box(sid)
    assert grant(ledger, box).send_limits
    ledger.consumed(box.turn_id, [i.item_id for i in box.items])
    result = TurnResult((Part('text', text='private report'),), disposition='reply')
    assert Egress(ledger).finish(box.turn_id, result) is None
    assert not ledger.db.execute('SELECT 1 FROM deliveries').fetchone()
    assert ledger.db.execute('SELECT state FROM turns WHERE turn_id=?', (box.turn_id,)).fetchone()[0] == 'completed'


@pytest.mark.asyncio
async def test_status_only_sender_cannot_requeue_failed_c2c(ledger):
    from task_api_fixture import TaskApiHarness
    from dataclasses import asdict

    sid, spec, _ = publisher(ledger, 'c2c', 'thread')
    spec['allowed_actions'] = ['c2c_send', 'status']
    spec['target_fields'] = ['slack:A']
    spec['send_limits'][0].pop('key_prefix')
    ledger.plugin_config['services']['publisher'].update(
        default_target=asdict(ledger.session(sid).target), credential='fixture')
    target = Target('slack', 'A', '17.000001')
    ledger.put_session(Session('thread', target, ledger.session('a').workspace))
    provider = Capture()
    delivery = Delivery(ledger, {'slack': provider})
    api = TaskApiHarness(ledger, delivery, service_config=ledger.plugin_config)
    async with api.client(headers={'X-Azimuth-Service': 'fixture'}) as client:
        accepted = await client.post('/v1/send', json={'mode': 'c2c', 'request_key': 'audit',
            'target': asdict(target), 'parts': [{'kind': 'text', 'text': 'report'}]})
        assert accepted.status_code == 202, accepted.text
        did = accepted.json()['delivery_id']
        ledger.set_delivery(did, 'delivery_failed')
        assert (await client.get(accepted.json()['status_url'])).json()['state'] == 'delivery_failed'
        denied = await client.post('/v1/retry/' + did)
        assert denied.status_code == 403, denied.text
        assert ledger.delivery(did)['state'] == 'delivery_failed'
        # Cross-session access alone must not allow replay of this send.
        spec['allowed_actions'].append('cross_session')
        denied = await client.post('/v1/retry/' + did)
        assert denied.status_code == 403, denied.text
        assert ledger.delivery(did)['state'] == 'delivery_failed'
        spec['allowed_actions'].append('send_retry')
        retry = await client.post('/v1/retry/' + did)
        assert retry.status_code == 202, retry.text
        assert await delivery.once()
        settled = (await client.get(accepted.json()['status_url'])).json()
        assert settled['state'] == 'delivered', settled.get('error')
        assert [p.text for t, p in provider.sent if t == target].count('report') == 1
        assert ledger.take_box('thread').items[0].item_id == settled['target_item']


@pytest.mark.asyncio
@pytest.mark.parametrize('narrow', ['send_limits', 'wakeup_limits'])
async def test_timer_rechecked_between_firing_and_native_write(ledger, narrow):
    from dataclasses import replace
    import json
    from task_api_fixture import TaskApiHarness
    from azimuthd.core.authority.grant import DefaultPersonalCompiler, SendLimit, WakeupLimit
    from azimuthd.core.events.scheduling.wakeups import WakeupSupervisor

    class Policy(DefaultPersonalCompiler):
        changes = {}

        def compile(self, principal, field, audience, context):
            return replace(super().compile(principal, field, audience, context), **self.changes)

    policy = ledger.policy_compiler = Policy()
    source = ledger.session('a')
    ledger.put_session(replace(source, session_id='base', target=Target('slack', 'A')))
    speak(ledger, 'a', '42')
    box = ledger.take_box('a')
    provider = Capture()
    delivery = Delivery(ledger, {'slack': provider})
    api = TaskApiHarness(ledger, delivery, service_config=ledger.plugin_config)
    async with api.client(headers={'X-Azimuth-Task': ledger.issue_lease('a', box.turn_id)}) as client:
        response = await client.post('/v1/wakeups', json={'kind': 'timer', 'request_key': 'timer:1',
            'spec': {'destination': 'new_thread', 'delay_seconds': 300, 'message': 'Run the old plan.'}})
        assert response.status_code == 201, response.text
    done(ledger, box)
    await WakeupSupervisor(ledger).once(now=response.json()['due_at'] + 1)
    row = ledger.db.execute('SELECT state,runtime_state FROM wakeups').fetchone()
    assert row['state'] == 'fired', dict(row)
    did = json.loads(row['runtime_state'])['delivery_id']
    if narrow == 'send_limits':
        # An immediate text post does not include authority for a delayed spawn.
        policy.changes = {narrow: (SendLimit('slack:A', 'c2c', 'new_thread'),)}
        code = 'message_capability_denied'
    else:
        policy.changes = {narrow: (WakeupLimit('slack:A', 'timer', 'other:'),)}
        code = 'wakeup_authority_changed'
    assert await delivery.once()
    outcome = ledger.delivery(did)
    assert outcome['state'] == 'delivery_failed' and outcome['error']['code'] == code, outcome['error']
    assert not outcome['target_item'] and not provider.sent


@pytest.fixture
def ledger(tmp_path):
    with closing(Store(tmp_path/'core.db')) as store:
        store.plugin_config = {'authority_policy': {'aliases': {'slack:U': 'owner', 'qq:8': 'owner'}}}
        store.event_route_table = Routes()
        for sid, platform, room in [('a','slack','A'), ('b','slack','B'), ('c','slack','C'),
                                    ('d','qq','7'), ('t','slack','A')]:
            store.put_session(Session(sid, Target(platform, room, sid), str(tmp_path),
                                      config=dict(store.event_route_table.route(platform, room))))
        yield store


def speak(store, sid, mid, actor='U'):
    target = store.session(sid).target
    return store.ingest(sid, f'{target.platform}:{target.channel}:{mid}',
                        (Part('text', text=mid),), target=target, actor=actor, mode='steer',
                        source_context={'message_ts':mid, 'actor_role':'owner'})


def grant(store, box):
    return grant_for(store, store.session(box.session_id), turn_id=box.turn_id)


def done(store, box):
    store.consumed(box.turn_id, [i.item_id for i in box.items])
    Egress(store).finish(box.turn_id, TurnResult(disposition='no_reply'))


async def relay(store, box, sid, *, wake='now'):
    capture = Capture()
    target = store.session(sid).target
    key = Egress(store).send(box.session_id, sid, target, (Part('text', text='result'),),
        request={'source_turn_id':box.turn_id, 'target_session':sid, 'wake':wake}, mode='c2c')
    await Delivery(store, {target.platform:capture}).once()
    row = store.delivery(key)
    assert row['state'] == 'delivered', row['error']
    return row['target_item'], capture.sent


@pytest.mark.parametrize('sid', ['a','b'])
def test_speaker_boundary_is_not_a_room_flag(ledger, sid):
    first = speak(ledger, sid, '1')
    second = speak(ledger, sid, '2')
    third = speak(ledger, sid, '3', 'V')
    box = ledger.take_box(sid)
    assert [i.item_id for i in box.items] == [first, second]
    assert not ledger.stage_steers(box.turn_id)
    assert grant(ledger, box).allows('host_ops')
    done(ledger, box)
    other = ledger.take_box(sid)
    assert [i.item_id for i in other.items] == [third]
    assert not grant(ledger, other).allows('host_ops')


@pytest.mark.asyncio
async def test_cross_surface_active_keeps_source_and_hides_shared_content(ledger):
    speak(ledger, 'd', '4', '8')
    source = ledger.take_box('d')
    item, sent = await relay(ledger, source, 'b')
    assert not sent
    shared = ledger.take_box('b')
    assert shared.items[0].item_id == item
    assert grant(ledger, shared).prompt_profile.actor == 'qq:8'
    assert grant(ledger, shared).allows('host_ops')
    assert not grant(ledger, shared).prompt_profile.private_context
    assert shared.items[0].source_context['authority_scopes'][0]['channel'] == '7'
    await relay(ledger, shared, 'a')
    back = ledger.take_box('a')
    assert grant(ledger, back).allows('host_ops')
    assert turn(ledger.db,'a',back.turn_id) == turn(ledger.db,'d',source.turn_id)


@pytest.mark.asyncio
async def test_worker_return_is_only_an_inbox_receipt_even_on_retry(ledger, tmp_path):
    from route_test_support import install_routes

    class Thread(Capture):
        def conversation_target(self, target, receipt):
            return Target(target.platform, target.channel, '20.000001')

    # This transport normally permits native C2C pushes. Only the signed
    # return edge can require Inbox-only handling for the shared router.
    shared = dict(access='semi_public', channel_audience='private', workspace=str(tmp_path),
                  exposure={'allowed_c2c_fields': ['slack:A']})
    work = tmp_path / 'worker'
    work.mkdir()
    install_routes(ledger, tmp_path, slack={'B': shared, 'A': dict(access='private', workspace=str(work))})
    router = Target('slack', 'B', '31.000001')
    sibling = Target('slack', 'B', '32.000001')
    root = Target('slack', 'A')
    ledger.put_session(Session('router', router, str(tmp_path), config=shared))
    ledger.put_session(Session('peer', sibling, str(tmp_path), config=shared))
    ledger.put_session(Session('work', root, str(work)))
    speak(ledger, 'router', '31.000001')
    source = ledger.take_box('router')
    ledger.consumed(source.turn_id, [source.items[0].item_id])
    send = Egress(ledger).send
    provider = Thread()
    runner = Delivery(ledger, {'slack': provider})
    did = send('router', 'check', root, (Part('text', text='check'),), mode='c2c',
               request=dict(source_turn_id=source.turn_id, destination='new_thread', template_session='work'))
    while await runner.once():
        pass  # Include the worker's native opening notice.
    row = ledger.delivery(did)
    assert row['state'] == 'delivered', row['error']
    worker, = ledger.sessions_at(Target(**row['target']))
    job = ledger.take_box(worker.session_id)
    req = dict(source_turn_id=job.turn_id)
    provider.sent.clear()
    # Replay a prepared display left over from before the policy changed.
    display = send(worker.session_id, 'show', router, (Part('text', text='private row'),),
                   request=req, prepared=True)
    for attempt in range(2):
        if attempt:
            assert ledger.retry_delivery(display)
        assert await runner.once()
        assert ledger.delivery(display)['state'] == 'delivery_failed'
        assert not provider.sent
    parts = (Part('text', text='ready'),)
    with pytest.raises(PermissionError):
        send(worker.session_id, 'peer', sibling, parts, mode='c2c', request=req)
    # A retry must check both the original request and the actual recipient.
    from dataclasses import asdict
    from azimuthd.core.edge.ports.wire import dumps
    for key, old in [('target_session', 'peer'), ('requested_target', asdict(sibling))]:
        wrong = send(worker.session_id, key, router, parts, mode='c2c', prepared=True, request=req)
        ledger.db.execute("UPDATE deliveries SET request=json_set(request,?,json(?)) WHERE delivery_id=?",
                          ('$.' + key, dumps(old), wrong))
        assert await runner.once()
        refused = ledger.delivery(wrong)
        assert refused['state'] == 'delivery_failed' and not refused['target_item'] and not provider.sent
    assert ledger.take_box('peer') is None
    back = send(worker.session_id, 'return', router, parts, mode='c2c', request=req, prepared=True)
    ledger.set_delivery(back, 'delivery_failed')
    assert ledger.retry_delivery(back)
    assert await runner.once()
    result = ledger.delivery(back)
    assert result['state'] == 'delivered' and not provider.sent, result['error']
    assert all(part['receipt']['hidden'] for part in result['receipts'])
    received = ledger.db.execute('SELECT * FROM inbox WHERE item_id=?', (result['target_item'],)).fetchone()
    assert received['session_id'] == 'router' and ledger.input_item(received).parts[-1].text == 'ready'


@pytest.mark.asyncio
@pytest.mark.parametrize('case', ['default-sender', 'return', 'return-revoked', 'return-redirected',
                                  'return-rebound', 'return-invalid-signature'])
async def test_only_previously_accepted_mail_survives_recipient_removal(slack_task_host, wire, tmp_path, case):
    import json
    from dataclasses import replace
    from azimuthd.core.authority.task_authority import set_plan

    url, native = wire
    native['slack_parents'] = [dict(channel='C1', ts='31.000001', text='Review this')]
    workspace = tmp_path / 'worker'
    workspace.mkdir()
    channels = {'CWORK': dict(access='private', workspace=str(workspace))}
    if case != 'default-sender':
        channels['C1'] = dict(access='semi_public', workspace=str(tmp_path), channel_audience='private',
                              exposure={'allowed_c2c_fields': ['slack:CWORK']})
    async with slack_task_host(url, channels=channels) as host:
        core = host.store
        routes = core.event_route_table
        router = await host.receive('C1', '31.000001', 'Review this')
        original = core.take_box(router.session_id)
        core.consumed(original.turn_id, [item.item_id for item in original.items])
        async with host.client(router, original.turn_id) as api:
            response = await api.post('/v1/send', json={
                'request_key': 'review', 'mode': 'c2c', 'destination': 'new_thread',
                'target': {'platform': 'slack', 'channel': 'CWORK'},
                'parts': [{'kind': 'text', 'text': 'Check the file'}]})
            assert response.status_code == 202, response.text
        while await host.delivery.once():
            pass
        opened = core.delivery(response.json()['delivery_id'])
        worker = core.session(json.loads(opened['request'])['target_session'])
        job = core.take_box(worker.session_id)
        core.consumed(job.turn_id, [opened['target_item']])
        source, target, done_box = (original, worker, job) if case == 'default-sender' else (job, router, original)

        def send(key):
            return Egress(core).send(source.session_id, key, target.target, (Part('text', text='Internal note'),),
                                     mode='c2c', prepared=True,
                                     request=dict(source_turn_id=source.turn_id, target_session=target.session_id))

        did = send('accepted')
        core.set_delivery(did, 'delivery_failed')
        if case == 'return-revoked':
            ctx = core.lease(core.issue_lease(router.session_id, original.turn_id))
            set_plan(core, ctx, 1, {'allowed_target_fields': ['slack:CWORK']})
        Egress(core).finish(done_box.turn_id, TurnResult(disposition='no_reply'))
        before = list(native['slack'])
        document = routes.path.read_text()
        removed = json.loads(document)
        del removed['platforms']['slack']['channels'][target.target.channel]
        routes.path.write_text(json.dumps(removed))
        assert send('accepted') == did
        with pytest.raises(PermissionError):
            send('new')
        if case == 'return-redirected':
            core.db.execute("UPDATE deliveries SET request=json_set(request,'$.requested_target',"
                            "json_set(target,'$.thread',?)) WHERE delivery_id=?", ('32.000001', did))
        if case == 'return-rebound':
            core.put_session(replace(target, target=replace(target.target, thread='32.000001')))
        if case == 'return-invalid-signature':
            core.db.execute("UPDATE turn_grants SET signature='invalid' WHERE turn_id=?", (original.turn_id,))
        assert core.retry_delivery(did) and await host.delivery.once()
        result = core.delivery(did)
        assert native['slack'] == before
        if case not in ('default-sender', 'return'):
            assert result['state'] == 'delivery_failed' and not result['target_item']
            assert result['error']['category'] == 'authorization'
        else:
            assert result['state'] == 'delivered' and result['target_item'], result['error']
            assert all(p['receipt']['hidden'] for p in result['receipts'])
            row = core.db.execute('SELECT * FROM inbox WHERE item_id=?', (result['target_item'],)).fetchone()
            assert row['session_id'] == target.session_id and core.input_item(row).parts[-1].text == 'Internal note'
            assert (row['state'], row['disposition'], row['turn_id']) == ('interrupted', 'route_inactive', None)
            assert json.loads(row['source_context']) == {'delivery_id': did}
        assert not core.db.execute("SELECT 1 FROM events WHERE source='cortex.c2c' AND event_id=?", (did,)).fetchone()
        routes.path.write_text(document)
        routes.reload(force=True)
        assert not routes.last_error
        if result['target_item']:
            assert not core.retry_delivery(did)
        assert core.take_box(target.session_id) is None
        assert not await host.delivery.once() and native['slack'] == before


@pytest.mark.asyncio
@pytest.mark.parametrize('change', ['remove-sender', 'remove-recipient', 'replace-recipient'])
async def test_new_mail_cannot_wait_for_the_old_route_to_return(slack_task_host, wire, tmp_path, change):
    import json

    url, native = wire
    native['slack_parents'] = [dict(channel='CWORK', ts='51.000001', text='Existing task')]
    # Removing an explicit route leaves the same workspace in the defaults.
    channels = {c: dict(access='private', workspace=str(tmp_path)) for c in ('C1', 'CWORK')}
    policy = {'field_aliases': {'slack:CWORK': 'field:work'}, 'fields': {'field:work': {'access': 'private'}}}
    async with slack_task_host(url, channels=channels, policy=policy) as host:
        core = host.store
        table = core.event_route_table
        sender = await host.receive('C1', '31.000001', 'Review this')
        box = core.take_box(sender.session_id)
        core.consumed(box.turn_id, [item.item_id for item in box.items])
        recipient = host.bindings.resolve(Target('slack', 'CWORK', '51.000001'))

        def send(key, wake):
            req = dict(source_turn_id=box.turn_id, wake=wake)
            if wake == 'next_turn':
                req['target_session'] = recipient.session_id
            return Egress(core).send(sender.session_id, key, recipient.target, (Part('text', text=key),),
                                     mode='c2c', prepared=True, request=req)

        valid = send('original', 'next_turn')
        assert await host.delivery.once()
        first = core.delivery(valid)
        assert first['state'] == 'delivered' and first['target_item'], first['error']
        original = table.path.read_text()
        doc = json.loads(original)
        rows = doc['platforms']['slack']['channels']
        if change == 'replace-recipient':
            other = tmp_path / 'other'
            other.mkdir()
            rows['CWORK']['workspace'] = str(other)
        else:
            del rows['C1' if change == 'remove-sender' else 'CWORK']
        table.path.write_text(json.dumps(doc))
        assert send('original', 'next_turn') == valid
        for wake in ('now', 'next_turn'):
            with pytest.raises(PermissionError, match='inactive_field'):
                send('new-' + wake, wake)
        table.path.write_text(original)
        table.reload(force=True)
        assert not table.last_error and not await host.delivery.once()
        assert not native['slack']
        assert not core.db.execute("SELECT 1 FROM deliveries WHERE request_key LIKE 'new-%'").fetchone()
        inbox = core.db.execute('SELECT item_id,state FROM inbox WHERE session_id=?', (recipient.session_id,))
        assert [tuple(row) for row in inbox] == [(first['target_item'], 'buffered')]


@pytest.mark.asyncio
async def test_unpinned_recipient_also_needs_a_live_binding_at_acceptance(ledger, tmp_path):
    import json
    from route_test_support import install_routes

    route = dict(access='private', workspace=str(tmp_path))
    table = install_routes(ledger, tmp_path, slack={'A': route}, qq={'7': route})
    target = Session('group', Target('qq', '7'), str(tmp_path), config=route)
    ledger.put_session(target)
    speak(ledger, 'a', '9')
    box = ledger.take_box('a')
    original, _ = await relay(ledger, box, target.session_id)
    document = table.path.read_text()
    removed = json.loads(document)
    del removed['platforms']['qq']['groups']['7']
    table.path.write_text(json.dumps(removed))
    with pytest.raises(PermissionError, match='inactive_field'):
        Egress(ledger).send('a', 'late', target.target, (Part('text', text='late'),), mode='c2c', prepared=True,
                            request=dict(source_turn_id=box.turn_id, target_session=target.session_id))
    table.path.write_text(document)
    table.reload(force=True)
    assert not table.last_error and not await Delivery(ledger, {'qq': Capture()}).once()
    assert [item.item_id for item in ledger.take_box(target.session_id).items] == [original]


@pytest.mark.asyncio
async def test_local_cutover_retries_keep_the_original_receipt_and_only_open_once(slack_task_host, wire, tmp_path):
    from dataclasses import asdict
    import json

    url, native = wire
    channel = Target('slack', 'C1')
    new_root = tmp_path / 'current'
    new_root.mkdir()
    async with slack_task_host(url, channels={'C1': {'workspace': str(tmp_path)}}) as host:
        core = host.store
        table = core.event_route_table
        prior = host.bindings.resolve(channel)

        def post(sender, key, root, text, **options):
            binding = {'target': asdict(channel), 'workspace': str(root)}
            return Egress(core).send(sender.session_id, key, channel, (Part('text', text=text),),
                                     mode='c2c', request=dict(destination='new_thread', channel_binding=binding),
                                     **options)

        old = post(prior, 'earlier', tmp_path, 'First task')
        while await host.delivery.once():
            pass
        assert core.delivery(old)['state'] == 'delivered'
        doc = json.loads(table.path.read_text())
        doc['platforms']['slack']['channels']['C1'].update(
            workspace=str(new_root), codex_home=str(new_root), workspace_generation=15)
        table.path.write_text(json.dumps(doc))
        current = host.bindings.resolve(channel)
        assert not table.last_error
        assert current.session_id != prior.session_id
        assert post(prior, 'earlier', tmp_path, 'First task') == old
        with pytest.raises(PermissionError):
            post(prior, 'foreign', new_root, 'Other', source_target=Target('slack', 'C2'))
        did = post(prior, 'next', new_root, 'Second task')
        assert post(current, 'next', new_root, 'Second task') == did
        with pytest.raises(ValueError):
            post(prior, 'next', new_root, 'Different content')
        while await host.delivery.once():
            pass
        row = core.delivery(did)
        assert row['state'] == 'delivered' and row['target_item'], row['error']
        assert row['source_session'] == current.session_id and core.delivery(old)['source_session'] == prior.session_id
        assert core.session(json.loads(row['request'])['target_session']).workspace == str(new_root)
        assert post(prior, 'next', new_root, 'Second task') == did
        assert not await host.delivery.once()
        assert core.db.execute("SELECT count(*) FROM deliveries WHERE mode='c2c'").fetchone()[0] == 2
        assert len({msg['ts'] for msg in native['slack'] if not msg.get('thread_ts')}) == 2


@pytest.mark.asyncio
async def test_same_actor_same_room_cannot_steer_another_writers_dispatch(ledger):
    speak(ledger, 'a', '1')
    origin = ledger.take_box('a')
    item, _ = await relay(ledger, origin, 't')
    delegated = ledger.take_box('t')
    ledger.consumed(delegated.turn_id, [item])
    followup = speak(ledger, 't', '2')
    assert not ledger.stage_steers(delegated.turn_id)
    Egress(ledger).finish(delegated.turn_id, TurnResult(disposition='no_reply'))
    fresh = ledger.take_box('t')
    assert [i.item_id for i in fresh.items] == [followup]
    assert turn(ledger.db, 't', fresh.turn_id).writer_session_id == 't'


@pytest.mark.asyncio
async def test_passive_only_joins_an_authorized_private_turn(ledger):
    speak(ledger, 'a', '5')
    source = ledger.take_box('a')
    item, sent = await relay(ledger, source, 't', wake='next_turn')
    assert not sent and ledger.take_box('t') is None
    outsider = speak(ledger, 't', '6', 'V')
    other = ledger.take_box('t')
    assert [i.item_id for i in other.items] == [outsider]
    done(ledger, other)
    human = speak(ledger, 't', '7')
    box = ledger.take_box('t')
    assert [i.item_id for i in box.items] == [item, human]
    assert turn(ledger.db,'t',box.turn_id).task_id != turn(ledger.db,'a',source.turn_id).task_id


@pytest.mark.parametrize('flags', [{'observation':True}, {'companion':True}, {'access':'public'}])
def test_no_display_role_or_runtime_mode_can_mint_an_edge(ledger, flags):
    ledger.put_session(Session('x', Target('slack','C' if 'access' in flags else 'A','x'),
                               ledger.session('a').workspace, config=flags))
    speak(ledger, 'x', '8')
    box = ledger.take_box('x')
    assert not grant(ledger, box).allows('host_ops')
    with pytest.raises(PermissionError):
        Egress(ledger).send('x', 'edge', ledger.session('a').target, (Part('text', text='data'),),
                            mode='c2c', request={'source_turn_id':box.turn_id})


@pytest.mark.asyncio
@pytest.mark.parametrize("mode", ["display", "c2c"])
async def test_scope_narrowed_after_queue_prevents_delivery(ledger, mode):
    from azimuthd.core.authority.task_authority import set_plan
    speak(ledger, 'a', '9')
    box = ledger.take_box('a')
    token = ledger.issue_lease('a',box.turn_id)
    target = ledger.session('b').target
    did = Egress(ledger).send('a', 'scope', target, (Part('text', text='private'),), mode=mode,
                              request={'source_turn_id':box.turn_id})
    task = turn(ledger.db, 'a', box.turn_id)
    set_plan(ledger, ledger.lease(token), task.revision, {'allowed_target_fields':['slack:A']})
    capture = Capture()
    await Delivery(ledger, {'slack':capture}).once()
    assert ledger.delivery(did)['state'] == 'delivery_failed'
    assert not capture.sent and ledger.take_box('b') is None


@pytest.mark.asyncio
@pytest.mark.parametrize('change', ['scope', 'sender', 'sender_access', 'edge', 'actor',
                                    'audience', 'domain', 'recipient', 'passive'])
async def test_inactive_custody_cannot_override_revocation_or_rebinding(ledger, tmp_path, change):
    import json
    from dataclasses import replace
    from azimuthd.core.authority.task_authority import set_plan
    from route_test_support import install_routes

    route = {'workspace': str(tmp_path), 'access': 'private', 'channel_audience': 'private'}
    routes = install_routes(ledger, tmp_path, slack={'A': route, 'B': route})
    recipient = ledger.session('b')
    ledger.put_session(replace(recipient, config=route))
    speak(ledger, 'a', '9')
    box = ledger.take_box('a')
    request = {'source_turn_id': box.turn_id, 'target_session': 'b',
               'wake': 'next_turn' if change == 'passive' else 'now'}
    parts = (Part('text', text='keep private'),)
    did = Egress(ledger).send('a', 'mail', recipient.target, parts, mode='c2c', request=request)
    doc = json.loads(routes.path.read_text())
    channels = doc['platforms']['slack']['channels']
    if change == 'audience':
        channels['B'].update(enabled=False, channel_audience='shared')
    else:
        del channels['B']
    if change == 'scope':
        token = ledger.issue_lease('a', box.turn_id)
        task = turn(ledger.db, 'a', box.turn_id)
        set_plan(ledger, ledger.lease(token), task.revision, {'allowed_target_fields':['slack:A']})
    if change == 'sender':
        channels['A']['enabled'] = False
    if change == 'sender_access':
        channels['A']['access'] = 'semi_public'
    if change == 'edge':
        channels['A']['exposure'] = {'allowed_c2c_fields': ['slack:A']}
    if change == 'actor':
        ledger.plugin_config['authority_policy']['aliases'].pop('slack:U')
    if change == 'domain':
        ledger.plugin_config['authority_policy']['field_aliases'] = {'slack:B': 'field:other'}
    if change == 'recipient':
        ledger.put_session(replace(recipient, config={**route, 'workspace_generation': 2}))
    routes.path.write_text(json.dumps(doc))
    capture = Capture()
    assert await Delivery(ledger, {'slack': capture}).once()
    result = ledger.delivery(did)
    assert result['state'] == 'delivery_failed' and result['error']['category'] == 'authorization', result['error']
    assert not result['target_item'] and not capture.sent
    assert not ledger.db.execute("SELECT 1 FROM inbox WHERE session_id='b'").fetchone()


@pytest.mark.asyncio
async def test_revocation_after_allocation_prevents_commit(ledger, tmp_path):
    from azimuthd.core.authority.assets import AssetService
    from azimuthd.core.edge.ports.managed_transport import before_write, send_managed

    class Upload(Capture):
        allocated = False

        async def send(self, target, part, key, receipt, checkpoint):
            before_write()
            self.allocated = True
            file.unlink()
            before_write()
            return await super().send(target, part, key, receipt, checkpoint)
    Upload.send_managed = send_managed
    upload = Upload()
    file = tmp_path/'demo.txt'
    file.write_text('data')
    assets = AssetService.from_config({'asset_catalogs':{'docs':str(tmp_path)}})
    speak(ledger, 'a', '10')
    box = ledger.take_box('a')
    parts = assets.prepare(grant(ledger, box), 'slack:A', (Part('file', path='asset://docs/demo.txt'),))
    did = Egress(ledger).send('a', 'upload', ledger.session('a').target, parts,
                              request={'source_turn_id':box.turn_id})
    await Delivery(ledger, {'slack':upload}, assets=assets).once()
    assert upload.allocated and not upload.sent
    assert ledger.delivery(did)['state'] == 'delivery_failed'


@pytest.mark.asyncio
async def test_host_dispatch_is_not_a_human_stamp(ledger):
    target = ledger.session('t').target
    parts = (Part('text', text='automated'),)
    with pytest.raises(PermissionError):
        Egress(ledger).send('a', 'stamp', target, parts, mode='c2c', request={'c2c_provenance':'owner'})
    did = Egress(ledger).send('a', 'host', target, parts, mode='c2c')
    await Delivery(ledger, {'slack': Capture()}).once()
    assert ledger.delivery(did)['state'] == 'delivered'
    box = ledger.take_box('t')
    active = grant(ledger, box)
    assert turn(ledger.db,'t',box.turn_id).origin_actor == 'local:automation'
    assert active.allows('host_ops') and not active.prompt_profile.human_authority


@pytest.mark.asyncio
async def test_c2c_uses_enqueued_version_even_if_request_was_unversioned(ledger, tmp_path):
    from dataclasses import asdict
    from azimuthd.core.authority.assets import AssetService

    assets = AssetService.from_config({'asset_catalogs':{'docs':str(tmp_path)}})
    (tmp_path/'reference.txt').write_text('first version')
    speak(ledger, 'a', '11')
    box = ledger.take_box('a')
    raw = Part('file', path='asset://docs/reference.txt')
    parts = assets.prepare(grant(ledger, box), 'slack:A', (raw,))
    assert parts[0].path != raw.path
    did = Egress(ledger).send('a', 'version', ledger.session('t').target, parts, mode='c2c',
        request={'source_turn_id':box.turn_id, 'original_parts':[asdict(raw)]})
    await Delivery(ledger, {'slack':Capture()}, assets=assets).once()
    assert ledger.delivery(did)['state'] == 'delivered', ledger.delivery(did)['error']
    received = ledger.take_box('t').items[0].parts
    assert received[-1].path == parts[0].path


@pytest.mark.asyncio
async def test_mixed_rendered_and_attached_files_share_transfer_quota(ledger, tmp_path):
    from dataclasses import replace
    session = ledger.session('a')
    workspace = tmp_path/'workspace'
    workspace.mkdir()
    artifact_dir = tmp_path/'artifacts'
    artifact_dir.mkdir()
    source = workspace/'data.txt'
    source.write_bytes(b'text')
    rendered = artifact_dir/'rendered.png'

    class Render(Capture):
        async def prepare_parts(self, target, visible, **kwargs):
            rendered.write_bytes(b'png')
            return visible[0], Part('image', path=str(rendered))

        async def inspect(self, target, part, key, receipt):
            return None

    ledger.put_session(replace(session, workspace=str(workspace),
        config={**session.config, 'artifact_dir':str(artifact_dir), 'transfer_limit_bytes':7}))
    speak(ledger, 'a', '12', 'V')
    box = ledger.take_box('a')
    assert grant(ledger, box).fs.mode != 'host_unrestricted'
    did = Egress(ledger).send('a', 'mixed', session.target,
        (Part('file', path=str(source)), Part('markdown', text='render')),
        request={'source_turn_id':box.turn_id})
    output = Render()
    await Delivery(ledger, {'slack':output}).once()
    row = ledger.delivery(did)
    assert row['state'] == 'delivered', row['error']
    assert [p.path for _, p in output.sent] == [str(source), str(rendered)]


@pytest.mark.asyncio
async def test_resume_keeps_confirmed_prefix_but_blocks_new_write(ledger):
    from azimuthd.core.authority.task_authority import set_plan
    from azimuthd.core.edge.ports.contracts import ReadbackPending

    class Lag(Capture):
        async def send(self, target, part, key, receipt, checkpoint):
            self.sent.append(part.text)
            checkpoint({'message_id':'platform-1'})
            raise ReadbackPending('native_read_lags')

        async def inspect(self, target, part, key, receipt):
            return {**receipt, 'confirmed':True} if receipt.get('message_id') else None

    speak(ledger, 'a', '13')
    box = ledger.take_box('a')
    token = ledger.issue_lease('a',box.turn_id)
    did = Egress(ledger).send('a', 'resume', ledger.session('b').target,
        (Part('text', text='first'), Part('text', text='second')), request={'source_turn_id':box.turn_id})
    provider = Lag()
    runner = Delivery(ledger, {'slack':provider})
    assert await runner.once()
    assert ledger.delivery(did)['state'] == 'delivery_unknown'
    task = turn(ledger.db, 'a', box.turn_id)
    set_plan(ledger, ledger.lease(token), task.revision, {'allowed_target_fields':['slack:A']})
    assert ledger.retry_delivery(did) and await runner.once()
    row = ledger.delivery(did)
    assert row['state'] == 'delivery_failed' and row['receipts'][0]['state'] == 'delivered'
    assert provider.sent == ['first']


@pytest.mark.asyncio
async def test_model_control_preserves_actor_kind_across_queue(ledger):
    from azimuthd.core.edge.ports.contracts import IngressContext, ModelCommand
    from azimuthd.core.host.composition.ingress import Ingress

    observed = []

    def catalog(session):
        observed.append(session.config['turn_grant']['prompt_profile']['actor'])
        return {'example':{'backend':'agy','model':'example'}}, []

    ingress = Ingress(ledger,catalog=catalog)
    request = ModelCommand(target=ledger.session('a').target, session_id='a', argument='example')
    denied = await ingress.submit(request,context=IngressContext(source_key='auto',actor='U',kind='automatic'))
    assert denied.state == 'failed' and not observed
    await ingress.submit(request,context=IngressContext(source_key='human',actor='U'))
    assert observed == ['slack:U']
    assert 'turn_grant' not in ledger.session('a').config


@pytest.mark.asyncio
async def test_wait_tree_uses_the_authenticated_reader_and_real_creator(ledger):
    import httpx
    from azimuthd.core.events.bus.points import create
    from azimuthd.core.events.bus.subscriptions import change
    from azimuthd.core.host.composition.message_app import create_app

    app = create_app(ledger, Delivery(ledger, {}), run_delivery=False)
    speak(ledger, 'a', '20')
    box = ledger.take_box('a')
    owner = ledger.session('a')
    token = ledger.issue_lease('a', box.turn_id)
    binding = dict(task_authority_id=turn(ledger.db, 'a', box.turn_id).task_id, grant=grant(ledger, box))
    point = create(ledger, owner, kind='job', subject='run', **binding)
    member = dict(type='job.completed', waitpoint_id=point['waitpoint_id'])
    sub = change(ledger, owner, owner, dict(combinator='all',members=[member]),
                 task_turn=box.turn_id, enforce_creator=True, **binding)
    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url='http://test') as client:
        async def tree(credential):
            return await client.get('/v1/events/tree', params={'root_run_id':sub['run_id']},
                                    headers={'X-Azimuth-Task':credential})

        result = await tree(token)
        assert result.status_code == 200, result.text
        edge, = result.json()['waits']
        assert edge['pending'] == 1 and edge['members'][0]['waitpoint_id'] == member['waitpoint_id']
        speak(ledger, 't', '21')
        other = ledger.take_box('t')
        hidden = await tree(ledger.issue_lease('t', other.turn_id))
        assert hidden.status_code == 404 and point['waitpoint_id'] not in hidden.text
