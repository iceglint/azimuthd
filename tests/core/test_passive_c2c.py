"""Passive delivery through the public API, durable store and native prompt."""
from dataclasses import asdict, replace
import json
import time

import pytest

import asyncio

from azimuthd.core.authority.task_authority import grant_for
from azimuthd.core.storage.task_authority import turn as task_for
from runtime_ledger import RuntimeLedgerHarness
from task_api_fixture import TaskApiHarness
from azimuthd.core.edge.ports.contracts import Part, Session, Target, TurnResult
from azimuthd.core.custody.outbox import Delivery, Egress
from azimuthd.core.host.composition.ledger import Store, dumps
from azimuthd.core.events.scheduling.wakeups import WakeupSupervisor, arm_wakeup
from azimuthd.harnesses.common.common import item_text


@pytest.fixture
def store(runtime_ledger):
    store = runtime_ledger.open()
    # D2 authenticates Slack authority against the installation owner, not the
    # session's presentation metadata. Configure the same identity in both.
    store.plugin_config = {'slack_owner_user_id': 'U1'}
    for sid in ('source', 'target', 'other'):
        runtime_ledger.session(store, sid, 'slack', 'C1', sid, config={'owner_user_id': 'U1'})
        item = owner_input(store, sid, 'seed')
        box = store.take_box(sid)
        store.consumed(box.turn_id, [item])
        Egress(store).finish(box.turn_id, TurnResult(disposition='no_reply'))
    return store


owner_input = RuntimeLedgerHarness.owner_input


def seed_turn(store, sid='source'):
    return store.db.execute('SELECT turn_id FROM turns WHERE session_id=? ORDER BY started LIMIT 1',
                            (sid,)).fetchone()[0]


def buffer(store, key='snapshot', *, source='source', topic=None, sid='target', part=None):
    did = Egress(store).send(source, key, store.session(sid).target, (part or Part('text', text=key),),
                             mode='c2c', request={'source_turn_id': seed_turn(store, source),
                             'target_session': sid, 'wake': 'next_turn', 'coalesce_key':topic})
    if store.delivery(did)['state'] != 'delivered':
        asyncio.run(Delivery(store, {'slack': Provider()}).once())
    assert store.delivery(did)['state'] == 'delivered', store.delivery(did)['error']
    return store.delivery(did)['target_item']


def state(store, item):
    return store.db.execute('SELECT state FROM inbox WHERE item_id=?', (item,)).fetchone()[0]


class Provider:
    def __init__(self):
        self.sent = []

    async def send(self, target, part, key, receipt, checkpoint):
        self.sent.append((target, part))
        return {'confirmed': True, 'message_id': str(len(self.sent))}

    async def inspect(self, target, part, key, receipt):
        return receipt


@pytest.mark.asyncio
@pytest.mark.parametrize('wake', ['next_turn', 'now'])
async def test_passive_child_report_joins_next_clock_wake(store, wake):
    owner_input(store, 'source', 'child work')
    child = store.take_box('source')
    token = store.issue_lease('source', child.turn_id)
    t0 = time.time()
    if wake == 'next_turn':
        seed = seed_turn(store, 'target')
        arm_wakeup(store, 'target', kind='timer', request_key='clock', now=t0,
                   task_authority_id=task_for(store.db,'target',seed).task_id,
                   grant=grant_for(store, store.session('target'), turn_id=seed), authorize_existing=lambda _:False,
                   spec={'delay_seconds': 30, 'message': 'review results'})

    delivery = Delivery(store, {'slack': Provider()})
    api = TaskApiHarness(store, delivery, service_config=store.plugin_config)
    async with api.client() as client:
        sent = await client.post('/v1/send', headers={'X-Azimuth-Task': token}, json={
            'request_key': 'result', 'mode': 'c2c', 'wake': wake,
            'target': asdict(store.session('target').target),
            'parts': [{'kind': 'text', 'text': 'child result'}],
        })
    assert sent.status_code == 202, sent.text
    await delivery.once()
    report = store.delivery(sent.json()['delivery_id'])
    assert report['state'] == 'delivered', report['error']
    report_item = report['target_item']
    if wake == 'next_turn':
        assert state(store, report_item) == 'buffered'
        assert store.take_box('target') is None

    store.consumed(child.turn_id, [i.item_id for i in child.items])
    Egress(store).finish(child.turn_id, TurnResult(disposition='no_reply'))

    if wake == 'next_turn':
        await WakeupSupervisor(store).once(now=t0+31)
    parent = store.take_box('target')
    assert parent is not None
    if wake == 'next_turn':
        snapshot, trigger = parent.items
        assert 'review results' in item_text(trigger)
        assert 'delivery=passive' in item_text(snapshot)
    else:
        snapshot, = parent.items
    assert snapshot.item_id == report_item
    assert 'child result' in item_text(snapshot)
    store.consumed(parent.turn_id, [i.item_id for i in parent.items])
    Egress(store).finish(parent.turn_id, TurnResult(disposition='no_reply'))
    assert state(store, report_item) == 'completed'
    assert store.take_box('target') is None




@pytest.mark.asyncio
async def test_api_buffered_visible_coalesce_retry_and_real_wake(store):
    store.plugin_config = {**store.plugin_config, 'passive_c2c_display': True}
    provider = Provider()
    delivery = Delivery(store, {'slack': provider})
    api = TaskApiHarness(store, delivery, service_config=store.plugin_config)
    owner_input(store, 'source', 'send-turn')
    token = store.issue_lease('source', store.take_box('source').turn_id)
    headers = {'X-Azimuth-Task': token}
    status_item = owner_input(store, 'target', 'status')
    status_box = store.take_box('target')
    store.consumed(status_box.turn_id, [status_item])
    payload = dict(request_key='one', mode='c2c', wake='next_turn', coalesce_key=' topic ',
                   target=asdict(store.session('target').target), parts=[{'kind': 'text', 'text': 'first'}])
    async with api.client() as client:
        first = await client.post('/v1/send', headers=headers, json=payload)
        assert first.status_code == 202, first.text
        did = first.json()['delivery_id']
        await delivery.once()
        result = store.delivery(did)
        assert result['state'] == 'delivered', result['error']
        old = result['target_item']
        assert state(store, old) == 'buffered'
        assert any('buffered for next wake' in p.text for _, p in provider.sent)
        assert store.take_box('target') is None
        retry = await client.post('/v1/send', headers=headers, json=payload)
        assert retry.json()['delivery_id'] == did
        for changes in ({'wake': 'now', 'coalesce_key': None}, {'display': False}, {'coalesce_key': 'different'}):
            conflict = await client.post('/v1/send', headers=headers, json={**payload, **changes})
            assert conflict.status_code == 409, conflict.text
        count = len(provider.sent)
        second = await client.post('/v1/send', headers=headers,
                                   json={**payload, 'request_key': 'two', 'display': False,
                                         'parts': [{'kind': 'text', 'text': 'latest'}]})
        assert second.status_code == 202, second.text
        await delivery.once()
        latest = store.delivery(second.json()['delivery_id'])['target_item']
        assert state(store, old) == 'superseded'
        assert len(provider.sent) == count
        target_token = store.issue_lease('target', status_box.turn_id)
        status = await client.get('/v1/context/status', headers={'X-Azimuth-Task': target_token})
        assert status.status_code == 200, status.text
        assert status.json()['buffered_c2c_count'] == 1
        Egress(store).finish(status_box.turn_id, TurnResult(disposition='no_reply'))
        primary = owner_input(store, 'target', 'wake')
        box = store.take_box('target')
        assert [i.item_id for i in box.items] == [latest, primary]
        assert 'delivery=passive' in item_text(box.items[0])
        assert 'buffered_at=' in item_text(box.items[0])
        assert grant_for(store, store.session('target'), turn_id=box.turn_id).prompt_profile.human_authority
        store.consumed(box.turn_id, [i.item_id for i in box.items])
        Egress(store).finish(box.turn_id, TurnResult(disposition='no_reply'))
        assert state(store, latest) == 'completed'
        owner_input(store, 'target', 'check')
        target_token = store.issue_lease('target', store.take_box('target').turn_id)
        assert (await client.get('/v1/context/status', headers={'X-Azimuth-Task': target_token})).json()['buffered_c2c_count'] == 0


@pytest.mark.asyncio
@pytest.mark.parametrize('extra', [
    {'mode': 'display'}, {'destination': 'new_thread'}, {'wake': 'now', 'display': False},
    {'coalesce_key': ''}, {'coalesce_key': 'a\nb'}, {'coalesce_key': 'x' * 129},
])
async def test_api_rejects_invalid_options(store, extra):
    delivery = Delivery(store, {'slack': Provider()})
    api = TaskApiHarness(store, delivery)
    async with api.client() as client:
        owner_input(store, 'source', 'invalid')
        token = store.issue_lease('source', store.take_box('source').turn_id)
        response = await client.post('/v1/send', headers={'X-Azimuth-Task':token},
                                     json=dict(request_key='bad', mode='c2c', wake='next_turn',
                                               target=asdict(store.session('target').target),
                                               parts=[{'kind': 'text', 'text': 'hello'}]) | extra)
        assert response.status_code == 422, response.text
        assert not store.db.execute('SELECT 1 FROM deliveries').fetchone()


@pytest.mark.parametrize('provenance', ['service', 'collaborator', 'unverified'])
def test_nonowner_provenance_rejected(store, provenance):
    store.ingest('source', 'no-authority', (Part('text', text=provenance),), kind='c2c',
                 source_context={'c2c_provenance':provenance})
    box = store.take_box('source')
    with pytest.raises(PermissionError):
        Egress(store).send('source', 'bad', store.session('target').target, (Part('text', text='bad'),),
                           mode='c2c', request={'wake': 'next_turn','source_turn_id':box.turn_id})
    assert not store.db.execute('SELECT 1 FROM deliveries').fetchone()


def test_unread_does_not_taint_and_incompatible_trigger_does_not_consume(store):
    buffered = buffer(store)
    # Simulate a legacy or damaged nonowner buffered record bypassing current admission.
    store.db.execute("UPDATE inbox SET source_context=json_set(source_context,'$.delivery_id','bad') WHERE item_id=?", (buffered,))
    owner_input(store, 'target', 'wake')
    box = store.take_box('target')
    assert buffered not in [i.item_id for i in box.items]
    assert grant_for(store, store.session('target'), turn_id=box.turn_id).prompt_profile.human_authority


@pytest.mark.parametrize('trigger', ['collaborator', 'service', 'unverified'])
def test_owner_buffer_never_attaches_to_lower_trust_trigger(store, trigger):
    buffered = buffer(store)
    store.ingest('target', 'low', (Part('text', text='low'),), kind='c2c',
                 source_context={'c2c_provenance': trigger})
    box = store.take_box('target')
    assert buffered not in [i.item_id for i in box.items]
    assert state(store, buffered) == 'buffered'


@pytest.mark.parametrize('rollback', ['defer_unsubmitted', 'defer_box_suffix', 'interrupt', 'finish', 'fail'])
def test_rollback_preserves_buffer_and_primary_target(store, rollback):
    buffered = buffer(store)
    main_target = Target('slack', 'C1', 'actual-trigger')
    primary = store.ingest('target', 'wake', (Part('text', text='wake'),), actor='U1', target=main_target)
    box = store.take_box('target')
    assert json.loads(store.db.execute('SELECT target FROM turns WHERE turn_id=?', (box.turn_id,)).fetchone()[0]) == asdict(main_target)
    if rollback == 'defer_unsubmitted':
        store.defer_unsubmitted(box.turn_id)
    elif rollback == 'defer_box_suffix':
        store.defer_box_suffix(box.turn_id, [buffered], main_target)
    elif rollback == 'interrupt':
        store.interrupt(box.turn_id, frozenset())
    elif rollback == 'finish':
        Egress(store).finish(box.turn_id, TurnResult(disposition='no_reply'))
    else:
        store.fail_turn(box.turn_id, {'code': 'probe'}, unknown=True, uncertain_staged_ids=[])
    assert state(store, buffered) == 'buffered'


def test_running_turn_never_steered_and_stop_health_and_busy_ignore_buffer(store):
    from azimuthd.core.edge.http.message_health import read_health
    primary = owner_input(store, 'target', 'wake')
    box = store.take_box('target')
    store.consumed(box.turn_id, [primary])
    buffered = buffer(store)
    assert store.stage_steers(box.turn_id) == ()
    Egress(store).finish(box.turn_id, TurnResult(disposition='no_reply'))
    assert store.take_box('target') is None
    assert store.force_stop('target')['cancelled_items'] == []
    assert state(store, buffered) == 'buffered'
    assert read_health(store, {}, None, False)['waiting_inputs'] == 0
    assert store._group_busy_detail(store.db, 'C1', 'slack') is None


def test_fyi_does_not_change_who_can_steer_an_owner_turn(store):
    store.put_session(replace(store.session('target'), config={
        **store.session('target').config, 'profile_preferences_file': 'profiles.json',
    }))
    background = buffer(store)
    trigger = owner_input(store, 'target', 'wake')
    box = store.take_box('target')
    assert [item.item_id for item in box.items] == [background, trigger]
    store.consumed(box.turn_id, [background, trigger])
    correction = store.ingest('target', 'correction', (Part('text', text='owner correction'),),
                              actor='U1', mode='steer', source_context={'actor_role': 'owner'})
    other = store.ingest('target', 'peer', (Part('text', text='peer follow-up'),),
                         actor='U2', mode='steer', source_context={'actor_role': 'collaborator'})

    assert [item.item_id for item in store.stage_steers(box.turn_id)] == [correction]
    assert state(store, other) == 'queued'


def test_coalesce_scoped_to_source_and_retry_never_supersedes_latest(store):
    first = buffer(store, 'first', topic='topic')
    other = buffer(store, 'other', source='other', topic='topic')
    latest = buffer(store, 'latest', topic='topic')
    assert buffer(store, 'first', topic='topic') == first
    assert state(store, first) == 'superseded'
    assert state(store, other) == state(store, latest) == 'buffered'


def test_newer_snapshot_supersedes_rolled_back_staged_snapshot(store):
    old = buffer(store, 'old', topic='topic')
    owner_input(store, 'target', 'first-wake')
    box = store.take_box('target')
    latest = buffer(store, 'latest', topic='topic')
    store.defer_unsubmitted(box.turn_id)
    retry = store.take_box('target')
    assert old not in [i.item_id for i in retry.items]
    assert latest in [i.item_id for i in retry.items]
    assert state(store, old) == 'superseded'


@pytest.mark.parametrize('kind', ['automatic', 'c2c'])
def test_runtime_wake_consumes_owner_buffer(store, kind):
    buffered = buffer(store)
    from azimuthd.core.storage.task_authority import wakeup
    seed = seed_turn(store, 'target')
    t0 = time.time()
    timer = arm_wakeup(store, 'target', kind='timer', request_key='timer', now=t0,
                       task_authority_id=task_for(store.db,'target',seed).task_id,
                       grant=grant_for(store, store.session('target'), turn_id=seed),
                       authorize_existing=lambda _:False, spec={'delay_seconds':30, 'message':'timer'})
    asyncio.run(WakeupSupervisor(store).once(now=t0+31))
    assert wakeup(store.db, timer['wakeup_id'])
    # Legacy kind normalization must retain the same authenticated timer binding.
    store.db.execute("UPDATE inbox SET kind=? WHERE actor='cortex:wakeup' AND state='queued'", (kind,))
    assert buffered in [i.item_id for i in store.take_box('target').items]


@pytest.mark.parametrize('history', ['denied', 'no_anchor', 'owner'])
def test_passive_context_never_changes_runtime_authority_or_lineage(store, history):
    from azimuthd.core.authority.identity.actors import integration_turn_authority

    paired = []
    for with_fyi in (False, True):
        sid = f'runtime-{with_fyi}'
        session = Session(sid, Target('slack', 'C1', sid), store.session('target').workspace,
                          config={'owner_user_id': 'U1'})
        store.put_session(session)
        if history != 'no_anchor':
            primary = owner_input(store, sid, 'owner-anchor')
            seed = store.take_box(sid)
            store.consumed(seed.turn_id, [primary])
            Egress(store).finish(seed.turn_id, TurnResult(disposition='no_reply'))
        buffered = None
        if with_fyi:
            buffered = buffer(store, 'FYI', sid=sid)
        if history == 'denied':
            denied = store.ingest(sid, 'service-history', (Part('text', text='service'),), kind='c2c',
                                  source_context={'c2c_provenance': 'service'})
            seed = store.take_box(sid)
            store.consumed(seed.turn_id, [denied])
            Egress(store).finish(seed.turn_id, TurnResult(disposition='no_reply'))
        from azimuthd.core.storage.task_authority import turn as task_for
        stamp = {'task_authority_id': task_for(store.db, sid, seed.turn_id).task_id} if history == 'owner' else {}
        store.ingest(sid, 'timer', (Part('text', text='runtime trigger'),), kind='automatic', source_context=stamp)
        box = store.take_box(sid)
        if with_fyi:
            assert (buffered in [i.item_id for i in box.items]) == (history == 'owner')
        snapshot = (
            integration_turn_authority(store, session, box.turn_id),
            grant_for(store, session, turn_id=box.turn_id),
        )
        assert snapshot[0] == ('slack:U1' if history == 'owner' else None)
        store.consumed(box.turn_id, [i.item_id for i in box.items])
        Egress(store).finish(box.turn_id, TurnResult(disposition='no_reply'))
        # Consumed passive rows cannot become future historical grants either.
        store.ingest(sid, 'second-timer', (Part('text', text='next trigger'),), kind='automatic', source_context=stamp)
        next_box = store.take_box(sid)
        later = (
            integration_turn_authority(store, session, next_box.turn_id),
            grant_for(store, session, turn_id=next_box.turn_id),
        )
        assert later == snapshot
        if with_fyi:
            assert state(store, buffered) == ('completed' if history == 'owner' else 'buffered')
        paired.append(snapshot)
    assert paired[0] == paired[1]


@pytest.mark.asyncio
@pytest.mark.parametrize('provenance', ['service', 'collaborator', 'unverified'])
async def test_api_rejects_nonowner_source_with_structured_error(store, provenance):
    store.ingest('source', 'taint', (Part('text', text='taint'),), kind='c2c',
                 source_context={'c2c_provenance': provenance})
    turn = store.take_box('source')
    delivery = Delivery(store, {'slack': Provider()})
    api = TaskApiHarness(store, delivery)
    async with api.client() as client:
        response = await client.post('/v1/send', headers={'X-Azimuth-Task':store.issue_lease('source',turn.turn_id)},
                                     json={'request_key': 'bad', 'mode': 'c2c', 'wake': 'next_turn',
                                           'target': asdict(store.session('target').target),
                                           'parts': [{'kind': 'text', 'text': 'FYI'}]})
        assert response.status_code == 403
        assert response.json()['detail']['code']


@pytest.mark.parametrize('flag', ['public', 'semi_public', 'companion'])
def test_passive_target_scope_is_validated_at_admission(store, flag):
    target = store.session('target')
    store.put_session(replace(target, config={**target.config, **({'access':flag} if flag in ('public','semi_public') else {flag:True})}))
    with pytest.raises(ValueError, match='passive_c2c_'):
        Egress(store).send('source', 'bad-target', target.target, (Part('text', text='FYI'),),
                           mode='c2c', request={'wake': 'next_turn', 'source_turn_id': seed_turn(store), 'target_session': target.session_id})


@pytest.mark.asyncio
@pytest.mark.parametrize('cfg,explicit,expected', [
    ({}, None, False), ({'passive_c2c_display': True}, None, True),
    ({}, True, True), ({'passive_c2c_display': True}, False, False),
])
async def test_display_defaults_and_hard_audience_boundaries(store, cfg, explicit, expected):
    provider = Provider()
    store.plugin_config = {**store.plugin_config, **cfg}
    delivery = Delivery(store, {'slack': provider})
    did = Egress(store).send('source', 'display', store.session('target').target,
                             (Part('text', text='FYI'),), mode='c2c',
                             request={'wake': 'next_turn', 'source_turn_id':seed_turn(store), 'display': explicit})
    saved = store.delivery(did)
    target = store.session('target')
    assert await delivery._should_hide_c2c_push(saved, target.target, provider, target) is not expected
    for flag in ('public', 'semi_public', 'hidden_c2c'):
        restricted = replace(target, config={**target.config, **({'access':flag} if flag in ('public','semi_public') else {flag:True})})
        assert await delivery._should_hide_c2c_push(saved, target.target, provider, restricted)
    assert await delivery._should_hide_c2c_push(saved, replace(target.target, thread='c2c-test'), provider, target)


def test_handoff_migrates_buffer_and_routes_future_delivery(store):
    from azimuthd.core.custody.outbox.lead_handoff import commit, pin_delivery
    buffered = buffer(store)
    new = store.session('other')
    commit(store, 'target', 'other', new.target, 'handoff')
    row = store.db.execute('SELECT * FROM inbox WHERE item_id=?', (buffered,)).fetchone()
    assert row['session_id'] == 'other' and json.loads(row['target']) == asdict(new.target)
    assert row['deferred_turn_id'] is None and row['state'] == 'buffered'
    did = Egress(store).send('source', 'redirect', store.session('target').target,
                             (Part('text', text='redirected'),), mode='c2c', request={'wake': 'next_turn', 'source_turn_id':seed_turn(store)})
    with store.tx():
        routed = pin_delivery(store, store.delivery(did), store.session('target').target, store.session('target'))
    assert routed['target'] == asdict(new.target)


@pytest.mark.parametrize('bundled', [False, True])
def test_media_gc_keeps_buffer_but_superseded_releases(store, tmp_path, bundled):
    from azimuthd.core.host.lifecycle.maintenance import release_transport
    asset = tmp_path / 'image.png'
    asset.write_bytes(b'image')
    did = Egress(store).send('source', 'asset', store.session('source').target, (Part('text', text='image'),))
    store.set_delivery(did, 'delivered')
    store.db.execute('INSERT INTO generated_assets VALUES(?,?,?)', (str(asset), did, time.time()))
    part = Part('image', path=str(asset))
    if bundled:
        cover = tmp_path / 'cover.png'
        cover.write_bytes(b'cover')
        part = Part('image', path=str(cover), files=({'path': str(asset)},))
    buffered = buffer(store, 'image', part=part)
    release_transport(store)
    assert asset.exists()
    store.db.execute("UPDATE inbox SET state='superseded' WHERE item_id=?", (buffered,))
    release_transport(store)
    assert not asset.exists()


def test_schema_upgrade_installs_buffered_index(tmp_path):
    path = tmp_path / 'old.db'
    class OldStore(Store):
        schema_version = 17

        def _install_authority(self):
            pass

    store = OldStore(path)
    store.db.execute('DROP INDEX inbox_buffered')
    store.db.execute('DELETE FROM cortex_schema WHERE version>=16')
    store.close()
    store = Store(path)
    assert store.db.execute("SELECT 1 FROM sqlite_schema WHERE name='inbox_buffered'").fetchone()
    store.close()
