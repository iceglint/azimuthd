"""Authority continuity through durable admission, delivery and handoff."""
from contextlib import closing
import json
import pytest

from azimuthd.core.authority.task_authority import grant_for
from azimuthd.core.edge.ports.contracts import Part, Session, Target
from azimuthd.core.custody.outbox import Delivery, Egress
from azimuthd.core.host.composition.ledger import Store
from azimuthd.core.storage import task_authority as ledger

PARTS = (Part('text', text='owner request'),)


def session(store, tmp_path, sid, *, channel='private', **cfg):
    result = Session(sid, Target('slack', channel, sid), str(tmp_path),
                     config={'owner_user_id': 'U1', 'team_id': 'T1', **cfg})
    store.put_session(result)
    return result


def turn(store, sid, *, key='native-owner'):
    store.plugin_config = {**getattr(store, 'plugin_config', {}), 'slack_owner_user_id': 'U1'}
    store.ingest(sid, key, PARTS, actor='U1')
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
async def test_formal_handoff_moves_writer_without_reissuing_authority(tmp_path):
    from azimuthd.core.custody.outbox.lead_handoff import enqueue
    store = Store(tmp_path / 'd2.sqlite3')
    try:
        lead = session(store, tmp_path, 'lead')
        box = turn(store, lead.session_id)
        original = ledger.turn(store.db, lead.session_id, box.turn_id)
        delivery = Delivery(store, {'slack': DummySurface()})
        did = enqueue(store, lead, Target('slack', lead.target.channel), 'handoff',
                      'Fresh lead', 'handoff', template=lead,
                      choice={'backend': 'codex', 'model': 'default'}, source_turn_id=box.turn_id)
        while await delivery.once():
            if store.delivery(did)['state'] == 'delivered':
                break
        assert store.delivery(did)['state'] == 'delivered', store.delivery(did)['error']
        successor = store.session(lead.session_id).config['superseded_by']['session_id']
        box = store.take_box(successor)
        task = ledger.turn(store.db, successor, box.turn_id)
        assert task.task_id == original.task_id and task.revision == original.revision
        assert task.writer_session_id == successor
        assert task.origin_actor == 'slack:U1'
        assert grant_for(store, store.session(successor), turn_id=box.turn_id).allows('host_ops')
    finally:
        store.close()


def test_schema17_passive_fyi_does_not_anchor_authority(tmp_path):
    from test_wave0_compat import remove_d2_schema
    path = tmp_path / 'd2.sqlite3'
    store = Store(path)
    source = session(store, tmp_path, 'owner')
    store.ingest(source.session_id, 'auto', PARTS, kind='automatic')
    box = store.take_box(source.session_id)
    store.ingest(source.session_id, 'fyi', PARTS, kind='c2c', mode='queue',
                 source_context={'c2c_provenance': 'owner'})
    store.db.execute("UPDATE inbox SET turn_id=?,state='completed' WHERE source_key IN ('auto','fyi')",
                     (box.turn_id,))
    # Model the historical persisted row, not modern passive delivery admission.
    store.db.execute("UPDATE inbox SET mode='passive' WHERE source_key='fyi'")
    remove_d2_schema(store.db)
    store.db.execute("DELETE FROM turn_task_authority")
    store.db.execute("DELETE FROM task_authority")
    assert store.db.execute('SELECT max(version) FROM cortex_schema').fetchone()[0] == 17
    store.close()
    store = Store(path)
    with closing(store):
        task = ledger.turn(store.db, source.session_id, box.turn_id)
        assert task and task.origin_actor == 'unverified'
        token = store.issue_lease(source.session_id, box.turn_id)
        grant = grant_for(store, source, context=store.lease(token))
        assert grant.allows('reply.final') and not grant.allows('host_ops')
        assert not grant.prompt_profile.human_authority and not grant.prompt_profile.private_context
        assert not store.db.execute("SELECT 1 FROM task_authority WHERE origin_actor='owner'").fetchone()


@pytest.mark.parametrize('mode', ['display', 'c2c'])
def test_unstructured_retry_preserves_host_stamps(tmp_path, mode):
    store = Store(tmp_path / 'retry.db')
    try:
        source = session(store, tmp_path, 'source')
        dest = session(store, tmp_path, 'dest')
        owner = turn(store, source.session_id)
        request = {'source_turn_id': owner.turn_id, 'source_label': 'original'}
        egress = Egress(store)
        delivery_id = egress.send(source.session_id, 'same', dest.target, PARTS, mode=mode, request=request)
        frozen = json.loads(store.delivery(delivery_id)['request'])
        assert frozen['task_authority_id'] == owner.turn_id
        assert egress.send(source.session_id, 'same', dest.target, PARTS, mode=mode, request=dict(request)) == delivery_id
        assert json.loads(store.delivery(delivery_id)['request']) == frozen
        with pytest.raises(ValueError, match='request_key is already bound'):
            egress.send(source.session_id, 'same', dest.target, PARTS, mode=mode,
                        request={**request, 'source_label': 'different'})
    finally:
        store.close()


@pytest.mark.parametrize('failure', ['zero', 'legacy_zero', 'uncertain', 'partial', 'no_evidence'])
async def test_failed_pin_after_two_formal_handoffs(tmp_path, failure):
    from dataclasses import asdict
    from azimuthd.core.custody.outbox.lead_handoff import enqueue
    from azimuthd.core.runtime.sessions.lead_state import pin_delivery

    with closing(Store(tmp_path / 'lead-retry.db')) as store:
        lead = session(store, tmp_path, 'lead')
        worker = session(store, tmp_path, 'worker')
        first_turn = turn(store, lead.session_id)
        worker_turn = turn(store, worker.session_id)
        surface = DummySurface()
        delivery = Delivery(store, {'slack': surface})
        egress = Egress(store)
        request = {'source_turn_id': worker_turn.turn_id, 'original_parts': [asdict(p) for p in PARTS]}
        failed_id = egress.send(worker.session_id, 'callback', lead.target, PARTS, mode='c2c', request=request)
        with store.tx():
            pin_delivery(store, store.claim_delivery(), lead.target, lead)
            error = {
                'zero': {'definite_zero_external_effect': True},
                'legacy_zero': {'definite_prewrite_failure': True, 'attempt': 1, 'operation': 'send'},
                'uncertain': {'uncertain_deadline': 123, 'definite_zero_external_effect': True},
                'partial': {'definite_zero_external_effect': True},
                'no_evidence': {},
            }[failure]
            if failure == 'partial':
                store.checkpoint(failed_id, 0, {'image_pages': [{'message_id': 'receipt'}]})
            store.set_delivery(failed_id, 'delivery_failed', error={'code': 'fixture_failure', **error})
        before = store.delivery(failed_id)
        current, box = lead, first_turn
        for key in ('cut-1', 'cut-2'):
            handoff = enqueue(store, current, Target('slack', lead.target.channel), key, 'New Lead', 'brief',
                              template=current, choice={'backend': 'codex', 'model': 'default'},
                              source_turn_id=box.turn_id)
            while await delivery.once():
                if store.delivery(handoff)['state'] == 'delivered':
                    break
            assert store.delivery(handoff)['state'] == 'delivered', store.delivery(handoff)['error']
            current = store.session(store.session(current.session_id).config['superseded_by']['session_id'])
            box = store.take_box(current.session_id)
            store.consumed(box.turn_id, [item.item_id for item in box.items])
        while await delivery.once():
            pass
        sent_before = len(surface.sent)
        import httpx
        from azimuthd.core.host.composition.message_app import create_app
        app = create_app(store, delivery, run_delivery=False)
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url='http://task',
                                     headers={'X-Azimuth-Task': store.issue_lease(worker.session_id, worker_turn.turn_id)}) as api:
            response = await api.post('/v1/retry/' + failed_id)
        if failure not in ('zero', 'legacy_zero'):
            assert response.status_code == 409, response.text
            assert response.json()['detail']['code'] == 'lead_c2c_retired_after_failed_delivery'
            assert store.delivery(failed_id) == before
            assert len(surface.sent) == sent_before
            return

        assert response.status_code == 202 and response.json()['state'] == 'pending', response.text
        rebound = store.delivery(failed_id)
        for name in ('delivery_id', 'error', 'attempts', 'parts', 'request_key'):
            assert rebound[name] == before[name]
        new_request, old_request = (json.loads(row['request']) for row in (rebound, before))
        for name in ('requested_target', 'task_authority_id'):
            assert new_request[name] == old_request[name]
        assert new_request['lead_route_pinned'] == current.session_id
        assert egress.send(worker.session_id, 'callback', lead.target, PARTS, mode='c2c',
                           request=request) == failed_id
        with pytest.raises(ValueError, match='bound to different'):
            egress.send(worker.session_id, 'callback', current.target, PARTS, mode='c2c', request=request)
        while await delivery.once():
            if store.delivery(failed_id)['state'] == 'delivered':
                break
        receipt = store.delivery(failed_id)
        assert receipt['state'] == 'delivered', receipt['error']
        assert store.db.execute("SELECT session_id FROM inbox WHERE item_id=?",
                                (receipt['target_item'],)).fetchone()[0] == current.session_id
        # Display consumes all original parts at the new Lead, not the old one.
        assert surface.sent[sent_before:]
        assert all(address == current.target for address, _ in surface.sent[sent_before:])


@pytest.mark.parametrize('case', [
    'bound_owner', 'different_creator', 'authorized_member', 'public_source', 'public_origin_domain', 'public_lease',
])
async def test_legacy_qq_schedule_provenance_survives_real_outbox(tmp_path, case):
    from route_test_support import install_routes
    from azimuthd.core.authority.model import TaskAuthority

    with closing(Store(tmp_path / 'schedule-outbox.db')) as store:
        store.plugin_config = {'qq_owner_user_id': '20'}
        if case == 'authorized_member':
            store.plugin_config['authority_policy'] = {'rules': [
                {'user': 'qq:21', 'field': field, 'level': 'member'}
                for field in ('qq:12', 'slack:private')]}
        qq, other, slack = (tmp_path / name for name in ('qq12', 'qq13', 'slack'))
        for workspace in (qq, other, slack):
            workspace.mkdir()
        source = Session('qq-worker', Target('qq', '12'), str(qq),
                         config={'qq_owner_user_id': '20', 'access': 'public' if case == 'public_source' else 'private'})
        store.put_session(source)
        dest = session(store, slack, 'target')
        route = {'workspace': str(qq), 'access': source.config['access']}
        if case in ('different_creator', 'authorized_member'):
            route['exposure'] = {'allowed_c2c_fields': ['slack:private']}
        install_routes(store, tmp_path,
            qq={'12': route,
                '13': {'workspace': str(other), 'access': 'public'}},
            slack={'private': {'workspace': str(slack), 'access': 'private'}})
        actor = 'qq:21' if case in ('different_creator', 'authorized_member') else 'qq:20'
        task_id = 'qq-schedule:origin:plan'
        with store.tx():
            ledger.create(store.db, TaskAuthority(task_id,
                actor,
                'qq:13' if case == 'public_origin_domain' else 'qq:12', task_id, determined_level='full'))
        store.ingest(source.session_id, 'scheduled', PARTS, actor='cortex:qq_schedule', kind='automatic',
                     source_context={'task_authority_id': task_id})
        if case == 'public_lease':
            from dataclasses import replace
            store.put_session(replace(source, config={'access': 'public'}))
        box = store.take_box(source.session_id)
        if case == 'public_lease':
            store.put_session(source)
        assert ledger.turn(store.db, source.session_id, box.turn_id).task_id == task_id
        grant = grant_for(store, source, turn_id=box.turn_id)
        assert (grant.audience == 'public') == (case in {'public_lease', 'public_source'})
        req = {'source_turn_id': box.turn_id}
        if case not in ('bound_owner', 'authorized_member'):
            assert not grant.allows('c2c_send', 'slack:private')
            with pytest.raises(PermissionError, match='c2c_target_outside_scope'):
                Egress(store).send(source.session_id, 'send', dest.target, PARTS, mode='c2c', request=req)
            assert not store.db.execute('SELECT 1 FROM deliveries').fetchone()
            return
        assert grant.allows('host_ops') is (case == 'bound_owner')
        did = Egress(store).send(source.session_id, 'send', dest.target, PARTS, mode='c2c', request=req)
        row = store.delivery(did)
        assert json.loads(row['request'])['task_authority_id'] == task_id
        delivery = Delivery(store, {'slack': DummySurface()})
        assert await delivery.once()
        row = store.delivery(did)
        assert row['state'] == 'delivered', row['error']
        received = store.db.execute('SELECT source_context FROM inbox WHERE item_id=?',
                                    (row['target_item'],)).fetchone()
        assert json.loads(received['source_context'])['task_authority_id'] == task_id
        target = store.take_box(dest.session_id)
        assert ledger.turn(store.db, dest.session_id, target.turn_id).origin_actor == actor
        assert grant_for(store, dest, turn_id=target.turn_id).allows('host_ops') is (case == 'bound_owner')
