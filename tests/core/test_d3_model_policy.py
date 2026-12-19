import json

import httpx
import pytest

from azimuthd.core.host.composition.message_app import create_app
from azimuthd.core.edge.ports.contracts import Part, Session, Target
from azimuthd.core.custody.outbox import Delivery
from azimuthd.core.host.lifecycle.inspect_cli import target_facts
from azimuthd.core.policy.routes.live_policy import LivePolicy, OriginLease, PROTECTED
from azimuthd.core.policy.models.model_roles import ROLES, make_binding
from azimuthd.core.host.lifecycle.policy_cli import behavior_rollback
from azimuthd.core.policy.routes.routes import RouteTable, canonical_document
from azimuthd.core.host.composition.ledger import Store


def route_doc(workspace):
    return {'model_roles': {'default': 'codex/base', 'worker': 'codex/work',
                            'multimodal': 'agy/gemini-4-neon-high', 'trial': 'codex/trial'},
            'role_rules': [{'match': {'kind': 'handoff'}, 'role': 'coordinator'}],
            'platforms': {'slack': {'channels': {'room': {
                'workspace': str(workspace), 'model': 'role:worker', 'no_fallback': True,
                'model_roles': {'worker': 'codex/room-worker'},
                'role_rules': [{'match': {'source': 'slack:room', 'target': 'slack:room',
                                          'kind': 'repair', 'stage': 'review'}, 'role': 'trial'}],
            }}}}}


def test_removed_target_alias_override_keeps_durable_choice(tmp_path):
    from azimuthd.core.policy.models.model_selection import refresh_model

    path = tmp_path / 'routes.json'
    doc = route_doc(tmp_path)
    entry = doc['platforms']['slack']['channels']['room']
    doc['model_roles']['worker'] = 'role:trial'
    entry['model_roles'] = {'trial': 'codex/pilot'}
    path.write_text(json.dumps(doc))
    store = Store(tmp_path / 'core.db')
    RouteTable(path, store=store)
    target = Target('slack', 'room')

    def admit(name):
        session = refresh_model(store, Session(name, target, str(tmp_path), 'codex'), new=True)
        store.put_session(session)
        return store.session(name)

    old = admit('old')
    assert old.config['model'] == 'pilot'
    assert old.config['model_binding']['target_role_override'] is True
    entry.pop('model_roles')
    path.write_text(json.dumps(doc))
    old = refresh_model(store, store.session('old'))
    assert old.config['model'] == 'pilot'
    store.put_session(old)
    assert admit('new').config['model'] == 'trial'
    doc['model_roles']['trial'] = 'codex/after'
    path.write_text(json.dumps(doc))
    assert refresh_model(store, store.session('old')).config['model'] == 'pilot'
    assert refresh_model(store, store.session('new')).config['model'] == 'after'
    store.close()


def test_roles_canonical_and_bound_model(tmp_path):
    doc = canonical_document(route_doc(tmp_path))
    assert set(ROLES) <= doc['model_roles'].keys()
    assert doc['default_fallbacks'] == []
    path = tmp_path / 'routes.json'
    path.write_text(json.dumps(doc))
    table = RouteTable(path)
    model, source, role = table.model('slack', 'room')
    assert (model['model'], role, model['no_fallback']) == ('room-worker', 'worker', True)
    binding = make_binding(model, source, role)
    doc['platforms']['slack']['channels']['room']['model_roles']['worker']['model'] = 'next-worker'
    import os
    updated = path.with_suffix('.tmp')
    updated.write_text(json.dumps(doc))
    prior = path.stat()
    os.utime(updated, ns=(prior.st_atime_ns, prior.st_mtime_ns))
    updated.replace(path)
    assert path.stat().st_mtime_ns == prior.st_mtime_ns
    assert table.model('slack', 'room')[0]['model'] == 'next-worker'
    assert table.model('slack', 'room', binding=binding)[0]['model'] == 'room-worker'
    facts = target_facts({'state_dir': str(tmp_path)}, path, 'slack', 'room')
    assert facts['predicted']['roles']['worker']['model']['model'] == 'next-worker'
    assert facts['predicted']['roles']['worker']['fallback']['source'] == 'no_fallback'


@pytest.mark.asyncio
async def test_http_dispatch_selects_and_pins_role(tmp_path):
    path = tmp_path / 'routes.json'
    doc = canonical_document(route_doc(tmp_path))
    path.write_text(json.dumps(doc))
    table = RouteTable(path)
    store = Store(tmp_path / 'core.db')
    store.event_route_table = table
    target = Target('slack', 'room')
    store.put_session(Session('root', target, str(tmp_path), 'codex'))

    class Wire:
        def conversation_target(self, target, receipt):
            return Target(target.platform, target.channel, receipt['message_id'])

        async def send(self, target, part, key, receipt, checkpoint):
            return {'confirmed': True, 'message_id': '200.000001'}

        async def inspect(self, target, part, key, receipt):
            return receipt

    delivery = Delivery(store, {'slack': Wire()})
    catalog = lambda _: ({
        'test': {'backend': 'codex', 'model': 'test', '_supported_efforts': ['low', 'high']},
        'oc/test': {'backend': 'opencode', 'provider': 'test', 'model': 'test',
                    'opencode_variants': ['low']},
    }, [])
    app = create_app(store, delivery, run_delivery=False, route_table=table, catalog=catalog,
                     service_config={'slack_owner_user_id': 'owner'})
    store.ingest('root', 'user', (Part('text', text='test'),), actor='owner')
    box = store.take_box('root')
    token = store.issue_lease('root', box.turn_id)
    payload = {'mode': 'c2c', 'destination': 'new_thread', 'request_key': 'repair',
               'target': {'platform': 'slack', 'channel': 'room'},
               'parts': [{'kind': 'text', 'text': 'test'}], 'dispatch_kind': 'repair', 'stage': 'review'}
    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url='http://test',
                                 headers={'X-Azimuth-Task': token}) as client:
        response = await client.post('/cortex/v1/send', json={**payload, 'model': 'test-high', 'effort': 'low'})
        assert response.status_code == 422 and response.json()['detail']['code'] == 'conflicting_effort', response.text
        accepted = await client.post('/cortex/v1/send', json=payload)
        assert accepted.status_code == 202, accepted.text
        key = accepted.json()['delivery_id']
        saved = json.loads(store.delivery(key)['request'])
        assert saved['model_choice']['role'] == saved['model_choice']['model'] == 'trial'
        assert saved['model_choice']['no_fallback'] is True
        doc['model_roles']['trial']['model'] = 'next-trial'
        path.write_text(json.dumps(doc))
        replay = await client.post('/cortex/v1/send', json=payload)
        assert replay.json()['delivery_id'] == key
        assert (await client.post('/cortex/v1/send', json={**payload, 'stage': 'ship'})).status_code == 409
        await delivery.once()
        row = store.delivery(key)
        assert row['state'] == 'delivered', row
        child = store.session(json.loads(row['request'])['target_session'])
        assert child.config['model_binding']['role'] == child.config['model'] == 'trial'
        explicit = await client.post('/cortex/v1/send', json={**payload, 'request_key': 'explicit', 'role': 'worker'})
        assert explicit.status_code == 202, explicit.text
        saved = json.loads(store.delivery(explicit.json()['delivery_id'])['request'])
        assert saved['model_choice']['model'] == 'room-worker'

        # A role-local stop does not govern a different explicitly chosen route.
        entry = doc['platforms']['slack']['channels']['room']
        entry['no_fallback'] = False
        doc['model_roles']['trial']['no_fallback'] = True
        doc['fallback_rules'] = [{'match': {'harness': 'codex', 'model': 'test'},
                                  'fallbacks': ['codex/backup']}]
        path.write_text(json.dumps(doc))
        from azimuthd.core.policy.models.model_roles import choice_spec, fallback_policy
        for hard_stop in (False, True):
            entry['no_fallback'] = hard_stop
            path.write_text(json.dumps(doc))
            response = await client.post('/cortex/v1/send', json={
                **payload, 'request_key': f'explicit-{hard_stop}', 'model': 'test'})
            assert response.status_code == 202, response.text
            choice = json.loads(store.delivery(response.json()['delivery_id'])['request'])['model_choice']
            assert bool(choice.get('no_fallback')) == hard_stop
            candidates = fallback_policy(table.data, choice_spec(choice))['fallbacks']
            assert [x['model'] for x in candidates] == ([] if hard_stop else ['backup'])

        lead = Session('lead', Target('slack', 'room', '100.000001'), str(tmp_path), 'codex')
        store.put_session(lead)
        from azimuthd.core.authority.task_authority import context_task, grant_for, set_plan
        store.ingest('lead', 'handoff-owner', (Part('text', text='hand off'),), actor='owner')
        lead_turn = store.take_box('lead')
        lease = store.lease(store.issue_lease('lead', lead_turn.turn_id))
        assert grant_for(store, lead, context=lease).allows('lead_handoff')
        set_plan(store, lease, 1, {'intent_summary': 'Keep the accepted handoff choice'})
        lead_path = '/cortex/v1/context/lead-handoff'
        headers = {'X-Azimuth-Task': lease['token']}
        body = {'request_key': 'handoff-retry', 'title': 'Phase', 'brief': 'Brief', 'stage': 'review'}
        first = await client.post(lead_path, json=body, headers=headers)
        assert first.status_code == 202, first.text
        did = first.json()['delivery_id']
        assert first.json()['state'] != 'delivered'
        doc['model_roles']['unsupported'] = {'harness': 'opencode', 'provider': 'test',
                                             'model': 'test', 'effort': 'high'}
        doc['role_rules'][0]['role'] = 'unsupported'
        path.write_text(json.dumps(doc))
        retry = await client.post(lead_path, json=body, headers=headers)
        assert retry.status_code == 202 and retry.json()['delivery_id'] == did, retry.text
        assert json.loads(store.delivery(did)['request'])['task_authority_id'] == context_task(store, lease).task_id
        conflict = await client.post(lead_path, json={**body, 'stage': 'ship'}, headers=headers)
        assert conflict.status_code == 409 and conflict.json()['detail']['code'] == 'request_key_conflict'
        fresh = await client.post(lead_path, json={**body, 'request_key': 'fresh'}, headers=headers)
        assert fresh.status_code == 422 and fresh.json()['detail']['code'] == 'unsupported_effort', fresh.text
        store.interrupt(lead_turn.turn_id, [item.item_id for item in lead_turn.items])
        denied = await client.post(lead_path, json=body, headers=headers)
        assert denied.status_code == 410 and denied.json()['detail']['code'] == 'task_lease_inactive', denied.text
    store.close()


def test_domain_and_authority_replacement(tmp_path):
    path = tmp_path / 'policy.json'
    base = {'version': 1, 'defaults': {'domains': {'compute': {'queue': 'default', 'slots': 2}},
                                      'constraints': {'data.branch': ['stable']}},
            'groups': {'slack:room': {'domains': {'compute': {'slots': 1}},
                                     'constraints': {'data.branch': ['preview']}}}}
    path.write_text(json.dumps(base))
    policy = LivePolicy(path)
    room, other = Target('slack', 'room'), Target('slack', 'else')
    assert policy.domain('compute')['values'] == {'queue': 'default', 'slots': 2}
    assert policy.domain('compute', target=room)['values'] == {'queue': 'default', 'slots': 1}
    assert 'preview' not in json.dumps(policy.explain(room))
    lease = OriginLease('owner', 'slack', 'room', 'u', ('data.branch',))
    outsider = OriginLease('owner', 'slack', 'else', 'u', ('data.branch',))
    assert policy.require_values(lease, 'data.branch', 'preview') is None
    assert policy.require_values(outsider, 'data.branch', 'stable') is None
    for claim, requested, destination in [(lease, ['preview', 'stable'], room),
                                          (outsider, 'preview', other), (outsider, 'preview', room)]:
        with pytest.raises(PermissionError, match='^task_capability_denied$'):
            policy.require_values(claim, 'data.branch', requested, target=destination)
    for field in PROTECTED:
        with pytest.raises(ValueError, match='protected'):
            policy.document.parse(json.dumps({'version': 2, 'groups': {},
                'defaults': {'domains': {'compute': {f'alias.{field}': None}}}}).encode())
    rolled = behavior_rollback(base, {'version': 0, 'groups': {}})
    assert rolled['defaults']['constraints'] == base['defaults']['constraints']
    assert rolled['groups']['slack:room']['constraints'] == base['groups']['slack:room']['constraints']
    path.write_text('{invalid')
    with pytest.raises(PermissionError):
        policy.require_values(lease, 'data.branch', ['preview'])
