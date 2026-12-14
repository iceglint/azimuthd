from contextlib import closing
import json
from dataclasses import replace

import httpx
import pytest

from azimuthd.core.api import create_app
from azimuthd.core.contracts import Part, Session, Target
from azimuthd.core.egress import Delivery
from azimuthd.core.prompts import build_plan_async
from azimuthd.core.store import Store
from azimuthd.plugins.preferences import profiles


def data():
    def rule(name, text, **fields):
        return {'id': name, 'text': text, 'sources': ['private-source'], **fields}
    return {
        'schema_version': 1, 'revision': 2, 'team_id': 'T1', 'owner_user_id': 'U1',
        'profiles': {c: {'name': n, 'aliases': [], 'tags': []}
                     for c, n in [('C1', 'inside'), ('C2', 'outside'), ('123', 'shared')]}, 'tags': {},
        'global': [rule('same', 'exact global original ', tier='index', trigger='Build outcomes',
                        roles=['lead', 'worker'], feature_gate='dev'),
                   rule('hidden-index', 'dev only full', tier='index', trigger='Only reviews',
                        roles=['review']),
                   rule('cold', 'unpublished cold', tier='cold')],
        'channels': {'C1': [rule('same', 'exact channel original', summary='hot summary'),
                            rule('plain', 'plain old body')],
                     'C2': [rule('off-target', 'different profile private body')],
                     '123': [rule('own', 'shared local only')]},
    }


def config(tmp_path):
    filename = tmp_path/'pref.json'
    filename.write_text(json.dumps(data()))
    return {'profile_preferences_file': str(filename), 'team_id': 'T1', 'owner_user_id': 'U1',
            'prompt_capabilities': {'dev': True}}


def test_management_and_runtime_have_disjoint_fields(tmp_path):
    cfg = config(tmp_path)
    raw = profiles.for_channel(cfg, 'C1')
    model, readable = profiles.model_view(raw, role='solo', gates={'dev'}, index=True)
    assert raw['layers'][0]['blocks'][0]['text'] == 'exact global original '
    assert len(readable) == 3
    assert model['index'][0]['entries'] == [{'id': 'same', 'trigger': 'Build outcomes'}]
    assert [b['text'] for layer in model['layers'] for b in layer['blocks']] == ['hot summary', 'plain old body']
    wire = json.dumps(model)
    for secret in ('unpublished cold', 'hidden-index', 'dev only full', 'private-source', 'exact global original',
                   'exact channel original', 'different profile private body', 'feature_gate'):
        assert secret not in wire
    gated, _ = profiles.model_view(raw, role='solo', index=True)
    assert not gated['index']


@pytest.mark.parametrize('metadata', [
    {'tier': 'index', 'trigger': 'a\nb'}, {'tier': 'index'}, {'tier': 'index', 'trigger': 'N', 'summary': 'no'},
    {'tier': 'cold', 'trigger': 'a'}, {'feature_gate': 'not-a-capability'}, {'roles': ['worker', 'any']},
    {'roles': ['lead', 'lead']}, {'roles': 'lead'}, {'roles': []}, {'tier': 'other'},
])
def test_invalid_projection_rejected(metadata):
    with pytest.raises(ValueError):
        profiles._blocks([{'id': 'x', 'text': 'a', 'sources': ['s'], **metadata}])


@pytest.mark.asyncio
async def test_task_lease_both_routes_and_layouts(tmp_path, monkeypatch):
    cfg = config(tmp_path)
    with closing(Store(tmp_path/'core.sqlite3')) as store:
        app = create_app(store, Delivery(store, {}), run_delivery=False)
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url='http://local') as client:
            for platform, chan, flags, actor_role in [
                ('slack', 'C1', {}, 'owner'),
                ('slack', 'C2', {'semi_public': True, 'profile_channel': 'C1'}, 'owner'),
                ('qq', '123', {'public': True, 'profile_channel': 'C1'}, 'owner'),
                ('slack', 'C2', {'managed_capabilities': {}}, 'owner'),
                ('slack', 'C1', {}, 'collaborator'),
            ]:
                session = Session(f'{platform}:{chan}:{actor_role}:{sorted(flags)}', Target(platform, chan, '1.1'), str(tmp_path),
                                  config={**cfg, **flags})
                store.put_session(session)
                store.ingest(session.session_id, 'fixture', (Part('text', text='read'),), actor='U1',
                             source_context={'actor_role': actor_role})
                box = store.take_box(session.session_id)
                token = store.issue_lease(session.session_id, box.turn_id)
                plan = await build_plan_async(session, box=box, admission={
                    'api_base_url': 'http://local', 'task_token': token, 'session_id': session.session_id,
                })
                pref = plan.get('profile_preferences')
                receipt = pref.metadata.get('preference_projection')
                if receipt:
                    store.annotate_context_decision(box.turn_id, {'preference_read': {
                        **receipt, 'attempts': {}, 'successes': {},
                    }})
                async def read(key, rev=2, path='/v1/preferences/read'):
                    return await client.post(path, json={'key': key, 'revision': rev}, headers={'X-Cortex-Task': token})
                ok = await read('global/same')
                if flags or actor_role != 'owner':
                    assert ok.status_code == (403 if 'managed_capabilities' in flags else 404)
                    assert receipt is None
                    assert 'exact global' not in pref.text and 'Build outcomes' not in pref.text
                else:
                    assert receipt
                    assert ok.json() == {'key': 'global/same', 'revision': 2, 'text': 'exact global original ', 'complete': True}
                    other = await read('channel:C1/same', path='/cortex/v1/preferences/read')
                    assert other.json()['text'] == 'exact channel original'
                    assert (await read('global/same', 1)).status_code == 409
                    unknown = await read('missing')
                    for key in ('same', 'global/cold', 'global/hidden-index', 'channel:C2/off-target'):
                        blocked = await read(key)
                        assert blocked.status_code == 404 and blocked.json() == unknown.json()
                    assert (await read('global/same')).status_code == 200
                    obs = json.loads(store.active_turn(session.session_id)['context_decision'])['preference_read']
                    assert len(obs['attempts']) == len(obs['successes']) == 1
                    assert 'original' not in json.dumps(obs)
                    # The durable session stays private; only the live route narrows.
                    from azimuthd.core.routes import RouteTable
                    from azimuthd.plugins.preferences import surface
                    routes = tmp_path/'routes.json'
                    table = RouteTable(routes)
                    store.event_route_table = table

                    def narrow():
                        routes.write_text(json.dumps({'schema_version': 3, 'platforms': {
                            'slack': {'channels': {'C1': {'workspace': str(tmp_path), 'managed_capabilities': {}}}},
                        }}))
                        assert table.reload(force=True), table.last_error
                        assert table.route('slack', 'C1')['managed_capabilities'] == {}

                    # Tighten the route after the file read but before releasing text.
                    run = surface.run_in_threadpool
                    async def narrow_after_read(*args):
                        result = await run(*args)
                        narrow()
                        return result
                    with monkeypatch.context() as patch:
                        patch.setattr(surface, 'run_in_threadpool', narrow_after_read)
                        assert (await read('global/same')).json() == unknown.json()
                    assert (await read('global/same')).json() == unknown.json()
                    store.event_route_table = None
                    # Visibility can narrow after the marker was issued.
                    store.put_session(replace(session, config={**cfg, 'semi_public': True}))
                    assert (await read('global/same')).status_code == 404


def test_inspect_prompt_only_returns_assembly_for_host_private_session(tmp_path, monkeypatch, capsys):
    from argparse import Namespace
    from azimuthd.core import cli, inspect_cli
    from azimuthd.core.session_instructions import SessionInstructions
    cfg = config(tmp_path)
    for var in ('CORTEX_SESSION_ID', 'AZIMUTH_SESSION_ID', 'AZIMUTH_TASK_TOKEN', 'CORTEX_TASK_TOKEN',
                'CORTEX_PUBLIC_SESSION', 'AZIMUTH_PUBLIC_SESSION'):
        monkeypatch.delenv(var, raising=False)
    db = tmp_path/'core.sqlite3'
    with closing(Store(db)) as store:
        for sid, platform, channel, flags in [('owner', 'slack', 'C1', {}),
                                                ('shared', 'slack', 'C2', {'semi_public': True}),
                                                ('managed', 'slack', 'C3', {'managed_capabilities': {}}),
                                                ('narrowed', 'slack', 'C4', {}),
                                                ('public', 'qq', '123', {'public': True})]:
            store.put_session(Session(sid, Target(platform, channel), str(tmp_path),
                              config={**cfg, **flags, 'context': 'PRIVATE CONTENT'}))
    cfg_path = tmp_path/'config.json'
    cfg_path.write_text(json.dumps({'state_dir': str(tmp_path), 'db_path': str(db)}))
    (tmp_path/'routes.json').write_text(json.dumps({'schema_version': 3, 'platforms': {
        'slack': {'channels': {'C4': {'workspace': str(tmp_path), 'managed_capabilities': {}}}},
    }}))
    def inspect(sid):
        return inspect_cli.inspect_prompt(Namespace(session=sid, config=cfg_path, json=True))
    owner = inspect('owner')
    assert owner['predicted']['packs'] == ['general', 'developer']
    assert owner['driver_sent'] == owner['consumed'] == 'unknown'
    assert 'PRIVATE CONTENT' not in json.dumps(owner)
    def must_not_decode(*args):
        pytest.fail('unavailable bindings must not hydrate stored instructions')
    monkeypatch.setattr(SessionInstructions, 'decode', must_not_decode)
    for sid in ('shared', 'public', 'managed', 'narrowed', 'missing'):
        assert inspect(sid) == {'state': 'unavailable'}
        cli.main(['prompts', 'list', '--config', str(cfg_path), '--session', sid])
        assert json.loads(capsys.readouterr().out) == {'state': 'unavailable'}
    monkeypatch.setenv('AZIMUTH_SESSION_ID', 'a task')
    assert inspect('owner') == {'state': 'unavailable'}


def test_historical_sourceless_tombstone_does_not_revive_rule():
    registry = data()
    record = {'sources': [], 'removed': True}
    registry['rule_history'] = {json.dumps(['global', None, 'revoked']): record}
    profiles.validate(registry)
    assert not any(b['id'] == 'revoked' for layer in profiles.for_channel({}, 'C1', data=registry)['layers']
                   for b in layer['blocks'])
    record['removed'] = False
    with pytest.raises(ValueError, match='active history'):
        profiles.validate(registry)


@pytest.mark.parametrize('flags,offered', [({}, True), ({'semi_public': True}, False),
                                          ({'public': True}, False), ({'managed_capabilities': {}}, False)])
def test_native_catalog_only_offers_preference_read_on_compatible_binding(tmp_path, flags, offered):
    from azimuthd.core.task_mcp import TaskTools, server
    db = tmp_path/'core.sqlite3'
    with closing(Store(db)) as store:
        store.put_session(Session('s', Target('slack', 'C1'), str(tmp_path), config={**config(tmp_path), **flags}))
    tools = TaskTools(db, 's', 'http://localhost:1')
    assert ('preference_read' in server(tools).tools) is offered
    assert 'preference_read' not in server().tools
