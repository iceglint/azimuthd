from contextlib import closing
import json
from dataclasses import replace
from pathlib import Path

import httpx
import pytest

from azimuthd.core.host.composition.message_app import create_app
from azimuthd.core.edge.ports.contracts import Part, Session, Target
from azimuthd.core.custody.outbox import Delivery, Egress
from azimuthd.core.cognition.projection.prompts import build_plan_async
from azimuthd.core.host.composition.ledger import Store
from azimuthd.plugins.preferences import profiles


def rule(name, text, **fields):
    return {'id': name, 'text': text, 'sources': ['private-source'], **fields}


def data():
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


@pytest.mark.asyncio
async def test_authority_projection_uses_host_principal_and_keeps_source_restrictions(tmp_path):
    from azimuthd.core.authority.task_authority import admit_native, bind_service, ensure_service_session, grant_for

    cfg = config(tmp_path)
    registry = data()
    registry['global'] += [rule('sec-auth-allow-example', 'owner grant prose'),
                           rule('sec-auth-deny-example', 'global red line')]
    registry['channels']['C1'] += [rule('sec-auth-ask-target', 'target review requirement')]
    registry['channels']['C2'] += [rule('sec-auth-allow-source', 'source grant prose'),
                                   rule('sec-auth-deny-source', 'source red line')]
    registry['profiles']['local'] = {'name': 'attached profile', 'aliases': [], 'tags': []}
    registry['channels']['local'] = [rule('sec-auth-ask-local', 'local review requirement'),
                                     rule('local-only', 'local preference body')]
    Path(cfg['profile_preferences_file']).write_text(json.dumps(registry))

    with closing(Store(tmp_path / 'authority.db')) as store:
        store.plugin_config = {'authority_policy': {'aliases': {'slack:U1': 'owner', 'surface:U1': 'owner'}},
                               'services': {'valid-service': {'enabled': True}}}
        session = Session('s', Target('slack', 'C1', '1.1'), str(tmp_path),
                          config={**cfg, 'access': 'semi_public', 'profile_channel': 'local'})
        owner = admit_native(store, session, 'U1')
        plan = await build_plan_async(session, grant=owner,
                                      authority_origins=({'platform': 'slack', 'channel': 'C2'},))
        assert 'sec-auth-' not in plan.render_context()
        text = plan.render_turn_instructions()
        assert 'Current turn principal: slack:U1' in text
        for fragment in ('owner grant prose', 'global red line', 'target review requirement', 'source red line'):
            assert fragment in text
        assert 'source grant prose' not in text and 'private-source' not in text
        assert 'local review requirement' not in text and 'local preference body' not in plan.render_context()

        # A private profile alias applies to both projections, but does not
        # change the physical same-field check or alias an independent origin.
        private = replace(session, config={**session.config, 'access': 'private'})
        web = replace(private, target=Target('surface', 'web', 'attached'))
        for destination in (private, web):
            target = destination.target
            plan = await build_plan_async(destination, grant=admit_native(store, destination, 'U1'),
                                          authority_origins=({'platform': target.platform, 'channel': target.channel},
                                                             {'platform': 'slack', 'channel': 'C2'}))
            text = plan.render_turn_instructions()
            assert 'local preference body' in plan.render_context()
            assert text.count('local review requirement') == 1
            assert 'source red line' in text
            assert 'source grant prose' not in text and 'target review requirement' not in text

        visitor = admit_native(store, web, 'U2')
        plan = await build_plan_async(web, grant=visitor)
        assert 'local preference body' not in plan.render_context()
        assert 'local review requirement' not in plan.render_turn_instructions()

        service_session = ensure_service_session(store, 'valid-service', session.target, session.workspace)
        with store.tx():
            bind_service(store, service_session.session_id, 'valid-service')
        service = grant_for(store, service_session,
                            context={'session_id': service_session.session_id, 'caller_service': 'valid-service'})
        text = (await build_plan_async(replace(service_session, config=cfg), grant=service)).render_turn_instructions()
        assert 'service:valid-service' in text and 'global red line' in text
        assert 'owner grant prose' not in text and 'target review requirement' not in text

        member = admit_native(store, session, 'U2')
        text = (await build_plan_async(session, grant=member)).render_turn_instructions()
        assert 'owner grant prose' not in text and 'target review requirement' not in text


@pytest.mark.parametrize('metadata', [
    {'tier': 'index', 'trigger': 'a\nb'}, {'tier': 'index'}, {'tier': 'index', 'trigger': 'N', 'summary': 'no'},
    {'tier': 'cold', 'trigger': 'a'}, {'feature_gate': 'not-a-capability'}, {'roles': ['worker', 'any']},
    {'roles': ['lead', 'lead']}, {'roles': 'lead'}, {'roles': []}, {'tier': 'other'},
])
def test_invalid_projection_rejected(metadata):
    with pytest.raises(ValueError):
        profiles._blocks([{'id': 'x', 'text': 'a', 'sources': ['s'], **metadata}])


@pytest.mark.asyncio
async def test_task_lease_both_routes_and_layouts(tmp_path):
    from azimuthd.core.authority.task_authority import grant_for

    cfg = config(tmp_path)
    with closing(Store(tmp_path/'core.sqlite3')) as store:
        app = create_app(store, Delivery(store, {}), run_delivery=False,
                         service_config={'authority_policy': {'aliases': {'slack:U1': 'owner', 'qq:1': 'owner'}}})
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url='http://local') as client:
            for platform, chan, flags, actor, offered in [
                ('slack', 'C1', {}, 'U1', True),
                ('slack', 'C2', {'access': 'semi_public', 'profile_channel': 'C1'}, 'U1', False),
                ('qq', '123', {'access': 'public', 'profile_channel': 'C1'}, '1', False),
                ('slack', 'C2', {'managed_capabilities': {}}, 'U1', False),
                ('slack', 'C1', {}, 'U2', False),
            ]:
                target = Target(platform, chan, '1.1')
                session = Session(f'{platform}:{chan}:{actor}:{sorted(flags)}', target, str(tmp_path),
                                  config={**cfg, **flags})
                store.put_session(session)
                store.ingest(session.session_id, 'fixture', (Part('text', text='read'),),
                             target=target, actor=actor)
                box = store.take_box(session.session_id)
                token = store.issue_lease(session.session_id, box.turn_id)
                ctx = store.lease(token)
                grant = grant_for(store, session, context=ctx)
                plan = await build_plan_async(session, box=box, grant=grant, admission={
                    'api_base_url': 'http://local', 'task_token': token, 'session_id': session.session_id,
                })
                pref = plan.get('profile_preferences')
                receipt = pref.metadata.get('preference_projection')
                if receipt:
                    store.annotate_context_decision(box.turn_id, {'preference_read': {
                        **receipt, 'attempts': {}, 'successes': {},
                    }})
                async def read(key, rev=2, path='/v1/preferences/read'):
                    return await client.post(path, json={'key': key, 'revision': rev},
                                             headers={'X-Azimuth-Task': token})
                ok = await read('global/same')
                if not offered:
                    assert ok.status_code in (403, 404)
                    assert receipt is None
                    assert 'exact global' not in pref.text and 'Build outcomes' not in pref.text
                else:
                    assert receipt
                    assert '--summary' in pref.text and '--evidence' in pref.text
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
                    store.interrupt(box.turn_id, [i.item_id for i in box.items])
                    assert (await read('global/same')).status_code == 410


def test_inspect_prompt_only_returns_assembly_for_host_private_session(tmp_path, monkeypatch, capsys):
    from argparse import Namespace
    from azimuthd.core.host.lifecycle import cli, inspect_cli
    from azimuthd.core.runtime.sessions.session_instructions import SessionInstructions
    cfg = config(tmp_path)
    for var in ('CORTEX_SESSION_ID', 'AZIMUTH_SESSION_ID', 'AZIMUTH_TASK_TOKEN', 'CORTEX_TASK_TOKEN',
                'CORTEX_PUBLIC_SESSION', 'AZIMUTH_PUBLIC_SESSION'):
        monkeypatch.delenv(var, raising=False)
    db = tmp_path/'core.sqlite3'
    with closing(Store(db)) as store:
        for sid, platform, channel, flags in [('owner', 'slack', 'C1', {}),
                                                ('shared', 'slack', 'C2', {'access': 'semi_public'}),
                                                ('managed', 'slack', 'C3', {'managed_capabilities': {}}),
                                                ('narrowed', 'slack', 'C4', {}),
                                                ('public', 'qq', '123', {'access': 'public'})]:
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


def test_mcp_preference_transport_without_a_live_binding_cannot_execute(tmp_path):
    from azimuthd.core.edge.http.task_mcp import TaskTools, server

    db = tmp_path / 'core.sqlite3'
    with closing(Store(db)) as store:
        store.put_session(Session('s', Target('slack', 'C1'), str(tmp_path), config=config(tmp_path)))
    # Server startup is independent of which speaker will get the next turn.
    # The real projected/readable rule test above exercises the actual grant.
    fn, _ = server().tools['preference_read']
    with pytest.raises(ValueError, match='requires a bound task'):
        fn(key='global/same', revision=2)
    fn, _ = server(TaskTools(db, 's', 'http://localhost:1')).tools['preference_read']
    with pytest.raises(ValueError, match='No active task lease'):
        fn(key='global/same', revision=2)


def test_review_projects_only_its_own_explicit_hot_rules(tmp_path, monkeypatch):
    from importlib.metadata import EntryPoint
    from azimuthd.core.capabilities.plugins import plugin_registry; from azimuthd.core.cognition.projection import prompts
    from azimuthd.core.edge.ports.contracts import ContextSection

    cfg = config(tmp_path)
    registry = data()
    registry['channels']['C1'] += [
        rule('approved', 'review hot original', tier='hot', summary='review hot summary', roles=['review']),
        rule('anyone', 'channel hot any', tier='hot'),
        rule('only-worker', 'wrong role', tier='hot', roles=['worker']),
        rule('wrong-gate', 'wrong capability', tier='hot', feature_gate='host'),
        rule('cold-here', 'local cold', tier='cold', roles=['review']),
        rule('index-here', 'local index', tier='index', trigger='pointer', roles=['review']),
    ]
    Path(cfg['profile_preferences_file']).write_text(json.dumps(registry))
    s = Session('review', Target('slack', 'C1', '1.0'), str(tmp_path),
                config={**cfg, 'profile_channel': 'C2', 'context_profile': 'isolated_review'})

    calls = []
    def other(session, request):
        calls.append(request)
        return plugin_registry.ContextContribution((
            ContextSection(kind='preferences', text='other channel, valid section shape'),
            ContextSection(kind='preferences', text='external source', source='/private'),
            ContextSection(kind='preferences', text='projection receipt', metadata={'preference_projection': {}}),
            ContextSection(kind='preferences', text='old revision', metadata={'revision': 10}),
            ContextSection(kind='other', text='other context'),
        ), policy_layers=({'scope': 'global', 'blocks': []},))

    # A different context plugin can return structurally identical preferences;
    # it must not even be called in the isolated review.
    foreign = EntryPoint('foreign', 'foreign.demo:PLUGIN', plugin_registry.GROUP)
    discovered = {**plugin_registry._discover(), 'foreign': foreign}
    load_plugin = plugin_registry._load
    monkeypatch.setattr(plugin_registry, '_discover', lambda: discovered)
    monkeypatch.setattr(plugin_registry, '_load', lambda ep:
                        plugin_registry.Plugin(context=other) if ep is foreign else load_plugin(ep))
    blocks = prompts._review_blocks(s, True)
    prefs, = [b for b in blocks if b.id.startswith('review_preferences:')]
    assert prefs.source == '' and prefs.role == 'user' and not prefs.metadata
    assert prefs.text == 'Conversation preferences:\n### approved\nreview hot summary\n### anyone\nchannel hot any'
    assert calls == []
    assert not any(b.id.startswith('review_preferences:') for b in prompts._review_blocks(
        replace(s, config={**s.config, 'plugins_enabled': {'preferences': False}}), True))


def test_projection_batch_recovers_and_rolls_back(tmp_path, monkeypatch):
    from azimuthd.core.authority.identity.write_provenance import audit_fields
    from azimuthd.plugins.preferences.cold_ledger import ProfileLedger, rule_key, _read, write_json

    ledger = ProfileLedger(Path(config(tmp_path)['profile_preferences_file']))
    hot, cold, _, _ = ledger.read()
    write_json(ledger.cold_path, cold)
    proof = audit_fields('backend', 'test')
    good = rule_key('channel', 'C1', 'plain')
    missing = rule_key('channel', 'C1', 'missing')
    updates = {good: {'tier': 'hot', 'summary': 'new summary', 'roles': ['lead']}}
    for batch, revision in ((updates, 1), ({good: {'text': 'no'}}, 2),
                            ({**updates, missing: {}}, 2), ({good: {'tier': 'index'}}, 2)):
        with pytest.raises(ValueError):
            ledger.apply_projections(batch, proof, expected_revision=revision)
        assert ledger.read()[:2] == (hot, cold)
        assert not ledger.pending.exists() and not ledger.backups.exists()
    with monkeypatch.context() as mp:
        finish = ledger._finish
        def interrupted(packet, *args, **kwargs):
            # Stop between cold and hot writes, after the pending packet exists.
            write_json(ledger.cold_path, packet['cold'])
            raise RuntimeError('interrupted')
        mp.setattr(ledger, '_finish', interrupted)
        with pytest.raises(RuntimeError, match='interrupted'):
            ledger.apply_projections(updates, proof, expected_revision=2)
        assert ledger.pending.exists() and _read(ledger.path)['revision'] == 2
    assert ledger._finish == finish
    projected, synced, _, rows = ledger.read()
    assert projected['revision'] == synced['hot_revision'] == 3
    assert len(rows) == 1 and rows[0]['action'] == 'project_batch'
    assert synced['cards'][good]['history'][-1]['value'] == hot['channels']['C1'][1]
    assert projected['channels']['C1'][1] == {**hot['channels']['C1'][1], **updates[good]}
    assert ledger.apply_projections(updates, proof, expected_revision=3) is None
    ledger.apply_projections({good: {}}, proof, expected_revision=3)
    assert ledger.read()[0]['channels'] == hot['channels']
    ledger.restore(_read(ledger.backups / 'rev-00002-cli.json'), 2)
    restored, restored_cold, _, rows = ledger.read()
    assert restored['revision'] == restored_cold['hot_revision'] == 5
    assert {**restored, 'revision': 2} == hot
    assert restored_cold['cards'] == cold['cards']
    assert [row['action'] for row in rows] == ['project_batch', 'project_batch', 'rollback']


@pytest.mark.asyncio
async def test_deleted_live_route_capability_revokes_old_offer_on_all_three_paths(tmp_path, monkeypatch):
    from argparse import Namespace
    from dataclasses import asdict
    from types import SimpleNamespace
    from azimuthd.core.host.lifecycle import inspect_cli
    from azimuthd.core.cognition.projection.instructions.policy_packs import capability_facts
    from azimuthd.core.authority.task_authority import grant_for
    from azimuthd.core.policy.routes.routes import RouteTable
    from azimuthd.core.host.composition.turns import _prepare_turn
    from azimuthd.plugins.preferences import surface
    from azimuthd.surfaces.slack.product.bindings import SlackBindings

    for var in ('CORTEX_SESSION_ID', 'AZIMUTH_SESSION_ID', 'AZIMUTH_TASK_TOKEN', 'CORTEX_TASK_TOKEN',
                'CORTEX_PUBLIC_SESSION', 'AZIMUTH_PUBLIC_SESSION'):
        monkeypatch.delenv(var, raising=False)
    cfg = config(tmp_path)
    # Independent binding survives deletion of the old route-only dev grant.
    cfg['prompt_capabilities'] = {'cloud-gpu': True}
    target = Target('slack', 'C1', '1.0')
    routes, config_path, db = (tmp_path / name for name in ('routes.json', 'config.json', 'core.sqlite3'))
    config_path.write_text(json.dumps({'state_dir': str(tmp_path), 'db_path': str(db)}))
    route = {'workspace': str(tmp_path), 'prompt_capabilities': {'dev': True}}
    def write_route():
        routes.write_text(json.dumps({'schema_version': 3, 'platforms': {
            'slack': {'channels': {'C1': route}},
        }}))
    write_route()
    table = RouteTable(routes)
    SlackBindings._policy(SimpleNamespace(routes=table), cfg, target, dict(cfg))
    assert cfg['prompt_capabilities'] == {'dev': True, 'cloud-gpu': True}
    with closing(Store(db)) as store:
        session = Session('old', target, str(tmp_path), 'mock', config=cfg, session_role='lead')
        store.put_session(session)
        store.event_route_table = table
        store.plugin_config = {'authority_policy': {'aliases': {'slack:U1': 'owner'}}}
        store.ingest('old', 'offer', (Part('text', text='read'),), actor='U1', target=target)
        box = store.take_box('old')
        token = store.issue_lease('old', box.turn_id)
        lease = store.lease(token)
        offered = (await build_plan_async(session, box=box,
            grant=grant_for(store, session, context=lease),
            admission={'api_base_url': 'http://local', 'task_token': token})).get('profile_preferences')
        store.annotate_context_decision(box.turn_id, {'preference_read': offered.metadata['preference_projection']})

        async def check(active):
            _, prepared, _ = await _prepare_turn(SimpleNamespace(store=store, harness=None, config={}),
                                                  {'box': asdict(box)})
            facts = capability_facts(prepared)
            assert 'cloud-gpu' in facts and ('dev' in facts) == active
            # inspect_prompt uses asyncio.run internally; call it off the active loop.
            import asyncio
            inspection = await asyncio.to_thread(inspect_cli.inspect_prompt,
                                                 Namespace(session='old', config=config_path, json=True))
            assert 'cloud-gpu' in inspection['predicted']['capabilities']
            assert ('dev' in inspection['predicted']['capabilities']) == active
            from fastapi import FastAPI
            app = FastAPI()
            app.include_router(surface.router(SimpleNamespace(store=store, lease=lambda _: lease)))
            async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url='http://test') as client:
                response = await client.post('/v1/preferences/read',
                                             json={'revision': 2, 'key': 'global/same'},
                                             headers={'X-Azimuth-Task': token})
            assert response.status_code == (200 if active else 404)
            assert store.session('old').config['prompt_capabilities']['dev'] is True

        await check(True)
        route.pop('prompt_capabilities')
        write_route()
        assert table.reload(force=True)
        await check(False)


@pytest.mark.asyncio
@pytest.mark.parametrize('domain_key', ['audience_context', 'memory_domain'])
async def test_bound_domain_ignores_legacy_profile_key_in_prompt(tmp_path, domain_key):
    from azimuthd.core.cognition.state.memory_domain import Address, Edit, Plan, PreferenceTransaction

    session = Session('s', Target('slack', 'C1'), str(tmp_path), 'dsh', config=config(tmp_path))
    legacy = await build_plan_async(session)
    assert 'plain old body' in legacy.render_context()
    domain_path = tmp_path / 'bound'
    domain = PreferenceTransaction(domain_path, scopes=('C1',))
    domain.commit([Plan((Edit(Address('C1', 'guide'), 'Bound audience body'),))],
                  expected_revision=0, reason='test binding')
    domain_cfg = {domain_key: {'path': str(domain_path), 'scope': 'C1', 'key': 'guide'}}
    modern = await build_plan_async(replace(session, config={k: v for k, v in {**session.config, **domain_cfg}.items() if k != 'profile_preferences_file'}))
    both = await build_plan_async(replace(session, config={**session.config, **domain_cfg,
                                                         'profile_preferences_file': str(tmp_path / 'missing')}))
    assert modern.render_context() == both.render_context()
    assert 'plain old body' not in both.render_context()
    if domain_key == 'audience_context':
        assert 'Bound audience body' in both.render_context()
    assert 'Stop applying earlier preference snapshots' in both.render_context(
        continuation=True, seen=legacy.receipt_blocks(task_api_variant='shell'))
