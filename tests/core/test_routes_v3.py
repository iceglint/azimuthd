"""Real route, store and command paths; provider transports are isolated."""
import asyncio
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
import json
from pathlib import Path

import pytest

from azimuthd.core.host.lifecycle.cli import main
from azimuthd.core.edge.ports.contracts import IngressContext, ModelCommand, Session, Target
from azimuthd.core.authority.grants.files import atomic_write_json
from azimuthd.core.host.composition.control_actions import ControlExecutor
from azimuthd.core.policy.models.model_roles import resolve_effective_model
from azimuthd.harnesses.common.model_policy import refresh_model
from azimuthd.core.host.composition.route_bindings import RouteTable, validate_routes_payload
from azimuthd.core.host.composition.ledger import Store


def doc(tmp):
    return {'schema_version': 3,
            'model_roles': {'default': 'codex/model-a', 'worker': 'role:default',
                            'fast': {'harness':'agy', 'model':'model-c', 'fallbacks':['role:worker']}},
            'defaults': {'slack': {'model':'role:worker', 'workspace':str(tmp/'slack')}},
            'platforms': {'slack': {'channels': {'CONE': {'workspace':str(tmp/'slack')}}},
                          'qq': {'groups': {}}}}


def test_resolution_and_cycle(tmp_path):
    raw = doc(tmp_path)
    data = validate_routes_payload(raw)
    spec, source, role = resolve_effective_model(data, 'slack', 'CONE')
    assert (spec, source, role) == ({'harness':'codex','model':'model-a'}, 'defaults:slack', 'worker')
    assert resolve_effective_model(data, 'slack','CONE', override='role:fast', available=lambda s:s['harness']=='codex') == (
        {'harness':'codex','model':'model-a'}, 'explicit:fallback', 'fast')
    raw['model_roles']['default'] = 'role:fast'
    with pytest.raises(ValueError, match='cycle'):
        validate_routes_payload(raw)


@pytest.mark.parametrize('schema_version', [1, 2, 3])
def test_legacy_distill_role_loads_as_inert_custom_role(tmp_path, schema_version):
    from azimuthd.core.policy.models.model_roles import DEFAULT_ROLES, ROLES

    raw = doc(tmp_path)
    raw['schema_version'] = schema_version
    raw['model_roles']['distill'] = 'role:fast'
    path = tmp_path / 'routes.json'
    atomic_write_json(path, raw)
    table = RouteTable(path, root={'data_dir': str(tmp_path)})
    assert table.data['model_roles']['distill'] == 'role:fast'
    assert table.model('slack', 'CONE')[0]['model'] == 'model-a'
    assert 'distill' not in DEFAULT_ROLES and 'distill' not in ROLES


def test_public_path_isolation_and_top_level_access(tmp_path):
    raw = doc(tmp_path)
    group = {'preset':'az_like'}
    raw['platforms']['qq']['groups']['123'] = group
    root = {'data_dir':str(tmp_path)}
    good = validate_routes_payload(raw, root=root)['qq']['groups']['123']
    assert good['workspace'] == str(tmp_path/'public/123/workspace')
    assert good['access'] == 'public' and good['model_list_enabled'] is False
    group['workspace'] = str(tmp_path/'slack')
    with pytest.raises(ValueError, match='outside|overlap'):
        validate_routes_payload(raw, root=root)
    p = tmp_path/'public/123'
    p.mkdir(parents=True)
    (p/'linked').symlink_to(tmp_path/'slack')
    group['workspace'] = str(p/'linked')
    with pytest.raises(ValueError, match='symlink'):
        validate_routes_payload(raw, root=root)


def test_atomic_edits_and_reload(tmp_path):
    filename = tmp_path/'routes.json'
    atomic_write_json(filename, doc(tmp_path))
    root = {'data_dir':str(tmp_path)}
    table = RouteTable(filename, root=root)
    with ThreadPoolExecutor(max_workers=8) as pool:
        def edit(i):
            RouteTable(filename, root=root).set_model('slack',f'C{i}',f'codex/m{i}')
        list(pool.map(edit, range(20)))
    assert len(table.slack_channels()) == 21
    assert table.model('slack','C18')[0]['model'] == 'm18'
    filename.write_text('{broken')
    assert table.model('slack','C18')[0]['model'] == 'm18'
    assert table.last_error


def test_im_switch_native_safety_and_role_hot_upgrade(tmp_path):
    path = tmp_path/'routes.json'
    raw = doc(tmp_path)
    atomic_write_json(path, raw)
    with closing(Store(tmp_path/'core.sqlite3')) as core:
        core.plugin_config = {'slack_owner_user_id': 'U1'}
        table = RouteTable(path, store=core)
        target = Target('slack','CONE','1.2')
        workspace = str(tmp_path/'slack')
        old = Session('old', target, workspace, 'codex', 'native', {})
        core.put_session(refresh_model(core, old, new=True))
        context = IngressContext(source_key='slack:CONE:2.000001', actor='U1')
        result = asyncio.run(ControlExecutor(core, context=context, catalog=lambda _: (
            {'model-b':{'backend':'agy','model':'model-b'}}, [])).execute(
                ModelCommand(target=target, session_id='old', scope='channel', argument='model-b')))
        assert result.ok
        assert result.data['after']['source'] == 'route:slack:CONE'
        assert core.db.execute("SELECT 1 FROM sqlite_master WHERE name='model_defaults'").fetchone() is None
        fresh = refresh_model(core, Session('new', target, workspace, 'codex', None, {}), new=True)
        assert (fresh.harness, fresh.config['model']) == ('agy','model-b')
        assert core.session('old').native_session_id == 'native'
        raw = table.data
        from azimuthd.core.host.composition.route_bindings import edit_routes, canonical_document
        def role_update(new_spec):
            def update(value):
                value = canonical_document(value)
                value['model_roles']['worker'] = new_spec
                return value
            edit_routes(path, {}, update)
        role_update('codex/model-upgraded')
        live = refresh_model(core, core.session('old'))
        assert live.native_session_id == 'native' and live.config['model'] == 'model-upgraded'
        core.put_session(live)
        role_update('agy/would-break-native')
        live = refresh_model(core, core.session('old'))
        assert live.harness == 'codex' and live.native_session_id == 'native'
        state = json.loads(core.db.execute("SELECT data FROM sessions WHERE session_id='old'").fetchone()[0])['config']
        assert state['model_binding']['model'] == 'model-upgraded'
        assert not set(state) & {'model','effort','preferred_harness','session_choice','channel_choice','inherited_model_choice'}


def test_cli_init_routes_models_qq_and_doctor(tmp_path, capsys, monkeypatch):
    monkeypatch.setattr("azimuthd.surfaces.qq.product.configs.runtime.SHARED_PYTHON_ENV", None)
    data = tmp_path/'instance'
    main(['init','--data-dir',str(data),'--platform','qq','--harness','codex',
          '--model','model-a','--effort','medium','--no-bundled'])
    cfg = data/'config.json'
    config = json.loads(cfg.read_text())
    config['providers'] = {'qq': {'bot_user_id':'12345','authorized_senders':['23456']}}
    cfg.write_text(json.dumps(config))
    def cli(*args):
        capsys.readouterr()
        main([*args, '--config',str(cfg)])
        return json.loads(capsys.readouterr().out)
    assert cli('models','status')['roles'][0]['effective']['model'] == 'model-a'
    assert cli('models','list')['models'][0]['effort'] == 'medium'
    cli('models','set-role','worker','codex/model-w')
    bound = cli('qq','add-group','34567','--access','private','--mode','direct')
    assert bound['qq_thread_mode'] == 'direct'
    public = cli('qq','add-group','45678','--access','public','--preset','az_like')
    assert public['workspace'] == str(data/'public/45678/workspace')
    mutation = cli('route','set-model','qq:34567','role:worker')
    assert mutation['effective']['model'] == 'model-w'
    assert len(cli('route','list')['routes']) == 2
    assert cli('route','show','qq:34567')['source'] == 'route:qq:34567'
    assert cli('route','set-model','qq:34567','reset')['source'] == 'model_roles:default'
    from types import SimpleNamespace
    import httpx
    monkeypatch.setattr(httpx, 'get', lambda *a,**k: SimpleNamespace(status_code=200,json=lambda: {
        'groups':{'34567':{'group_name':'fixture'},'12345':{'group_name':'unbound'}}}))
    assert [(r['group_id'],r['bound']) for r in cli('qq','groups')['groups']] == [
        ('12345',False),('34567',True)]
    from azimuthd.core.host.lifecycle.route_cli import doctor
    settings = RouteTable(data/'routes.json', root=config).data
    assert isinstance(doctor(config, settings, cfg), list)


def test_slack_first_native_binding_uses_routes_not_stale_files(tmp_path):
    from azimuthd.surfaces.slack.product.bindings import SlackBindings
    path = tmp_path/'routes.json'
    atomic_write_json(path, doc(tmp_path))
    workspace = tmp_path/'slack'
    workspace.mkdir()
    (workspace/'.slack-harness.json').write_text('invalid legacy file')
    (tmp_path/'thread-model-policy.json').write_text('invalid legacy file')
    (tmp_path/'config.json').write_text(json.dumps({
        'team_id':'TTEST', 'channel_id':'CONE', 'workspace':str(workspace),
        'codex_home':str(tmp_path/'home'), 'channel_models':{'CNEW':'stale'},
        'model':'stale','cortex_db':str(tmp_path/'core.sqlite3')}))
    with closing(Store(tmp_path/'core.sqlite3')) as core:
        core.db.execute('CREATE TABLE model_defaults(platform,channel,choice)')
        core.db.execute("INSERT INTO model_defaults VALUES ('slack','CNEW','invalid legacy row')")
        table = RouteTable(path, store=core)
        bindings = SlackBindings(core, tmp_path/'config.json', routes=table)
        new = bindings.resolve(Target('slack','CNEW','120.002'))
        assert new.config['model_binding']['source'] == 'defaults:slack'
        assert new.config['model'] == 'model-a'


def test_slack_provision_registers_inheritance_before_first_bind(tmp_path):
    from azimuthd.surfaces.slack.product.ops.channel_provisioning import _register_core_channel
    from azimuthd.surfaces.slack.product.bindings import SlackBindings
    path = tmp_path/'routes.json'
    atomic_write_json(path, doc(tmp_path))
    cfg = tmp_path/'adapter.json'
    cfg.write_text(json.dumps({'team_id':'TTEST','channel_id':'CONE',
        'codex_home':str(tmp_path/'home'),'workspace':str(tmp_path/'slack'),'model':'stale'}))
    with closing(Store(tmp_path/'core.sqlite3')) as core:
        table = RouteTable(path, store=core)
        _register_core_channel(table,'CFIRST',{'workspace':str(tmp_path/'slack'),
                                              'codex_home':str(tmp_path/'home'),'name':'new'})
        assert 'model' not in table.slack_channel('CFIRST')
        fresh = SlackBindings(core,cfg,routes=table).resolve(Target('slack','CFIRST','1.1'))
        assert fresh.config['model_binding']['source'] == 'defaults:slack'
        assert fresh.config['model'] == 'model-a'


@pytest.mark.asyncio
async def test_declared_fallback_runs_exact_model_and_provider(tmp_path):
    from azimuthd.core.edge.ports.contracts import InputBox, InputItem, Part, TurnResult, CortexError
    from azimuthd.harnesses import FallbackHarness
    chosen = []
    def adapter():
        class Harness:
            side_effects = output_seen = submitted = False
            native_session_id = None
            async def run(self, session, box, emit):
                chosen.append((session.harness, session.config.get('model'), session.config.get('provider')))
                if session.harness == 'codex':
                    raise CortexError('usageLimitExceeded', category='harness')
                return TurnResult((Part('text', text='fallback output'),))
            async def close(self):
                pass
        return Harness()
    raw = doc(tmp_path)
    raw['model_roles']['default'] = {'harness':'codex','model':'m1',
        'fallbacks':[{'harness':'dsh','provider':'example-provider','model':'m2','effort':'low'}]}
    path = tmp_path/'routes.json'
    atomic_write_json(path, raw)
    with closing(Store(tmp_path/'core.db')) as core:
        RouteTable(path, store=core)
        session = refresh_model(core,Session('s',Target('slack','CONE','1.1'),str(tmp_path)),new=True)
        harness = FallbackHarness(session, factories={'codex':adapter,'dsh':adapter})
        async def emit(event):
            pass
        try:
            result = await harness.run(session, InputBox('box','turn','s',(InputItem(
                'item','user','steer',(Part('text',text='go'),)),)),emit)
        finally:
            await harness.close()
        assert result.parts[0].text == 'fallback output'
        assert chosen == [('codex','m1',None),('dsh','m2','example-provider')]


@pytest.mark.parametrize('version', [1, 2])
def test_guarded_writer_will_not_write_back_legacy_schema(tmp_path, version):
    from azimuthd.core.host.composition.route_bindings import edit_routes
    filename = tmp_path/'routes.json'
    legacy = {'schema_version':version,'slack':{'channels':{'CONE':{'workspace':str(tmp_path)}}}}
    atomic_write_json(filename, legacy)
    assert RouteTable(filename).data['schema_version'] == version

    def stale_edit(raw):
        raw['slack']['channels']['CONE']['name'] = 'changed'
        return raw

    with pytest.raises(ValueError, match='must write schema_version 3'):
        edit_routes(filename, {}, stale_edit)
    assert json.loads(filename.read_text()) == legacy


def test_first_channel_write_migrates_platform_only_effort(tmp_path):
    path = tmp_path/'routes.json'
    atomic_write_json(path, {'schema_version':2, 'defaults':{'slack':{
        'workspace':str(tmp_path/'work'), 'model':'legacy-model', 'effort':'high'}}})
    table = RouteTable(path)
    assert table.model('slack','CNEW')[0]['effort'] == 'high'
    table.set_model('slack','CNEW','codex/model-new')
    persisted = json.loads(path.read_text())
    model = persisted['defaults']['slack']
    assert persisted['schema_version'] == 3 and 'effort' not in model
    assert model['model'] == {'harness':'codex', 'model':'legacy-model', 'effort':'high'}
    assert table.model('slack','CNEW')[0]['model'] == 'model-new'
    assert table.model('slack','COTHER')[0]['effort'] == 'high'


def test_actual_same_harness_snapshot_never_inherits_policy_provider(tmp_path):
    from azimuthd.harnesses.common.model_policy import bind_choice
    from azimuthd.harnesses import FallbackHarness
    session = Session('s',Target('slack','CONE','1.1'),str(tmp_path),'codex','actual-native',
                      {'model':'model-b','harnesses':{'codex':{'model':'model-b','environment':{'TZ':'UTC'}}}})
    session = bind_choice(session, {'backend':'codex','provider':'provider-p','model':'model-a','effort':'high'})
    with closing(Store(tmp_path/'core.sqlite3')) as core:
        core.put_session(session)
        restored = core.session('s')
        assert restored.config['model_binding']['provider'] == 'provider-p'
        assert restored.config['model_binding']['model'] == 'model-a'
        assert restored.config['harnesses']['codex'] == {'model':'model-b','environment':{'TZ':'UTC'}}
        assert restored.config['model'] == 'model-b'
        assert 'provider' not in restored.config and 'effort' not in restored.config
        actual = FallbackHarness(restored).backend_session(restored, 'codex')
        assert actual.config.get('provider') is None
        assert actual.native_session_id == 'actual-native'


def test_preferred_agy_account_refreshes_slack_template_and_survives_pinned_choices(tmp_path):
    from azimuthd.harnesses.common.model_policy import apply_choice
    from azimuthd.surfaces.slack.product.bindings import SlackBindings, spawn_session

    path = tmp_path/'routes.json'
    raw = doc(tmp_path)
    atomic_write_json(path, raw)
    cfg = tmp_path/'adapter.json'
    cfg.write_text(json.dumps({'team_id':'TTEST','channel_id':'CONE',
        'codex_home':str(tmp_path/'home'),'workspace':str(tmp_path/'slack'),'model':'default'}))
    with closing(Store(tmp_path/'core.sqlite3')) as core:
        table = RouteTable(path, store=core)
        bindings = SlackBindings(core, cfg, routes=table)
        target = Target('slack', 'CONE')
        base = bindings.resolve(target)
        assert 'preferred_agy_account' not in base.config

        route = raw['platforms']['slack']['channels']['CONE']
        route['preferred_agy_account'] = 'account-2'
        atomic_write_json(path, raw)
        refreshed = bindings.resolve(target)
        assert refreshed.session_id == base.session_id
        assert core.session(base.session_id).config['preferred_agy_account'] == 'account-2'
        stage1 = spawn_session(core, refreshed, Target('slack','CONE','1.01'),
                              {'backend':'dsh','model':'deepseek-flash'})
        stage2 = spawn_session(core, refreshed, Target('slack','CONE','1.02'),
                              {'backend':'agy','model':'gemini-4-neon-xhigh'})
        for prior, model in ((stage1, 'gemini-4-hydrogen-medium'), (stage2, 'gemini-4-neon-high')):
            fallback = apply_choice(prior, {'backend':'agy','model': model}, bind=True)
            assert fallback.config['preferred_agy_account'] == 'account-2'
            assert fallback.config['model'] == model
        assert 'preferred_agy_account' not in spawn_session(
            core, refreshed, Target('slack','COTHER','1.01')).config
        del route['preferred_agy_account']
        atomic_write_json(path, raw)
        assert 'preferred_agy_account' not in bindings.resolve(target).config
        route['preferred_agy_account'] = '../invalid'
        with pytest.raises(ValueError, match='preferred_agy_account'):
            validate_routes_payload(raw)
