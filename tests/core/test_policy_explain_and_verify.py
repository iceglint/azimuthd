import json
import pytest
from azimuthd.core.host.lifecycle.cli import main


def test_live_parser_no_delivery(tmp_path,capsys):
    config = tmp_path/'config.json'
    routes = tmp_path/'routes.json'
    config.write_text(json.dumps({'route_trust_bindings':{'slack:A':'private'}}))
    routes.write_text(json.dumps({'archetypes':{'base':{'tags':['Ops']}},
        'platforms':{'slack':{'channels':{'A':{'workspace':str(tmp_path),'archetype':'base'},
                                           'B':{'workspace':str(tmp_path)}}}}}))
    def run(action,*args):
        main(['policy',action,'--json','--config',str(config),'--routes',str(routes),*args])
        return json.loads(capsys.readouterr().out)
    assert run('verify')['ok']
    row = run('explain','--route','slack:A')['routes']['slack:A']
    assert row['tags'] == ['ops'] and row['field_origins']['tags'] == 'archetype:base'
    projection = run('explain','--audience','public')['routes']
    assert set(projection) == {'slack:B'}
    assert set(projection['slack:B']) == {'trust_tier','plugins','assets'}
    assert set(tmp_path.iterdir()) == {config,routes}


def test_auxiliary_purposes_are_checked_and_only_owner_sees_reasons(tmp_path, capsys):
    from azimuthd.harnesses.common.auth_accounts import Accounts

    config, routes = tmp_path / 'config.json', tmp_path / 'routes.json'
    root = {'state_dir': str(tmp_path / 'state'), 'preferred_harness': 'mock'}
    config.write_text(json.dumps(root))
    Accounts(root).store('private-main', 'agy', native=b'{"token":"token-never-in-diagnostic"}')
    for purpose in ('fast_role', 'audio', 'structured'):
        routes.write_text(json.dumps({'schema_version': 3, 'default_fallbacks': ['opencode/default'],
            'platforms': {'slack': {'channels': {'C': {
                'workspace': str(tmp_path / 'work'), 'model': {'harness': 'agy', 'model': 'default'},
                'account': 'private-main', 'access': 'public', 'sandbox': 'workspace-write',
                'account_policy': {'purpose_overrides': {purpose: {'account': 'absent'}}}}}}}}))
        cli = ['--json', '--config', str(config), '--routes', str(routes)]
        with pytest.raises(SystemExit):
            main(['policy', 'verify', *cli])
        err = capsys.readouterr().err
        assert f'slack:C ({purpose})' in err and 'purpose accounts are missing' in err
        main(['policy', 'explain', '--route', 'slack:C', *cli])
        private_out = capsys.readouterr().out
        plans = json.loads(private_out)['routes']['slack:C']['model_attempts']
        assert plans['purpose_checks'][purpose]['ok'] is False
        assert plans['candidates'][0]['model']['harness'] == 'agy'
        assert plans['rejected'] == [{'harness': 'opencode', 'model': 'default', 'reason': 'hard_sandbox_unsupported'}]
        assert 'token-never-in-diagnostic' not in private_out
        main(['policy', 'explain', '--audience', 'public', '--route', 'slack:C', *cli])
        scoped_out = capsys.readouterr().out
        assert set(json.loads(scoped_out)['routes']['slack:C']) == {'trust_tier', 'plugins', 'assets'}
        assert 'private-main' not in scoped_out and 'hard_sandbox_unsupported' not in scoped_out
    # Doctor uses the same fallback plan and purpose credential checker.
    config.write_text(json.dumps({**root, 'routes_file': str(routes)}))
    with pytest.raises(SystemExit):
        main(['doctor', '--harness', 'mock', '--api-url', 'http://127.0.0.1:1', '--json', '--config', str(config)])
    checks = json.loads(capsys.readouterr().out)['checks']
    assert any(row['id'] == 'route_credentials' and '(structured)' in row['detail'] and row['status'] == 'fail'
               for row in checks)
    assert any(row['id'] == 'route_fallback' and '(opencode)' in row['detail'] and 'hard_sandbox_unsupported' in row['detail']
               for row in checks)


@pytest.mark.asyncio
@pytest.mark.parametrize('order,expected', [('account_first', ['a', 'b', 'api']),
                                            ('model_first', ['a', 'api', 'b'])])
async def test_policy_explain_matches_runtime_account_order(tmp_path, capsys, order, expected):
    from azimuthd.core.edge.ports.contracts import CortexError, InputBox, Session, Target
    from azimuthd.harnesses import FallbackHarness
    from azimuthd.harnesses.common.auth_accounts import Accounts

    config, routes = tmp_path / 'config.json', tmp_path / 'routes.json'
    root = {'state_dir': str(tmp_path / 'state'), 'preferred_harness': 'agy', 'harnesses': {'dsh': {'account': 'api'}}}
    policy = {'switch_order': 'model_first' if order == 'account_first' else 'account_first',
              'purpose_overrides': {'main': {'switch_order': order, 'account_pool': ['a', 'b']}}}
    model = {'harness': 'agy', 'model': 'gemini-primary', 'fallbacks': [{'harness': 'dsh', 'model': 'deepseek-flash'}]}
    entry = {'workspace': str(tmp_path / 'work'), 'model': model, 'account_policy': policy}
    config.write_text(json.dumps(root))
    routes.write_text(json.dumps({'schema_version': 3, 'platforms': {'cli': {'routes': {'local': entry}}}}))
    accounts = Accounts(root)
    for ident in ('a', 'b'):
        accounts.store(ident, 'agy', native=json.dumps({'token': ident}).encode())
    accounts.store('api', 'dsh', key=b'fixture')
    main(['policy', 'explain', '--route', 'cli:local', '--json', '--config', str(config), '--routes', str(routes)])
    plan = json.loads(capsys.readouterr().out)['routes']['cli:local']['model_attempts']
    assert plan['account_policy']['switch_order'] == order
    cfg = {**root, 'model': model['model'], 'model_fallbacks': model['fallbacks'], 'account_policy': policy}
    session = Session('s', Target('cli', 'local'), entry['workspace'], 'agy', config=cfg)
    calls = []

    class Adapter:
        side_effects = output_seen = False

        async def run(self, active, *_):
            ident = active.config['_credential_account']
            calls.append(ident)
            raise CortexError('authentication_required', category='harness')

        async def close(self):
            pass

    async def emit(_):
        pass

    runner = FallbackHarness(session, factories={'agy': Adapter, 'dsh': Adapter})
    with pytest.raises(CortexError):
        await runner.run(session, InputBox('box', 'turn', 's', ()), emit)
    assert calls == [candidate['account'] for candidate in plan['candidates']] == expected


def test_doctor_respects_host_trust_ceiling_for_archetype_routes(tmp_path):
    from azimuthd.harnesses.common.host_diagnostics import diagnose
    from azimuthd.harnesses.common.auth_accounts import Accounts

    cfg = {'state_dir': str(tmp_path / 'state'), 'route_trust_bindings': {'slack:AUTH': 'private'}}
    Accounts(cfg).store('test', 'agy', native=b'{"token":"fixture"}')
    route_data = {'schema_version': 3, 'archetypes': {'base': {'account': 'test'}},
                  'default_fallbacks': ['opencode/default'], 'platforms': {'slack': {'channels': {
                      key: {'workspace': str(tmp_path / key), 'archetype': 'base', 'sandbox': 'workspace-write',
                            'model': {'harness': 'agy', 'model': 'default'}}
                      for key in ('AUTH', 'NO-GRANT')}}}}
    observed = []
    diagnose('mock', cfg, route_data, check=lambda *_: None, add=lambda *args: observed.append(args))
    exclusions = [detail for check, _, detail in observed if check == 'route_fallback']
    assert any('slack:NO-GRANT (opencode): excluded' in line for line in exclusions)
    assert not any('slack:AUTH (opencode): excluded' in line for line in exclusions)


def test_default_workspace_checked_by_verify_and_doctor(tmp_path, capsys):
    from azimuthd.harnesses.common.auth_accounts import Accounts

    config, routes = tmp_path / 'config.json', tmp_path / 'routes.json'
    root = {'state_dir': str(tmp_path / 'state'), 'preferred_harness': 'mock', 'routes_file': str(routes)}
    config.write_text(json.dumps(root))
    Accounts(root).store('main', 'agy', native=b'{"token":"fixture"}')
    routes.write_text(json.dumps({'schema_version': 3, 'platforms': {'slack': {
        'channels': {}, 'default_workspace': {'workspace': str(tmp_path / 'fallback'),
            'sandbox': 'workspace-write', 'model': {'harness': 'agy', 'model': 'default'}, 'account': 'main',
            'account_policy': {'purpose_overrides': {'audio': {'account': 'absent'}}}}}}}))
    cli = ['--json', '--config', str(config)]
    with pytest.raises(SystemExit):
        main(['policy', 'verify', *cli, '--routes', str(routes)])
    assert 'slack:* (audio): purpose accounts are missing' in capsys.readouterr().err
    with pytest.raises(SystemExit):
        main(['doctor', '--harness', 'mock', '--api-url', 'http://127.0.0.1:1', *cli])
    assert any('slack:* (audio): purpose accounts are missing' in row['detail'] and row['status'] == 'fail'
               for row in json.loads(capsys.readouterr().out)['checks'])
