from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
from pathlib import Path
import sqlite3
import stat
from threading import Thread

import pytest

from azimuthd.core.host.lifecycle.cli import main

INIT_FIELDS = {
    'ok', 'dry_run', 'data_dir', 'config_path', 'routes_path', 'dreaming_config_path',
    'workspace', 'preferred_harness', 'dsh_executable', 'platforms', 'policy_packs',
    'dreaming_enabled', 'profile_preferences_file', 'created_files', 'next_steps', 'startup_plan',
}
DOCTOR_FIELDS = {
    'ok', 'version', 'config_path', 'data_dir', 'api_url', 'api_reachable',
    'preferred_harness', 'platforms', 'checks', 'startup_plan', 'startup_state',
    'ready_for_live', 'live_next_step', 'setup_issues',
}
CHECKS = {
    'route_credentials',
    'update_status', 'python_version', 'config_file', 'config_permissions', 'routes_schema',
    'harness_executable', 'api_health', 'render_service', 'policy_packs', 'dreaming_config', 'plugin_projection', 'profile_preferences_file',
}


def cmd(capsys, *args, status=0):
    if status:
        with pytest.raises(SystemExit) as exc:
            main([*map(str, args), '--json'])
        assert exc.value.code == status
    else:
        main([*map(str, args), '--json'])
    return capsys.readouterr()


def mode(path):
    return stat.S_IMODE(Path(path).stat().st_mode)


def test_existing_key_flows_from_discovery_to_bound_route_without_json_edits(tmp_path, capsys, monkeypatch):
    data = tmp_path / 'state'
    cli = tmp_path / 'dsh'
    cli.write_text('#!/bin/sh\nexit 0\n')
    cli.chmod(0o700)
    monkeypatch.setenv('DEEPSEEK_API_KEY', 'fixture-never-print-me')
    config = data / 'config.json'
    init = cmd(capsys, 'init', '--data-dir', data, '--platform', 'cli', '--harness', 'dsh',
               '--dsh-executable', cli, '--import-login', 'DEEPSEEK_API_KEY')
    assert 'fixture-never-print-me' not in init.out
    status = json.loads(cmd(capsys, 'auth', 'status', '--config', config).out)
    assert any(row['id'] == 'dsh-local' and row['ready'] and row['routes'] == ['cli:local']
               for row in status['accounts'])
    cmd(capsys, 'auth', 'set-key', 'backup', '--harness', 'dsh', '--env', 'DEEPSEEK_API_KEY', '--config', config)
    bound = json.loads(cmd(capsys, 'auth', 'bind', '--pool', 'dsh-local', 'backup',
                          '--target', 'cli:local', '--config', config).out)
    assert bound['account_pool'] == ['dsh-local', 'backup']
    verification = json.loads(cmd(capsys, 'policy', 'verify', '--config', config).out)
    assert verification['ok'] and 'accounts' in verification['checks']


def test_init_preview_apply_and_force(tmp_path, capsys):
    workspace = tmp_path / 'folder with space'
    data = tmp_path / 'state'
    dsh = tmp_path / 'dsh'
    dsh.write_text('#!/bin/sh\nexit 0\n')
    dsh.chmod(0o700)
    args = ('init', '--data-dir', data, '--workspace', workspace, '--platform', 'mock',
            '--platform', 'cli', '--platform', 'slack', '--platform', 'qq',
            '--dsh-executable', dsh, '--policy-pack', 'execution-closure',
            '--policy-pack', 'delivery-readability', '--enable-dreaming',
            '--api-url', 'http://127.0.0.1:1')
    dry = json.loads(cmd(capsys, *args, '--dry-run').out)
    assert set(dry) == INIT_FIELDS | {'auth_discover'}
    assert any(row['harness'] == 'dsh' for row in dry['auth_discover']['harnesses'])
    assert dry['ok'] and dry['dry_run'] and dry['created_files'] == []
    assert not data.exists() and not workspace.exists()
    result = json.loads(cmd(capsys, *args).out)
    assert mode(data) == 0o700
    assert all(mode(p) == 0o600 for p in result['created_files'])
    assert workspace.is_dir()
    assert len(list((workspace / '.cortex/plugins').glob('*.md'))) == 10
    # Maintenance of the initialized workspace must agree with init/doctor.
    binding = ('--config', data / 'config.json', '--workspace', workspace)
    assert json.loads(cmd(capsys, 'plugins', 'verify', *binding).out)['verified']
    assert len(json.loads(cmd(capsys, 'plugins', 'sync', *binding).out)['files']) == 10
    assert len(result['created_files']) == 5
    assert result['platforms'] == ['mock', 'cli', 'slack', 'qq']
    assert result['policy_packs'] == ['execution-closure', 'delivery-readability']
    assert result['preferred_harness'] == 'dsh'
    config = json.loads((data / 'config.json').read_text())
    assert config['api_url'] == 'http://127.0.0.1:1'
    assert config['dsh_executable'] == config['harnesses']['dsh']['executable'] == str(dsh)
    assert config['dreaming_config'] == result['dreaming_config_path']
    assert json.loads((data / 'dreaming.json').read_text()) == {'jobs': []}
    routes = json.loads((data / 'routes.json').read_text())
    assert routes['schema_version'] == 3
    assert routes['defaults']['workspace'] == str(workspace)
    assert routes['defaults']['policy_packs'] == result['policy_packs']
    assert 'use --force' in cmd(capsys, *args, status=1).err
    assert json.loads((data / 'config.json').read_text()) == config
    changed = json.loads(cmd(capsys, *args, '--force', '--harness', 'mock').out)
    assert changed['preferred_harness'] == 'mock'
    assert all(mode(p) == 0o600 for p in changed['created_files'])


@pytest.mark.parametrize('selector', ['default', 'none', 'all'])
def test_preset_selectors(tmp_path, capsys, selector):
    output = cmd(capsys, 'init', '--data-dir', tmp_path / 'demo', '--policy-pack', selector)
    assert json.loads(output.out)['policy_packs'] == selector


def test_default_target_uses_env(tmp_path, capsys, monkeypatch):
    monkeypatch.setenv('CORTEX_DATA_DIR', str(tmp_path / 'demo'))
    result = json.loads(cmd(capsys, 'init').out)
    assert result['data_dir'] == str(tmp_path / 'demo')
    assert result['platforms'] == ['mock'] and result['preferred_harness'] == 'mock'


@pytest.fixture
def api():
    class Handler(BaseHTTPRequestHandler):
        def do_GET(self):
            assert self.path == '/health'
            self.send_response(200)
            self.end_headers()
            self.wfile.write(json.dumps({'ok': self.server.healthy}).encode())

    with ThreadingHTTPServer(('127.0.0.1', 0), Handler) as server:
        server.healthy = True
        thread = Thread(target=server.serve_forever)
        thread.start()
        try:
            yield server, f'http://127.0.0.1:{server.server_port}'
        finally:
            server.shutdown()
            thread.join()


def test_doctor_json_checks_exit_and_no_creation(tmp_path, capsys, api, monkeypatch):
    monkeypatch.delenv('CORTEX_RENDER_RUNTIME_DIR', raising=False)
    server, url = api
    data = tmp_path / 'demo'
    path = data / 'config.json'
    output = cmd(capsys, 'doctor', '--config', path, '--api-url', url, status=1)
    missing = json.loads(output.out)
    assert set(missing) == DOCTOR_FIELDS
    assert not missing['ok'] and not data.exists()
    cmd(capsys, 'init', '--data-dir', data, '--enable-dreaming', '--api-url', 'http://127.0.0.1:1')
    route_file = data / 'routes.json'
    # Scoped templates default unbound routes to public. Both mock targets
    # share this installation's private workspace and its installed cards.
    installed = path.read_bytes()
    host = json.loads(installed)
    host['route_trust_bindings'] = {'mock:local': 'private', 'mock:fixture': 'private'}
    path.write_text(json.dumps(host))
    config = json.loads(route_file.read_text())
    config['archetypes'] = {'pack': {'policy_packs': ['general']}}
    config['platforms']['mock']['routes']['fixture'] = {
        'workspace': str(data / 'workspace'),
        'archetype': 'pack',
    }
    route_file.write_text(json.dumps(config))
    output = cmd(capsys, 'doctor', '--config', path, '--api-url', url)
    healthy = json.loads(output.out)
    assert set(healthy) == DOCTOR_FIELDS
    assert healthy['ok'] and healthy['api_reachable'] and healthy['api_url'] == url
    assert healthy['platforms'] == ['mock']
    assert set(c['id'] for c in healthy['checks']) == CHECKS
    assert all(set(c) == {'id', 'status', 'detail'} and c['status'] == ('warn' if c['id'] == 'render_service' else 'pass') for c in healthy['checks'])
    offline = json.loads(cmd(capsys, 'doctor', '--config', path).out)
    assert offline['ok'] and not offline['api_reachable']
    assert next(c for c in offline['checks'] if c['id'] == 'api_health')['status'] == 'warn'
    server.healthy = False
    path.write_bytes(installed)
    path.chmod(0o666)
    (data / 'dreaming.json').write_text('{"not_jobs": []}')
    routes = data / 'routes.json'
    values = json.loads(routes.read_text())
    values.pop('archetypes')
    values['platforms']['mock']['routes'].pop('fixture')
    values['defaults']['policy_packs'] = ['does-not-exist']
    routes.write_text(json.dumps(values))
    unhealthy = json.loads(cmd(capsys, 'doctor', '--config', path, '--api-url', url, status=1).out)
    assert unhealthy['api_reachable'] and not unhealthy['ok']
    assert {c['id'] for c in unhealthy['checks'] if c['status'] == 'fail'} == {
        'api_health', 'config_permissions', 'dreaming_config', 'policy_packs',
    }
    routes.write_text('broken')
    broken = json.loads(cmd(capsys, 'doctor', '--config', path, '--api-url', url, status=1).out)
    assert next(c for c in broken['checks'] if c['id'] == 'routes_schema')['status'] == 'fail'


def test_doctor_detects_missing_harness(tmp_path, capsys):
    data = tmp_path / 'demo'
    cmd(capsys, 'init', '--data-dir', data, '--dsh-executable', tmp_path / 'missing-dsh',
        '--api-url', 'http://127.0.0.1:1')
    report = json.loads(cmd(capsys, 'doctor', '--config', data / 'config.json', status=1).out)
    assert next(c for c in report['checks'] if c['id'] == 'harness_executable')['status'] == 'fail'


def test_chat_once_uses_real_prompt_and_receipt_and_refreshes_selector(tmp_path, capsys):
    data = tmp_path / 'demo'
    path = data / 'config.json'
    cmd(capsys, 'init', '--data-dir', data, '--platform', 'cli', '--policy-pack', 'execution-closure')
    first = json.loads(cmd(capsys, 'chat', '--config', path, '--once', '原样 ping').out)
    assert first['ok'] and first['text'] == 'Mock (policy packs active): 原样 ping'
    assert first['receipts'][0]['confirmed']
    with sqlite3.connect(data / 'core.sqlite3') as db:
        assert db.execute('select state from turns where turn_id=?', (first['turn_id'],)).fetchone() == ('completed',)
        assert db.execute('select state from inbox where turn_id=?', (first['turn_id'],)).fetchone() == ('completed',)
        assert db.execute('select state from deliveries where delivery_id=?', (first['delivery_id'],)).fetchone() == ('delivered',)
        session = json.loads(db.execute('select data from sessions').fetchone()[0])
        assert session['target']['platform'] == 'cli'
        assert session['config']['policy_packs'] == ['execution-closure']

    route_file = data / 'routes.json'
    routes = json.loads(route_file.read_text())
    for selection in ('none', [], None):
        if selection is None:
            del routes['defaults']['policy_packs']
        else:
            routes['defaults']['policy_packs'] = selection
        route_file.write_text(json.dumps(routes))
        new = json.loads(cmd(capsys, 'chat', '--config', path, '--harness', 'mock', '--once', 'ping').out)
        # Removing the selector restores the automatic general baseline.
        # Explicit "none" and [] still turn all packs off.
        expected = 'Mock (policy packs active): ping' if selection is None else 'Mock: ping'
        assert new['ok'] and new['text'] == expected
        with sqlite3.connect(data / 'core.sqlite3') as db:
            session = json.loads(db.execute('select data from sessions').fetchone()[0])
        assert ('policy_packs' in session['config']) == (selection is not None)
        assert session['config'].get('policy_packs') == selection


def test_cli_version_flag(capsys):
    from azimuthd.core import __version__

    with pytest.raises(SystemExit) as exc:
        main(['--version'])
    assert exc.value.code == 0
    assert capsys.readouterr().out.strip() == __version__


def test_doctor_dsh_preflight_checks_the_runtime_key_without_echoing_it(tmp_path, capsys, monkeypatch):
    monkeypatch.delenv('DEEPSEEK_API_KEY', raising=False)
    data = tmp_path / 'dsh'
    path = data / 'config.json'
    key_file = tmp_path / 'deepseek.env'
    monkeypatch.setenv('CORTEX_DEEPSEEK_ENV', str(key_file))
    cmd(capsys, 'init', '--data-dir', data, '--dsh-executable', '/bin/true',
        '--api-url', 'http://127.0.0.1:1')
    missing = json.loads(cmd(capsys, 'doctor', '--config', path, status=1).out)
    record = next(c for c in missing['checks'] if c['id'] == 'dsh_credentials')
    assert record['status'] == 'fail'
    assert 'headless' in record['detail'] and 'DEEPSEEK_API_KEY' in record['detail']
    key_file.write_text('DEEPSEEK_API_KEY=example-file-secret\n')
    key_file.chmod(0o600)
    success = cmd(capsys, 'doctor', '--config', path).out
    assert 'example-file-secret' not in success
    assert next(c for c in json.loads(success)['checks'] if c['id'] == 'dsh_credentials')['status'] == 'pass'


def test_voice_cli_uses_legacy_directory_then_explicit_config(tmp_path, capsys, monkeypatch):
    data = tmp_path / 'voice'
    path = data / 'config.json'
    monkeypatch.delenv('CORTEX_LOCAL_VOICE_MODEL', raising=False)
    cmd(capsys, 'init', '--data-dir', data)
    legacy = data / 'slack/audio-models/small'
    legacy.mkdir(parents=True)
    report = json.loads(cmd(capsys, 'voice', 'check', '--config', path).out)
    assert report['backends']['local-whisper']['model_dir'] == str(legacy)
    assert report['archive'] == 'on_demand'
    for mode in ('eager', 'on_demand'):
        cmd(capsys, 'voice', 'setup', '--config', path, '--archive', mode, '--write-config')
        report = json.loads(cmd(capsys, 'voice', 'check', '--config', path).out)
        assert report['archive'] == mode and report['provider'] == 'auto'
    cfg = json.loads(path.read_text())
    cfg['voice'] = dict(provider='local-whisper', local_model='tiny', threads=3)
    path.write_text(json.dumps(cfg))
    report = json.loads(cmd(capsys, 'voice', 'check', '--config', path).out)
    assert report['provider'] == 'local-whisper'
    assert report['backends']['local-whisper']['model_dir'] == str(data / 'voice-models/tiny')
    cmd(capsys, 'voice', 'setup', '--config', path, '--provider', 'deepseek', '--write-config')
    assert json.loads(path.read_text())['voice'] == dict(provider='deepseek', local_model='tiny', threads=3)
