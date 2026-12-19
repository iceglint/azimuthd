import json
from pathlib import Path
import socket
import subprocess
import sys
import time

import pytest

from azimuthd.core.host.lifecycle.cli import main
from azimuthd.core.host.lifecycle.health import write_snapshot
from azimuthd.core.host.lifecycle.onboarding import _read
from azimuthd.core.host.composition.route_bindings import validate_routes_payload
from azimuthd.core.host.lifecycle.startup import compile_plan, observe


def invoke(capsys, *args):
    main([*map(str, args), '--json'])
    return json.loads(capsys.readouterr().out)


SLACK = ('--team-id', 'T123', '--owner-user-id', 'U123',
         '--slack-bot-user-id', 'U234', '--slack-channel-id', 'C123')
QQ = ('--qq-bot-id', '10001', '--qq-group-id', '10002')


@pytest.mark.parametrize(('preset', 'platform', 'access'), [
    ('personal', 'slack', 'private'), ('personal', 'qq', 'private'),
    ('collaboration', 'slack', 'semi_public'), ('collaboration', 'qq', 'semi_public'),
    ('community', 'qq', 'public'), ('fleet', 'qq', 'public'),
    ('frontback', 'qq', 'public'), ('frontback', 'mixed', 'public'),
])
def test_presets_share_the_same_plan_and_real_routes(tmp_path, capsys, preset, platform, access):
    shared = tmp_path / 'shared'
    shared.mkdir()
    flags = ['--platform', platform] if platform != 'mixed' else ['--platform', 'qq', '--platform', 'slack']
    if platform in ('slack', 'mixed'):
        flags += SLACK
    elif platform == 'qq':
        flags += ('--owner-user-id', '10003')
    if platform in ('qq', 'mixed'):
        flags += QQ
    if platform == 'mixed':
        flags += ('--qq-owner-id', '10003')
    if preset == 'collaboration' and platform == 'qq':
        flags += ('--qq-collaborator-id', '10006')
    if preset == 'fleet':
        flags += ('--shared-service', shared, '--qq-group-id', '10004')
    if preset == 'frontback' and platform == 'qq':
        flags += ('--qq-backoffice-group-id', '10005')
    init = invoke(capsys, 'init', '--data-dir', tmp_path / 'state', '--api-url', 'http://127.0.0.1:1',
                  '--harness', 'mock', '--preset', preset, *flags)
    path = init['config_path']
    assert init['startup_plan'] == invoke(capsys, 'up', '--config', path, '--plan')['startup_plan']
    assert init['startup_plan'] == invoke(capsys, 'doctor', '--config', path)['startup_plan']
    routes = _read(Path(init['routes_path']))['platforms']
    if 'qq' in routes:
        assert routes['qq']['groups']['10002']['access'] == access
    if preset == 'collaboration' and platform == 'qq':
        assert routes['qq']['groups']['10002']['authorized_senders'] == ['10003', '10006']
        assert _read(Path(path))['providers']['qq']['owner_user_id'] == '10003'
    if preset == 'fleet':
        groups = validate_routes_payload(_read(Path(init['routes_path'])), root=_read(Path(path)))['qq']['groups']
        assert groups['10002']['_shared_views'] == groups['10004']['_shared_views'] == {'service': str(shared)}
        assert groups['10002']['db_path'] != groups['10004']['db_path']
    if preset == 'frontback':
        audience = routes['qq']['groups']['10002']['audience_context']
        assert (audience['common_scope'], audience['scope']) == ('common', 'group:10002')
        if platform == 'qq':
            assert routes['qq']['groups']['10005']['access'] == 'private'
    if 'slack' in routes:
        assert routes['slack']['channels']['C123']['access'] == (
            'semi_public' if preset == 'collaboration' else 'private')
    for term in ('workspace_slug', 'per_request', 'codex_home', 'legacy_config', 'cortex_feishu'):
        assert term not in json.dumps(init['startup_plan'])


@pytest.mark.parametrize('platform', ['qq', 'slack'])
def test_missing_credentials_and_stale_transport_are_not_delivery(tmp_path, capsys, monkeypatch, platform):
    token = tmp_path / 'missing.token'
    flags = (*QQ, '--owner-user-id', '10003', '--onebot-token-file', token) if platform == 'qq' else SLACK
    init = invoke(capsys, 'init', '--data-dir', tmp_path, '--api-url', 'http://127.0.0.1:1',
                  '--harness', 'mock', '--platform', platform, *flags)
    path = Path(init['config_path'])
    cfg = _read(path)
    routes = validate_routes_payload(_read(Path(init['routes_path'])), root=cfg)
    plan = compile_plan(cfg, routes)
    monkeypatch.setattr('azimuthd.core.host.lifecycle.startup._health', lambda _: {})
    failed = observe(path, cfg, routes, plan)
    expected = 'qq-gateway' if platform == 'qq' else 'slack-listener'
    assert failed['first_failure']['component'] == expected
    assert 'token file' in failed['first_failure']['next_step']
    assert failed['platform_states'][platform]['delivery_verified'] is False
    diagnosis = invoke(capsys, 'doctor', '--config', path)
    assert diagnosis['ok'] and diagnosis['ready_for_live'] is False
    assert 'token file' in diagnosis['live_next_step']
    assert diagnosis['setup_issues'][0]['next_step']
    if platform == 'qq':
        token.touch(mode=0o600)
        token.write_text('fixture')
        monkeypatch.setattr('azimuthd.core.host.lifecycle.startup._health',
                            lambda u: {'status': 'ok', 'onebot_ws_connected': False} if ':9088' in u else {})
    else:
        env = tmp_path / 'slack.env'
        env.touch(mode=0o600)
        env.write_text('SLACK_BOT_TOKEN=fixture-bot\nSLACK_APP_TOKEN=fixture-app\n')
        write_snapshot(cfg, 'slack-listener', running=True, socket_connected=True)
        snap = tmp_path / 'slack-listener-health.json'
        snap.write_text(json.dumps({**_read(snap), 'heartbeat': time.time() - 30}))
    report = observe(path, cfg, routes, plan)
    assert report['platform_states'][platform]['platform_connected'] is False
    assert report['platform_states'][platform]['delivery_verified'] is False


def test_mock_up_reports_actual_confirmed_chat_and_keeps_core_without_renderer(tmp_path, monkeypatch):
    monkeypatch.delenv('CORTEX_RENDER_RUNTIME_DIR', raising=False)
    with socket.socket() as sock:
        sock.bind(('127.0.0.1', 0))
        api = f'http://127.0.0.1:{sock.getsockname()[1]}'
    cmd = [sys.executable, '-m', 'azimuthd.core.host.lifecycle.cli']
    config = tmp_path / 'config.json'
    flags = ['--config', str(config), '--json']
    subprocess.run([*cmd, 'init', '--data-dir', str(tmp_path), '--api-url', api], check=True,
                   stdout=subprocess.DEVNULL)
    result = json.loads(subprocess.check_output([*cmd, 'chat', *flags, '--once', 'stage3b ping'], text=True))
    assert 'stage3b ping' in result['text'] and result['receipts'][0]['confirmed']
    import sqlite3
    from contextlib import closing

    def doctor():
        return json.loads(subprocess.check_output([*cmd, 'doctor', *flags], text=True)
                          )['startup_state']['platform_states']['mock']

    def receipt_rows():
        with closing(sqlite3.connect(tmp_path / 'core.sqlite3')) as db:
            return db.execute('SELECT delivery_id,state,receipt FROM delivery_parts').fetchall()

    stamp = tmp_path / 'startup-run.json'
    original = receipt_rows()
    assert original
    stamp.write_text('{"started_at": 1}')
    valid = doctor()
    assert valid['delivery_verified'] is True
    for invalid in (None, '{bad', '{}', '{"started_at": 0}', '{"started_at": -1}',
                    '{"started_at": true}', '{"started_at": "1"}',
                    '{"started_at": NaN}', '{"started_at": Infinity}'):
        if invalid is None:
            stamp.unlink()
        else:
            stamp.write_text(invalid)
            stamp.chmod(0o600)
        assert doctor() == {**valid, 'delivery_verified': False, 'delivery_by_channel': {'local': False}}
        assert receipt_rows() == original
    with (tmp_path / 'up.log').open('wb') as stdout:
        run = subprocess.Popen([*cmd, 'up', *flags], stdout=stdout, stderr=stdout)
        try:
            def check(predicate):
                until = time.monotonic() + 20
                while run.poll() is None and time.monotonic() < until:
                    lines = (tmp_path / 'up.log').read_text().splitlines()
                    reports = [json.loads(line) for line in lines if line.startswith('{') and line.endswith('}')]
                    for report in reports:
                        if predicate(report):
                            return report
                    time.sleep(0.1)
                pytest.fail((tmp_path / 'up.log').read_text())
            before = check(lambda r: r['platform_states']['mock']['process_started'])
            assert before['platform_states']['mock']['delivery_verified'] is False
            renderer = next(x for x in before['components'] if x['component'] == 'renderer')
            assert not renderer['ready'] and 'Plain text' in renderer['next_step']
            after = check(lambda r: any(row['component'] == 'workers' and row['ready'] for row in r['components']))
            assert after['platform_states']['mock']['delivery_verified'] is False
            assert next(row['pid'] for row in before['components'] if row['component'] == 'core') == next(
                row['pid'] for row in after['components'] if row['component'] == 'core')
        finally:
            run.terminate()
            run.wait(timeout=20)


@pytest.mark.parametrize(('platform', 'field'), [('qq', 'message_id'), ('slack', 'ts')])
def test_delivery_state_requires_positive_native_ids_for_confirmed_segments(tmp_path, platform, field):
    from contextlib import closing
    import sqlite3
    from azimuthd.core.host.lifecycle.startup import _receipts

    db = tmp_path / 'test.sqlite3'
    with closing(sqlite3.connect(db)) as conn:
        conn.executescript("""
            CREATE TABLE deliveries (delivery_id TEXT, state TEXT, created REAL, target TEXT);
            CREATE TABLE delivery_parts (delivery_id TEXT, state TEXT, receipt TEXT);
        """)
        conn.execute('INSERT INTO deliveries VALUES (?,?,?,?)',
                     ('delivery', 'delivered', 100, json.dumps({'platform': platform, 'channel': 'a'})))
        conn.execute('INSERT INTO delivery_parts VALUES (?,?,?)',
                     ('delivery', 'delivered', json.dumps({'confirmed': True})))
        conn.commit()
        assert _receipts(db, platform, ['a'], 0) == set()
        for native in ([{field: 'id-1'}, {}], [{field: 'id-1'}, {field: 'id-2'}]):
            conn.execute('UPDATE delivery_parts SET receipt=?',
                         (json.dumps({'confirmed': True, 'messages': native}),))
            conn.commit()
            assert _receipts(db, platform, ['a', 'b'], 100) == ({'a'} if field in native[1] else set())
        assert _receipts(db, platform, ['a'], 101) == set()
