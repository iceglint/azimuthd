"""Public account workflow and denial tests; no host credentials or network."""
import json
import stat

import pytest

from azimuthd.core.host.lifecycle.cli import main
from azimuthd.harnesses.common.auth_accounts import Accounts, CredentialError, NATIVE
from azimuthd.harnesses.common.login import login_plan


def test_auth_cli_lifecycle(tmp_path, monkeypatch, capsys):
    main(['init', '--data-dir', str(tmp_path / 'state'), '--platform', 'cli'])
    path = tmp_path / 'state' / 'config.json'
    opts = ['--config', str(path)]
    original = path.read_bytes()
    capsys.readouterr()
    key = 'test-value-not-for-output'
    monkeypatch.setenv('OPENAI_API_KEY', key)
    monkeypatch.setenv('OPENAI_BASE_URL', 'https://example.invalid/not-for-output')
    main(['auth', 'discover', *opts])
    out = capsys.readouterr().out
    assert 'OPENAI_API_KEY' in out and 'OPENAI_BASE_URL' in out
    assert key not in out and 'not-for-output' not in out
    registry = Accounts({'state_dir': path.parent})
    assert not registry.path.exists()
    main(['auth', 'set-key', 'one', '--env', 'OPENAI_API_KEY', *opts])
    source = tmp_path / 'credential.json'
    source.write_text(json.dumps({'tokens': {'access_token': key}}))
    main(['auth', 'import', 'codex', '--account', 'two', '--from', str(source), *opts])
    routes = path.parent / 'routes.json'
    document = json.loads(routes.read_text())
    document['defaults']['account_pool'] = ['one']
    routes.write_text(json.dumps(document))
    main(['auth', 'bind', 'two', '--target', 'cli:local', *opts])
    main(['auth', 'status', *opts])
    out = capsys.readouterr().out
    assert 'cli:local' in out and key not in out
    assert path.read_bytes() == original
    assert key not in registry.path.read_text()
    assert key not in (path.parent / 'routes.json').read_text()
    assert stat.S_IMODE(registry.path.stat().st_mode) == 0o600
    managed = registry.slot('two') / NATIVE['codex']
    assert stat.S_IMODE(managed.stat().st_mode) == 0o600
    assert stat.S_IMODE(managed.parent.stat().st_mode) == 0o700
    main(['auth', 'remove', 'two', *opts])
    assert not managed.exists()
    assert set(registry.read()) == {'one'}


def test_managed_key_permissions_and_bad_import_do_not_replace(tmp_path):
    accounts = Accounts({'state_dir': tmp_path})
    accounts.store('example', 'codex', key=b'test-key')
    row = accounts.read()['example']
    assert accounts.read_source('example', row, {}) == 'test-key'
    with pytest.raises(CredentialError, match='malformed or expired'):
        accounts.store('example', 'codex', native=b'not-a-credential')
    assert accounts.read_source('example', row, {}) == 'test-key'
    (accounts.slot('example') / '.env').chmod(0o644)
    with pytest.raises(CredentialError, match='0600'):
        accounts.read_source('example', row, {})
    with pytest.raises(CredentialError, match='invalid account ID'):
        accounts.store('../outside', 'codex', key=b'test-key')


def test_cli_probe_reports_authorized_loopback_results_without_leaking_key(tmp_path, capsys, monkeypatch):
    from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
    from threading import Thread

    state = tmp_path / 'state'
    config = state / 'config.json'
    opts = ['--config', str(config)]
    key = 'fixture-probe-only'
    requests = []

    class Handler(BaseHTTPRequestHandler):
        def do_GET(self):
            requests.append((self.path, self.headers.get('Authorization')))
            self.send_response(self.server.response_status)
            self.send_header('Content-Type', 'application/json')
            self.end_headers()
            self.wfile.write(b'{"data":[{"id":"fixture-model"}]}')

        def log_message(self, *_):
            pass

    main(['init', '--data-dir', str(state), '--platform', 'cli'])
    monkeypatch.setenv('OPENAI_API_KEY', key)
    for ident in ('authorized', 'unassigned'):
        main(['auth', 'set-key', ident, '--env', 'OPENAI_API_KEY', *opts])
    with ThreadingHTTPServer(('127.0.0.1', 0), Handler) as server:
        thread = Thread(target=server.serve_forever, daemon=True)
        thread.start()
        try:
            server.response_status = 200
            main(['provider', 'add', 'loop', '--protocol', 'openai-responses', '--account', 'authorized',
                  '--base-url', f'http://127.0.0.1:{server.server_port}/v1', *opts])
            capsys.readouterr()
            main(['auth', 'status', '--probe', '--json', *opts])
            out = capsys.readouterr().out
            assert key not in out
            rows = {row['id']: row['probe']['state'] for row in json.loads(out)['accounts']}
            assert rows == {'authorized': 'upstream_auth_ok', 'unassigned': 'inconclusive'}
            server.response_status = 401
            with pytest.raises(SystemExit) as rejected:
                main(['auth', 'status', '--probe', '--json', *opts])
            assert rejected.value.code == 1
            out = capsys.readouterr().out
            assert key not in out and 'upstream_check_failed' in out
            assert len(requests) == 2 and all(auth == 'Bearer ' + key for _, auth in requests)
        finally:
            server.shutdown()
            thread.join()


@pytest.mark.parametrize('harness', list(NATIVE))
def test_login_staging_isolated(tmp_path, monkeypatch, harness):
    monkeypatch.setenv('OPENAI_API_KEY', 'test-key')
    monkeypatch.setenv('HOME', '/does-not-belong-to-the-stage')
    args, env, destination = login_plan({}, harness, tmp_path)
    assert env['HOME'] == env['CODEX_HOME'] == str(tmp_path)
    assert all(env['XDG_' + kind + '_HOME'].startswith(str(tmp_path)) for kind in ('CONFIG', 'CACHE', 'STATE', 'DATA'))
    assert 'OPENAI_API_KEY' not in env
    assert destination == tmp_path / NATIVE[harness]
    assert 'login' in args or '--login' in args


@pytest.mark.parametrize(('data', 'valid'), [
    ({'token': 'legacy-key'}, True),
    ({'token': {'access_token': 'test-key', 'expiry': '2030-01-01T00:00:00Z'}}, True),
    ({'token': {'access_token': 'test-key', 'expiry': '2000-01-01T00:00:00Z'}}, False),
    ({'token': {'access_token': 'test-key', 'expiry': '2030-01-01T00:00:00'}}, False),
    ({'token': {'access_token': 'test-key', 'expiry': 'bad'}}, False),
    ({'token': {'access_token': 'test-key', 'expiry': None}}, False),
    ({'token': {'access_token': 'test-key', 'expires_at': 100}}, False),
    ({'token': {'access_token': 'test-key'}, 'expiry_date': 100}, False),
    ({'token': {'access_token': '   '}}, False),
    ({'token': {'access_token': 1}}, False),
    ({'token': {}}, False),
    ({'token': []}, False),
])
def test_agy_native_token_shapes_preserve_expiry(data, valid):
    from azimuthd.harnesses.common.auth_accounts import validate_native
    raw = json.dumps(data).encode()
    if valid:
        validate_native(raw, 'agy', now=1_700_000_000)
    else:
        with pytest.raises(CredentialError, match='malformed or expired'):
            validate_native(raw, 'agy', now=1_700_000_000)


@pytest.mark.parametrize(('harness', 'container', 'access', 'expiry', 'renew', 'expired'), [
    ('agy', 'token', 'access_token', 'expiry', 'refresh_token', '2000-01-01T00:00:00Z'),
    ('codex', 'tokens', 'access_token', 'expires_at', 'refresh_token', 1),
    ('claude', 'claudeAiOauth', 'accessToken', 'expiresAt', 'refreshToken', 1),
    ('opencode', 'selected', 'access', 'expires', 'refresh', 1),
])
@pytest.mark.parametrize('case', ['refresh', 'missing', 'empty', 'numeric', 'array', 'bad-expiry', 'null-expiry', 'bool-expiry', 'naive-expiry'])
def test_oauth_expiry_and_refresh_are_independent(harness, container, access, expiry, renew, expired, case):
    from azimuthd.harnesses.common.auth_accounts import validate_native
    record = {access: 'access-fixture', expiry: expired}
    if case != 'missing':
        record[renew] = {'empty': '', 'numeric': 123, 'array': []}.get(case, 'refresh-fixture')
    if case.endswith('-expiry'):
        record[expiry] = {'bad-expiry': 'invalid', 'null-expiry': None, 'bool-expiry': True,
                          'naive-expiry': '2000-01-01T00:00:00'}[case]
    if harness == 'opencode':
        record['type'] = 'oauth'
    raw = json.dumps({container: record}).encode()
    if case == 'refresh':
        validate_native(raw, harness, now=1_700_000_000, provider='selected')
    else:
        with pytest.raises(CredentialError, match='malformed or expired'):
            validate_native(raw, harness, now=1_700_000_000, provider='selected')


def test_agy_legacy_top_level_refresh_does_not_mask_bad_inner_expiry():
    from azimuthd.harnesses.common.auth_accounts import validate_native
    record = {'token': {'access_token': 'test-key', 'expiry': '2000-01-01T00:00:00Z'}, 'refresh_token': 'test-refresh'}
    validate_native(json.dumps(record).encode(), 'agy', now=1_700_000_000)
    record['token']['expires_at'] = None
    with pytest.raises(CredentialError, match='malformed or expired'):
        validate_native(json.dumps(record).encode(), 'agy', now=1_700_000_000)
