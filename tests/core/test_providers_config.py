"""Provider configuration tested at the HTTP endpoint and native launch boundary."""
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
from threading import Thread

import httpx
import pytest

from azimuthd.core.host.lifecycle.cli import main
from azimuthd.harnesses.claude.claude_config import claude_environment
from azimuthd.harnesses.common.custom_provider import codex_custom_overrides, codex_launch_command, definition
from azimuthd.harnesses.common.provider_runtime import ProviderRelay, codex_env
from azimuthd.harnesses.common.providers import normalize_url, probe, resolve, validate


@pytest.fixture
def gateway():
    received = []

    class Server(BaseHTTPRequestHandler):
        def log_message(self, *args):
            pass

        def do_GET(self):
            received.append((self.path, {k.lower(): v for k, v in self.headers.items()}))
            self.send_response(404 if '/bad/' in self.path else 200)
            self.end_headers()
            self.wfile.write(b'{}')

    with ThreadingHTTPServer(('127.0.0.1', 0), Server) as server:
        thread = Thread(target=server.serve_forever, daemon=True)
        thread.start()
        try:
            yield f'http://127.0.0.1:{server.server_port}', received
        finally:
            server.shutdown()
            thread.join()


@pytest.mark.parametrize(('protocol','auth','header','expected'), [
    ('openai-responses', 'bearer', 'authorization', 'Bearer fixture-key'),
    ('openai-completions', 'api_key', 'x-api-key', 'fixture-key'),
    ('anthropic-messages', 'none', 'authorization', None),
])
def test_wire_gateway(gateway, monkeypatch, protocol, auth, header, expected):
    url, received = gateway
    entry = {'protocols': [protocol], 'base_url': url + '/v1/', 'auth': auth,
             'direct_no_proxy': True, 'headers': {'X-Organization': '{env:ORG}'}}
    if auth != 'none':
        entry['api_key_env'] = 'TEST_KEY'
    monkeypatch.setenv('HTTP_PROXY', 'http://127.0.0.1:1')
    monkeypatch.setenv('NO_PROXY', '')
    endpoint = resolve({}, validate('test-gateway', entry), protocol,
                       {'TEST_KEY': 'fixture-key', 'ORG': 'example-organization'})
    assert probe(endpoint)['ok']
    path, headers = received[0]
    assert path == '/v1/models'
    assert headers.get(header) == expected
    assert headers['x-organization'] == 'example-organization'
    if protocol == 'anthropic-messages':
        assert headers['anthropic-version'] == '2023-06-01'
    else:
        assert 'anthropic-version' not in headers


@pytest.mark.asyncio
async def test_relay_strips_auth_and_attaches_selected_header(gateway):
    base, received = gateway
    entry = {'base_url': base, 'auth': 'api_key', 'api_key_env': 'FIXTURE_KEY'}
    relay = ProviderRelay(resolve({}, entry, 'openai-completions', {'FIXTURE_KEY': 'key-for-gateway-only'}))
    url = await relay.start()
    try:
        async with httpx.AsyncClient(trust_env=False) as client:
            assert (await client.get(url + '/models')).status_code == 401
            assert (await client.get(url + '/elsewhere', headers={'Authorization': 'Bearer ' + relay.token})).status_code == 404
            assert (await client.get(url + '/models', headers={'Authorization': 'Bearer ' + relay.token,
                                                              'X-Api-Key': 'untrusted'})).status_code == 200
    finally:
        await relay.close()
    assert len(received) == 1 and received[0][0] == '/v1/models'
    assert received[0][1]['x-api-key'] == 'key-for-gateway-only'
    assert 'authorization' not in received[0][1]


def test_provider_cli_model_and_surface_entries_coexist(tmp_path, capsys, gateway):
    url, received = gateway
    main(['init', '--data-dir', str(tmp_path / 'state')])
    path = tmp_path / 'state/config.json'
    raw = json.loads(path.read_text())
    raw['providers'] = {'slack': {'factory': 'fixture'}}
    path.write_text(json.dumps(raw))
    opts = ['--config', str(path)]
    main(['provider', 'add', 'demo', '--base-url', url, '--protocol', 'openai-completions',
          '--auth', 'none', *opts])
    main(['provider', 'list', *opts])
    main(['provider', 'test', 'demo', *opts])
    out = capsys.readouterr().out
    assert 'demo' in out and 'slack' not in out and received[0][0] == '/v1/models'
    main(['provider', 'remove', 'demo', *opts])
    assert json.loads(path.read_text())['providers'] == raw['providers']


def test_native_preflight_tls_and_compatibility(monkeypatch):
    key = 'test-header-value'
    monkeypatch.setenv('HEADER_VALUE', key)
    cfg = {'provider': 'demo', 'model': 'sample', 'providers': {'demo': {
        'base_url': 'https://example.invalid', 'auth': 'api_key', 'api_key_env': 'FIXTURE_KEY',
        'headers': {'X-Tenant': '{env:HEADER_VALUE}'}, 'protocols': ['openai-responses']}}}
    env = codex_env(cfg, {'FIXTURE_KEY': 'fixture-key', 'HEADER_VALUE': key})
    guard_url = 'http://127.0.0.1:9876'
    override = codex_custom_overrides(cfg, env, guard_url=guard_url)
    assert override['model_providers.demo.env_key'] == 'AZIMUTH_PROVIDER_KEY'
    assert override['model_providers.demo.base_url'] == guard_url
    args = codex_launch_command(cfg, env, guard_url=guard_url)
    assert key not in repr(args) and 'fixture-key' not in repr(args)
    assert definition('legacy', {'custom_providers': {'legacy': {'base_url': 'https://example.invalid'}}})
    claude = claude_environment({'base_url': 'https://example.invalid/v1/',
                                 'environment': {'ANTHROPIC_AUTH_TOKEN': 'test'}})
    assert claude['ANTHROPIC_BASE_URL'] == 'https://example.invalid'
    assert normalize_url('https://example.invalid/v1/v1/', 'anthropic-messages') == 'https://example.invalid'
    with pytest.raises(ValueError, match='CA bundle'):
        resolve({}, {'base_url': 'https://example.invalid', 'auth': 'none', 'ca_bundle': '/no/cert'},
                'openai-completions', {})


def test_installed_dsh_gateway_delivers_real_terminal_receipt(tmp_path, monkeypatch, capsys):
    """Exercise the full CLI -> ACP -> gateway -> confirmed terminal delivery."""
    from azimuthd.harnesses.dsh.dsh_driver import DEFAULT_DSH_EXECUTABLE
    from pathlib import Path
    if not Path(DEFAULT_DSH_EXECUTABLE).is_file():
        pytest.skip('installed DSH ACP unavailable')
    calls = []

    class Gateway(BaseHTTPRequestHandler):
        def log_message(self, *args):
            pass

        def do_POST(self):
            request = json.loads(self.rfile.read(int(self.headers['Content-Length'])))
            calls.append((self.path, self.headers.get('Authorization'), self.headers.get('X-Organization'), request))
            response = {'id': 'chatcmpl-fixture', 'object': 'chat.completion.chunk', 'created': 1,
                        'model': request['model'], 'choices': [{'index': 0, 'finish_reason': None,
                            'delta': {'role': 'assistant', 'content': 'gateway pong'}}]}
            end = {**response, 'choices': [{'index': 0, 'delta': {}, 'finish_reason': 'stop'}]}
            payload = (f'data: {json.dumps(response)}\n\ndata: {json.dumps(end)}\n\ndata: [DONE]\n\n').encode()
            self.send_response(200)
            self.send_header('Content-Type', 'text/event-stream')
            self.send_header('Content-Length', str(len(payload)))
            self.end_headers()
            self.wfile.write(payload)

    with ThreadingHTTPServer(('127.0.0.1', 0), Gateway) as server:
        thread = Thread(target=server.serve_forever, daemon=True)
        thread.start()
        try:
            state = tmp_path / 'state'
            opts = ['--config', str(state / 'config.json')]
            monkeypatch.setenv('DSH_TELEMETRY_MODE', 'DISABLED')
            monkeypatch.setenv('DSH_HOME', str(tmp_path / 'dsh-home'))
            monkeypatch.setenv('FIXTURE_ORG', 'test-org')
            main(['init', '--data-dir', str(state), '--platform', 'cli', '--harness', 'dsh',
                 '--dsh-executable', str(DEFAULT_DSH_EXECUTABLE)])
            config_file = state / 'config.json'
            config = json.loads(config_file.read_text())
            config['dsh_home'] = str(tmp_path / 'dsh-home')
            config_file.write_text(json.dumps(config))
            main(['provider', 'add', 'wire-fixture', '--base-url', f'http://127.0.0.1:{server.server_port}',
                  '--protocol', 'openai-completions', '--auth', 'none', '--header', 'X-Organization={env:FIXTURE_ORG}',
                  *opts])
            main(['route', 'set-model', 'cli:local',
                  '{"harness":"dsh","provider":"wire-fixture","model":"test-model"}', *opts])
            capsys.readouterr()
            main(['chat', '--once', 'Reply with pong', '--json', *opts])
            result = json.loads(capsys.readouterr().out)
        finally:
            server.shutdown()
            thread.join()
    assert result['harness'] == 'dsh' and result['text'] == 'gateway pong'
    assert result['receipts'][0]['confirmed']
    assert len(calls) == 1 and calls[0][:3] == ('/v1/chat/completions', None, 'test-org')


def test_auth_probe_follows_route_key_and_never_guesses_official_host(tmp_path, monkeypatch, capsys):
    from azimuthd.harnesses.common import providers
    main(['init', '--data-dir', str(tmp_path / 'state'), '--platform', 'cli', '--harness', 'codex'])
    path = tmp_path / 'state/config.json'
    opts = ['--config', str(path)]
    monkeypatch.setenv('TEST_ROUTE_KEY', 'route-key')
    monkeypatch.setenv('TEST_DEFAULT_KEY', 'different-default-key')
    main(['auth', 'set-key', 'route-key', '--harness', 'codex', '--env', 'TEST_ROUTE_KEY', *opts])
    main(['auth', 'set-key', 'unbound', '--harness', 'codex', '--env', 'TEST_DEFAULT_KEY', *opts])
    main(['provider', 'add', 'gateway', '--base-url', 'https://example.invalid',
          '--protocol', 'openai-responses', '--api-key-env', 'TEST_DEFAULT_KEY', *opts])
    main(['route', 'set-model', 'cli:local', '{"harness":"codex","provider":"gateway","model":"sample"}', *opts])
    main(['auth', 'bind', 'route-key', '--target', 'cli:local', *opts])
    calls = []

    def probe(endpoint):
        calls.append((endpoint.base_url, endpoint.request_headers()))
        return {'ok': True, 'detail': 'test transport'}

    monkeypatch.setattr(providers, 'probe', probe)
    capsys.readouterr()
    main(['auth', 'status', *opts])
    assert calls == []
    capsys.readouterr()
    main(['auth', 'status', '--probe', *opts])
    result = json.loads(capsys.readouterr().out)
    assert calls == [('https://example.invalid/v1', {'Authorization': 'Bearer route-key'})]
    assert result['accounts'][1]['id'] == 'unbound'
    assert result['accounts'][1]['probe']['ok'] is None
