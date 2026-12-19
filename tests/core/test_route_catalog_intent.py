"""One native model directory serves independent concurrent callers."""
import asyncio
import json
from dataclasses import replace
from pathlib import Path
import sys
from collections import Counter
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

import pytest
from im_protocol_fixture import loopback

from azimuthd.core.edge.ports.contracts import Session, Target
from azimuthd.harnesses.common.model_policy import read_catalog


async def test_concurrent_directory_views_survive_disconnect_and_isolate_credentials(tmp_path, monkeypatch):
    from azimuthd.harnesses.agy import gemini_api
    from azimuthd.harnesses.common import model_policy

    now = 100
    monkeypatch.setattr(model_policy, 'monotonic', lambda: now)
    executable = tmp_path / 'native-directory'
    executable.write_text(f'#!{sys.executable}\n' + '''
import json, os, sys, time
from pathlib import Path
root = Path(__file__).resolve().parent
identity = 'other' if os.environ.get('DEEPSEEK_API_KEY') == 'other-fixture' else 'fixture'
def record(kind):
    with (root / 'directory.log').open('a') as stream:
        stream.write(kind + ':' + identity + '\\n')
if sys.argv[1:] == ['models']:
    record('agy')
    print('gemini-local\\tLocal AGY')
else:
    assert sys.argv[1:] == ['app-server']
    for line in sys.stdin:
        frame = json.loads(line)
        if 'id' not in frame:
            continue
        if frame['method'] == 'initialize':
            result = {'userAgent': 'local-directory'}
        else:
            assert frame['method'] == 'model/list'
            record('codex')
            while not (root / 'release').exists():
                time.sleep(.01)
            result = {'data': [{'model': 'gpt-' + identity, 'defaultReasoningEffort': 'low',
                'supportedReasoningEfforts': [{'reasoningEffort': 'medium'}]}]}
        print(json.dumps({'id': frame['id'], 'result': result}), flush=True)
''')
    executable.chmod(0o700)
    open_peer = tmp_path / 'opencode'
    source = Path(__file__).resolve().parents[1] / 'fixtures/cortex/opencode_peer.py'
    open_peer.write_text(f'#!{sys.executable}\n' + source.read_text().split('\n', 1)[1])
    open_peer.chmod(0o700)
    (tmp_path / 'oc-scenario.json').write_text(json.dumps({'catalog': {
        'config': [{}], 'provider': [[{'id': 'local'}]], 'integration': [[]],
        'model': [[{'id': 'example', 'providerID': 'local', 'enabled': True}]],
    }}))
    http_calls = Counter()

    class Directory(BaseHTTPRequestHandler):
        def do_GET(self):
            path = self.path.split('?')[0]
            http_calls[path] += 1
            if path == '/v1beta/models':
                assert self.headers['x-goog-api-key'] == 'gemini-fixture'
                body = {'models': [{'name': 'models/gemini-local',
                                    'supportedGenerationMethods': ['generateContent']}]}
            else:
                assert self.headers['Authorization'] == ('Bearer ark-fixture' if path == '/ark/models'
                                                          else 'Bearer dsh-fixture')
                body = {'data': [{'id': 'doubao-local', 'features': {'tools': {'function_calling': True}}}]
                        if path == '/ark/models' else [{'id': 'deepseek-local'}]}
            raw = json.dumps(body).encode()
            self.send_response(200)
            self.send_header('Content-Length', str(len(raw)))
            self.end_headers()
            self.wfile.write(raw)

        def log_message(self, *_):
            pass

    def native_calls():
        return Counter((tmp_path / 'directory.log').read_text().splitlines())

    def open_reads():
        return sum(json.loads(line)[1] == '/api/model'
                   for line in (tmp_path / 'oc-wire.jsonl').read_text().splitlines())

    with loopback(ThreadingHTTPServer(('127.0.0.1', 0), Directory)) as server:
        url = f'http://127.0.0.1:{server.server_port}'
        monkeypatch.setattr(gemini_api, 'UPSTREAM', url)
        current = Session('first', Target('cli', 'local'), str(tmp_path), 'codex', config={
            'codex_executable': str(executable), 'agy_executable': str(executable),
            'opencode_executable': str(open_peer), 'opencode_profile_dir': str(tmp_path / 'profile'),
            'opencode_config': {'providers': {'local': {}}}, 'harnesses': {'opencode': {}},
            'environment': {'GEMINI_API_KEY': 'gemini-fixture', 'DEEPSEEK_API_KEY': 'dsh-fixture',
                            'DEEPSEEK_BASE_URL': url, 'ARK_API_KEY': 'ark-fixture',
                            'ARK_BASE_URL': url + '/ark'},
        })
        first = asyncio.create_task(read_catalog(current, None))
        callers = []
        try:
            async with asyncio.timeout(10):
                while not (tmp_path / 'directory.log').exists():
                    await asyncio.sleep(.01)
            callers = [asyncio.create_task(read_catalog(replace(current, session_id=str(i)), None,
                                                       include_efforts=i % 2 == 0)) for i in range(32)]
            first.cancel()
            with pytest.raises(asyncio.CancelledError):
                await first
            (tmp_path / 'release').touch()
            directories = await asyncio.wait_for(asyncio.gather(*callers), 20)
            for i, (choices, notes) in enumerate(directories):
                assert not notes
                assert {'gpt-fixture', 'gemini-local', 'gemini-local-api', 'deepseek-local',
                        'oc/example'} <= choices.keys()
                assert ('_supported_efforts' in choices['gpt-fixture']) == (i % 2 == 0)
            assert native_calls() == {'codex:fixture': 1, 'agy:fixture': 1}
            assert http_calls == {'/models': 1, '/ark/models': 1, '/v1beta/models': 1} and open_reads() == 1
            directories[0][0]['gpt-fixture']['_supported_efforts'].append('max')
            cached, _ = await read_catalog(current, None, include_efforts=True)
            assert cached['gpt-fixture']['_supported_efforts'] == ['medium']

            other = replace(current, config={**current.config, 'environment': {
                **current.config['environment'], 'DEEPSEEK_API_KEY': 'other-fixture'}})
            isolated, _ = await read_catalog(other, None, harness='codex')
            assert 'gpt-other' in isolated and 'gpt-fixture' not in isolated
            restricted, _ = await read_catalog(replace(current, config={**current.config, 'access': 'public'}), None)
            assert 'oc/example' not in restricted and 'gemini-local-api' not in restricted
            assert open_reads() == 1 and http_calls['/v1beta/models'] == 1
            before = native_calls()
            now += 16
            await read_catalog(current, None)
            assert native_calls() == before + Counter({'codex:fixture': 1, 'agy:fixture': 1})
            assert open_reads() == 2 and http_calls['/v1beta/models'] == 2
            assert http_calls['/models'] == 3  # public profile owns a separate DSH query
        finally:
            (tmp_path / 'release').touch()
            for task in (first, *callers):
                if not task.done():
                    task.cancel()
            await asyncio.gather(first, *callers, return_exceptions=True)


def _catalog_session(tmp_path):
    peer = Path(__file__).resolve().parents[1] / 'fixtures' / 'cortex' / 'route_credentials_peer.py'
    launcher = tmp_path / 'catalog-cli'
    launcher.write_text(f'#!{sys.executable}\n' + peer.read_text())
    launcher.chmod(0o700)
    return Session('first', Target('slack', 'catalog-test'), str(tmp_path), 'codex',
                   config={'codex_executable': str(launcher)})


@pytest.mark.parametrize('harness', ['codex', None])
async def test_c2c_model_and_effort_share_one_native_directory(tmp_path, runtime_ledger, harness):
    from azimuthd.core.custody.outbox import Delivery
    from task_api_fixture import TaskApiHarness

    template = _catalog_session(tmp_path)
    agy = tmp_path / 'agy-list'
    agy_seen = tmp_path / 'agy-model-list'
    agy.write_text(f"#!/bin/sh\nprintf 'gemini-local\\tAGY Fixture\\n'\ntouch \"{agy_seen}\"\n")
    agy.chmod(0o700)
    opencode, opencode_seen = tmp_path / 'opencode', tmp_path / 'opencode-model-list'
    opencode.write_text(f'#!/bin/sh\ntouch "{opencode_seen}"\nexit 1\n')
    opencode.chmod(0o700)
    empty = tmp_path / 'empty.json'
    empty.write_text('{}')
    cfg = {**template.config, 'model': 'limited', 'owner_user_id': 'owner',
           'agy_executable': str(agy), 'gemini_api_config': str(empty),
           'deepseek_api_key_file': str(empty), 'ark_api_key_file': str(empty),
           'opencode_executable': str(opencode), 'opencode_profile_dir': str(tmp_path / 'opencode-home'),
           'opencode_config': {'providers': {'isolated': {'models': {'fixture': {'name': 'Fixture'}}}}},
           'harnesses': {'opencode': {}}}
    store = runtime_ledger.open()
    store.plugin_config = {'slack_owner_user_id': 'owner'}
    parent = runtime_ledger.session(store, 'origin', 'slack', 'room', '100.000001', config=cfg)
    runtime_ledger.session(store, 'base', 'slack', 'room', config=cfg)
    runtime_ledger.owner_input(store, parent.session_id, 'Request a model-specific follow-up', actor='owner')
    turn = store.take_box(parent.session_id)
    delivery = Delivery(store, {})
    api = TaskApiHarness(store, delivery, service_config=store.plugin_config)
    async with api.client(headers=api.headers(parent.session_id, turn.turn_id)) as http:
        response = await http.post('/cortex/v1/send', json={
            'request_key': 'catalog-send', 'mode': 'c2c', 'destination': 'new_thread',
            'target': {'platform': 'slack', 'channel': 'room'}, 'harness': harness,
            'model': 'gpt-fixture-medium', 'effort': 'medium',
            'parts': [{'kind': 'text', 'text': 'Prepare a follow-up'}],
        })
    assert response.status_code == 202, response.text
    request = json.loads(store.delivery(response.json()['delivery_id'])['request'])
    assert request['model_choice'] == {'backend': 'codex', 'model': 'gpt-fixture', 'effort': 'medium'}
    assert (tmp_path / 'model-list.log').read_text().splitlines() == ['model/list']
    assert agy_seen.exists() == (harness is None)
    assert not opencode_seen.exists()
