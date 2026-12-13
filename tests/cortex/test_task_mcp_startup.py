"""Exercise the actual stdio launcher selected by each harness."""
import json
from pathlib import Path
import subprocess

import pytest

from cortex.contracts import Session, Target
from cortex_harness.agy import AgyHarness
from cortex_harness.codex import CodexHarness
from cortex_harness.dsh import DshHarness


@pytest.mark.parametrize('backend', ['dsh', 'codex', 'agy'])
async def test_task_mcp_launch_and_handshake(tmp_path, backend, monkeypatch):
    monkeypatch.setenv('HOME', str(tmp_path))
    monkeypatch.setenv('CODEX_HOME', str(tmp_path / 'codex'))
    from cortex_harness import codex as codex_module
    # This fixture supplies a fake native server; don't set up host caches.
    real_environment = codex_module.environment
    def environment_without_home(session):
        return {k: v for k, v in real_environment(session).items() if k != 'CODEX_HOME'}
    monkeypatch.setattr(codex_module, 'environment', environment_without_home)
    cfg = {'codex_task_mcp': True, 'codex_executable': '/bin/true', 'agy_executable': '/bin/true',
           'native_http_context': {'database': str(tmp_path / 'store.sqlite3'), 'session_id': 'test',
                                   'api_url': 'http://127.0.0.1:1'}}
    session = Session('test', Target('qq', '1'), str(tmp_path), backend, config=cfg)

    class Stub:
        async def start(self, **_):
            return 'native-test'

        async def initialize(self):
            pass

        async def request(self, *_args, **_kwargs):
            return {'thread': {'id': 'native-test'}}

        async def close(self):
            pass

    argv = {}
    if backend == 'dsh':
        spec, = DshHarness.mcp_servers(session)
        argv.update(spec)
    elif backend == 'codex':
        def codex(argv_raw, **_):
            for arg in argv_raw:
                key, _, value = arg.partition('=')
                for field in ('command', 'args'):
                    if key == f'mcp_servers.cortex_task.{field}':
                        argv[field] = json.loads(value)
            return Stub()
        harness = CodexHarness(server_factory=codex)
        await harness.start(session)
        await harness.close()
    else:
        def agy(_command, *, mcp_servers, **_):
            argv.update(mcp_servers[0])
            return Stub()
        harness = AgyHarness(core_factory=agy)
        await harness.start(session)
        await harness.close()

    if 'site-packages' in Path(__import__('cortex').__file__).parts:
        assert argv['args'][:4] == ['-I', '-B', '-m', 'cortex.task_mcp']
    requests = [
        {'jsonrpc': '2.0', 'id': 1, 'method': 'initialize',
         'params': {'protocolVersion': '2024-11-05', 'capabilities': {}, 'clientInfo': {'name': 'probe', 'version': '1'}}},
        {'jsonrpc': '2.0', 'method': 'notifications/initialized'},
        {'jsonrpc': '2.0', 'id': 2, 'method': 'tools/list'},
    ]
    proc = subprocess.run([argv['command'], *argv['args']], cwd=tmp_path, text=True, timeout=15,
                          capture_output=True, input=''.join(json.dumps(req) + '\n' for req in requests))
    assert proc.returncode == 0, proc.stderr
    replies = {msg['id']: msg for msg in map(json.loads, proc.stdout.splitlines())}
    assert replies[1]['result']['serverInfo']['name']
    assert 'request' in {tool['name'] for tool in replies[2]['result']['tools']}
