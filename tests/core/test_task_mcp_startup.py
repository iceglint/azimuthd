"""Exercise the actual stdio launcher selected by each harness."""
from asyncio import to_thread
from dataclasses import replace
import json
import os
import time
from pathlib import Path
import subprocess

import pytest

from azimuthd.core.authority.task_authority import grant_for
from azimuthd.core.edge.ports.contracts import Part, Session, Target
from azimuthd.core.edge.ports.control import process_birth
from task_edge import task_edge
from azimuthd.harnesses.agy.agy import AgyHarness
from azimuthd.harnesses.codex.codex import CodexHarness
from azimuthd.harnesses.dsh.dsh import DshHarness


@pytest.mark.parametrize('backend', ['dsh', 'codex', 'agy'])
async def test_task_mcp_launch_and_handshake(tmp_path, backend, monkeypatch, runtime_ledger):
    monkeypatch.setenv('HOME', str(tmp_path))
    monkeypatch.setenv('CODEX_HOME', str(tmp_path / 'codex'))
    from azimuthd.harnesses.codex import codex as codex_module
    # This fixture supplies a fake native server; don't set up host caches.
    real_environment = codex_module.environment
    def environment_without_home(session):
        return {k: v for k, v in real_environment(session).items() if k != 'CODEX_HOME'}
    monkeypatch.setattr(codex_module, 'environment', environment_without_home)
    store = runtime_ledger.open()
    store.plugin_config = {'authority_policy': {'aliases': {'qq:42': 'owner'}}}
    generation = 'fixture-generation'
    cfg = {'access': 'private', 'codex_task_mcp': True, 'codex_executable': '/bin/true',
           'agy_executable': '/bin/true'}
    session = Session('test', Target('qq', '1'), str(tmp_path), backend, config=cfg)
    store.put_session(session)
    store.ingest(session.session_id, 'startup', (Part('text', text='startup fixture'),), actor='42')
    turn = store.take_box(session.session_id)
    pid, birth = os.getpid(), process_birth(os.getpid())
    store.db.execute('INSERT INTO workers(session_id,generation,pid,birth,state,updated) VALUES(?,?,?,?,?,?)',
                     (session.session_id, generation, pid, birth, 'running', time.time()))
    token = store.issue_lease(session.session_id, turn.turn_id, context={
        'execution_generation': generation, 'pid': pid, 'birth': birth,
    })
    grant = grant_for(store, session, context=store.lease(token))
    async with task_edge(store) as api_url:
        session = replace(session, config={**cfg, 'execution_generation': generation,
            'turn_grant': grant.to_dict(),
            'native_http_context': {'database': str(store.path), 'session_id': session.session_id,
                                    'api_url': api_url, 'generation': generation}})
        await check_launcher(tmp_path, backend, session, grant)


async def check_launcher(tmp_path, backend, session, grant):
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

    from azimuthd.tools.process.native_runtime import runtime_path
    if binary := runtime_path('mcp-stdio'):
        assert argv['command'] == binary and argv['args'][0] == 'mcp-stdio'
    elif 'site-packages' in Path(__import__('azimuthd').__file__).parts:
        assert argv['args'][:4] == ['-I', '-B', '-m', 'azimuthd.core.edge.http.task_mcp']
    assert argv['args'][-2:] == ['--generation', 'fixture-generation']
    requests = [
        {'jsonrpc': '2.0', 'id': 1, 'method': 'initialize',
         'params': {'protocolVersion': '2024-11-05', 'capabilities': {}, 'clientInfo': {'name': 'probe', 'version': '1'}}},
        {'jsonrpc': '2.0', 'method': 'notifications/initialized'},
        {'jsonrpc': '2.0', 'id': 2, 'method': 'tools/list'},
        {'jsonrpc': '2.0', 'id': 3, 'method': 'tools/call', 'params': {
            'name': 'request', 'arguments': {'method': 'GET', 'path': '/v1/grant?include_catalog=false'}}},
    ]
    proc = await to_thread(subprocess.run, [argv['command'], *argv['args']], cwd=tmp_path, text=True, timeout=15,
                          capture_output=True, input=''.join(json.dumps(req) + '\n' for req in requests))
    assert proc.returncode == 0, proc.stderr
    replies = {msg['id']: msg for msg in map(json.loads, proc.stdout.splitlines())}
    assert replies[1]['result']['serverInfo']['name']
    assert 'request' in {tool['name'] for tool in replies[2]['result']['tools']}
    call = replies[3]['result']
    assert not call['isError'], call
    assert json.loads(call['content'][0]['text'])['allowed_actions'] == sorted(grant.allowed_actions)
