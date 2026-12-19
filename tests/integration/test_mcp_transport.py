"""Exercise the selected task sidecar through its real harness command."""
import asyncio
import base64
from contextlib import asynccontextmanager, closing
import json
import os
from pathlib import Path
from tempfile import TemporaryDirectory
import shutil
import sys
import time

import pytest
from route_test_support import install_routes
from task_edge import task_edge

from azimuthd.core.custody.outbox import Delivery
from azimuthd.core.edge.http.task_mcp import TaskTools, bound_server
from azimuthd.core.edge.ports.contracts import Part, Session, Target
from azimuthd.core.host.composition.ledger import Store
from azimuthd.core.host.composition.message_app import create_app
from azimuthd.core.host.composition.workspace_surfaces import WorkspaceSurfaces
from azimuthd.harnesses.agy.agy_acp_readiness import task_mcp_attached
from azimuthd.harnesses.common.common import task_mcp_command
from azimuthd.harnesses.common.process_planes import _process, _task_mcp
from azimuthd.tools.process.native_runtime import runtime_path
from azimuthd.tools.process.process import boot_process_birth


def issue(store, workspace, *, context=None, **config):
    session = Session('s', Target('slack', 'self'), str(workspace), config=config)
    store.put_session(session)
    store.ingest('s', 'input', (Part('text', text='hello'),), actor='U1', target=session.target)
    return session, store.issue_lease('s', store.take_box('s').turn_id, context=context)


def send(proc, index, method, **params):
    request = dict(jsonrpc='2.0', id=index, method=method, params=params)
    proc.stdin.write(json.dumps(request).encode() + b'\n')


async def receive(proc):
    line = await asyncio.wait_for(proc.stdout.readline(), 15)
    return json.loads(line)


async def call(proc, name, **arguments):
    send(proc, 3, 'tools/call', name=name, arguments=arguments)
    response = await receive(proc)
    assert response['id'] == 3
    result = response['result']
    return result['content'][0]['text'], result['isError']


@asynccontextmanager
async def sidecar(store, origin, *, generation=None, exposure=None):
    context = dict(database=str(store.path), api_url=origin, session_id='s',
                   generation=generation, exposure=exposure)
    tools = TaskTools(store.path, 's', origin, exposure, generation=generation)
    expected = [desc for _, desc in bound_server(tools).tools.values()]
    begin = time.perf_counter()
    spec = task_mcp_command(context)
    if exposure and spec['args'][0] == 'mcp-stdio':
        # Upgrade only the test's copy while this session is alive.
        install = Path(store.path).parent / 'azimuth-rt'
        spec['command'] = shutil.copy2(spec['command'], install)
    # Model a harness that strips host-only variables. The command, including
    # any nested sandbox bridge, must honor the selection already made.
    env = {key: value for key, value in os.environ.items() if not key.startswith('AZIMUTH_RT_')}
    start = time.perf_counter()
    proc = await asyncio.create_subprocess_exec(
        spec['command'], *spec['args'], stdin=asyncio.subprocess.PIPE,
        stdout=asyncio.subprocess.PIPE, limit=2**21, env=env)
    try:
        send(proc, 1, 'initialize', protocolVersion='2024-11-05')
        send(proc, 2, 'tools/list')
        replies = [await receive(proc), await receive(proc)]
        elapsed = time.perf_counter() - start
        results = {r['id']: r['result'] for r in replies}
        assert results[1]['protocolVersion'] == '2024-11-05'
        assert results[2]['tools'] == expected
        if sys.platform.startswith('linux'):
            live = _process(Path(f'/proc/{proc.pid}'))
            assert _task_mcp(live) and live.exe.samefile(spec['command'])
        if exposure and spec['args'][0] == 'mcp-stdio':
            replacement = install.with_suffix('.next')
            shutil.copy2(install, replacement)
            replacement.replace(install)
            assert _task_mcp(_process(Path(f'/proc/{proc.pid}')))
        print(f'prepare_ms={(start-begin)*1000:.2f} initialize_list_ms={elapsed*1000:.2f}')
        yield proc
    finally:
        proc.stdin.close()
        try:
            assert await asyncio.wait_for(proc.wait(), 10) == 0
        finally:
            if proc.returncode is None:
                proc.kill()
                await proc.wait()


def children(proc):
    return [int(pid) for entry in Path(f'/proc/{proc.pid}/task').glob('*/children')
            for pid in entry.read_text().split()]


def measure(proc):
    status = Path(f'/proc/{proc.pid}/status').read_text()
    rss = next(line for line in status.splitlines() if line.startswith('VmRSS:'))
    print(rss, 'children:', children(proc))


async def test_request_body_and_surface_forwarding(tmp_path):
    from task_api_fixture import api

    with closing(Store(tmp_path / 'core.db')) as store, api() as (origin, requests):
        session = Session('s', Target('qq', 'self'), str(tmp_path))
        store.put_session(session)
        store.ingest('s', 'input', (Part('text', text='hello'),), target=session.target)
        token = store.issue_lease('s', store.take_box('s').turn_id)
        async with sidecar(store, origin) as proc:
            obj = {'parts': [{'text': '雪\nline'}], 'request_key': 'stable'}
            for body in (obj, json.dumps(obj), 'null', '[]', '"string"', 'not-json'):
                result, failed = await call(proc, 'request', method='POST', path='/send', body=body)
                if body == obj or body == json.dumps(obj):
                    assert not failed and json.loads(result)['received'] == obj
                else:
                    assert failed
                    if body != 'not-json':
                        assert 'body must encode a JSON object' in result
            assert requests == [('/send', obj, token)] * 2
            assert await call(proc, 'qq_subthreads') == ('TASK_API_TRANSPORT_OK', False)
            assert requests[2:] == [('/v1/subthreads', token)]


@pytest.mark.parametrize('close', ['input', 'both', 'output'])
async def test_shutdown_with_outstanding_wait(tmp_path, close):
    entered = {name: asyncio.Event() for name in ('wait', 'short')}
    release = {name: asyncio.Event() for name in entered}

    async def handle(reader, writer):
        try:
            head = await reader.readuntil(b'\r\n\r\n')
            name = head.split()[1].decode().split('/')[-1]
            entered[name].set()
            await release[name].wait()
            writer.write(b'HTTP/1.1 200 OK\r\nContent-Length: 2\r\n\r\nok')
            await writer.drain()
        finally:
            writer.close()

    with closing(Store(tmp_path / 'core.db')) as store:
        issue(store, tmp_path)
        async with await asyncio.start_server(handle, '127.0.0.1', 0) as server:
            origin = 'http://127.0.0.1:' + str(server.sockets[0].getsockname()[1])
            spec = task_mcp_command(dict(database=str(store.path), api_url=origin, session_id='s'))
            read_fd, write_fd = os.pipe()
            with os.fdopen(read_fd, 'rb') as replies, TemporaryDirectory() as directory:
                ready = Path(directory) / 'ready.sock'
                with os.fdopen(write_fd, 'wb') as out:
                    proc = await asyncio.create_subprocess_exec(
                        spec['command'], *spec['args'], stdin=asyncio.subprocess.PIPE, stdout=out,
                        env={**os.environ, 'AZIMUTHD_TASK_MCP_READINESS_SOCKET': str(ready)})
                try:
                    send(proc, 7, 'initialize')
                    async def reply():
                        return json.loads(await asyncio.wait_for(asyncio.to_thread(replies.readline), 15))
                    assert (await reply())['id'] == 7
                    assert ready.is_socket() and not await task_mcp_attached(ready)
                    send(proc, 8, 'tools/list')
                    assert (await reply())['result']['tools']
                    assert await task_mcp_attached(ready)
                    for i, path in enumerate(('/v1/events/wait', '/short')):
                        send(proc, i, 'tools/call', name='request', arguments=dict(method='POST', path=path))
                    for event in entered.values():
                        await asyncio.wait_for(event.wait(), 15)
                    if close != 'output':
                        proc.stdin.close()
                        await proc.stdin.wait_closed()
                        # Give the reader time to observe EOF before either call completes.
                        await asyncio.sleep(.2)
                    if close != 'input':
                        replies.close()
                    assert not await task_mcp_attached(ready)
                    assert proc.returncode is None
                    if close != 'output':
                        with pytest.raises(OSError):
                            await asyncio.open_unix_connection(ready)
                    release['short'].set()
                    if close == 'input':
                        release['wait'].set()
                    await asyncio.wait_for(proc.wait(), 5)
                    if close == 'input':
                        assert proc.returncode == 0
                        assert {json.loads(line)['id'] for line in replies} == {0, 1}
                    else:
                        assert proc.returncode == 1
                finally:
                    release['short'].set()
                    release['wait'].set()
                    proc.stdin.close()
                    if proc.returncode is None:
                        proc.kill()
                        await proc.wait()


async def test_module_launch_preserves_image_bytes(tmp_path):
    image = tmp_path / 'sample%3A1.png'
    image.write_bytes(bytes(range(256)))
    with closing(Store(tmp_path / 'core.db')) as store:
        store.put_session(Session('s', Target('qq', 'self'), str(tmp_path)))
        store.ingest('s', 'input', (Part('image', path=str(image)),))
        store.issue_lease('s', store.take_box('s').turn_id)
        async with task_edge(store) as origin:
            proc = await asyncio.create_subprocess_exec(
                sys.executable, '-m', 'azimuthd.core.edge.http.task_mcp',
                '--database', str(store.path), '--session', 's', '--api-url', origin,
                cwd=tmp_path, stdin=asyncio.subprocess.PIPE, stdout=asyncio.subprocess.PIPE)
            try:
                send(proc, 1, 'tools/call', name='view_image')
                out, _ = await asyncio.wait_for(proc.communicate(b''), 30)
                result = json.loads(out)['result']
                assert not result['isError'], result
                assert base64.b64decode(result['content'][1]['data']) == image.read_bytes()
            finally:
                if proc.returncode is None:
                    proc.kill()
                    await proc.wait()


@pytest.mark.skipif(not Path('/proc/self/stat').exists(), reason='Linux worker identity')
async def test_generation_long_wait_checkpoint_and_frames(tmp_path):
    entered, release = asyncio.Event(), asyncio.Event()
    paths = []

    async def handle(reader, writer):
        headers = await reader.readuntil(b'\r\n\r\n')
        path = headers.split()[1]
        paths.append(path)
        assert b'x-azimuth-task: ' + token.lower().encode() in headers.lower()
        assert b'x-cortex-task:' not in headers.lower()
        if path == b'/v1/events/wait':
            entered.set()
            await release.wait()
        if path == b'/redirect':
            writer.write(b'HTTP/1.1 302 Found\r\nLocation: /other\r\n\r\nredirect')
        else:
            writer.write(b'HTTP/1.1 200 OK\r\n\r\ndone')
        await writer.drain()
        writer.close()

    with closing(Store(tmp_path / 'core #1.sqlite3')) as store:
        db = store.db
        assert db.execute('PRAGMA journal_mode').fetchone()[0] == 'wal'
        pid, birth = os.getpid(), boot_process_birth(os.getpid())
        ctx = dict(execution_generation='g', pid=pid, birth=birth)
        _, token = issue(store, tmp_path, context=ctx)
        db.execute("INSERT INTO workers(session_id,generation,pid,birth,state,updated) VALUES('s','g',?,?,'idle',0)",
                   (pid, birth))
        async with await asyncio.start_server(handle, '127.0.0.1', 0) as listener:
            url = 'http://127.0.0.1:' + str(listener.sockets[0].getsockname()[1])
            async with sidecar(store, url, generation='g') as proc:
                assert await call(proc, 'request', method='GET', path='/redirect') == ('HTTP 302: redirect', True)
                assert paths == [b'/redirect']
                send(proc, 4, 'tools/call', name='request',
                     arguments=dict(method='POST', path='/cortex/v1/events/wait', body={}))
                try:
                    await asyncio.wait_for(entered.wait(), 5)
                    db.execute('UPDATE leases SET expires=expires+1')
                    assert tuple(db.execute('PRAGMA wal_checkpoint(TRUNCATE)').fetchone()) == (0, 0, 0)
                    measure(proc)
                    for index in range(100):
                        send(proc, 1000 + index, 'tools/list' if index % 2 else 'ping')
                    rows = [await receive(proc) for _ in range(100)]
                    assert {r['id'] for r in rows} == set(range(1000, 1100))
                    assert all(bool(r['result'].get('tools')) == bool(r['id'] % 2) for r in rows)
                    measure(proc)
                finally:
                    release.set()
                assert (await receive(proc))['id'] == 4
                for sql, reason in [
                    ("UPDATE workers SET birth='old'", 'worker_changed'),
                    ("UPDATE leases SET context='{}'", 'lease_changed_during_lookup'),
                    ("UPDATE leases SET expires=1", 'lease_expired'),
                    ("UPDATE leases SET active=0", 'lease_inactive'),
                ]:
                    db.execute(sql)
                    message, failed = await call(proc, 'help')
                    assert failed and reason in message
                assert paths == [b'/redirect', b'/v1/events/wait']


async def test_versioned_sidecar_on_path(tmp_path, monkeypatch):
    binary = runtime_path('mcp-stdio')
    if not binary:
        pytest.skip('requires native sidecar')
    image = shutil.copy2(binary, tmp_path / 'runtime-v1')
    (tmp_path / 'azimuth-rt').symlink_to(image)
    monkeypatch.delenv('AZIMUTH_RT_PATH', raising=False)
    monkeypatch.setenv('PATH', str(tmp_path) + os.pathsep + os.environ['PATH'])
    with closing(Store(tmp_path / 'core.db')) as store:
        issue(store, tmp_path)
        async with sidecar(store, 'http://127.0.0.1:1') as proc:
            assert _process(Path(f'/proc/{proc.pid}')).exe == image


def scoped(store, workspace):
    routes = install_routes(store, workspace.parent, slack={
        'self': {'access': 'public', 'workspace': str(workspace), 'exposure': {}}})
    store.event_route_table = routes
    session, token = issue(store, workspace, access='public')
    app = create_app(store, Delivery(store, {}), run_delivery=False, route_table=routes)
    return session, token, WorkspaceSurfaces(app, routes, {})


@pytest.mark.parametrize('mode', ['rust', 'auto'])
async def test_removed_nested_bridge(tmp_path, monkeypatch, mode):
    if not runtime_path('mcp-stdio') or not shutil.which('bwrap'):
        pytest.skip('requires native sidecar and bubblewrap')
    monkeypatch.setenv('AZIMUTH_RT_BACKEND', mode)
    workspace = tmp_path / 'work'
    workspace.mkdir()
    with closing(Store(tmp_path / 'core.db')) as store:
        session, token, runtime = scoped(store, workspace)
        try:
            info = await runtime.admission(session, token)
            exposure = dict(info, profile=info['exposure_profile'])
            async with sidecar(store, info['host_api'], exposure=exposure) as proc:
                (tmp_path / 'azimuth-rt').unlink()
                text, failed = await call(proc, 'workspace_exec', argv=['/bin/sh', '-c',
                    'test -f /run/exposure/bridge.py && echo ran > marker'])
                if mode == 'rust':
                    assert failed and 'cannot launch Rust socket-bridge' in text, text
                    assert not (workspace / 'marker').exists()
                else:
                    assert not failed, text
                    assert (workspace / 'marker').read_text() == 'ran\n'
        finally:
            await runtime.close()


@pytest.mark.skipif(not Path('/usr/bin/bwrap').is_file(), reason='requires bubblewrap')
async def test_scoped_workspace_reads_cancel_and_revocation(tmp_path):
    workspace = tmp_path / 'work'
    workspace.mkdir()
    with closing(Store(tmp_path / 'core.db')) as store:
        session, token, runtime = scoped(store, workspace)
        try:
            info = await runtime.admission(session, token)
            exposure = dict(info, profile=info['exposure_profile'])
            async with sidecar(store, info['host_api'], exposure=exposure) as proc:
                assert await call(proc, 'plugin', command='missing') == ('Tool is not available in this context', True)
                # A stale /proc/self/exe would silently fall back to the Python
                # bridge after replacement when the harness strips host vars.
                bridge = 'azimuth-rt' if runtime_path('socket-bridge') else 'bridge.py'
                message, bad = await call(proc, 'workspace_exec', argv=['/bin/sh', '-c',
                    f'test -f /run/exposure/{bridge} || exit 1; printf "字x"; printf err >&2'], read_bytes=2)
                assert not bad, message
                first = json.loads(message)
                assert first['stdout_range']['encoding'] == 'base64'
                assert first['stderr'] == 'er'
                message, bad = await call(proc, 'workspace_exec', exec_id=first['exec_id'],
                                          stdout_offset=2, stderr_offset=2)
                last = json.loads(message)
                assert not bad and last['stderr'] == 'r'
                assert base64.b64decode(first['stdout']) + base64.b64decode(last['stdout']) == '字x'.encode()
                message, bad = await call(proc, 'workspace_exec', argv=['sleep', '60'], wait_seconds=0)
                assert not bad, message
                message, bad = await call(proc, 'workspace_exec', exec_id=json.loads(message)['exec_id'], cancel=True)
                assert not bad and json.loads(message)['exit_code'] == -9
                message, bad = await call(proc, 'workspace_exec', argv=['sleep', '60'], wait_seconds=0)
                assert not bad, message
                measure(proc)
                assert children(proc)
                store.db.execute('UPDATE leases SET expires=1')
                for _ in range(80):
                    if not children(proc):
                        break
                    await asyncio.sleep(.05)
                assert not children(proc)
                message, bad = await call(proc, 'workspace_exec', exec_id=json.loads(message)['exec_id'])
                assert bad and 'lease_expired' in message
        finally:
            await runtime.close()
