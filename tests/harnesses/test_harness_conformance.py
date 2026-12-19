"""Same adapter contracts, with local drivers at the native wire boundary."""
import asyncio
from dataclasses import replace
import json
import os
from pathlib import Path
import subprocess
import sys
from tempfile import TemporaryDirectory
from types import SimpleNamespace

import pytest

from azimuthd.core.edge.ports.contracts import CortexError, InputBox, InputItem, InterruptResult, Part, Session, Target
from azimuthd.core.edge.ports.harness_registry import ForkPoint, fork_native, get
from azimuthd.harnesses.common.errors import classify_harness_error
from test_claude_harness import NATIVE, calls, fake as claude_executable  # pytest fixture

NAMES = ('codex', 'claude', 'dsh', 'agy', 'opencode')


class CodexServer:
    def __init__(self, mode):
        self.mode = mode
        self.events = asyncio.Queue()
        self.calls = []
        self.submitted = asyncio.Event()
        self.active = False
        self.closed = False

    async def start(self):
        if self.mode in ('recoverable', 'invalid'):
            raise OSError('connection reset') if self.mode == 'recoverable' else ValueError('invalid launch')

    async def initialize(self):
        pass

    async def request(self, method, params, **_):
        self.calls.append((method, params))
        if method in ('thread/start', 'thread/resume'):
            return {'thread': {'id': params.get('threadId', 'native')}}
        if method == 'turn/start':
            self.native = params['threadId']
            self.active = True
            self.submitted.set()
            if self.mode == 'ok':
                self.push('item/completed', item={'type': 'agentMessage', 'phase': 'commentary',
                                                  'id': 'progress', 'text': 'checking'})
                self.finish('completed', [
                    {'type': 'userMessage', 'clientId': params['clientUserMessageId']},
                    {'type': 'agentMessage', 'phase': 'final_answer', 'id': 'final', 'text': 'done'}])
            return {'turn': {'id': 'native-turn'}}
        if method == 'turn/interrupt':
            self.finish('interrupted', [])
        return {}

    def push(self, method, **params):
        self.events.put_nowait({'method': method, 'params': {
            'threadId': self.native, 'turnId': 'native-turn', **params}})

    def finish(self, status, items):
        self.active = False
        self.push('turn/completed', turn={'id': 'native-turn', 'status': status, 'items': items})

    async def next_notification(self):
        return await self.events.get()

    async def close(self):
        self.closed = True
        self.active = False


class DshDriver:
    _protocol_failure = None
    process = None

    def __init__(self, mode, **kwargs):
        self.mode, self.options = mode, kwargs
        self.provider = SimpleNamespace(name='deepseek')
        self.model = kwargs['model']
        self.public_fence = kwargs['public_fence']
        self.mcp_servers = kwargs['mcp_servers']
        self.bridge = kwargs['bridge']
        self.native = kwargs['conversation'] or 'native'
        self._updates = asyncio.Queue()
        self.cancel = asyncio.Event()
        self.closed = False
        self.submitted = asyncio.Event()
        self.active = False

    async def start(self):
        if self.mode in ('recoverable', 'invalid'):
            raise OSError('connection reset') if self.mode == 'recoverable' else ValueError('invalid launch')
        return self.native

    def push(self, tag, text=''):
        self._updates.put_nowait({'params': {'sessionId': self.native, 'update': {
            'sessionUpdate': tag, 'content': {'text': text}}}})

    async def _request(self, method, params, **_):
        assert method == 'session/prompt' and params['sessionId'] == self.native
        self.active = True
        self.submitted.set()
        try:
            if self.mode != 'ok':
                await self.cancel.wait()
                return {'stopReason': 'cancelled'}
            await self.bridge.owner.confirm(['input'])
            self.push('agent_message_chunk', 'checking')
            self.push('tool_call')
            self.push('agent_message_chunk', 'done')
            return {'stopReason': 'end_turn'}
        finally:
            self.active = False

    async def _send(self, message):
        assert message['method'] == 'session/cancel'
        self.cancel.set()

    async def close(self):
        self.closed = True


class AgyCore:
    transport = 'acp'
    is_turn_active = True

    def __init__(self, mode, command, **kwargs):
        self.mode, self.command, self.options = mode, command, kwargs
        self.native = kwargs['expected_conversation_id'] or 'native'
        self.events = asyncio.Queue()
        self.submitted = asyncio.Event()
        self.closed = False
        self.turn_futures = []

    async def start(self, **_):
        if self.mode in ('recoverable', 'invalid'):
            raise OSError('connection reset') if self.mode == 'recoverable' else ValueError('invalid launch')
        return self.native

    def conversation_database(self):
        return Path(self.options['cwd']) / 'missing-fixture.db'

    def push(self, tag, text='', **extra):
        self.events.put_nowait(('session_update', {'update': {'sessionUpdate': tag,
            'content': {'type': 'text', 'text': text}, 'stepIndex': 1, **extra}}))

    async def start_turn(self, turn, prompt, **_):
        future = asyncio.get_running_loop().create_future()
        self.turn_futures = [future]
        self.submitted.set()
        if self.mode == 'ok':
            self.push('user_message_chunk', prompt, done=True)
            self.push('agent_message_chunk', 'checking', done=True)
            self.push('tool_call', toolCallId='tool', status='completed', title='Read')
            self.push('agent_message_chunk', 'done', done=True, stepIndex=2)
            future.set_result({'status': 'SUCCESS', 'response': 'done'})
            self.events.put_nowait(('rpc_done', 1))

    def raw_events_empty(self):
        return self.events.empty()

    def all_turn_futures_done(self):
        return bool(self.turn_futures) and all(f.done() for f in self.turn_futures)

    async def poll_turn_event(self, **_):
        return await self.events.get()

    async def _write_json(self, message):
        assert message['method'] == 'session/cancel'
        for future in self.turn_futures:
            if not future.done():
                future.set_exception(CortexError('interrupted', category='harness'))
        self.events.put_nowait(('rpc_done', 1))

    def clear_turn(self):
        for future in self.turn_futures:
            if not future.done():
                future.cancel()
        self.turn_futures.clear()

    async def close(self):
        self.closed = True
        self.clear_turn()


@pytest.fixture(params=NAMES)
def backend(request, tmp_path, claude_executable):
    name = request.param
    workspace = str(tmp_path)
    if name == 'dsh':
        # The legacy workspace-write bridge needs an AF_UNIX socket in cwd.
        # Keep its path independent of pytest's test and parameter names.
        directory = TemporaryDirectory(prefix='dsh-', dir='/tmp')
        request.addfinalizer(directory.cleanup)
        workspace = directory.name

    def launch(mode='ok', *, resume=None, timeout=2, **cfg):
        cls = get(name).create
        options = {'sandbox': 'workspace-write', 'turn_timeout': timeout, 'interrupt_timeout': 1,
                   'turn_diff': False, 'environment': {'HOME': str(tmp_path)}}
        devices = []
        text = 'input'
        if name == 'codex':
            def driver(*a, **kw):
                devices.append(CodexServer(mode))
                return devices[-1]
            run = cls(server_factory=driver)
        elif name == 'dsh':
            def driver(**kw):
                devices.append(DshDriver(mode, **kw))
                return devices[-1]
            run = cls(driver_factory=driver)
        elif name == 'agy':
            def driver(*a, **kw):
                devices.append(AgyCore(mode, *a, **kw))
                return devices[-1]
            run = cls(core_factory=driver)
        elif name == 'opencode':
            from opencode_wire import OpenCodeWire
            run = cls()
            device = OpenCodeWire(run, mode)
            devices.append(device)
            run._start, run.close = device.start, device.close
            options.update(model='probe', provider='mock')
            if mode == 'invalid':
                options['sandbox'] = 'invalid-mode'
        else:
            run = cls()
            options.update(claude_executable=str(claude_executable))
            text = {'interrupt': 'wait-for-interrupt', 'cancel': 'wait-for-interrupt',
                    'timeout': 'wait-for-interrupt',
                    'recoverable': 'capacity-error', 'invalid': 'input'}.get(mode, text)
            if mode == 'invalid':
                options['sandbox'] = 'invalid-mode'
        session = Session('s', Target('cli', 'local'), workspace, name, resume, {**options, **cfg})
        box = InputBox('box', 'turn', 's', (InputItem('input', 'user', 'steer', (Part('text', text=text),)),))
        return run, session, box, devices

    return name, launch


async def test_start_stream_sandbox_and_resume(backend, claude_executable):
    name, launch = backend
    events = []

    async def emit(event):
        events.append(event)

    first, session, box, _ = launch()
    try:
        result = await first.run(session, box, emit)
        assert result.native_session_id == (NATIVE if name == 'claude' else 'native')
        assert result.parts[0].text == ('SECRET_SUFFIX' if name == 'claude' else 'done')
        assert [event.native_session_id for event in events if event.kind == 'started'] == [result.native_session_id]
        assert [item for event in events if event.kind == 'consumed' for item in event.item_ids] == ['input']
        # The adapter protocol retains native commentary/progress granularity
        # for Core to project; not every backend emits a commentary event.
        progress = [event.text for event in events if event.kind in ('commentary', 'progress', 'delta')]
        assert ('Checking' if name == 'claude' else 'checking') in ''.join(progress)
    finally:
        await first.close()
    second, session, box, devices = launch(resume=result.native_session_id, native_fork_event='strict-binding')
    try:
        assert (await second.run(session, box, emit)).native_session_id == result.native_session_id
        if name == 'codex':
            assert devices[0].calls[0] == ('thread/resume', {
                'threadId': 'native', 'cwd': session.workspace, 'approvalPolicy': 'never',
                'serviceName': 'cortex', 'sandbox': 'workspace-write'})
        elif name == 'dsh':
            assert devices[0].options['permission_mode'] == 'workspace-write'
            assert devices[0].options['conversation'] == 'native' and devices[0].options['strict_resume']
        elif name == 'agy':
            assert devices[0].options['sandbox_mode'] == 'workspace-write'
            assert devices[0].options['expected_conversation_id'] == 'native' and devices[0].options['strict_resume']
            assert '--sandbox' in devices[0].command
        elif name == 'claude':
            args = calls(claude_executable)[-1]['args']
            assert args[args.index('--permission-mode') + 1] == 'acceptEdits'
            assert args[-2:] == ['--resume', NATIVE]
            assert '--mcp-config' not in args
    finally:
        await second.close()


@pytest.mark.parametrize('mode', ['interrupt', 'cancel', 'timeout'])
async def test_interrupt_timeout_settle_native(backend, mode, tmp_path):
    name, launch = backend
    ready = asyncio.Event()
    run, session, box, devices = launch(mode, timeout=.4 if mode == 'timeout' else 5)

    async def emit(event):
        if event.kind == 'started':
            ready.set()

    task = asyncio.create_task(run.run(session, box, emit))
    try:
        if mode in ('interrupt', 'cancel'):
            if name == 'claude':
                async with asyncio.timeout(3):
                    while not (tmp_path / 'waiting').exists():
                        await asyncio.sleep(.01)
            else:
                await asyncio.wait_for(ready.wait(), 3)
                await asyncio.wait_for(devices[0].submitted.wait(), 3)
            if mode == 'interrupt':
                assert isinstance(await run.interrupt(box.turn_id), InterruptResult)
            else:
                task.cancel()
        if mode == 'cancel' or (mode == 'interrupt' and name == 'claude'):
            with pytest.raises(asyncio.CancelledError):
                await task
        else:
            with pytest.raises(CortexError) as error:
                await asyncio.wait_for(task, 5)
            assert error.value.code == ('turn_timeout' if mode == 'timeout' else 'interrupted')
        if name == 'claude':
            marker = tmp_path / 'waiting'
            # A full-turn timeout can expire while the child is starting.
            if marker.exists():
                pid = int(marker.read_text())
                assert not Path(f'/proc/{pid}').exists()
            assert run.proc is None or run.proc.returncode is not None
        elif name == 'agy':
            assert devices[0].closed or not any(not f.done() for f in devices[0].turn_futures)
        else:
            assert not devices[0].active
    finally:
        task.cancel()
        await asyncio.gather(task, return_exceptions=True)
        await run.close()


@pytest.mark.parametrize('mode', ['recoverable', 'invalid'])
async def test_error_classification(backend, mode):
    _, launch = backend
    run, session, box, _ = launch(mode)

    async def emit(event):
        assert event.kind != 'consumed'

    try:
        with pytest.raises(CortexError) as error:
            await run.run(session, box, emit)
        failure = classify_harness_error(error.value)
        assert failure.retryable is (mode == 'recoverable')
        assert error.value.retryable is (mode == 'recoverable')
        assert not error.value.uncertain
    finally:
        await run.close()


async def test_native_fork_contract(backend, monkeypatch, tmp_path):
    name, launch = backend
    _, session, _, _ = launch(resume='parent')
    point = ForkPoint(None, 'native-turn', ('input',), '17', 'answer')
    if name in ('claude', 'opencode'):
        with pytest.raises(CortexError, match='fork_native_backend_unavailable'):
            await fork_native(session, point, request_key='fork:1')
        return

    if name == 'codex':
        from functools import partial
        from azimuthd.harnesses.codex import codex_fork

        parent = tmp_path / 'parent.jsonl'
        parent.write_text(''.join(json.dumps({'type': kind, 'payload': payload}) + '\n'
                                  for kind, payload in (
            ('session_meta', {'id': 'parent'}),
            ('event_msg', {'type': 'task_started', 'turn_id': 'native-turn'}),
            ('response_item', {'type': 'message', 'role': 'user', 'content': [
                {'type': 'input_text', 'text': '[cortex-input:input] parent-lease'}]}),
            ('response_item', {'type': 'message', 'role': 'assistant', 'id': '17', 'content': [
                {'type': 'output_text', 'text': 'answer'}]}),
            ('event_msg', {'type': 'task_complete', 'text': 'later'}))))
        before = parent.read_bytes()

        class ForkServer:
            async def start(self): pass
            async def initialize(self): pass
            async def close(self): pass

            async def request(self, method, params, **_):
                if method == 'thread/read':
                    assert params['threadId'] == 'parent'
                    return {'thread': {'path': str(parent)}}
                assert method == 'thread/fork' and params['sandbox'] == 'workspace-write'
                seed = Path(params['path']).read_text()
                rows = [json.loads(line) for line in seed.splitlines()]
                assert len(rows) == 4 and rows[0]['payload']['id'] == params['threadId'] != 'parent'
                assert rows[-1]['payload']['id'] == '17'
                assert 'parent-lease' not in seed and 'later' not in seed
                return {'thread': {'id': 'child'}, 'model': params['model']}

        monkeypatch.setattr(codex_fork, 'fork', partial(codex_fork.fork, server_factory=lambda *a, **kw: ForkServer()))
        session.config.update(model='fixture', environment={'CODEX_HOME': str(tmp_path)})
        assert await fork_native(session, point, request_key='fork:1', lease_values=('parent-lease',)) == 'child'
        assert parent.read_bytes() == before
    elif name == 'dsh':
        from uuid import NAMESPACE_URL, uuid5

        binary = tmp_path / 'bin' / 'dsh'
        binary.parent.mkdir()
        binary.touch(mode=0o700)
        node = tmp_path / 'node' / 'bin' / 'node'
        node.parent.mkdir(parents=True)
        node.write_text(f'#!{sys.executable}\n' + """
import json, pathlib, sys
request = json.load(sys.stdin)
assert request['parentId'] == 'parent'
assert request['point'] == {'turn_input_ids': ['input'], 'assistant_id': '17', 'assistant_text': 'answer'}
assert request['leaseValues'] == ['parent-lease']
child = request['childId']
pathlib.Path('child-id').write_text(child)
print(json.dumps({'id': child}))
""")
        node.chmod(0o700)
        session.config.update(model='fixture', dsh_executable=str(binary), dsh_home=str(tmp_path / 'dsh'))
        expected = str(uuid5(NAMESPACE_URL, 'fork:1'))
        assert await fork_native(session, point, request_key='fork:1', lease_values=('parent-lease',)) == expected
        assert (Path(session.workspace) / 'child-id').read_text() == expected
    else:
        import shutil
        import sqlite3
        from contextlib import closing
        from uuid import uuid4
        from azimuthd.harnesses.agy import agy_fork
        from azimuthd.harnesses.codex import app_server

        parent, child = str(uuid4()), str(uuid4())
        directory = tmp_path / '.gemini' / 'antigravity-cli' / 'conversations'
        directory.mkdir(parents=True)
        source = directory / (parent + '.db')

        def field(number, data):
            varint = agy_fork._varint
            return varint(number << 3 | 2) + varint(len(data)) + data

        with closing(sqlite3.connect(source)) as db, db:
            db.execute('CREATE TABLE steps(idx INTEGER, step_type INTEGER, status INTEGER, step_format INTEGER, step_payload BLOB)')
            db.executemany('INSERT INTO steps VALUES(?,?,3,0,?)', (
                (16, 14, field(19, field(2, b'[cortex-input:input] parent-lease'))),
                (17, 15, field(20, field(1, b'answer'))),
                (18, 15, field(20, field(1, b'later')))))
            db.execute('CREATE TABLE parent_references(idx INTEGER, data BLOB)')
            for table in ('gen_metadata', 'executor_metadata', 'battle_mode_infos'):
                db.execute(f'CREATE TABLE {table}(data BLOB)')
        before = source.read_bytes()

        def native_cli(_executable, _env, _cwd, native_parent, staging, model, **_):
            assert native_parent == parent and model == 'fixture'
            path = staging / (child + '.db')
            shutil.copyfile(staging / source.name, path)
            with closing(sqlite3.connect(path)) as db, db:
                db.execute('INSERT INTO parent_references VALUES(0,?)', (b'\x28\x13' + field(6, parent.encode()),))
            return path

        class ForkServer:
            def __init__(self, *_a, **_kw): pass
            async def start(self): pass
            async def close(self): pass

            async def request(self, method, params):
                if method == 'initialize':
                    return {}
                assert method == 'session/resume' and params['sessionId'] == child
                with closing(sqlite3.connect(directory / (child + '.db'))) as db:
                    assert [idx for idx, in db.execute('SELECT idx FROM steps ORDER BY idx')] == [16, 17]
                    assert b'parent-lease' not in db.execute('SELECT step_payload FROM steps WHERE idx=16').fetchone()[0]
                return {'sessionId': child}

        monkeypatch.setattr(agy_fork, 'native_fork', native_cli)
        monkeypatch.setattr(app_server, 'AsyncJsonlAppServer', ForkServer)
        session.config.update(model='fixture')
        assert await fork_native(replace(session, native_session_id=parent), point,
                                 request_key='fork:1', lease_values=('parent-lease',)) == child
        assert source.read_bytes() == before


async def test_third_party_distribution_runs_without_core_changes(tmp_path, monkeypatch):
    from azimuthd.core.edge.ports import harness_registry
    from azimuthd.harnesses import create_harness

    dist = tmp_path / 'sample_harness-1.0.dist-info'
    dist.mkdir()
    (dist / 'METADATA').write_text('Name: sample-harness\nVersion: 1.0\n')
    (dist / 'entry_points.txt').write_text('[cortex.harnesses]\nsample_harness = sample_adapter:ADAPTER\n')
    (tmp_path / 'sample_adapter.py').write_text("""
from azimuthd.core.edge.ports.contracts import CortexError, HarnessEvent, InterruptResult, Part, TurnResult
from azimuthd.core.edge.ports.harness_registry import HarnessRegistration

class Owner:
    native_session_id = None
    side_effects = output_seen = False

    def __init__(self, *, transcriber=None): pass
    async def steer(self, turn_id, items): raise CortexError('steer_rejected', category='harness')
    async def interrupt(self, turn_id): return InterruptResult(frozenset())
    def uncertain_steer_ids(self, turn_id): return frozenset()
    async def close(self): pass

    async def run(self, session, box, emit):
        assert session.config['sandbox'] == 'workspace-write'
        self.native_session_id = 'external-native'
        await emit(HarnessEvent('started', native_session_id=self.native_session_id))
        await emit(HarnessEvent('consumed', item_ids=(box.items[0].item_id,)))
        return TurnResult((Part('text', text='external adapter'),), 'reply', self.native_session_id)

ADAPTER = HarnessRegistration(Owner)
""")
    monkeypatch.syspath_prepend(str(tmp_path))
    harness_registry._extensions.cache_clear()
    harness_registry.get.cache_clear()
    try:
        assert harness_registry.get('mock').create.__module__ == 'azimuthd.harnesses.common.mock'
        assert 'sample_harness' in harness_registry.names()
        # Fresh processes discover installed distributions before model parsing.
        # Exercise the same explicit selection used by normal spawn requests.
        selection = subprocess.run([sys.executable, '-c', """
import asyncio
from azimuthd.core.edge.ports.contracts import Session, Target
from azimuthd.harnesses.common.model_policy import default_harness_choice, resolve_spawn_choice

session = Session('s', Target('cli', 'local'), '.', 'mock', config={
    'harnesses': {'sample_harness': {'model': 'sample-model'}}})
choice = asyncio.run(resolve_spawn_choice(None, session, model='sample_harness/sample-model'))
assert choice['backend'] == 'sample_harness' and choice['model'] == 'sample-model'
assert default_harness_choice(None, session, None, 'sample_harness')['model'] == 'sample-model'
"""], env={**os.environ, 'PYTHONPATH': os.pathsep.join(sys.path)},
            capture_output=True, text=True, timeout=15)
        assert selection.returncode == 0, selection.stderr
        session = Session('s', Target('cli', 'local'), str(tmp_path), 'sample_harness', config={
            'sandbox': 'workspace-write', 'fallback_harnesses': []})
        box = InputBox('box', 'turn', 's', (InputItem('i', 'user', 'steer', (Part('text', text='input'),)),))
        runner = create_harness(session)
        events = []

        async def emit(event):
            events.append(event.kind)

        try:
            result = await runner.run(session, box, emit)
            assert events == ['started', 'consumed']
            assert result.parts[0].text == 'external adapter' and result.native_session_id == 'external-native'
        finally:
            await runner.close()
    finally:
        harness_registry.get.cache_clear()
        harness_registry._extensions.cache_clear()
