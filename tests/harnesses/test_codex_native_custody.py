"""Cold native history and cancellation using the production Codex transport."""
import asyncio
import json
from dataclasses import replace
from pathlib import Path
import sys

import pytest

from azimuthd.core.edge.ports.contracts import CortexError, InputBox, InputItem, Part, Session, Target
from azimuthd.harnesses import CodexHarness
from azimuthd.harnesses.codex.app_server import AppServerResponseError

PEER = Path(__file__).resolve().parents[1] / 'fixtures' / 'cortex' / 'codex_custody_app_server.py'


def session(workspace, mode, **settings):
    (workspace / 'mode.txt').write_text(mode)
    return Session('s', Target('cli', 'local'), str(workspace), 'codex', config={
        'codex_prefix': [sys.executable, str(PEER)], 'turn_timeout': 12,
        'interrupt_timeout': 5, **settings,
    })


def log(workspace):
    path = workspace / 'native.log'
    return path.read_text().splitlines() if path.exists() else []


async def eventually(predicate):
    async with asyncio.timeout(10):
        while not predicate():
            await asyncio.sleep(.01)


async def run(harness, bound, text, consumed=None):
    async def ignore(_event):
        if consumed is not None and _event.kind == 'consumed':
            consumed.set()

    item = InputItem('input', 'user', 'normal', (Part('text', text=text),))
    return await harness.run(bound, InputBox('inbox', 'turn', 's', (item,)), ignore)


async def independent(workspace, cases):
    """Overlap independent subprocess lifetimes, never their files or native state."""
    async with asyncio.TaskGroup() as group:
        tasks = []
        for name, case in cases.items():
            root = workspace / name
            root.mkdir()
            tasks.append(group.create_task(case(root, name), name=name))
    for task in tasks:
        task.result()  # Unexpected cancellation must not pass silently.


async def test_new_or_recovered_codex_thread_resumes_after_process_restart(tmp_path, monkeypatch):
    monkeypatch.setenv('CORTEX_CONTEXT_EXEMPT_WORKSPACES', str(tmp_path / 'exempt'))
    await independent(tmp_path, {'new': reopen, 'exempt': reopen})


async def reopen(tmp_path, mode):
    previous = 'missing-thread' if mode == 'exempt' else None
    bound = replace(session(tmp_path, 'history'), native_session_id=previous,
                    target=Target('slack', 'C1', '1.0') if previous else Target('cli', 'local'))
    first = CodexHarness()
    try:
        result = await run(first, bound, 'Keep this result')
        assert [p.text for p in result.parts] == ['Recorded the first result']
        if previous:
            assert first.resume_recovered['native_session_id'] == previous
            assert (tmp_path / 'resume.log').read_text().splitlines() == [previous]
            assert result.native_session_id == 'local-native-thread'
    finally:
        await first.close()
    first_pid = (tmp_path / 'native.pid').read_text()
    assert (tmp_path / 'rollout.json').is_file(), 'completed native history must survive process close'

    reopened = CodexHarness()
    try:
        continued = await run(reopened, replace(bound, native_session_id=result.native_session_id), 'Recall it')
        assert [p.text for p in continued.parts] == ['Remembered the first result']
        assert continued.native_session_id == result.native_session_id
        assert (tmp_path / 'native.pid').read_text() != first_pid
    finally:
        await reopened.close()
    assert log(tmp_path) == (['thread/resume'] if previous else []) + [
        'thread/start', 'turn/start', 'thread/resume', 'turn/start',
    ]


async def test_new_codex_launch_grants_the_task_tools_without_interactive_approval(tmp_path):
    # Headless Codex refuses tools that would first require an approval.
    bound = replace(session(tmp_path, 'mount', codex_task_mcp=True, native_http_context={
        'database': str(tmp_path / 'core.sqlite3'), 'session_id': 's',
        'client': str(tmp_path / 'cortex-task-mcp.py'), 'api_url': 'http://127.0.0.1:18184',
    }), target=Target('qq', '74009'))
    harness = CodexHarness()
    try:
        await harness.start(bound)
    finally:
        await harness.close()
    args = json.loads((tmp_path / 'launch-arguments.json').read_text())
    flags = dict(arg.split('=', 1) for flag, arg in zip(args, args[1:]) if flag == '-c')
    assert json.loads(flags['mcp_servers.cortex_task.default_tools_approval_mode']) == 'approve'
    # The selected launcher's protocol and grant are covered by
    # test_task_mcp_startup for both Python and the optional native runtime.


async def test_permission_changes_retire_the_cached_native_process(tmp_path):
    from azimuthd.core.authority.grant import FileSystem, Network, TurnGrant

    changed_grant = TurnGrant('private', fs=FileSystem('host_unrestricted'),
                             network=Network('direct'), allowed_actions=frozenset({'host_ops'}))
    changes = {'codex_overrides': {'permissions.public.filesystem."/"': 'none'},
               'codex_permission_profile': 'public', 'turn_grant': changed_grant.to_dict(),
               '_credential_policy_revision': 'changed'}

    async def change(work, key):
        home = work / 'codex-home'
        home.mkdir(parents=True, mode=0o700)
        auth = home / 'auth.json'
        auth.write_text('{"tokens":{"access_token":"fixture"}}')
        auth.chmod(0o600)
        bound = session(work, 'mount', codex_home=str(home))
        harness = CodexHarness()
        try:
            await harness.start(bound)
            pid = (work / 'native.pid').read_text()
            await harness.start(replace(bound, config={**bound.config, key: changes[key]}))
            assert (work / 'native.pid').read_text() != pid, key
            assert not Path('/proc', pid).exists(), key
            assert log(work) == ['thread/start', 'thread/start'], key
        finally:
            await harness.close()

    await independent(tmp_path, dict.fromkeys(changes, change))


async def test_broken_native_history_cannot_silently_start_over(tmp_path):
    await independent(tmp_path, {'history': _broken_native_history, 'invalid-id': _broken_native_history})


async def _broken_native_history(tmp_path, mode):
    harness = CodexHarness()
    bound = replace(session(tmp_path, mode), target=Target('slack', 'C1', '1.0'),
                    native_session_id='missing-thread')
    try:
        if mode == 'invalid-id':
            with pytest.raises(AppServerResponseError, match='invalid thread id'):
                await harness.start(bound)
        else:
            with pytest.raises(CortexError, match='No new model turn') as error:
                await run(harness, bound, 'Do not lose prior context')
            assert error.value.code == 'context_archive_unavailable'
        assert harness.resume_recovered is None
        assert (tmp_path / 'resume.log').read_text().splitlines() == ['missing-thread']
        assert log(tmp_path) == ['thread/resume']
    finally:
        await harness.close()


async def test_native_wait_requires_the_matching_terminal_receipt(tmp_path):
    await independent(tmp_path, {
        'cancel': matching_receipt, 'timeout': matching_receipt,
        'no-receipt': terminal_failure, 'lost-transport': terminal_failure,
        'terminal-failure': terminal_failure,
    })


async def matching_receipt(tmp_path, mode):
    cancel = mode == 'cancel'
    harness = CodexHarness()
    bound = session(tmp_path, 'receipt', turn_timeout=10 if cancel else .35)
    consumed = asyncio.Event()
    task = asyncio.create_task(run(harness, bound, 'Run once', consumed))
    try:
        if cancel:
            # A process-side receipt of turn/start is not yet the harness's
            # native turn id. Cancel only after actual consumption ACK.
            await asyncio.wait_for(consumed.wait(), 15)
            task.cancel()
        await eventually(lambda: 'unrelated completion' in log(tmp_path))
        # The native peer answered the interrupt RPC and reported a different
        # turn complete. Neither receipt authorizes ending this wait.
        await asyncio.sleep(.08)
        assert not task.done(), 'returned before the matching native receipt'
        (tmp_path / 'release').touch()
        if cancel:
            with pytest.raises(asyncio.CancelledError):
                await task
        else:
            with pytest.raises(CortexError) as error:
                await task
            assert error.value.code == 'turn_timeout'
            assert error.value.uncertain and not error.value.retryable
        assert log(tmp_path) == [
            'thread/start', 'turn/start', 'turn/interrupt',
            'unrelated completion', 'matching receipt',
        ]
    finally:
        (tmp_path / 'release').touch()
        try:
            await harness.close()
        finally:
            await asyncio.gather(task, return_exceptions=True)


async def terminal_failure(tmp_path, mode):
    harness = CodexHarness()
    bound = session(tmp_path, mode, turn_timeout=.35, interrupt_timeout=.15)
    try:
        with pytest.raises(CortexError) as error:
            await run(harness, bound, 'Run once')
        log_entries = log(tmp_path)
        if mode != 'terminal-failure':
            assert error.value.code == 'turn_timeout'
            assert error.value.uncertain
            assert not Path('/proc', (tmp_path / 'native.pid').read_text()).exists()
            assert log_entries == ['thread/start', 'turn/start', 'turn/interrupt']
        else:
            assert 'Turn refused by local peer' in str(error.value)
            assert log_entries == ['thread/start', 'turn/start']
    finally:
        await harness.close()
