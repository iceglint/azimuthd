"""Five deterministic protocol checks against an explicitly supplied v2 binary."""
from concurrent.futures import ThreadPoolExecutor
import json
import os
from pathlib import Path
import signal
import sqlite3
import time

import pytest

from opencode_fixture import MockLLM, NativeServer, profile_environment

pytestmark = pytest.mark.skipif(not os.environ.get('OPENCODE_TEST_EXECUTABLE'),
                                reason='OPENCODE_TEST_EXECUTABLE is required')


def save(tmp_path, name, **value):
    target = Path(os.environ.get('OPENCODE_TEST_EVIDENCE', str(tmp_path)))
    target.mkdir(parents=True, exist_ok=True)
    (target / (name + '.json')).write_text(json.dumps(value, indent=2))


def test_title_catalog_and_variant(tmp_path):
    with MockLLM() as mock, NativeServer(tmp_path, mock.config()) as server:
        catalog = server.settled_catalog()
        providers = server.call('GET', 'provider')
        session = server.create(model={'providerID': 'mock', 'id': 'probe', 'variant': 'high'})
        msg = server.prompt(session)
        rows = server.wait(session, msg)
        assert rows[0]['outcome'] == 'succeeded'
        assert len(mock.requests) == 1
        assert mock.requests[0].get('reasoning_effort') == 'high'
        assistant = next(row for row in rows if row['type'] == 'assistant')
        assert assistant['model']['variant'] == 'high'
        save(tmp_path, 'title-catalog-variant', catalog=catalog, providers=providers,
             requests=mock.requests, messages=rows)


@pytest.mark.parametrize('effect', ['deny', 'ask'])
def test_resource_permission(tmp_path, effect):
    target = tmp_path / 'secret.txt'
    target.write_text('MUST_NOT_READ')
    with MockLLM() as mock, NativeServer(tmp_path, mock.config()) as server:
        server.settled_catalog()
        server.start_events()
        mock.responses.put({'tool': 'read', 'arguments': {'path': str(target)}})
        mock.responses.put({'text': 'DENIED'})
        session = server.create(permissions=[{'action': 'read', 'resource': target.name, 'effect': effect}])
        msg = server.prompt(session)
        pending = []
        if effect == 'ask':
            deadline = time.monotonic() + 8
            while time.monotonic() < deadline:
                pending = server.call('GET', f'session/{session}/permission')['data']
                if pending:
                    break
                time.sleep(.05)
            assert pending
            server.call('POST', f'session/{session}/permission/{pending[0]["id"]}/reply',
                        {'decision': 'reject', 'message': 'Headless execution cannot approve this action.'})
        rows = server.wait(session, msg)
        assert rows[0]['outcome'] == 'succeeded'
        assert any(event['type'] == 'session.tool.failed' for event in server.events)
        if effect == 'ask':
            assert any(event['type'] == 'permission.asked' for event in server.events)
            assert not server.call('GET', f'session/{session}/permission')['data']
        assert any(tool['function']['name'] == 'read' for tool in mock.requests[0]['tools'])
        assert 'MUST_NOT_READ' not in json.dumps(mock.requests)
        save(tmp_path, 'permission-' + effect, pending=pending, events=server.events,
             messages=rows, requests=mock.requests)


def test_disconnect_interrupt_and_crash_receipts(tmp_path):
    with MockLLM() as mock:
        env = profile_environment(tmp_path / 'profile', mock.config())
        with NativeServer(tmp_path, mock.config(), env=env) as server:
            server.settled_catalog()
            server.start_events()
            session = server.create()
            first = server.prompt(session)
            completed = server.wait(session, first)
            server.event_stop.set()
            mock.responses.put({'wait': True, 'text': 'LATE'})
            mock.entered.clear()
            active = server.prompt(session)
            assert mock.entered.wait(5)
            queued = server.prompt(session, 'Queued input', resume=False)
            interrupt = server.call('POST', f'session/{session}/interrupt', {})
            mock.release.set()
            time.sleep(.2)
            messages = server.call('GET', f'session/{session}/message')['data']
            inbox = server.call('GET', f'session/{session}/inbox')['data']
            assert first in {row['id'] for row in messages}
            assert active in {row['id'] for row in messages}
            assert queued not in {row['id'] for row in messages}
            assert queued in {row['id'] for row in inbox}
            os.killpg(server.proc.pid, signal.SIGKILL)
            server.proc.wait()
        with NativeServer(tmp_path, mock.config(), env=env) as resumed:
            recovered = resumed.call('GET', f'session/{session}/message')['data']
            recovered_inbox = resumed.call('GET', f'session/{session}/inbox')['data']
            assert first in {row['id'] for row in recovered}
            assert queued in {row['id'] for row in recovered_inbox}
            save(tmp_path, 'fault-receipts', completed=completed, interrupt=interrupt,
                 messages=messages, inbox=inbox, recovered=recovered, recovered_inbox=recovered_inbox)


def test_two_processes_shared_profile(tmp_path):
    with MockLLM() as mock:
        env = profile_environment(tmp_path / 'profile', mock.config())
        with NativeServer(tmp_path / 'a', mock.config(), env=env) as first, \
             NativeServer(tmp_path / 'b', mock.config(), env=env) as second:
            first.settled_catalog()
            second.settled_catalog()
            sessions = [first.create(), second.create()]

            def rounds(server, session):
                for _ in range(3):
                    msg = server.prompt(session)
                    assert server.wait(session, msg)[0]['outcome'] == 'succeeded'
                return server.call('GET', f'session/{session}/message')['data']

            with ThreadPoolExecutor(2) as pool:
                futures = [pool.submit(rounds, server, session)
                           for server, session in zip((first, second), sessions)]
                rows = [future.result() for future in futures]
            database = Path(env['XDG_DATA_HOME']) / 'opencode/opencode.db'
            with sqlite3.connect('file:' + str(database) + '?mode=ro', uri=True) as db:
                journal_mode = db.execute('PRAGMA journal_mode').fetchone()[0]
                integrity = db.execute('PRAGMA integrity_check').fetchone()[0]
            assert integrity == 'ok'
            assert len(mock.requests) == 6
            save(tmp_path, 'shared-profile-concurrency', sessions=sessions, messages=rows,
                 journal_mode=journal_mode, integrity=integrity, requests=len(mock.requests))


def test_permission_update_and_interrupted_inbox_reuse(tmp_path):
    with MockLLM() as mock, NativeServer(tmp_path, mock.config()) as server:
        server.settled_catalog()
        original = [{'action': '*', 'resource': '*', 'effect': 'allow'}]
        session = server.create(permissions=original)
        assert server.call('GET', f'session/{session}')['data']['permissions'] == original
        restricted = [{'action': 'shell', 'resource': '*', 'effect': 'deny'}]
        server.call('PATCH', f'session/{session}', {'permissions': restricted})
        updated = server.call('GET', f'session/{session}')['data']['permissions']
        assert updated == restricted
        mock.responses.put({'wait': True, 'text': 'INTERRUPTED'})
        active = server.prompt(session, 'A')
        assert mock.entered.wait(5)
        queued = server.prompt(session, 'B', resume=False)
        server.call('POST', f'session/{session}/interrupt', {})
        mock.release.set()
        server.wait(session, active)
        before = server.call('GET', f'session/{session}/inbox')['data']
        assert queued in {row['id'] for row in before}
        next_input = server.prompt(session, 'Turn 2')
        messages = server.wait(session, next_input)
        after = server.call('GET', f'session/{session}/inbox')['data']
        assert queued in {row['id'] for row in messages if row['type'] == 'user'}
        assert not after
        save(tmp_path, 'permission-update-inbox-reuse', permissions=updated,
             queued=queued, inbox_before=before, inbox_after=after, messages=messages,
             requests=mock.requests)


def test_native_static_instruction_routes(tmp_path):
    """Compare session-local instruction entries and one-time user receipts on the real wire."""
    workspace = tmp_path / 'workspace'
    base = 'CORTEX-BASE\n' + 'Keep the synthetic rules available.\n' * 600
    developer = 'CORTEX-DEVELOPER-V1\n' + 'Preserve the synthetic instruction.\n' * 480
    first = base + '\n\n' + developer
    updated = first.replace('CORTEX-DEVELOPER-V1', 'CORTEX-DEVELOPER-V2')

    def prompt(server, session, text):
        msg = server.prompt(session, text, model={'providerID': 'mock', 'id': 'probe', 'variant': 'high'})
        idle = server.wait(session, msg)[0]
        assert idle['outcome'] == 'succeeded', (idle, len(mock.requests))
        return mock.requests[-1]

    with MockLLM() as mock:
        config = mock.config()
        config["providers"]["mock"]["models"]["probe"]["limit"]["context"] = 262144
        with NativeServer(workspace, config) as server:
            server.settled_catalog()
            control = prompt(server, server.create(), 'probe control')
            native = server.create()
            receipt = server.create()
            repeated = server.create()
            entry = f'experimental/session/{native}/instructions/entries/cortex'
            server.call('PUT', entry, {'value': first})
            native_first = prompt(server, native, 'probe one')
            receipt_first = prompt(server, receipt, first + '\n\nprobe one')
            native_second = prompt(server, native, 'probe two')
            receipt_second = prompt(server, receipt, 'probe two')
            prompt(server, repeated, first + '\n\nprobe one')
            repeated_second = prompt(server, repeated, first + '\n\nprobe two')

        with NativeServer(workspace, config) as server:
            server.settled_catalog()
            server.call('PUT', entry, {'value': updated})
            native_updated = prompt(server, native, 'probe three')
            receipt_updated = prompt(server, receipt, updated + '\n\nprobe three')
            separate = prompt(server, server.create(), 'probe other')

    def messages(body, role):
        return [str(m['content']) for m in body['messages'] if m['role'] == role]

    summary = {}
    for name, body in [('native_first', native_first), ('native_second', native_second),
                       ('native_updated', native_updated), ('receipt_first', receipt_first),
                       ('receipt_second', receipt_second), ('receipt_updated', receipt_updated),
                       ('repeated_second', repeated_second)]:
        roles = ('system', 'developer', 'user')
        summary[name] = {
            'message_roles': [m['role'] for m in body['messages']],
            'base_copies': {role: sum(x.count('CORTEX-BASE') for x in messages(body, role)) for role in roles},
            'v2_copies': {role: sum(x.count('CORTEX-DEVELOPER-V2') for x in messages(body, role)) for role in roles},
            'latest_user_bytes': len(messages(body, 'user')[-1].encode()),
            'body_bytes': len(json.dumps(body, ensure_ascii=False, separators=(',', ':')).encode()),
        }
    save(tmp_path, 'static-instruction-routes', **summary)
    assert first in messages(receipt_first, 'user')[-1]
    assert messages(receipt_second, 'user')[-1] == 'probe two'
    assert updated in messages(receipt_updated, 'user')[-1]
    for body in (native_first, native_second, native_updated):
        system = '\n'.join(x for role in ('system', 'developer') for x in messages(body, role))
        assert system.startswith(control['messages'][0]['content'][:200])
        assert body['tools'] == control['tools']
        assert body.get('reasoning_effort') == control.get('reasoning_effort')
    assert all(summary[name]['base_copies']['system'] + summary[name]['base_copies']['developer'] == 1
               for name in ('native_first', 'native_second'))
    # Native updates retain the initial system snapshot and append replacements
    # to user history. Use the receipt route to avoid that stale system baseline.
    assert summary['native_updated']['v2_copies']['system'] == 0
    assert summary['native_updated']['v2_copies']['user'] == 1
    assert 'CORTEX-DEVELOPER-V1' in '\n'.join(messages(native_updated, 'system'))
    assert 'CORTEX-BASE' not in json.dumps(separate)


def test_native_config_instructions_keep_old_system_on_update(tmp_path):
    """Config instructions add native system rules but updates enter user history."""
    instruction = tmp_path / 'cortex-instructions.md'
    instruction.write_text('CORTEX-CONFIG-BASE\nCORTEX-CONFIG-DEVELOPER-V1')
    with MockLLM() as mock:
        config = {**mock.config(), 'instructions': [str(instruction)]}
        with NativeServer(tmp_path / 'workspace', config) as server:
            server.settled_catalog()
            native = server.create()
            for text in ('config one', 'config two'):
                msg = server.prompt(native, text)
                assert server.wait(native, msg)[0]['outcome'] == 'succeeded'
        instruction.write_text('CORTEX-CONFIG-BASE\nCORTEX-CONFIG-DEVELOPER-V2')
        with NativeServer(tmp_path / 'workspace', config) as server:
            server.settled_catalog()
            msg = server.prompt(native, 'config three')
            assert server.wait(native, msg)[0]['outcome'] == 'succeeded'
        first, second, updated = mock.requests
        system = '\n'.join(str(m['content']) for m in updated['messages'] if m['role'] == 'system')
        assert 'You are an AI agent running in OpenCode' in system
        assert 'CORTEX-CONFIG-DEVELOPER-V1' in system
        assert 'CORTEX-CONFIG-DEVELOPER-V2' not in system
        assert 'CORTEX-CONFIG-DEVELOPER-V2' in str(updated['messages'])
        assert first['tools'] == second['tools'] == updated['tools']
        assert all(not any('CORTEX-CONFIG' in str(m['content']) for m in body['messages'] if m['role'] == 'user')
                   for body in (first, second))
        save(tmp_path, 'config-instructions-route', requests=mock.requests)
