"""An owner rebuild applies once, after the running model turn settles."""
import asyncio
import json
import re
from pathlib import Path
import sys

import pytest

from azimuthd.core.cognition.projection.context_rebuild import request_rebuild
from azimuthd.core.custody.outbox import OutputProcessor
from azimuthd.core.host.composition.ledger import sqlite_busy
from azimuthd.core.host.composition.worker_dispatch import Dispatcher
from azimuthd.core.runtime.sessions.budget import ProcessBudget
from azimuthd.core.runtime.sessions.pool import WorkerPool
from im_protocol_fixture import wire
from task_api_fixture import slack_task_host
from public_test_support import fake_native_login

PEER = Path(__file__).resolve().parents[1] / 'fixtures/cortex/lifecycle_app_server.py'
ACP_PEER = Path(__file__).resolve().parents[1] / 'fixtures/cortex/rebuilt_context_acp.py'
THREAD = '1.000001'


async def test_context_rebuild_keeps_active_approval_then_projects_confirmed_history(tmp_path, slack_task_host, wire):
    url, records = wire
    records['slack_parents'] = [{'channel': 'C1', 'ts': THREAD, 'text': 'Original decision'}]
    trace = tmp_path / 'rebuild-wire.jsonl'
    (tmp_path / 'rebuild-peer-mode').write_text('normal')

    def inputs():
        if not trace.exists():
            return []
        return [json.loads(line) for line in trace.read_text().splitlines()]

    def posts(answer):
        return [(p['channel'], p['thread_ts']) for p in records['slack'] if p['text'] == answer]

    async with slack_task_host(url, session_options={
        'model': 'codex/default', 'codex_executable': str(PEER),
        'fallback_harnesses': [], 'context_rebuild': {'enabled': False},
    }) as host:
        state = tmp_path / 'w'
        state.mkdir()
        pool = WorkerPool(None, state, sys.executable, store=host.store, budget=ProcessBudget(),
                          startup_timeout=90)
        dispatcher = Dispatcher(host.store, pool, bindings=host.bindings)
        output = OutputProcessor(host.store)

        async def until(predicate):
            async with asyncio.timeout(100):
                while not predicate():
                    try:
                        await dispatcher.tick()
                        while await output.once():
                            pass
                        while await host.delivery.once():
                            pass
                    except Exception as error:
                        if not sqlite_busy(error):
                            raise
                    await asyncio.sleep(.02)

        async def follow(number, text, mode=None):
            return await host.receive_native('C1', f'{number}.000001', text, thread=THREAD, mode=mode)

        try:
            session = await host.receive('C1', THREAD, 'Owner decision: KEEP THE BLUE LABEL')
            await until(lambda: posts('BLUE LABEL CONFIRMED'))
            old = inputs()[0]['thread']
            await follow(2, 'HOLD CURRENT APPROVAL')
            await until(lambda: len(inputs()) == 2)
            turn = host.store.active_turn(session.session_id)
            async with host.client(host.store.session(session.session_id), turn['turn_id']) as http:
                result = await http.post('/cortex/v1/context/rebuild', json={'request_key': 'restore-context'})
                assert result.status_code == 200, result.text
                assert result.json()['effective'] == 'next_model_turn'
                assert result.json()['active_turn_preserved']
                history = await http.get('/cortex/v1/context/history')
                assert history.status_code == 200 and isinstance(history.json()['records'], list)
                assert host.store.session(session.session_id).native_session_id == old
            assert inputs()[1]['thread'] == old

            await follow(3, 'CURRENT APPROVAL RELEASED')
            await follow(4, 'CONTINUE IN NEW CONTEXT', mode='queue')
            await until(lambda: posts('REBUILT APPROVAL'))
            assert posts('CURRENT APPROVAL FINISHED') == [('C1', THREAD)]
            assert posts('REBUILT APPROVAL') == [('C1', THREAD)]
            assert len(inputs()) == 4, inputs()
            rebuilt = inputs()[3]
            assert rebuilt['thread'] != old
            text = '\n'.join(part.get('text', '') for part in rebuilt['input'])
            assert 'KEEP THE BLUE LABEL' in text and 'CONTINUE IN NEW CONTEXT' in text, text
            assert 'CURRENT APPROVAL RELEASED' in text and 'CURRENT APPROVAL FINISHED' in text, text
            applied = request_rebuild(host.store, session.session_id, 'restore-context')
            assert applied['state'] == 'applied', applied
            assert 'context_rebuild_request' not in host.store.session(session.session_id).config
        finally:
            try:
                await dispatcher.close()
            finally:
                await pool.close(force=True)


@pytest.mark.parametrize('backend', ['agy', 'dsh'])
async def test_context_rebuild_rotates_acp_binding_and_delivers_history_once(
        tmp_path, slack_task_host, wire, backend, monkeypatch):
    url, records = wire
    records['slack_parents'] = [{'channel': 'C1', 'ts': THREAD, 'text': 'Origin'}]
    home = tmp_path / 'native-home'
    monkeypatch.setenv('HOME', str(home))
    monkeypatch.setenv(f'CORTEX_{backend.upper()}_EXECUTABLE', str(ACP_PEER))
    config = {'model': f'{backend}/default', 'fallback_harnesses': [],
              'context_rebuild': {'enabled': False}}
    if backend == 'agy':
        fake_native_login(home / '.gemini/antigravity-cli/antigravity-oauth-token', {'token': 'synthetic-agy'})
    else:
        keys = tmp_path / 'dsh.env'
        keys.write_text('DEEPSEEK_API_KEY=synthetic-dsh\n')
        keys.chmod(0o600)
        config.update(deepseek_api_key_file=str(keys), model='dsh/deepseek-flash')

    async with slack_task_host(url, session_options=config) as host:
        state = tmp_path / 'w'
        state.mkdir()
        pool = WorkerPool(None, state, sys.executable, store=host.store, budget=ProcessBudget(), startup_timeout=90)
        dispatch = Dispatcher(host.store, pool, bindings=host.bindings)
        output = OutputProcessor(host.store)

        async def delivered(text):
            async with asyncio.timeout(95):
                while not any(m['text'] == text for m in records['slack']):
                    try:
                        await dispatch.tick()
                        while await output.once():
                            pass
                        while await host.delivery.once():
                            pass
                    except Exception as exc:
                        if not sqlite_busy(exc):
                            raise
                    failures = [m for m in records['slack'] if m['text'].startswith('Cortex task failed')]
                    assert not failures, failures
                    await asyncio.sleep(.02)

        try:
            session = await host.receive('C1', THREAD, 'ORIGINAL OWNER CONSTRAINT')
            await delivered('FIRST ANSWER')
            original = host.store.session(session.session_id).native_session_id
            request_rebuild(host.store, session.session_id, 'rebuild-acp')
            await host.receive_native('C1', '2.000001', 'LATEST REVISION OF THE REQUEST', thread=THREAD)
            await delivered('REBUILD ANSWER')
            first, rebuilt = [json.loads(line) for line in (tmp_path / 'rebuilt-acp.jsonl').read_text().splitlines()]
            assert first['session'] == original != rebuilt['session']
            assert rebuilt['session'] == host.store.session(session.session_id).native_session_id
            # The host projects task intent separately from transcript/input custody.
            body = re.sub(r'(?ms)^\[Host-Stamped Authority\].*?^\[/Host-Stamped Authority\]\n?',
                          '', rebuilt['text'])
            assert body.count('ORIGINAL OWNER CONSTRAINT') == 1
            assert body.count('LATEST REVISION OF THE REQUEST') == 1
            assert any(m['thread_ts'] == THREAD and m['text'] == 'REBUILD ANSWER' for m in records['slack'])
            assert request_rebuild(host.store, session.session_id, 'rebuild-acp')['state'] == 'applied'
        finally:
            try:
                await dispatch.close()
            finally:
                await pool.close(force=True)
