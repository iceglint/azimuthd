"""Native adapter checks use only a deterministic loopback provider."""
import asyncio
from dataclasses import replace
import os
from pathlib import Path

import pytest

from cortex.contracts import CortexError, InputBox, InputItem, Part, Session, Target
from cortex_harness.opencode import OpenCodeHarness, catalog
from opencode_fixture import MockLLM

pytestmark = pytest.mark.skipif(not os.environ.get('OPENCODE_TEST_EXECUTABLE'), reason='native binary opt-in')


def setup(tmp_path, mock, **cfg):
    session = Session('test-session', Target('cli', 'local'), str(tmp_path), 'opencode', config={
        'opencode_executable': os.environ['OPENCODE_TEST_EXECUTABLE'],
        'opencode_profile_dir': str(tmp_path / 'managed-profile'), 'opencode_config': mock.config(),
        'model': 'probe', 'provider': 'mock', 'sandbox': 'danger-full-access', 'turn_timeout': 30,
        'opencode_catalog_timeout': 20, **cfg})
    return session


def box(*ids):
    return InputBox('box', 'turn', 'test-session', tuple(InputItem(value, 'user', 'steer', (Part('text', text='Reply OK'),)) for value in ids))


async def test_native_catalog_and_two_turn_resume(tmp_path):
    with MockLLM() as mock:
        session = setup(tmp_path, mock)
        choices = await catalog(session)
        assert list(choices) == ['oc/probe']
        events = []
        async def emit(event): events.append(event)
        run = OpenCodeHarness()
        try:
            result = await run.run(session, box('first'), emit)
            assert result.parts[0].text == 'OK'
            assert run.consumed == {'first'}
            assert ''.join(event.text for event in events if event.kind == 'progress' and event.data.get('phase') == 'assistant') == 'OK'
            native = result.native_session_id
            await run.close()
            events.clear()
            result = await run.run(replace(session, native_session_id=native), box('third'), emit)
            assert result.native_session_id == native
            assert result.parts[0].text == 'OK'
            assert len(mock.requests) == 2
            assert ''.join(event.text for event in events if event.kind == 'progress' and event.data.get('phase') == 'assistant') == 'OK'
            assert (tmp_path / 'managed-profile').stat().st_mode & 0o777 == 0o700
        finally:
            await run.close()
        assert run.proc is None


async def test_model_command_to_native_reply(tmp_path):
    from cortex.contracts import ModelCommand
    from cortex.ingress.commands import ControlExecutor
    from cortex.store import Store
    from cortex_slack.commands import parse, present

    with MockLLM() as mock:
        initial = setup(tmp_path, mock)
        session = replace(initial, harness='codex', config={**initial.config, 'provider': 'unrelated-codex-provider',
                                                             'opencode_catalog_timeout': 5})
        store = Store(str(tmp_path / 'command.db'))
        store.put_session(session)

        async def live_catalog(current):
            return await catalog(current), []

        executor = ControlExecutor(store, catalog=live_catalog)
        run = OpenCodeHarness()
        events = []

        async def emit(event):
            events.append(event)

        try:
            listing = await executor.execute(ModelCommand(target=session.target, session_id=session.session_id,
                                                          argument='list'))
            rendered = present(store, session, listing, None)[0].text
            assert '- oc/probe' in rendered
            print(next(line for line in rendered.splitlines() if line.startswith('- oc/')))
            command = parse('!m oc/probe')
            choice = await executor.execute(ModelCommand(target=session.target, session_id=session.session_id,
                                                         argument=command.body))
            assert choice.ok
            selected = store.session(session.session_id)
            assert (selected.harness, selected.config['provider'], selected.config['model']) == (
                'opencode', 'mock', 'probe')
            result = await run.run(selected, box('command'), emit)
            assert result.parts[0].text == 'OK'
            assert ''.join(event.text for event in events if event.kind == 'progress' and event.data.get('phase') == 'assistant') == 'OK'
            assert len(mock.requests) == 1
        finally:
            await run.close()
            store.close()


@pytest.mark.parametrize('scope', ['public', 'semi_public', 'isolated_context'])
async def test_native_scope_rejected_before_process_start(tmp_path, scope):
    from cortex_harness.opencode import permissions
    with pytest.raises(CortexError) as error:
        permissions({scope: True})
    assert error.value.code == 'policy_stop'


@pytest.mark.parametrize('effect', ['deny', 'ask'])
async def test_native_permissions_do_not_hang(tmp_path, effect):
    target = tmp_path / 'secret.txt'
    target.write_text('MUST_NOT_READ')
    with MockLLM() as mock:
        mock.responses.put({'tool': 'read', 'arguments': {'path': str(target)}})
        mock.responses.put({'text': 'DENIED'})
        session = setup(tmp_path, mock, opencode_permissions=[{'action':'read', 'resource':'secret.txt', 'effect':effect}])
        run = OpenCodeHarness()
        events = []
        async def emit(event): events.append(event)
        try:
            result = await run.run(session, box('permission'), emit)
            assert result.parts[0].text == 'DENIED'
            assert 'MUST_NOT_READ' not in str(mock.requests)
            if effect == 'ask':
                assert any(getattr(event, 'data', {}).get('phase') == 'permission' for event in events)
        finally:
            await run.close()


async def test_native_steer_and_interrupt(tmp_path):
    with MockLLM() as mock:
        mock.responses.put({'wait': True})
        session = setup(tmp_path, mock)
        run = OpenCodeHarness()
        events = []
        async def emit(event): events.append(event)
        task = asyncio.create_task(run.run(session, box('first'), emit))
        try:
            async with asyncio.timeout(20):
                while not mock.entered.is_set(): await asyncio.sleep(.05)
            await run.steer('turn', box('steered').items)
            receipt = await run.interrupt('turn')
            mock.release.set()
            with pytest.raises(CortexError) as error:
                await task
            assert error.value.code == 'interrupted'
            assert receipt.consumed_item_ids is None or 'first' in receipt.consumed_item_ids
        finally:
            mock.release.set()
            task.cancel()
            await asyncio.gather(task, return_exceptions=True)
            await run.close()


async def test_dynamic_task_mcp_reaches_current_lease(tmp_path):
    from cortex.store import Store
    from task_api_fixture import api
    store = Store(tmp_path / 'core.sqlite3')
    with MockLLM() as mock, api() as (url, calls):
        session = setup(tmp_path, mock)
        session = replace(session, config={**session.config, 'native_http_context': {
            'database':str(store.path), 'session_id':session.session_id, 'api_url':url},
            'service_ingress_available':True, 'service_ingress_url':url})
        store.put_session(session)
        store.ingest(session.session_id, 'input', (Part('text', text='Call the task MCP'),))
        pending = store.take_box(session.session_id)
        token = store.issue_lease(session.session_id, pending.turn_id)

        def request_tool(body):
            assert 'cortex_task' in str(body)
            return {'tool':'execute', 'arguments':{'code':
                'return await tools.cortex_task.help({topic:"overview"})'}}

        mock.responses.put(request_tool)
        mock.responses.put({'text':'MCP_DONE'})
        run = OpenCodeHarness()
        from cortex_harness.opencode import _LocalRequestTimeout
        request = run._request
        mcp_reads = 0

        async def delayed_mcp(method, path, payload=None):
            nonlocal mcp_reads
            if method == 'GET' and path == 'mcp':
                mcp_reads += 1
                if mcp_reads == 1:
                    raise _LocalRequestTimeout('transport_error', 'ReadTimeout')
            return await request(method, path, payload)

        run._request = delayed_mcp
        events = []
        async def emit(event): events.append(event)
        try:
            result = await run.run(session, pending, emit)
            assert result.parts[0].text == 'MCP_DONE'
            assert calls, mock.requests[-1]['messages'][-1]
            assert calls[-1] == ('/cortex/v1/help?topic=overview', token)
            assert len(mock.requests) == 2
            assert mcp_reads >= 2
        finally:
            await run.close()
            store.close()


async def test_retry_budget_stops_native_execution(tmp_path):
    with MockLLM() as mock:
        for _ in range(8):
            mock.responses.put({'status':503})
        session = setup(tmp_path, mock, opencode_max_retries=0)
        run = OpenCodeHarness()
        events = []
        async def emit(event): events.append(event)
        try:
            with pytest.raises(CortexError) as error:
                await run.run(session, box('retry'), emit)
            assert error.value.code == 'provider_retry_exhausted'
            assert run.proc is None
            assert run.retries == 1
            assert any(getattr(event, 'data', {}).get('phase') == 'retry' for event in events)
        finally:
            await run.close()


async def test_sse_disconnect_uses_persistent_receipts_and_crash_preserves_consumption(tmp_path):
    import signal
    with MockLLM() as mock:
        session = setup(tmp_path, mock)
        run = OpenCodeHarness()
        events = []
        async def emit(event): events.append(event)
        try:
            await run.run(session, box('first'), emit)
            original_event = run._event
            async def disconnected(value):
                if value.get('type') == 'session.text.delta':
                    await original_event({'type': 'cortex.sse.gap'})
                else:
                    await original_event(value)
            run._event = disconnected
            events.clear()
            result = await run.run(replace(session, native_session_id=run.native_session_id), box('gap'), emit)
            assert result.parts[0].text == 'OK'
            assert ''.join(event.text for event in events if event.kind == 'progress' and event.data.get('phase') == 'assistant') == 'OK'
            assert run.consumed == {'gap'}
            mock.responses.put({'wait':True})
            mock.entered.clear()
            task = asyncio.create_task(run.run(replace(session, native_session_id=run.native_session_id), box('crash'), emit))
            async with asyncio.timeout(15):
                while not mock.entered.is_set() or 'crash' not in run.consumed:
                    await asyncio.sleep(.05)
            os.killpg(run.proc.pid, signal.SIGKILL)
            with pytest.raises(CortexError):
                await task
            assert run.consumed == {'crash'}
            assert run.uncertain_steer_ids('turn') == frozenset()
        finally:
            mock.release.set()
            await run.close()


async def test_successful_steer_waits_for_both_inputs(tmp_path):
    with MockLLM() as mock:
        mock.responses.put({'wait':True, 'text':'FIRST'})
        mock.responses.put({'text':'STEERED'})
        session = setup(tmp_path, mock)
        run = OpenCodeHarness()
        events = []
        async def emit(event):
            events.append(event)
        task = asyncio.create_task(run.run(session, box('first'), emit))
        try:
            async with asyncio.timeout(15):
                while not mock.entered.is_set():
                    await asyncio.sleep(.05)
            await run.steer('turn', box('second').items)
            mock.release.set()
            result = await task
            assert result.parts[0].text == 'STEERED'
            assert run.consumed == {'first','second'}
            assert len(mock.requests) == 2
        finally:
            mock.release.set()
            task.cancel()
            await asyncio.gather(task, return_exceptions=True)
            await run.close()


@pytest.mark.parametrize('policy,tool', [('read-only', 'shell'), ('read-only', 'write'),
                                       ('resource', 'shell'), ('resource', 'write')])
async def test_native_resume_tightens_permissions(tmp_path, policy, tool):
    with MockLLM() as mock:
        session = setup(tmp_path, mock)
        run = OpenCodeHarness()
        events = []
        async def emit(event):
            events.append(event)
        try:
            first = await run.run(session, box('first'), emit)
            target = tmp_path / 'must-not-write'

            def attempt_write(body):
                if policy == 'read-only':
                    assert tool not in {row['function']['name'] for row in body['tools']}
                if tool == 'shell':
                    args = {'command': 'touch ' + str(target)}
                else:
                    args = {'path': str(target), 'content': 'FORBIDDEN'}
                return {'tool': tool, 'arguments': args}

            mock.responses.put(attempt_write)
            mock.responses.put({'text': 'DENIED'})
            config = {**session.config, 'sandbox': 'read-only'} if policy == 'read-only' else {
                **session.config, 'opencode_permissions': [{'action': 'edit' if tool == 'write' else 'shell',
                    'resource': target.name if tool == 'write' else 'touch ' + str(target), 'effect': 'deny'}]}
            resumed = replace(session, native_session_id=first.native_session_id, config=config)
            result = await run.run(resumed, box('restricted'), emit)
            assert result.native_session_id == first.native_session_id
            assert result.parts[0].text == 'DENIED'
            assert len(mock.requests) == 3
            assert not target.exists()
            assert any(message.get('role') == 'tool' for message in mock.requests[-1]['messages'])
        finally:
            await run.close()


@pytest.mark.parametrize('failure', ['transient', 'timeout'])
async def test_native_interrupt_http_failure_preserves_receipts_and_inbox(tmp_path, failure):
    from cortex.store import Store

    with MockLLM() as mock:
        mock.responses.put({'wait': True})
        session = setup(tmp_path, mock, interrupt_timeout=.3 if failure == 'timeout' else 3)
        store = Store(str(tmp_path / 'interrupt.db'))
        store.put_session(session)
        first = store.ingest(session.session_id, 'first', (Part('text', text='Reply OK'),))
        inputs = store.take_box(session.session_id)
        run = OpenCodeHarness()
        events = []
        async def emit(event):
            events.append(event)
            if event.kind == 'consumed':
                store.consumed(inputs.turn_id, event.item_ids)
        task = asyncio.create_task(run.run(session, inputs, emit))
        try:
            async with asyncio.timeout(15):
                while not mock.entered.is_set() or first not in run.consumed:
                    await asyncio.sleep(.05)
            queued = store.ingest(session.session_id, 'queued', (Part('text', text='Reply OK'),))
            await run.steer(inputs.turn_id, store.stage_steers(inputs.turn_id))
            rejected = store.ingest(session.session_id, 'rejected', (Part('text', text='Reply OK'),))
            rejected_items = store.stage_steers(inputs.turn_id)
            store.defer_rejected_steers(inputs.turn_id, (item.item_id for item in rejected_items))
            request = run._request
            failures = 0

            async def unstable(method, path, payload=None):
                nonlocal failures
                if run._interrupted and (failure == 'timeout' or (method == 'GET' and path.endswith('/inbox') and not failures)):
                    failures += 1
                    raise CortexError('transport_error', category='harness', retryable=True)
                return await request(method, path, payload)

            run._request = unstable
            receipt = await run.interrupt(inputs.turn_id)
            store.interrupt(inputs.turn_id, receipt.consumed_item_ids)
            states = {row['item_id']: (row['state'], row['error'])
                      for row in store.db.execute('SELECT item_id,state,error FROM inbox')}
            assert states[first] == ('interrupted', None)
            assert states[queued][0] == 'unknown'
            assert 'consumption_unknown' in states[queued][1]
            assert states[rejected] == ('queued', None)
            mock.release.set()
            with pytest.raises(CortexError) as error:
                await task
            assert error.value.code == 'interrupted'
            assert failures
            assert run.consumed == {first}
            assert run.uncertain_steer_ids(inputs.turn_id) == frozenset({queued})
            assert receipt.consumed_item_ids is None
            assert run.client is None and run.proc is None
        finally:
            mock.release.set()
            task.cancel()
            await asyncio.gather(task, return_exceptions=True)
            await run.close()
            store.close()


async def test_native_resumed_interrupt_waits_for_current_idle(tmp_path):
    with MockLLM() as mock:
        session = setup(tmp_path, mock)
        run = OpenCodeHarness()
        async def emit(event):
            pass

        task = interruption = None
        release_prompt = asyncio.Event()
        prompt_waiting = asyncio.Event()
        old_idle_seen = asyncio.Event()
        try:
            first = await run.run(session, box('first'), emit)
            request = run._request

            async def delayed(method, path, payload=None):
                if method == 'POST' and path.endswith('/prompt'):
                    prompt_waiting.set()
                    await release_prompt.wait()
                if method == 'POST' and path.endswith('/interrupt'):
                    # Hold the native interrupt effect at the pre-insertion boundary.
                    return {}
                result = await request(method, path, payload)
                if run._interrupted and '/message?' in path:
                    rows = result.get('data') or []
                    if rows and rows[0].get('type') == 'idle' and rows[0]['id'] in run._prior_messages:
                        old_idle_seen.set()
                return result

            run._request = delayed
            resumed = replace(session, native_session_id=first.native_session_id)
            task = asyncio.create_task(run.run(resumed, box('second'), emit))
            async with asyncio.timeout(15):
                await prompt_waiting.wait()
                interruption = asyncio.create_task(run.interrupt('turn'))
                await old_idle_seen.wait()
                # A second event-loop turn lets an erroneous old-idle return settle.
                await asyncio.sleep(.05)
                assert not interruption.done()
                release_prompt.set()
                receipt = await interruption
                with pytest.raises(CortexError) as error:
                    await task
            assert error.value.code == 'interrupted'
            assert receipt.consumed_item_ids in (None, frozenset({'second'}))
            assert run.consumed == {'second'}
            assert len(mock.requests) == 2
            assert run.client is None and run.proc is None
        finally:
            release_prompt.set()
            pending = [item for item in (task, interruption) if item is not None]
            for item in pending:
                item.cancel()
            await asyncio.gather(*pending, return_exceptions=True)
            await run.close()


async def test_native_sse_middle_gap_delivers_contiguous_text(tmp_path):
    with MockLLM() as mock:
        mock.responses.put({'text': 'ABC'})
        session = setup(tmp_path, mock)
        run = OpenCodeHarness()
        events = []
        injected = False
        event = run._event
        request = run._request

        async def middle_gap(value):
            nonlocal injected
            if value.get('type') == 'session.text.delta':
                if injected:
                    return
                assert value['data']['delta'] == 'ABC'
                injected = True
                await event({**value, 'id': 'prefix', 'data': {**value['data'], 'delta': 'A'}})
                await event({'type': 'cortex.sse.gap'})
                await event({**value, 'id': 'suffix', 'data': {**value['data'], 'delta': 'C'}})
            else:
                await event(value)

        async def inject_boundary(method, path, payload=None):
            value = await request(method, path, payload)
            if '/message' in path and not injected:
                assistant = next((row for row in value.get('data', []) if row.get('type') == 'assistant' and
                                  any(part.get('text') == 'ABC' for part in row.get('content', []))), None)
                if assistant:
                    await middle_gap({'type': 'session.text.delta', 'data': {
                        'sessionID': run.native_session_id, 'assistantMessageID': assistant['id'], 'delta': 'ABC'}})
            return value

        # Inject a deterministic loss at the native HTTP/SSE boundary. The body
        # used for reconciliation is read from the real OpenCode message store.
        run._request = inject_boundary
        run._event = middle_gap
        async def emit(value):
            events.append(value)
        try:
            result = await run.run(session, box('gap'), emit)
            assert injected
            assert ''.join(value.text for value in events if value.kind == 'progress' and value.data.get('phase') == 'assistant') == 'ABC'
            assert result.parts[0].text == 'ABC'
        finally:
            await run.close()
