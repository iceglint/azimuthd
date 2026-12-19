"""AGY terminal results, reply ownership, and recovery at the native boundary."""
import asyncio
import json

import pytest

from azimuthd.core.edge.ports.contracts import CortexError, InputBox
from azimuthd.harnesses import AgyHarness
from im_protocol_fixture import wire
from task_api_fixture import slack_task_host
from test_agy_acp_continuity import discard, launch, run, transcript, turn

QUIET = '[[cortex:no-reply]]'
PROMPT_REFUSED = ("The prompt could not be submitted. The prompt contains sensitive words that violate Google's "
                  "[Generative AI Prohibited Use policy](https://policies.google.com/terms/generative-ai/use-policy).")
REPLY_REFUSED = 'The response was blocked by content safety filters. Please try rephrasing your request.'
TERMINAL_REFUSED = ('agent executor error: generating and executing: '
                    'A response attempt was blocked by content safety filters: OTHER\n'
                    'Output retries exhausted after 4 attempts')
CREDITS = 'Your AI credits balance is too low to continue.'
TERMINATED = 'Agent execution terminated due to error.'
RETRY_BANNERS = (
    '⚠ Your previous response was blocked by content safety filters: '
    'FinishReason_FINISH_REASON_MALFORMED_FUNCTION_CALL: Model produced invalid output. Retries remaining: 3.',
    '⚠ API error (attempt 1): UNAVAILABLE (code 503): No capacity available for model',
)
REPORT = 'The report is ready.'
REFUSAL_NOTICE = '抱歉，这条消息触发了内容安全过滤限制，暂时无法直接处理，换个说法试试吧。'


def setup(root, *answers, no_db=False, **config):
    (root / 'scenario.json').write_text(json.dumps({
        'scenario': 'scripted', 'answers': answers, 'no_db': no_db,
    }))
    return launch(root, root, **config)


def prompts(root):
    return [frame['text'] for frame in transcript(root) if frame['method'] == 'session/prompt']


async def _parallel(tmp_path, specs, fn):
    async with asyncio.TaskGroup() as group:
        tasks = []
        for idx, spec in enumerate(specs):
            sub = tmp_path / f'case-{idx}'
            sub.mkdir()
            args = spec if isinstance(spec, tuple) else (spec,)
            tasks.append(group.create_task(fn(sub, *args), name=f'case-{idx}'))
    for task in tasks:
        task.result()


async def test_provider_terminal_envelopes_are_not_business_results(tmp_path):
    await _parallel(tmp_path, [
        (PROMPT_REFUSED, 'reply', None, False, False),
        (PROMPT_REFUSED, 'reply', None, True, False),
        (PROMPT_REFUSED, 'reply', 'content_refused', False, True),
        (REPLY_REFUSED, 'reply', 'content_refused', False, True),
        *((TERMINAL_REFUSED, source, None if observe else 'content_refused', observe, False)
          for source in ('reply', 'chunks', 'native') for observe in (False, True)),
        (CREDITS, 'native+', 'quota_exhausted', False, False),
        (TERMINATED, 'native+', 'authentication_required', False, False),
    ], _terminal_envelope_arm)


async def _terminal_envelope_arm(tmp_path, text, source, code, observe, recovery):
    rows = [(0, 14)]
    if source.startswith('native'):
        diagnostic = 'UNAUTHENTICATED (code 401): invalid_grant' if text == TERMINATED else text
        rows.append((1, 'error', 5, diagnostic))
    elif text == PROMPT_REFUSED and not recovery:
        rows.append((1, 'answer', text))
    half = len(text) // 2
    updates = [text[:half], text[half:]] if source == 'chunks' else [] if source == 'native' else [text]
    result = {'response': text} if updates else {}
    bound = setup(tmp_path, dict(native=rows, updates=updates, result=result),
                  observation=observe, content_refusal_recovery={'enabled': recovery})
    harness = AgyHarness()
    events = []

    async def emit(event):
        events.append(event)

    try:
        if code:
            with pytest.raises(CortexError) as error:
                await run(harness, bound, 'Original question', emit)
            assert error.value.code == code
            assert not error.value.uncertain
            if code == 'content_refused':
                assert not error.value.retryable
                assert not harness.output_seen and not harness.side_effects
        else:
            outcome = await run(harness, bound, 'Original question', emit)
            assert outcome.disposition == ('no_reply' if observe else 'reply')
            assert [part.text for part in outcome.parts] == ([] if observe else [REFUSAL_NOTICE])
        assert len(prompts(tmp_path)) == 1, 'terminal refusal must never be rewritten and resubmitted'
        assert not any('agy_safety_rewrite_recovery' == e.data.get('phase') for e in events)
    finally:
        await harness.close()


async def test_incomplete_turn_does_not_trigger_empty_reply_recovery(tmp_path):
    await _parallel(tmp_path, [
        ('max_tokens', 'turn_incomplete'), ('max_turn_requests', 'turn_incomplete'), ('cancelled', 'interrupted'),
    ], _incomplete_turn_arm)


async def _incomplete_turn_arm(tmp_path, stop, code):
    bound = setup(tmp_path, {'updates': ['partial answer'], 'result': {'stopReason': stop}})
    harness = AgyHarness()
    try:
        with pytest.raises(CortexError) as error:
            await run(harness, bound, 'Run once', discard)
        assert error.value.code == code and not error.value.uncertain
        assert len(prompts(tmp_path)) == 1
    finally:
        await harness.close()


async def test_success_after_retry_hides_provider_noise(tmp_path):
    bound = setup(tmp_path, {
        'native': [(0, 14), (1, 'error', 3, RETRY_BANNERS[0]), (2, 'error', 3, RETRY_BANNERS[1]),
                   (3, 'answer', REPORT)],
        'updates': [*RETRY_BANNERS, {'update_type': 'tool_call', 'toolCallId': 'search',
                                    'title': 'Search', 'status': 'completed'}, REPORT],
        'result': {'response': RETRY_BANNERS[0] + '\n' + REPORT},
    })
    harness = AgyHarness()
    async def emit(event):
        assert not any(label in event.text for label in ('⚠', 'Retries remaining', 'API error'))

    try:
        result = await run(harness, bound, 'Prepare report', emit)
        assert [part.text for part in result.parts] == [REPORT]
    finally:
        await harness.close()


async def test_intended_silence_does_not_resubmit_input(tmp_path):
    await _parallel(tmp_path, [
        ('c2c', {}),
        ('user', {'observation': True}),
        ('user', {'explicit_final_turn_id': 'turn', 'explicit_final_silent': True}),
    ], _intended_silence_arm)


async def _intended_silence_arm(tmp_path, kind, config):
    bound = setup(tmp_path, {'updates': [QUIET]}, **config)
    harness = AgyHarness()
    try:
        result = await harness.run(bound, InputBox('inbox', 'turn', 's', (turn('Check', kind=kind),)), discard)
        assert result.disposition == 'no_reply' and not result.parts
        assert len(prompts(tmp_path)) == 1
    finally:
        await harness.close()


async def test_silence_for_unanswered_owner_gets_one_continuation_not_replay(tmp_path):
    await _parallel(tmp_path, [
        (steer, recovery) for recovery in (REPORT, QUIET) for steer in (False, True)
    ], _unanswered_owner_arm)


async def _unanswered_owner_arm(tmp_path, steer, recovery):
    first, latest = 'Initial report request', 'Why did the count change?'
    script = ([{'updates': ['Initial report'], 'hold': True, 'echo': True}] if steer else []) + [
        {'updates': [QUIET], 'echo': True}, {'updates': [recovery]},
    ]
    bound = setup(tmp_path, *script, no_db=True)
    harness = AgyHarness()
    steered = False

    async def emit(event):
        nonlocal steered
        if steer and not steered and event.kind == 'progress' and 'Initial report' in event.text:
            steered = True
            await harness.steer('turn', (turn(latest, 'question'),))

    try:
        if recovery == QUIET:
            with pytest.raises(CortexError) as error:
                await run(harness, bound, first, emit)
            assert error.value.code == 'no_reply_would_drop_owner_input'
        else:
            result = await run(harness, bound, first, emit)
            assert [part.text for part in result.parts] == [REPORT]
        wire = prompts(tmp_path)
        assert [first in prompt for prompt in wire] == ([True, False, False] if steer else [True, False])
        if steer:
            assert latest in wire[1] and latest not in wire[-1]
    finally:
        await harness.close()


async def test_background_tool_failure_is_terminal_not_an_unknown_execution(tmp_path):
    plan = dict(native=[(0, 14), (1, 132, {'task': 'cid/background'}), (2, 17)],
                updates=[{'update_type': 'tool_call', 'toolCallId': 'effect', 'status': 'in_progress'}])
    bound = setup(tmp_path, plan)
    harness = AgyHarness()
    try:
        with pytest.raises(CortexError) as error:
            await run(harness, bound, 'Check report', discard)
        assert error.value.code == 'native_execution_failed'
        assert not error.value.uncertain
        assert len(prompts(tmp_path)) == 1
    finally:
        await harness.close()


async def test_blank_final_cannot_turn_progress_into_a_delivered_answer(tmp_path):
    await _parallel(tmp_path, [
        (evidence, recovery) for recovery in (REPORT, '\n') for evidence in ('native', 'stream', 'background')
    ], _blank_final_arm)


async def _blank_final_arm(tmp_path, evidence, recovery):
    from dataclasses import asdict, replace
    from types import SimpleNamespace

    from azimuthd.core.custody.outbox import Egress
    from azimuthd.core.edge.ports.contracts import Part, Target, TurnResult
    from azimuthd.core.host.composition.worker import WorkerHandler

    progress, question = 'Reading the files now.', 'Check once without repeating effects.'
    native = [(0, 14), (1, 'answer', progress, True),
              (2, 132, {'task': 'cid/background'} if evidence == 'background' else {})]
    if evidence == 'background':
        native += [(3, 'notice')]
    native += [(4, 'answer', '\n')]
    updates = [progress]
    if evidence == 'stream':
        updates += [{'update_type': 'tool_call', 'toolCallId': 'read', 'status': 'completed'}, '\n']
    bound = setup(tmp_path, {'native': native if evidence != 'stream' else [],
                            'updates': updates, 'result': {'response': progress}},
                  {'native': [(5, 14), (6, 'answer', recovery)] if evidence != 'stream' else [],
                   'updates': [recovery], 'result': {'response': recovery}}, no_db=evidence == 'stream')
    bound = replace(bound, target=Target('slack', 'C1', '1.0'))
    worker = WorkerHandler(context=SimpleNamespace(session=asdict(bound), generation='test', image=None),
                           config={'db_path': str(tmp_path / 'core.db')})
    store = worker.store
    try:
        store.plugin_config = {'slack_owner_user_id': 'U1'}
        store.put_session(bound)
        store.ingest(bound.session_id, 'request', (Part('text', text=question),), actor='U1')
        claimed = store.take_box(bound.session_id)
        if recovery.strip():
            result = await worker.run({'box': asdict(claimed)}, discard)
            delivery_id = Egress(store).finish(claimed.turn_id, TurnResult(
                tuple(Part(**part) for part in result['parts']), result['disposition'], result['native_session_id']))
            expected = recovery
        else:
            with pytest.raises(CortexError) as error:
                await worker.run({'box': asdict(claimed)}, discard)
            assert error.value.code == 'agy_empty_terminal_response'
            delivery_id = store.db.execute('SELECT delivery_id FROM deliveries WHERE request_key=?',
                                           ('turn-error:' + claimed.turn_id,)).fetchone()[0]
            expected = '这次模型没生成最终回复，之前的进度消息不代表任务已完成。'
        stored = store.db.execute('SELECT parts FROM deliveries WHERE delivery_id=?', (delivery_id,)).fetchone()
        assert [row['text'] for row in json.loads(stored[0])] == [expected]
        original, followup = prompts(tmp_path)
        assert question in original and question not in followup
    finally:
        await worker.close()




async def test_waiting_placeholders_do_not_consume_the_owner_followup_or_post_finals(tmp_path, slack_task_host, wire):
    from dataclasses import asdict, replace
    from types import SimpleNamespace

    from azimuthd.core.custody.outbox.output import OutputProcessor
    from azimuthd.core.edge.ports.contracts import Part, Target
    from azimuthd.core.host.composition.worker import WorkerHandler
    from azimuthd.surfaces.slack.product.activity import _card_payload
    from test_agy_acp_continuity import eventually
    from runtime_ledger import RuntimeLedgerHarness

    ack = 'Still waiting for the second check.'
    bound = setup(tmp_path,
        {'native': [(0, 14), (1, 132, {'task': 'cid/first', 'status': 2}),
                    (2, 'answer', 'Starting the first check.')],
         'updates': ['Starting the first check.'], 'echo': True},
        {'native': [(1, 132, {'task': 'cid/first'}), (3, 'notice', 'cid/first'),
                    (4, 132, {'task': 'cid/second', 'status': 2}), (5, 14), (6, 'answer', ack)],
         'updates': [ack], 'echo': True,
         'after_release': [(4, 132, {'task': 'cid/second'}), (7, 'notice', 'cid/second'),
                           (8, 132), (9, 'answer', QUIET)]},
        {'native': [(10, 14), (11, 'answer', REPORT)], 'updates': [REPORT]},
        preferred_harness='agy', fallback_harnesses=[], startup_timeout=40, turn_timeout=60)

    url, records = wire
    thread = '1.000001'
    records['slack_parents'] = [{'channel': 'C1', 'ts': thread, 'text': 'Report request'}]
    bound = replace(bound, session_id=f'slack:T1:C1:{thread}', target=Target('slack', 'C1', thread))
    async with slack_task_host(url) as host:
        store = host.store
        store.put_session(bound)
        await RuntimeLedgerHarness.owner_c2c(store, bound, host.delivery,
                                             'A child reported that checks started.')
        records['slack'].clear()
        claimed = store.take_box(bound.session_id)
        worker = WorkerHandler(context=SimpleNamespace(session=asdict(bound), generation='test', image=None),
                               config={'db_path': str(store.path)})
        saw_wait = False
        commentary = None

        async def emit(event):
            nonlocal saw_wait, commentary
            event = event if isinstance(event, dict) else asdict(event)
            if event.get('data', {}).get('native_background') or event.get('call_id') == 'native-background-wait':
                saw_wait = True
            if event.get('kind') == 'commentary' and ack in event.get('text', ''):
                commentary = event

        async def deliver():
            while await host.delivery.once():
                pass
            return [m['text'] for m in records['slack'] if not m['text'].startswith('Harness：')]

        running = asyncio.create_task(worker.run({'box': asdict(claimed)}, emit))
        try:
            await eventually(lambda: saw_wait or running.done(), seconds=40)
            assert not running.done() and await deliver() == []
            question = 'What did the checks establish?'
            store.ingest(bound.session_id, 'owner-followup',
                         (Part('text', text='Audio transcript:\n' + question),), actor='U1')
            await worker.handle('steer', {'turn_id': claimed.turn_id,
                                          'items': [asdict(x) for x in store.stage_steers(claimed.turn_id)]}, emit)
            await eventually(lambda: commentary is not None or running.done())
            assert not running.done() and await deliver() == []
            card = _card_payload([{'call_id': 'native-background-wait', 'title': 'Waiting', 'phase': 'running'}],
                                 commentary=commentary)
            assert ack in card['text']
            (tmp_path / 'release-answer').touch()
            await asyncio.wait_for(running, 20)
            await OutputProcessor(store).once()
            assert await deliver() == [REPORT]
            first, followup, continuation = prompts(tmp_path)
            assert question not in first and question in followup and question not in continuation
        finally:
            (tmp_path / 'release-answer').touch()
            if not running.done():
                running.cancel()
            await asyncio.gather(running, return_exceptions=True)
            await worker.close()


async def test_missing_native_prompt_receipt_does_not_leave_a_running_process(tmp_path):
    await _parallel(tmp_path, ['agy', 'dsh'], _missing_prompt_receipt_arm)


async def _missing_prompt_receipt_arm(tmp_path, backend):
    from dataclasses import replace
    from pathlib import Path
    from azimuthd.harnesses import DshHarness
    from test_agy_acp_continuity import PEER

    bound = setup(tmp_path, {'hold': True}, turn_timeout=1.2,
                  dsh_executable=str(PEER), environment={'HOME': str(tmp_path), 'DEEPSEEK_API_KEY': 'test-key'})
    harness = DshHarness() if backend == 'dsh' else AgyHarness()
    try:
        with pytest.raises(CortexError) as error:
            await run(harness, replace(bound, harness=backend), 'Do not repeat', discard)
        assert error.value.code == 'turn_timeout'
        assert len(prompts(tmp_path)) == 1
        assert not Path('/proc', (tmp_path / 'native.pid').read_text()).exists()
    finally:
        await harness.close()
