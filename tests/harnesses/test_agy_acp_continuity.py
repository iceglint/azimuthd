"""Exercise AGY launch, JSON-RPC, and public turn results against a local ACP peer."""

import asyncio
from dataclasses import replace
import json
from pathlib import Path

import pytest

from azimuthd.core.edge.ports.contracts import CortexError, InputBox, InputItem, Part, Session, Target
from azimuthd.harnesses import AgyHarness, FallbackHarness

MODEL = 'gemini-4-neon-high'
SECONDARY = 'claude-opus-5-5-high'
NATIVE = 'f42b184d-3f27-480b-8c22-0fa3f78f080e'
OLD = 'Previous answer (not part of this reply)'
NEW = 'Current answer from ACP'
OWNER = 'Owner report from ACP'
PEER = Path(__file__).resolve().parents[1] / 'fixtures' / 'cortex' / 'agy_continuity_acp.py'


def turn(text, ident='request', *, kind='user'):
    return InputItem(ident, kind, 'normal', (Part('text', text=text),))


def launch(workspace, home, **settings):
    return Session('s', Target('cli', 'local'), str(workspace), 'agy', config={
        'agy_executable': str(PEER), 'environment': {'HOME': str(home)},
        'startup_timeout': 15, 'turn_timeout': 20, 'model': MODEL, **settings,
    })


def transcript(workspace):
    return [json.loads(line) for line in (workspace / 'wire.jsonl').read_text().splitlines()]


async def run(harness, session, text, emit):
    return await harness.run(session, InputBox('inbox', 'turn', 's', (turn(text),)), emit)


async def discard(_event):
    pass


async def _each(tmp_path, names, fn):
    async with asyncio.TaskGroup() as group:
        tasks = []
        for name in names:
            sub = tmp_path / str(name)
            sub.mkdir()
            tasks.append(group.create_task(fn(sub, name), name=str(name)))
    for task in tasks:
        task.result()


async def test_cold_resume_delivers_only_current_answer(tmp_path):
    await _each(tmp_path, ('1.5.9', '1.5.10'), _cold_resume_arm)


async def _cold_resume_arm(tmp_path, version):
    session = launch(tmp_path, tmp_path, ephemeral=True, native_session_reuse=True)
    peer = tmp_path / 'scenario.json'
    peer.write_text(json.dumps({'version': version, 'scenario': 'resume'}))
    first = AgyHarness()
    try:
        result = await run(first, session, 'First request', discard)
        assert [p.text for p in result.parts] == [OLD]
        assert result.native_session_id == NATIVE
    finally:
        await first.close()

    events = []
    async def emit(event):
        events.append(event)

    reopened = AgyHarness()
    try:
        result = await run(reopened, replace(session, native_session_id=NATIVE), 'Second request', emit)
    finally:
        await reopened.close()
    assert [p.text for p in result.parts] == [NEW]
    assert result.native_session_id == NATIVE
    assert any(NEW in getattr(e, 'text', '') for e in events)
    assert all(OLD not in getattr(e, 'text', '') for e in events)
    assert [(r['method'], r['session']) for r in transcript(tmp_path) if r['method'] != 'session/prompt'] == [
        ('session/new', None), ('session/resume', NATIVE),
    ]


async def test_final_response_covers_the_right_input_after_steer(tmp_path):
    await _each(tmp_path, ('steer-c2c', 'steer-c2c-db', 'steer-wire',
                           'steer-db', 'steer-db-tail', 'steer-db-tool'), _steer_arm)


async def _steer_arm(tmp_path, scenario):
    (tmp_path / 'scenario.json').write_text(json.dumps({'scenario': scenario}))
    harness = AgyHarness()
    steered = False
    collaborative = 'c2c' in scenario
    followup = 'Background receipt' if collaborative else 'Please correct the report'

    async def emit(event):
        nonlocal steered
        if not steered and event.kind == 'progress' and OWNER in event.text:
            steered = True
            await harness.steer('turn', (turn(followup, 'followup', kind='c2c' if collaborative else 'user'),))

    try:
        result = await run(harness, launch(tmp_path, tmp_path), 'Prepare report', emit)
    finally:
        await harness.close()
    assert result.disposition == 'reply'
    assert [p.text for p in result.parts] == [OWNER if collaborative else 'Corrected report from ACP']
    prompts = [r for r in transcript(tmp_path) if r['method'] == 'session/prompt']
    assert len(prompts) == 2
    assert all(r['session'] == NATIVE for r in prompts)
    assert 'Prepare report' in prompts[0]['text']
    assert followup in prompts[1]['text']


async def test_quota_order_and_no_replay_on_the_wire(tmp_path):
    await _each(tmp_path, ('swap-account', 'swap-family', 'no-cross-route-after-output'), _quota_arm)


async def _quota_arm(tmp_path, scenario):
    homes = {}
    for key in ('primary', 'second'):
        home = tmp_path / key
        cli = home / '.gemini' / 'antigravity-cli'
        cli.mkdir(parents=True)
        (cli / 'antigravity-oauth-token').write_text(json.dumps({'token': key}))
        (cli / 'settings.json').write_text('{}')
        homes[key] = {'home': str(home)}
    registry = tmp_path / 'accounts.json'
    registry.write_text(json.dumps({'accounts': homes}))
    state = tmp_path / 'old-provider-state.json'
    old = b'{"providers": {"agy": {"until": 4102444800}}}'
    state.write_bytes(old)
    (tmp_path / 'scenario.json').write_text(json.dumps({'scenario': scenario}))
    session = launch(tmp_path, tmp_path / 'primary', preferred_harness='agy',
                     agy_accounts_file=str(registry), provider_failover_state=str(state),
                     fallback_harnesses=['dsh'], model_fallbacks=[
                         {'harness': 'agy', 'model': SECONDARY}], harnesses={
                         'agy': {'model': MODEL, 'agy_family_fallback_model': SECONDARY},
                         'dsh': {'dsh_executable': '/bin/false'},
                     })
    events = []
    async def emit(event):
        events.append(event)

    harness = FallbackHarness(session)
    try:
        if scenario == 'no-cross-route-after-output':
            with pytest.raises(CortexError) as failure:
                await run(harness, session, 'Make one change', emit)
            assert failure.value.code == 'quota_exhausted'
        else:
            result = await run(harness, session, 'Make one change', emit)
            assert [p.text for p in result.parts] == ['Completed on second account']
    finally:
        await harness.close()
    wire = [r for r in transcript(tmp_path) if r['method'] == 'session/prompt']
    expected = [('primary', MODEL)]
    if scenario != 'no-cross-route-after-output':
        expected.append(('second', MODEL))
    if scenario == 'swap-family':
        expected.extend([('primary', SECONDARY), ('second', SECONDARY)])
    assert [(r['account'], r['model']) for r in wire] == expected
    assert len({r['session'] for r in wire if r['account'] == 'primary'}) == 1
    if len(expected) > 1:
        assert len({r['session'] for r in wire}) == 2
    if scenario == 'swap-account':
        assert not [e for e in events if e.data.get('phase') == 'fallback']
    if scenario == 'no-cross-route-after-output':
        assert (tmp_path / 'effects.log').read_text().splitlines() == ['changed once']
    assert state.read_bytes() == old


async def eventually(predicate, *, seconds=12):
    async with asyncio.timeout(seconds):
        while not predicate():
            await asyncio.sleep(.02)


async def test_background_without_completion_reaps_native_before_returning(tmp_path):
    await _each(tmp_path, ('timeout', 'timeout-notified', 'cancel'), _background_reap_arm)


async def _background_reap_arm(tmp_path, stop):
    (tmp_path / 'scenario.json').write_text(json.dumps({'scenario': f'background-{stop}'}))
    bound = launch(tmp_path, tmp_path, turn_timeout=1.5 if stop.startswith('timeout') else 15)
    harness = AgyHarness()
    started = asyncio.Event()

    async def emit(event):
        if event.kind == 'consumed':
            started.set()

    wait = asyncio.create_task(run(harness, bound, 'Prepare report', emit))
    try:
        await eventually(lambda: (tmp_path / 'foreground-ended').exists() and started.is_set())
        native_pid = (tmp_path / 'native.pid').read_text()
        if stop == 'cancel':
            receipt = await harness.interrupt('turn')
            assert receipt.consumed_item_ids == frozenset({'request'})
        with pytest.raises(CortexError) as failure:
            await wait
        if stop.startswith('timeout'):
            assert failure.value.code == 'turn_timeout'
            assert failure.value.uncertain and not failure.value.retryable
        else:
            assert failure.value.code == 'interrupted'
        assert not Path('/proc', native_pid).exists(), 'native still running after the wait ended'
        assert harness.native_session_id == NATIVE
        assert len([r for r in transcript(tmp_path) if r['method'] == 'session/prompt']) == 1
    finally:
        await harness.close()
        await asyncio.gather(wait, return_exceptions=True)


async def test_silent_stream_recovers_the_current_native_answer(tmp_path):
    (tmp_path / 'scenario.json').write_text(json.dumps({'scenario': 'database-only'}))
    bound = launch(tmp_path, tmp_path)
    first = AgyHarness()
    try:
        result = await run(first, bound, 'Prior request', discard)
        assert [p.text for p in result.parts] == [OLD]
    finally:
        await first.close()
    reopened = AgyHarness()
    try:
        result = await run(reopened, replace(bound, native_session_id=result.native_session_id),
                           'Current request', discard)
        assert result.disposition == 'reply'
        assert [p.text for p in result.parts] == ['Current answer from native history']
    finally:
        await reopened.close()


from task_api_fixture import slack_task_host
from im_protocol_fixture import wire


@pytest.mark.parametrize('explicit', [False, True])
async def test_background_attachment_reaches_original_slack_thread_once(tmp_path, slack_task_host, wire, explicit):
    """Foreground receipts and tool-calling planners are not final deliveries."""
    from dataclasses import asdict
    from types import SimpleNamespace

    from azimuthd.core.custody.outbox import Egress
    from azimuthd.core.edge.ports.contracts import TurnResult
    from azimuthd.core.host.composition.worker import WorkerHandler

    (tmp_path / 'scenario.json').write_text(json.dumps({'scenario': 'background-delivery'}))
    url, records = wire
    thread = '1.000001'
    records['slack_parents'] = [{'channel': 'C1', 'ts': thread, 'text': 'Report request'}]
    async with slack_task_host(url, session_options={'model': 'agy/' + MODEL}) as host:
        admission = await host.receive('C1', thread, 'Verify the attachment')
        local = launch(tmp_path, tmp_path, preferred_harness='agy', fallback_harnesses=[],
                       startup_timeout=45, turn_timeout=60)
        bound = replace(admission, harness='agy', config={**admission.config, **local.config})
        host.store.put_session(bound)
        claimed = host.store.take_box(bound.session_id)
        lease = host.store.issue_lease(bound.session_id, claimed.turn_id)
        worker = WorkerHandler(context=SimpleNamespace(session=asdict(bound), generation='test', image=None),
                               config={'db_path': str(host.store.path),
                                       'routes_file': str(host.bindings.routes.path),
                                       'route_root': host.bindings.routes.root})
        progress = asyncio.Event()

        async def emit(event):
            event = event if isinstance(event, dict) else asdict(event)
            if 'Checking the attachment' in event.get('text', ''):
                progress.set()

        async def deliver():
            while await host.delivery.once():
                pass

        running = asyncio.create_task(worker.run({'box': asdict(claimed)}, emit))
        try:
            await eventually(lambda: (tmp_path / 'foreground-ended').exists() or running.done(), seconds=45)
            if running.done():
                early = await running
                pytest.fail(f'finished before background notification: {early}')
            await deliver()
            before = list(records['slack'])  # The model badge is not a final reply.
            egress = Egress(host.store)
            if explicit:
                # A final already confirmed on the original thread is
                # immutable when the now-redundant native waiter stops.
                result = TurnResult((Part('markdown', text='Attachment verified.'),), native_session_id=NATIVE)
                ident = egress.send(bound.session_id, 'confirmed-report', bound.target, result.parts)
                await deliver()
                host.store.mark_explicit_final(bound.session_id, claimed.turn_id, delivery_id=ident)
                assert egress.finish(claimed.turn_id, result) == ident
                await worker.handle('interrupt', {'turn_id': claimed.turn_id}, discard)
                with pytest.raises(CortexError):
                    await asyncio.wait_for(running, 15)
                assert host.store.db.execute('SELECT state FROM turns WHERE turn_id=?',
                                             (claimed.turn_id,)).fetchone()[0] == 'completed'
            else:
                (tmp_path / 'release-notice').touch()
                await eventually(lambda: progress.is_set() or running.done())
                assert not running.done(), 'tool-calling planner prematurely ended the turn'
                assert host.store.lease(lease)['task_id'] == claimed.turn_id
                await deliver()
                assert records['slack'] == before, 'unfinished report was posted as a result'
                (tmp_path / 'release-answer').touch()
                result = await asyncio.wait_for(running, 12)
                egress.finish(claimed.turn_id, TurnResult(
                    tuple(Part(**part) for part in result['parts']), result['disposition'], result['native_session_id']))
            await deliver()
            assert [(m['thread_ts'], m['text']) for m in records['slack'][len(before):]] == [
                (thread, 'Attachment verified.'),
            ]
        finally:
            (tmp_path / 'release-notice').touch()
            (tmp_path / 'release-answer').touch()
            if not running.done():
                running.cancel()
            await asyncio.gather(running, return_exceptions=True)
            await worker.close()


async def test_transient_recovery_replays_only_an_unsubmitted_input(tmp_path):
    await _each(tmp_path, ('startup-exit', 'transient-after-output'), _transient_recovery_arm)


async def _transient_recovery_arm(tmp_path, scenario):
    (tmp_path / 'scenario.json').write_text(json.dumps({'scenario': scenario}))
    state = tmp_path / 'provider-state.json'
    session = launch(tmp_path, tmp_path, fallback_harnesses=[],
                     provider_failover_state=str(state),
                     transient_retry={'max_retries': 2, 'initial_delay_seconds': .001,
                                      'max_delay_seconds': .005})
    harness = FallbackHarness(session)
    try:
        result = await run(harness, session, 'Original instruction, do not duplicate.', discard)
    finally:
        await harness.close()
    wire = transcript(tmp_path)
    prompts = [r['text'] for r in wire if r['method'] == 'session/prompt']
    assert 'Original instruction, do not duplicate.' in prompts[0]
    assert 'Infrastructure recovery' not in prompts[0]
    if scenario == 'startup-exit':
        assert len(prompts) == 1 and wire[0]['method'] == 'initialize'
        assert [p.text for p in result.parts] == ['Recovered after launch failure.']
    else:
        assert len(prompts) == 2
        assert 'Infrastructure recovery' in prompts[1]
        assert 'Original instruction, do not duplicate.' not in prompts[1]
        assert [r['session'] for r in wire if r['method'] == 'session/prompt'] == [NATIVE, NATIVE]
        assert [p.text for p in result.parts] == ['Resumed without replay.']
    assert not state.exists()
