"""User lifecycle through Slack, dispatch, and a local native protocol peer."""
import asyncio
from contextlib import asynccontextmanager
import json
from pathlib import Path
import signal
import sys

import pytest

from azimuthd.core.host.composition.worker_dispatch import Dispatcher
from azimuthd.core.custody.outbox import OutputProcessor
from azimuthd.core.runtime.sessions.budget import ProcessBudget
from azimuthd.core.runtime.sessions.pool import WorkerPool
from azimuthd.core.host.composition.ledger import sqlite_busy
from azimuthd.core.runtime.sessions.store_queries import consumed_contexts, session_delivery_receipts
from im_protocol_fixture import wire
from task_api_fixture import slack_task_host

ROOT = Path(__file__).resolve().parents[2]
PEER = ROOT / 'tests/fixtures/cortex/lifecycle_app_server.py'
THREAD = '1.000001'
SESSION = f'slack:T1:C1:{THREAD}'
# Test-driver ceiling for real subprocess startup on contended CI hosts.
# It does not change any native turn, retry, or provider timeout.
OBSERVATION_SECONDS = 90


def assert_posts(posts, *expected, notices=0):
    """Check the whole new transcript, not just rows matching the first result."""
    assert [(post['channel'], post['thread_ts']) for post in posts] == [
        ('C1', THREAD)
    ] * (len(expected) + notices), posts
    replies = [post['text'] for post in posts if 'LIFECYCLE_' in post['text']]
    assert replies == list(expected)
    assert all(post['text'].strip() for post in posts)


@pytest.fixture
def lifecycle(slack_task_host, wire, tmp_path):
    url, records = wire
    records['slack_parents'] = [{'channel': 'C1', 'ts': THREAD, 'text': 'User request'}]

    @asynccontextmanager
    async def open_host():
        async with slack_task_host(url, session_options={
            'model': 'codex/default', 'codex_executable': str(PEER), 'fallback_harnesses': [],
        }) as host:
            state_dir = tmp_path / 'w'
            state_dir.mkdir(exist_ok=True)
            # The suite puts this tree's source on the subprocess PYTHONPATH.
            # Use the real package bootstrap in both source and public export;
            # Git generation capture isn't part of this recovery contract.
            pool = WorkerPool(None, state_dir, sys.executable,
                              store=host.store, budget=ProcessBudget(),
                              startup_timeout=OBSERVATION_SECONDS)
            dispatcher = Dispatcher(host.store, pool, bindings=host.bindings)
            output = OutputProcessor(host.store)

            async def receive(number, text, *, event_id=None, mode=None):
                return await host.receive_native('C1', f'{number}.000001', text,
                    event_id=event_id, mode=mode, thread=THREAD if number != 1 else None)

            async def step():
                # The daemons retry lock contention across ticks. The Worker
                # here is also a separate SQLite writer, not an in-process stub.
                try:
                    await dispatcher.tick()
                    while await output.once():
                        pass
                    while await host.delivery.once():
                        pass
                except Exception as exc:
                    if not sqlite_busy(exc):
                        raise
                    return False
                return True

            async def until(predicate):
                async with asyncio.timeout(OBSERVATION_SECONDS):
                    while not predicate():
                        await step()
                        await asyncio.sleep(.01)

            def effects():
                log = tmp_path / 'model-effects.log'
                return log.read_text().splitlines() if log.exists() else []

            async def flush():
                async with asyncio.timeout(OBSERVATION_SECONDS):
                    while not await step():
                        await asyncio.sleep(.01)

            def consumed():
                # Called with exactly one native input admitted. Source-owned
                # context may be compacted after ACK, so check the custody
                # query itself, not the retained context payload.
                return bool(consumed_contexts(host.store.path, SESSION))

            def confirmed(post):
                for raw in session_delivery_receipts(host.store.path, SESSION):
                    receipt = json.loads(raw or '{}')
                    if receipt.get('confirmed') and any(
                        (m.get('channel'), m.get('ts')) == (post['channel'], post['ts'])
                        for m in receipt.get('messages', ())
                    ):
                        return True
                return False

            def replies():
                return [m['text'] for m in records['slack'] if m['channel'] == 'C1' and m['thread_ts'] == THREAD]

            def check_peer():
                bound = host.bindings.resolve(host.store.session(SESSION).target)
                assert bound.harness == 'codex' and bound.config['codex_executable'] == str(PEER)
                assert bound.config['fallback_harnesses'] == []

            host.receive = receive
            host.until, host.effects, host.consumed = until, effects, consumed
            host.flush, host.confirmed = flush, confirmed
            host.replies, host.pool, host.check_peer = replies, pool, check_peer
            host.detach = dispatcher.detach_close
            try:
                yield host, records
            finally:
                try:
                    await dispatcher.close()
                finally:
                    await pool.close(force=True)

    return open_host


async def test_native_retry_and_busy_input_reach_the_same_thread_once(lifecycle):
    async with lifecycle() as (host, records):
        await host.receive(1, 'LIFECYCLE_HOLD')
        host.check_peer()
        await host.until(lambda: host.effects() == ['LIFECYCLE_HOLD'])
        await host.flush()
        start = len(records['slack'])
        # Socket delivery identity can change while native message identity stays the same.
        await host.receive(1, 'LIFECYCLE_HOLD', event_id='redelivery')
        await host.receive(2, 'LIFECYCLE_UPDATE')
        await host.until(lambda: 'Updated: LIFECYCLE_UPDATE' in host.replies())
        # The same text at a new message coordinate is a new user action.
        await host.receive(3, 'LIFECYCLE_UPDATE')
        await host.until(lambda: 'Completed: LIFECYCLE_UPDATE' in host.replies())
        await host.flush()
        assert host.effects() == ['LIFECYCLE_HOLD', 'LIFECYCLE_UPDATE', 'LIFECYCLE_UPDATE']
        assert_posts(records['slack'][start:], 'Updated: LIFECYCLE_UPDATE', 'Completed: LIFECYCLE_UPDATE')


async def test_interrupt_and_duplicate_command_do_not_stop_successor(lifecycle):
    async with lifecycle() as (host, records):
        await host.receive(1, 'LIFECYCLE_CANCEL')
        host.check_peer()
        await host.until(lambda: host.effects() == ['LIFECYCLE_CANCEL'])
        await host.flush()
        start = len(records['slack'])
        await host.receive(2, 'LIFECYCLE_HOLD', mode='queue')
        await host.flush()
        assert host.effects() == ['LIFECYCLE_CANCEL']
        await host.receive(3, '!interrupt')
        await host.until(lambda: 'LIFECYCLE_HOLD' in host.effects())
        await host.flush()
        assert_posts(records['slack'][start:], notices=1)
        await host.receive(3, '!interrupt', event_id='duplicate-control')
        await host.receive(4, 'LIFECYCLE_UPDATE')
        await host.until(lambda: 'Updated: LIFECYCLE_UPDATE' in host.replies())
        await host.flush()
        assert host.effects() == ['LIFECYCLE_CANCEL', 'LIFECYCLE_HOLD', 'LIFECYCLE_UPDATE']
        assert_posts(records['slack'][start:], 'Updated: LIFECYCLE_UPDATE', notices=1)


async def test_worker_exit_does_not_replay_consumed_request_after_reopen(lifecycle):
    async with lifecycle() as (host, records):
        await host.receive(1, 'LIFECYCLE_CRASH')
        host.check_peer()
        await host.until(host.consumed)
        await host.flush()
        start = len(records['slack'])
        await host.receive(2, 'LIFECYCLE_NEXT', mode='queue')
        assert host.effects() == ['LIFECYCLE_CRASH']
        # This is the worker subprocess spawned by this test, not a service PID.
        worker, = host.pool.clients.values()
        await host.detach()
        worker.process.local.send_signal(signal.SIGKILL)
        await asyncio.wait_for(worker.process.wait(), 5)
    async with lifecycle() as (host, records):
        await host.receive(1, 'LIFECYCLE_CRASH', event_id='redelivery-after-reopen')
        await host.until(lambda: 'Completed: LIFECYCLE_NEXT' in host.replies())
        await host.receive(3, 'LIFECYCLE_AFTER')
        await host.until(lambda: 'Completed: LIFECYCLE_AFTER' in host.replies())
        await host.flush()
        assert host.effects() == ['LIFECYCLE_CRASH', 'LIFECYCLE_NEXT', 'LIFECYCLE_AFTER']
        assert_posts(records['slack'][start:], 'Completed: LIFECYCLE_NEXT', 'Completed: LIFECYCLE_AFTER', notices=1)


async def test_lost_platform_reply_is_reconciled_without_reposting_after_reopen(lifecycle):
    answer = 'Completed: LIFECYCLE_SEND'
    async with lifecycle() as (host, records):
        # Inject at the protocol peer, before the first tick: only this answer's
        # accepted write loses its acknowledgement, not any earlier activity.
        records['hide_slack_history'] = {answer}
        records['lose_slack_reply_for'] = answer
        await host.receive(1, 'LIFECYCLE_SEND')
        host.check_peer()
        await host.until(lambda: answer in host.replies())
        assert 'lose_slack_reply_for' not in records
        post, = [m for m in records['slack'] if m['text'] == answer]
        assert not host.confirmed(post)

    async with lifecycle() as (host, records):
        # A successful read with the post not yet indexed is not proof that
        # nothing happened. Count writes even during the ambiguous window.
        start = len(records['calls'])
        await host.until(lambda: any(
            path == '/conversations.replies' and data['channel'] == 'C1' and data['ts'] == THREAD
            for path, data in records['calls'][start:]
        ))
        assert not any(path == '/chat.postMessage' for path, _ in records['calls'][start:])
        assert not host.confirmed(post)
        records['hide_slack_history'].clear()

        # Let the normal retry schedule observe the original native receipt.
        await host.until(lambda: host.confirmed(post))
        await host.flush()
        assert not any(path == '/chat.postMessage' for path, _ in records['calls'][start:])
        assert host.effects() == ['LIFECYCLE_SEND']
        assert [(m['channel'], m['thread_ts']) for m in records['slack'] if m['text'] == answer] == [
            ('C1', THREAD)]
        assert sum(path == '/chat.postMessage' and data['text'] == answer
                   for path, data in records['calls']) == 1
