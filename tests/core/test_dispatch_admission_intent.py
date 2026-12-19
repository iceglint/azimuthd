"""Admission order and durable wait decisions through real workers and Slack delivery."""
import asyncio
from contextlib import asynccontextmanager
from dataclasses import asdict
import json
import shlex
import sys
import time
from unittest.mock import patch

import httpx
from azimuthd.surfaces.qq.product.provider import QQGateway, QQProvider
import pytest

from azimuthd.core.custody.outbox import OutputProcessor
from azimuthd.core.edge.ports.contracts import CortexError, Part, Session, Target
from azimuthd.core.host.composition.ledger import sqlite_busy
from azimuthd.core.host.composition.message_app import create_app
from azimuthd.core.host.composition.service_workers import worker_heartbeat
from azimuthd.core.host.composition.worker import WorkerHandler
from azimuthd.core.host.composition.worker_dispatch import Dispatcher
from azimuthd.core.host.lifecycle.bootstrap import WorkerContext
from azimuthd.core.runtime.sessions import budget_domain
from azimuthd.core.runtime.sessions.budget import CapacityWait, ProcessBudget
from azimuthd.core.runtime.sessions.pool import WorkerPool
from im_protocol_fixture import wire
from task_api_fixture import slack_task_host

MIB = 1024**2


class LocalResourceBoundary(ProcessBudget):
    """Use the real admission policy over fixture cgroup files, never systemd."""
    def __init__(self, root):
        self.group = root / 'memory-pool'
        self.group.mkdir()
        self.policy = {
            **budget_domain.DEFAULTS, 'enabled': True,
            'state_dir': str(root / 'admission'), 'cgroup_path': str(self.group),
            'memory_high_bytes': 64 * MIB, 'memory_max_bytes': 128 * MIB,
            'startup_bytes': 16 * MIB, 'host_available_min_bytes': 0,
        }
        for file, value in {
            'memory.high': 64 * MIB, 'memory.max': 128 * MIB, 'memory.current': 0,
            'memory.oom.group': 0, 'memory.swap.current': 0,
            'memory.swap.max': self.policy['swap_max_bytes'],
        }.items():
            (self.group / file).write_text(str(value))

    async def prepare(self, token, argv, cwd, env, *, detached=False, emergency=False):
        decision = {}
        admitted = await asyncio.to_thread(budget_domain.reserve_start, self.policy, token,
                                           diagnostics=decision, emergency=emergency)
        if not admitted:
            raise CapacityWait(decision)
        return argv

    async def started(self, token):
        await asyncio.to_thread(budget_domain.release_start, self.policy, token)

    failed = started

    def charge(self, mib):
        (self.group / 'memory.current').write_text(str(mib * MIB))


def _build_scheduled(slack_task_host, wire, tmp_path):
    url, records = wire
    records['slack_parents'] = [{'channel': 'C1', 'ts': '1.0', 'text': 'fixture parent'}]
    boundary = LocalResourceBoundary(tmp_path)
    boot_log = tmp_path / 'boot-order'
    launcher = tmp_path / 'python-launcher'
    quote = shlex.quote
    rejected_start = quote("raise ImportError('fixture launch refused')")
    launcher.write_text(
        "#!/bin/sh\nprintf '%s\\n' \"${PWD##*/}\" >> " + quote(str(boot_log)) + '\n'
        f"if test -f .reject-bootstrap; then exec {quote(sys.executable)} -c {rejected_start}; fi\n"
        # The fixture cgroup charges this child as soon as its process starts:
        # the next cold session must wait, exactly as with one available slot.
        f'printf %s {128*MIB} > {quote(str(boundary.group / "memory.current"))}\n'
        f'exec {quote(sys.executable)} "$@"\n'
    )
    launcher.chmod(0o700)
    state_dir = tmp_path / 'workers'
    state_dir.mkdir()

    @asynccontextmanager
    async def open_scheduler():
        async with slack_task_host(url) as host:
            routes = host.bindings.routes
            document = json.loads(routes.path.read_text())
            document['platforms']['qq']['groups']['42'] = {
                'access': 'private', 'workspace': str(tmp_path / 'qq-request'), 'model': 'mock/mock',
            }
            routes.path.write_text(json.dumps(document))
            routes.reload(force=True)
            host.store.plugin_config['providers'] = {'qq': {'owner_user_id': '74022'}}
            host.delivery.providers['qq'] = QQProvider(QQGateway(url))
            pool = WorkerPool(None, state_dir, launcher, store=host.store, budget=boundary, startup_timeout=90)
            dispatcher = Dispatcher(host.store, pool)
            output = OutputProcessor(host.store)
            control = asyncio.Event()
            heartbeat = asyncio.create_task(worker_heartbeat(
                {'state_dir': str(state_dir)}, control, interval=.01, dispatcher=dispatcher))
            app = create_app(host.store, host.delivery, run_delivery=False)
            async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app),
                                         base_url='http://test') as http:
                try:
                    yield host, dispatcher, output, http
                finally:
                    control.set()
                    await heartbeat
                    try:
                        await dispatcher.close()
                    finally:
                        await pool.close(force=True)

    async def advance(runtime, condition):
        host, dispatcher, output, _ = runtime
        async with asyncio.timeout(110):
            while not condition():
                try:
                    await dispatcher.tick()
                    while await output.once():
                        pass
                    while await host.delivery.once():
                        pass
                except Exception as exc:
                    if not sqlite_busy(exc):
                        raise
                if not condition():
                    await asyncio.sleep(.015)

    def waits():
        path = state_dir / 'workers-health.json'
        return json.loads(path.read_text())['admission_waits'] if path.exists() else []

    def posts():
        return [(p['channel'], p['thread_ts'], p['text'])
                for p in records['slack'] if p['text'].startswith('Mock')]

    def qq_posts():
        return [(p['chat_id'], p['content']) for p in records['qq']]

    def inputs(store, sid, *texts, repair=False, target=None):
        workspace = tmp_path / sid
        workspace.mkdir(exist_ok=True)
        session = Session(sid, target or Target('slack', 'C1', '1.0'), str(workspace), 'mock',
                          config={'model': 'mock/mock', 'plugins_enabled': False, 'continuity': False,
                                  **({'incident_repair': True} if repair else {})})
        store.put_session(session)
        actor = '74022' if session.target.platform == 'qq' else 'U1'
        items = [store.ingest(sid, text, (Part('text', text=text),), actor=actor,
                 source_context={'actor_role': 'owner', 'owner_user_id': actor}) for text in texts]
        return workspace, items

    def launches():
        return boot_log.read_text().splitlines() if boot_log.exists() else []

    return open_scheduler, boundary, inputs, advance, waits, posts, launches, qq_posts


@pytest.fixture
def scheduled(slack_task_host, wire, tmp_path):
    return _build_scheduled(slack_task_host, wire, tmp_path)


async def open_incidents(http):
    report = (await http.get('/health')).json()
    return {entry['incident_key'] for section in ('functional_failures', 'request_failures', 'recovering_incidents')
            for entry in report[section]}


@pytest.mark.parametrize('repair', [False, True], ids=['oldest-first', 'repair-first'])
async def test_single_slot_prefers_oldest_unless_repair_is_waiting(slack_task_host, wire, tmp_path, repair):
    open_scheduler, boundary, inputs, advance, waits, posts, launches, _ = _build_scheduled(
        slack_task_host, wire, tmp_path)
    async with open_scheduler() as runtime:
        host, _, _, _ = runtime
        inputs(host.store, 'z-old', 'first request')
        inputs(host.store, 'a-new', 'second request', repair=repair)
        await advance(runtime, lambda: bool(posts()) and bool(waits()))
        first, second = (('a-new', 'z-old') if repair else ('z-old', 'a-new'))
        first_text, second_text = (('second request', 'first request') if repair
                                   else ('first request', 'second request'))
        assert launches() == [first] and [wait['session_id'] for wait in waits()] == [second]
        assert [(c, t, text.split(': ', 1)[-1]) for c, t, text in posts()] == [('C1', '1.0', first_text)]
        boundary.charge(0)
        await advance(runtime, lambda: len(posts()) == 2 and not waits())
        assert launches() == [first, second]
        assert [(c, t, text.split(': ', 1)[-1]) for c, t, text in posts()] == [
            ('C1', '1.0', first_text), ('C1', '1.0', second_text)]


async def test_capacity_wait_is_visible_without_failing_and_drains_original_requests(scheduled):
    open_scheduler, boundary, inputs, advance, waits, posts, launches, qq_posts = scheduled
    async with open_scheduler() as runtime:
        host, _, _, http = runtime
        _, slack_items = inputs(host.store, 'slack-request', 'original work', 'extra input')
        _, qq_items = inputs(host.store, 'qq-request', 'qq work', target=Target('qq', '42'))
        boundary.charge(80)
        await advance(runtime, lambda: len(waits()) == 2)
        assert {w['session_id']: w['item_ids'] for w in waits()} == {
            'slack-request': slack_items, 'qq-request': qq_items}
        assert all(w['state'] == 'waiting' and 'pool_capacity' in w['decision']['reasons']
                   for w in waits())
        assert not launches() and not posts()
        assert (await http.get('/health')).json()['ok'] is True

        boundary.charge(128)
        # Advance the scheduling clock without sleeping an hour. No worker
        # subprocess needs to be present during the jump. Keep the same
        # clock through recovery so retry deadlines stay comparable.
        real_clock = time.monotonic
        with patch('time.monotonic', lambda: real_clock() + 3600):
            await advance(runtime, lambda: len(waits()) == 2 and all(
                'pool_max_capacity' in w['decision']['reasons'] for w in waits()))
            assert all(w['wait_seconds'] >= 3599 for w in waits())
            assert not launches() and not await open_incidents(http)
            host.store.incident('admission:capacity_wait', {'code': 'execution_capacity_wait_prolonged'})
            boundary.charge(0)
            await advance(runtime, lambda: len(posts()) == 1 and len(waits()) == 1)
            assert waits()[0]['item_ids'] == qq_items
            assert 'admission:capacity_wait' in await open_incidents(http)
            assert posts()[0][:2] == ('C1', '1.0')
            assert posts()[0][2].endswith('original work\nextra input')
            boundary.charge(0)
            await advance(runtime, lambda: bool(qq_posts()) and not waits())
            assert (await http.get('/health')).json()['ok'] is True
            assert 'admission:capacity_wait' not in await open_incidents(http)
            assert launches() == ['slack-request', 'qq-request']
            chat, text = qq_posts()[0]
            assert chat == '42' and 'qq work' in str(text) and len(qq_posts()) == 1


async def test_failed_process_boot_keeps_input_and_does_not_block_peer(scheduled):
    open_scheduler, boundary, inputs, advance, waits, posts, launches, qq_posts = scheduled
    async with open_scheduler() as runtime:
        host, dispatcher, _, http = runtime
        workspace, items = inputs(host.store, 'a-failing', 'recover original')
        fault = workspace / '.reject-bootstrap'
        fault.touch()
        await dispatcher.tick()
        assert launches() == ['a-failing']
        detail, = host.store.db.execute(
            "SELECT detail FROM incidents WHERE incident_key='worker-acquire:a-failing'").fetchone()
        assert 'fixture launch refused' in detail
        assert [tuple(row) for row in host.store.db.execute(
            'SELECT state,turn_id FROM inbox WHERE item_id=?', (items[0],))] == [('queued', None)]
        # Every failure is a real local process exit. Move only the scheduling
        # clock, observing both sides of each retry deadline through launches.
        native_clock = time.monotonic
        offset = [0.0]
        with patch('time.monotonic', lambda: native_clock() + offset[0]):
            for attempt, delay in enumerate((1, 2, 4, 8, 16, 30, 30), 1):
                boundary.charge(0)
                offset[0] += delay - .4
                await dispatcher.tick()
                assert launches().count('a-failing') == attempt
                if attempt == 7:
                    inputs(host.store, 'z-healthy', 'unaffected')
                offset[0] += .5
                await dispatcher.tick()
                assert launches().count('a-failing') == attempt + 1
            await advance(runtime, lambda: len(posts()) == 1)
            assert posts()[0][2].endswith('unaffected')
            assert launches() == ['a-failing'] * 8 + ['z-healthy']
            assert (await http.get('/health')).json()['ok'] is True
            assert 'worker-acquire:a-failing' in await open_incidents(http)
            assert host.store.db.execute(
                "SELECT count(*) FROM incidents WHERE incident_key='worker-acquire:a-failing'"
            ).fetchone()[0] == 1
            assert host.store.db.execute(
                "SELECT count(*) FROM incident_samples WHERE incident_key='worker-acquire:a-failing'"
            ).fetchone()[0] == 1
            assert host.store.db.execute('SELECT state FROM inbox WHERE item_id=?', (items[0],)).fetchone()[0] == 'queued'
            fault.unlink()
            boundary.charge(0)
            offset[0] += 31
            await advance(runtime, lambda: len(posts()) == 2)
        assert [(c, t, body.split(': ', 1)[-1]) for c, t, body in posts()] == [
            ('C1', '1.0', 'unaffected'), ('C1', '1.0', 'recover original')]
        assert launches() == ['a-failing'] * 8 + ['z-healthy', 'a-failing']
        assert host.store.db.execute('SELECT state FROM inbox WHERE item_id=?', (items[0],)).fetchone()[0] == 'completed'
        assert 'worker-acquire:a-failing' not in await open_incidents(http)
        assert (await http.get('/health')).json()['ok'] is True


@pytest.mark.parametrize('failure', ['preparation', 'fallback'])
async def test_unsubmitted_turn_failure_settles_input_with_scoped_notice(slack_task_host, wire, tmp_path, failure):
    url, records = wire
    records['slack_parents'] = [{'channel': 'C1', 'ts': '1.0', 'text': 'fixture parent'}]
    preparation = failure == 'preparation'
    target = Target('slack', 'C1', '1.0') if preparation else Target('qq', '42')
    options = {} if preparation else {
        'model': 'gemini-4-neon-xhigh', 'fallback_harnesses': ['codex'],
        'harnesses': {'codex': {'model': 'invalid name'}},
    }
    session = Session('failed-request', target, str(tmp_path), 'mock' if preparation else 'agy',
                      config={'model': 'mock/mock', 'plugins_enabled': False, 'continuity': False, **options})
    async with slack_task_host(url) as host:
        host.delivery.providers['qq'] = QQProvider(QQGateway(url))
        host.store.put_session(session)
        item = host.store.ingest(session.session_id, 'original request', (Part('text', text='original request'),),
                                 kind='c2c' if preparation else 'user')
        box = host.store.take_box(session.session_id)
        config = {'db_path': str(host.store.path)}
        if preparation:
            config['components'] = {'slack': {
                'context_provider': 'azimuthd.surfaces.slack.product.context:missing_fixture_provider',
            }}
        worker = WorkerHandler(context=WorkerContext('test', asdict(session), None, tmp_path), config=config)

        async def emit(_):
            pass

        try:
            with pytest.raises(AttributeError if preparation else CortexError):
                await worker.handle('run', {'box': asdict(box)}, emit)
        finally:
            await worker.close()
        while await host.delivery.once():
            pass
        row = host.store.db.execute('SELECT state,turn_id,error FROM inbox WHERE item_id=?', (item,)).fetchone()
        assert (row['state'], row['turn_id']) == ('failed', box.turn_id)
        error = json.loads(row['error'])
        assert error['code'] == ('AttributeError' if preparation else 'invalid_fallback_policy')
        assert not error.get('uncertain')
        assert host.store.db.execute('SELECT state FROM turns WHERE turn_id=?',
                                     (box.turn_id,)).fetchone()[0] == 'failed'
        assert host.store.take_box(session.session_id) is None
        assert host.store.db.execute('SELECT count(*) FROM incidents WHERE incident_key=?',
                                     ('turn:' + box.turn_id,)).fetchone()[0] == 1
        assert [tuple(row) for row in host.store.db.execute(
            "SELECT state FROM deliveries WHERE request_key LIKE 'turn-error:%'"
        )] == ([] if preparation else [('delivered',)])
        assert not records['slack']
        assert len(records['qq']) == int(not preparation)
