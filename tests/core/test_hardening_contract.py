"""Public regressions for runtime continuity and delivery custody."""
import asyncio
import json
import os
from pathlib import Path
import sqlite3
import subprocess
import sys
import time

import httpx
import pytest

from azimuthd.core.host.composition.message_app import create_app
from azimuthd.core.edge.ports.contracts import CortexError, Part, Session, Target
from azimuthd.core.custody.outbox import Delivery, Egress
from azimuthd.core.custody.outbox.output import OutputProcessor
from azimuthd.core.authority.grants.files.authority import FileError
from azimuthd.core.runtime.sessions.generation import Checkout, GenerationImage, dependencies_changed
from azimuthd.core.authority.task_authority import grant_for
from azimuthd.core.edge.http._task_api.authority import target_permission
from fastapi import HTTPException
from azimuthd.core.host.composition.ledger import Store
from azimuthd.core.authority.grants.files.authority import MediaAuthority
from azimuthd.core.authority.grants.files.media_transport import MediaBoundary, media_boundary, source
from azimuthd.core.events.scheduling.wakeups import WakeupSupervisor, arm_wakeup
from azimuthd.router.service.daemon import Route


@pytest.fixture
def store(tmp_path):
    db = Store(tmp_path / 'core.db')
    yield db
    db.close()


def session(store, sid, **config):
    s = Session(sid, Target('slack', 'channel', '1.0'), str(Path(store.path).parent),
                config={'owner_user_id': 'owner', **config})
    store.put_session(s)
    return s




def test_reconciliation_cas_keeps_evidence(store):
    s = session(store, 's')
    did = Egress(store).send('s', 'retry', s.target, (Part('text', text='hello'),))
    store.claim_delivery()
    receipt = {'message_id': 'receipt'}
    store.checkpoint(did, 0, receipt)
    failure = {'ordinal': 0, 'uncertain_deadline': time.time() + 30, 'readback_only': 'pending'}
    store.set_delivery(did, 'delivery_failed', error=failure)
    assert store.retry_delivery(did)
    row = store.delivery(did)
    assert row['attempts'] == 1 and row['error'] == failure and row['receipts'][0]['receipt'] == receipt
    store.set_delivery(did, 'delivered')
    completed = store.delivery(did)
    assert not store.retry_delivery(did)
    assert store.delivery(did) == completed


@pytest.mark.asyncio
async def test_public_policy_distinguishes_address_from_session(store):
    s = session(store, 'public', access='public')
    store.ingest(s.session_id, 'native', (Part('text', text='fixture'),), actor='owner')
    box = store.take_box(s.session_id)
    ctx = store.lease(store.issue_lease(s.session_id, box.turn_id))
    permitted = target_permission(store, None, None)
    for action in ('status', 'read', 'display'):
        await permitted(ctx, s.target, action, session_id=s.session_id)
        with pytest.raises(HTTPException):
            await permitted(ctx, s.target, action, session_id='different-session')
    for thread in (None, 'another-thread'):
        with pytest.raises(HTTPException) as outside:
            await permitted(ctx, Target('slack', s.target.channel, thread), 'display')
        assert outside.value.status_code == 403
    with pytest.raises(HTTPException) as new_thread:
        await permitted(ctx, s.target, 'display', new_thread=True)
    assert new_thread.value.status_code == 403


@pytest.mark.asyncio
async def test_uncertain_write_stays_readback_only(store):
    class Provider:
        writes = reads = 0
        visible = False

        async def send(self, *args):
            self.writes += 1
            raise CortexError('response_unknown', retryable=True, uncertain=True)

        async def inspect(self, *args):
            self.reads += 1
            return {'confirmed': True} if self.visible else None

    s = session(store, 's')
    did = Egress(store).send('s', 'uncertain', s.target, (Part('text', text='hello'),))
    provider = Provider()
    delivery = Delivery(store, {'slack': provider})
    await delivery.once()
    assert store.delivery(did)['error']['readback_only'] == 'response_unknown'
    assert store.retry_delivery(did)
    await delivery.once()
    assert (provider.writes, provider.reads) == (1, 1)
    provider.visible = True
    assert store.retry_delivery(did)
    await delivery.once()
    assert store.delivery(did)['state'] == 'delivered'


@pytest.mark.asyncio
@pytest.mark.parametrize('factory', [OutputProcessor, lambda db: Delivery(db, {})])
async def test_contention_does_not_stop_background_owner(store, factory, monkeypatch):
    processor = factory(store)
    attempts = 0

    async def tick():
        nonlocal attempts
        attempts += 1
        if attempts == 1:
            exc = sqlite3.OperationalError('database is locked')
            exc.sqlite_errorcode = sqlite3.SQLITE_BUSY
            raise exc
        processor.stop.set()
        return True

    monkeypatch.setattr(processor, 'once', tick)
    await asyncio.wait_for(processor.run(), 2)
    assert attempts == 2


def test_restricted_media_opens_stable_regular_files(tmp_path):
    report = tmp_path / 'report.txt'
    report.write_bytes(b'example')
    token = media_boundary.set(MediaBoundary(MediaAuthority(tmp_path)))
    try:
        with source(report) as (opened, size):
            assert opened.read_bytes() == b'example' and size == 7
            assert os.path.samestat(opened.stat(), report.stat())
        alias = tmp_path / 'report-alias.txt'
        alias.symlink_to(report.name)
        with pytest.raises(FileError, match='file_unavailable'):
            with source(alias):
                pytest.fail('restricted transport must not follow symlinks')
        with pytest.raises(FileError, match='file_path_outside_grant'):
            with source(tmp_path.parent / 'outside.txt'):
                pytest.fail('out-of-scope file opened')
    finally:
        media_boundary.reset(token)


@pytest.mark.asyncio
async def test_timer_admission_and_terminal_state_share_transaction(store):
    session(store, 's')
    timer = arm_wakeup(store, 's', request_key='timer', kind='timer',
                       spec={'message': 'check job', 'delay_seconds': 1}, now=100)
    supervisor = WakeupSupervisor(store)
    store.db.execute("CREATE TEMP TRIGGER fail_fired BEFORE UPDATE OF state ON wakeups "
                     "WHEN NEW.state='fired' BEGIN SELECT RAISE(ABORT, 'fixture'); END")
    assert await supervisor.once(now=102) == 0
    assert store.db.execute('SELECT count(*) FROM inbox').fetchone()[0] == 0
    assert store.db.execute('SELECT state FROM wakeups WHERE wakeup_id=?',
                            (timer['wakeup_id'],)).fetchone()[0] == 'armed'
    store.db.execute('DROP TRIGGER fail_fired')
    assert await supervisor.once(now=108) == 1
    assert await WakeupSupervisor(store).once(now=109) == 0
    assert store.db.execute('SELECT count(*) FROM inbox').fetchone()[0] == 1
    assert store.db.execute('SELECT state FROM wakeups').fetchone()[0] == 'fired'


def test_generation_isolation_and_ast_dependency_change(tmp_path):
    def git(*args):
        return subprocess.check_output(['git', *args], cwd=tmp_path, text=True).strip()

    git('init', '-q')
    git('config', 'user.name', 'Test')
    git('config', 'user.email', 'test@example.org')
    src = tmp_path / 'src' / 'generation_sample'
    src.mkdir(parents=True)
    (src / '__init__.py').write_text('def deferred():\n    from .value import NAME\n    return NAME\n')
    (src / 'value.py').write_text('NAME = "old"\n')
    (src / 'unused.py').write_text('NAME = "unused"\n')
    git('add', '.')
    git('commit', '-qm', 'initial')
    old = git('rev-parse', 'HEAD')
    state = tmp_path / 'state'
    image = GenerationImage.capture(Checkout(tmp_path, state)).install()
    git('switch', '-qc', 'next')
    (src / 'unused.py').write_text('NAME = "not a dependency"\n')
    git('commit', '-qam', 'unrelated')
    middle = git('rev-parse', 'HEAD')
    (src / 'value.py').write_text('NAME = "new"\n')
    git('commit', '-qam', 'changed dependency')
    new = git('rev-parse', 'HEAD')
    try:
        from generation_sample import deferred
        assert deferred() == 'old'
        assert image.read_bytes('generation_sample/value.py') == b'NAME = "old"\n'
        assert not dependencies_changed(str(tmp_path), str(state), old, middle, ('generation_sample',))
        assert dependencies_changed(str(tmp_path), str(state), middle, new, ('generation_sample',))
    finally:
        image.uninstall()
        sys.modules.pop('generation_sample', None)
        sys.modules.pop('generation_sample.value', None)


@pytest.mark.asyncio
async def test_router_drain_excludes_old_identity(tmp_path, monkeypatch):
    pid = 1

    async def handler(reader, writer):
        await reader.readuntil(b'\r\n\r\n')
        writer.write(b'HTTP/1.1 200 OK\r\nConnection: close\r\n\r\n' + f'{{"pid":{pid}}}'.encode())
        await writer.drain()
        writer.close()
        await writer.wait_closed()

    address = b'\0azimuth-test-' + os.urandom(16).hex().encode()
    async with await asyncio.start_unix_server(handler, path=address):
        route = Route('test', {'upstream': tmp_path / 'upstream', 'hold_timeout': 0.01})
        open_unix = asyncio.open_unix_connection
        monkeypatch.setattr(asyncio, 'open_unix_connection', lambda _: open_unix(address))
        await route.suspend()
        assert route.recovery_started is None and route.excluded_identity == 1
        route.recovery_started = time.monotonic() - 1
        assert await route.probe() is None
        pid = 2
        assert await route.probe() == 2


@pytest.mark.parametrize('scope,accepted', [('semi_public', True), ('public', False), ('private', False)])
@pytest.mark.asyncio
async def test_host_workspace_media_roots_at_admission_and_upload(store, tmp_path, scope, accepted):
    host = tmp_path / 'host'
    workspace = host / 'ws'
    workspace.mkdir(parents=True)
    symlink_parent = tmp_path / 'workspace-base'
    symlink_parent.symlink_to(host, target_is_directory=True)
    configured = symlink_parent / 'ws'
    storage = tmp_path / 'storage'
    data = storage / 'ws'
    data.mkdir(parents=True)
    (workspace / 'data-workspace').symlink_to(data, target_is_directory=True)
    report = data / 'report'
    report.write_text('data report')
    direct = workspace / 'direct'
    direct.write_text('workspace report')
    (data / 'link').symlink_to(direct)
    s = Session('s', Target('slack', 'channel'), str(configured), config={
        'access': scope, **({'exposure': {'fs_ro_roots': [str(data)]},
                             'exposure_ro_roots': [str(data)]} if accepted else {})})
    store.put_session(s)

    class Transport:
        observed = []

        async def send(self, target, part, key, receipt, checkpoint):
            with source(part.path) as (opened, _):
                self.observed.append(opened.read_text())
            return {'confirmed': True}

    transport = Transport()
    delivery = Delivery(store, {'slack': transport})
    app = create_app(store, delivery, run_delivery=False)
    store.ingest('s', 'native-attachment', (Part('text', text='fixture'),), actor='member')
    box = store.take_box('s')
    token = store.issue_lease('s', box.turn_id)
    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url='http://test') as client:
        for i, (path, allowed) in enumerate([
            (configured / 'direct', True),
            (configured / 'data-workspace' / 'report', accepted),
            (report, accepted),
            (configured / 'data-workspace' / 'link', False),
            (data / 'link', False),
        ]):
            response = await client.post('/cortex/v1/send', headers={'X-Azimuth-Task': token}, json={
                'request_key': f'file-{i}', 'parts': [{'kind': 'file', 'path': str(path)}]})
            assert response.status_code == (202 if allowed else 403), response.text
            if allowed:
                assert await delivery.once()
                assert store.delivery(response.json()['delivery_id'])['state'] == 'delivered'
    assert transport.observed == ['workspace report'] + (['data report', 'data report'] if accepted else [])




def test_owner_integration_reads_only_forward_authority(store):
    from azimuthd.core.edge.ports.contracts import TurnResult
    store.plugin_config = {'slack_owner_user_id': 'owner'}
    origin, dest = (session(store, sid) for sid in ('origin', 'dest'))
    part = Part('text', text='fixture')
    store.ingest('origin', 'owner', (part,), actor='owner')
    source = store.take_box(origin.session_id)
    store.fail_turn(source.turn_id, {"code": "test_finished"})

    def complete(key, kind, context=None, *, actor=None):
        item = store.ingest('dest', key, (part,), kind=kind, actor=actor, source_context=context)
        if kind == 'c2c':
            store.db.execute("UPDATE deliveries SET target_item=? WHERE delivery_id=?",
                             (item, context['delivery_id']))
        box = store.take_box('dest')
        store.consumed(box.turn_id, [item.item_id for item in box.items])
        Egress(store).finish(box.turn_id, TurnResult(()))
        return box.turn_id

    def relay(key, source_tid):
        did = Egress(store).send('origin', key, dest.target, (part,), mode='c2c',
                                 request={'source_turn_id': source_tid})
        request = json.loads(store.delivery(did)['request'])
        return complete(key, 'c2c', {'delivery_id': did, 'source_session': 'origin',
                                      'task_authority_id': request['task_authority_id']})

    owner_handoff = relay('one', source.turn_id)
    from azimuthd.core.storage.task_authority import turn
    armed = complete('wake', 'automatic', {'task_authority_id': turn(store.db, 'origin', source.turn_id).task_id})
    unstamped = complete('wake-unstamped', 'automatic')

    store.ingest('origin', 'collaborator', (part,), actor='guest')
    guest = store.take_box(origin.session_id)
    with pytest.raises(PermissionError):
        relay('two', guest.turn_id)
    collaborator_handoff = complete('guest-direct', 'user', actor='guest')
    external_wakeup = complete('wake-external', 'automatic')
    recovered = complete('owner-direct', 'user', actor='owner')

    # Authorization queries the selected turn's stored stamp, not its history.
    statements = []
    store.db.set_trace_callback(statements.append)
    try:
        for tid in (owner_handoff, armed, recovered):
            assert grant_for(store, dest, turn_id=tid).allows('integration')
        for tid in (unstamped, collaborator_handoff, external_wakeup):
            assert not grant_for(store, dest, turn_id=tid).allows('integration')
    finally:
        store.db.set_trace_callback(None)
    assert not any('FROM inbox' in stmt or 'FROM deliveries' in stmt for stmt in statements)



@pytest.mark.asyncio
@pytest.mark.parametrize('rejected_at_write', [False, True])
async def test_outbox_distinguishes_write_rejection_from_readback_failure(store, rejected_at_write):
    class Provider:
        def __init__(self):
            self.writes = []
            self.can_confirm = False
            self.reads = 0

        async def send(self, target, part, key, receipt, checkpoint):
            self.writes.append(part.text)
            if rejected_at_write and len(self.writes) == 1:
                raise CortexError('write_rejected', retryable=True, uncertain=False)
            return {'message_id': part.text, 'confirmed': rejected_at_write or part.text == 'second'}

        async def inspect(self, target, part, key, receipt):
            if self.can_confirm and part.text == 'first':
                return {**receipt, 'confirmed': True}
            self.reads += 1
            if receipt.get('message_id') and self.reads == 1:
                raise CortexError('read_unavailable', retryable=True, uncertain=False)
            return None

    s = session(store, 's')
    did = Egress(store).send('s', 'post', s.target,
                             (Part('text', text='first'), Part('text', text='second')))
    provider = Provider()
    delivery = Delivery(store, {'slack': provider})
    assert await delivery.once()
    row = store.delivery(did)
    if rejected_at_write:
        assert row['state'] == 'retrying' and 'readback_only' not in row['error']
        store.db.execute('UPDATE deliveries SET due=0 WHERE delivery_id=?', (did,))
        assert await delivery.once()
        assert provider.writes == ['first', 'first', 'second']
    else:
        guard = row['error']
        assert row['state'] == 'delivery_unknown' and guard['uncertain']
        assert guard['readback_only'] == 'native_write_outcome_unknown'
        assert row['receipts'][0]['receipt']['message_id'] == 'first'
        assert store.retry_delivery(did)
        assert await delivery.once()
        assert provider.writes == ['first']
        assert store.delivery(did)['error']['uncertain_deadline'] == guard['uncertain_deadline']
        provider.can_confirm = True
        assert store.retry_delivery(did)
        assert await delivery.once()
        assert provider.writes == ['first', 'second']
    assert store.delivery(did)['state'] == 'delivered'


@pytest.mark.asyncio
@pytest.mark.parametrize('transition', ['resume', 'stop', 'replace'])
async def test_router_without_health_identity_waits_for_independent_transition(transition):
    import tempfile
    from azimuthd.router.service.daemon import Router, close

    healthy = False
    health_returned = asyncio.Event()
    pid = 1

    async def handler(reader, writer):
        try:
            await reader.readuntil(b'\r\n\r\n')
            if not healthy:
                await reader.read()
                return
            payload = f'{{"pid":{pid}}}'.encode()
            writer.write(b'HTTP/1.1 200 OK\r\nConnection: close\r\n\r\n' + payload)
            await writer.drain()
            health_returned.set()
        except (OSError, asyncio.IncompleteReadError):
            pass
        finally:
            await close(writer)

    async def wait_until(predicate):
        async with asyncio.timeout(4):
            while not predicate():
                await asyncio.sleep(.01)

    with tempfile.TemporaryDirectory(prefix='az-drain-') as temp:
        path = Path(temp) / 'up.sock'
        old = await asyncio.start_unix_server(handler, path=path)
        new = None
        route = Route('test', {'upstream': str(path), 'listen': ['127.0.0.1', 0], 'hold_timeout': 3})
        monitor = request = None
        try:
            await route.suspend()
            assert route.last_identity is None and not route.ready.is_set()
            healthy = True
            monitor = asyncio.create_task(route.monitor())
            request = asyncio.create_task(route.wait_ready())
            await asyncio.wait_for(health_returned.wait(), 4)
            await wait_until(lambda: route.held == 1)
            assert not request.done() and route.recovery_started is None
            if transition == 'resume':
                class Writer:
                    def get_extra_info(self, key):
                        return ('127.0.0.1', 1)
                    def write(self, data): pass
                    async def drain(self): pass

                router = Router(Path(temp) / 'router.json')
                router.routes['test'] = route
                reader = asyncio.StreamReader()
                reader.feed_data(b'{"group":"test"}')
                await router.management(route, b'POST', '/_router/resume', reader,
                                        {b'content-length': b'16'}, Writer())
            else:
                if transition == 'stop':
                    old.close()
                    await old.wait_closed()
                    await wait_until(lambda: route.recovery_started is not None)
                path.unlink()
                pid = 2
                new = await asyncio.start_unix_server(handler, path=path)
            await asyncio.wait_for(request, 4)
            assert route.last_identity == pid and route.state == 'active'
        finally:
            for task in (monitor, request):
                if task:
                    task.cancel()
                    await asyncio.gather(task, return_exceptions=True)
            for server in (old, new):
                if server:
                    server.close()
                    await server.wait_closed()
