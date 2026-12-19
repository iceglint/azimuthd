import asyncio
import json
import os
from pathlib import Path

import httpx
import pytest

from azimuthd.router.service.daemon import Router, body, close, headers


class Backend:
    def __init__(self, path, epoch, receive=None):
        self.path, self.epoch = path, epoch
        self.receive = receive
        self.streams = set(); self.tasks = set(); self.uploading = asyncio.Event()
        self.closed=asyncio.Event()

    async def start(self):
        Path(self.path).unlink(missing_ok=True)
        self.server = await asyncio.start_unix_server(self.accept, path=self.path)
        return self

    async def accept(self, reader, writer):
        self.tasks.add(asyncio.current_task())
        try:
            first, fields, _ = await headers(reader)
            path = first.split()[1]
            if path == b'/stream':
                self.streams.add(writer)
                writer.write(b'HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nTransfer-Encoding: chunked\r\n\r\n')
                data = f'event: snapshot\ndata: {self.epoch}\n\n'.encode()
                writer.write(f'{len(data):x}\r\n'.encode() + data + b'\r\n'); await writer.drain()
                await self.closed.wait()
                return
            count, chunks = 0, []
            async def take(data):
                nonlocal count
                count += len(data); self.uploading.set()
                if path == b'/messages':
                    chunks.append(data)
                await asyncio.sleep(.001)
            await body(reader, fields, take)
            if path == b'/poll': await asyncio.sleep(.2)
            result = {'pid': self.epoch, 'count': count}
            if path == b'/messages':
                result.update(await self.receive(self.epoch, json.loads(b''.join(chunks))))
            data = json.dumps(result).encode()
            writer.write(b'HTTP/1.1 200 OK\r\nContent-Length: ' + str(len(data)).encode() + b'\r\nContent-Type: application/json\r\nConnection: close\r\n\r\n' + data)
            await writer.drain()
        except asyncio.IncompleteReadError as exc:
            if exc.partial:
                raise
        finally:
            await close(writer); self.tasks.discard(asyncio.current_task())

    async def stop(self):
        self.closed.set()
        self.server.close(); await self.server.wait_closed()
        for writer in self.streams: await close(writer)
        # Existing finite HTTP uploads/long polls are allowed to drain.
        if self.tasks: await asyncio.gather(*self.tasks, return_exceptions=True)
        Path(self.path).unlink(missing_ok=True)


async def setup(tmp_path, hold_timeout=2, receive=None):
    backend = await Backend(str(tmp_path/'up.sock'), 1, receive).start()
    path = tmp_path/'router.json'
    path.write_text(json.dumps({'routes': {'message': {'listen': ['127.0.0.1', 0],
        'upstream': str(tmp_path/'up.sock'), 'hold_timeout': hold_timeout}}}))
    router = Router(path); await router.reload()
    port = router.servers['message'].sockets[0].getsockname()[1]
    return router, backend, f'http://127.0.0.1:{port}'


async def shutdown(router, backend):
    await backend.stop()
    for server in router.servers.values(): server.close(); await server.wait_closed()
    for task in tuple(router.tasks): task.cancel()
    await asyncio.gather(*tuple(router.tasks), return_exceptions=True)


@pytest.mark.asyncio
async def test_suspend_drains_upload_and_longpoll_holds_fifo_and_keeps_front_connection(tmp_path):
    router, old, base = await setup(tmp_path)
    new = old
    try:
        async with httpx.AsyncClient(trust_env=False, timeout=5) as client:
            assert (await client.get(base+'/health')).json()['pid'] == 1
            async def chunks():
                for _ in range(64):
                    yield b'x'*65536
                    await asyncio.sleep(.002)
            upload = asyncio.create_task(client.post(base+'/upload', content=chunks(),headers={'Content-Length':str(4*1024*1024)}))
            await old.uploading.wait()
            poll = asyncio.create_task(client.get(base+'/poll'))
            await asyncio.sleep(.03)
            assert (await client.post(base+'/_router/suspend', json={'group': 'message'})).status_code == 200
            waiting = [asyncio.create_task(client.get(base+'/docs')) for _ in range(4)]
            await asyncio.sleep(.1)
            assert not any(task.done() for task in waiting)
            # The upload and poll finish on the old backend, not replayed.
            assert (await upload).json()['count'] == 4*1024*1024
            assert (await poll).json()['pid'] == 1
            await old.stop(); await asyncio.sleep(.15)
            new = await Backend(old.path, 2).start()
            results = await asyncio.gather(*waiting)
            assert [result.json()['pid'] for result in results] == [2]*4
            assert (await client.get(base+'/health')).json()['pid'] == 2
            assert router.health()['routes']['message']['active'] == 0
    finally:
        await shutdown(router, new)


@pytest.mark.asyncio
async def test_sse_one_downstream_connection_receives_heartbeat_then_new_snapshot(tmp_path):
    router, old, base = await setup(tmp_path); new = old
    try:
        async with httpx.AsyncClient(trust_env=False, timeout=5) as client:
            async with client.stream('GET', base+'/stream') as response:
                lines = response.aiter_lines()
                assert await anext(lines) == 'event: snapshot'
                assert await anext(lines) == 'data: 1'
                await client.post(base+'/_router/suspend', json={'group': 'message'})
                # Backend EOF must not become downstream chunk terminator/EOF.
                for writer in old.streams: await close(writer)
                old.server.close(); await old.server.wait_closed()
                await asyncio.sleep(.15)
                new = await Backend(old.path, 2).start()
                observed = []
                async with asyncio.timeout(4):
                    while 'data: 2' not in observed: observed.append(await anext(lines))
                assert ': upstream-reloading' in observed
                assert 'event: snapshot' in observed
    finally:
        await shutdown(router, new)
        for task in tuple(old.tasks): task.cancel()
        await asyncio.gather(*tuple(old.tasks), return_exceptions=True)


@pytest.mark.asyncio
async def test_unplanned_disconnect_waits_and_bad_backend_returns_bounded_504(tmp_path):
    router, old, base = await setup(tmp_path, hold_timeout=.4); new = old
    try:
        async with httpx.AsyncClient(trust_env=False, timeout=3) as client:
            await old.stop()
            pending = asyncio.create_task(client.get(base+'/docs'))
            await asyncio.sleep(.12)
            new = await Backend(old.path, 2).start()
            assert (await pending).json()['pid'] == 2
            await new.stop()
            response = await client.get(base+'/docs')
            assert response.status_code == 504
            assert response.json()['error'] == 'upstream_recovery_timeout'
    finally:
        await shutdown(router, new)


@pytest.mark.asyncio
async def test_control_peer_identity_is_kernel_pid_not_proxy_pid_and_birth(tmp_path):
    from azimuthd.core.host.composition.ledger import Store
    from azimuthd.core.edge.ports.contracts import Session, Target, Part
    from azimuthd.core.edge.http.control_server import Control, request, process_birth
    store = Store(tmp_path/'core.db')
    store.put_session(Session('s', Target('slack', 'C'), str(tmp_path)))
    store.ingest('s', 'input', (Part('text', text='test'),))
    box = store.take_box('s')
    store.db.execute('INSERT INTO workers(session_id,generation,pid,birth,state,updated) VALUES(?,?,?,?,?,?)',
        ('s', 'fixture', os.getpid(), process_birth(os.getpid()), 'running', 0))
    path = tmp_path/'r.json'
    path.write_text(json.dumps({'routes': {'control': {'listen': str(tmp_path/'front.sock'),
        'protocol': 'control', 'upstream': str(tmp_path/'back.sock')}}}))
    control = Control(store, tmp_path/'back.sock', api_base_url='http://test', router_pid_file=tmp_path/'router-pid.json')
    await control.start(); router = Router(path); await router.reload()
    try:
        result = await request(tmp_path/'front.sock', {'session_id': 's', 'task_id': box.turn_id})
        assert store.lease(result['task_token'])['context']['pid'] == os.getpid()
        # A peer frame is never trusted on a direct/ordinary control socket.
        direct = Control(store, tmp_path/'direct.sock', api_base_url='http://test')
        await direct.start()
        try:
            with pytest.raises(PermissionError, match='router_peer_not_configured'):
                await request(tmp_path/'direct.sock', {'_cortex_router_peer': {'pid': 1}})
        finally: await direct.close()
    finally:
        for server in router.servers.values(): server.close(); await server.wait_closed()
        for task in tuple(router.tasks): task.cancel()
        await asyncio.gather(*tuple(router.tasks), return_exceptions=True)
        await control.close(); store.close()


@pytest.mark.asyncio
async def test_sse_unexpected_upstream_eof_reconnects_without_permanent_exclusion(tmp_path):
    router, old, base = await setup(tmp_path, hold_timeout=2)
    new = old
    try:
        async with httpx.AsyncClient(trust_env=False, timeout=5) as client:
            async with client.stream('GET', base + '/stream') as response:
                lines = response.aiter_lines()
                assert await anext(lines) == 'event: snapshot'
                assert await anext(lines) == 'data: 1'
                # Abrupt stop without calling /_router/suspend
                await old.stop()
                new = await Backend(old.path, 2).start()
                observed = []
                async with asyncio.timeout(4):
                    while 'data: 2' not in observed:
                        observed.append(await anext(lines))
                assert ': upstream-reloading' in observed
                assert 'event: snapshot' in observed
                assert 'data: 2' in observed
            assert router.health()['routes']['message']['held'] == 0
    finally:
        await shutdown(router, new)
        for task in tuple(old.tasks): task.cancel()
        await asyncio.gather(*tuple(old.tasks), return_exceptions=True)


@pytest.mark.asyncio
async def test_sse_downstream_disconnect_cleans_up_without_infinite_loop(tmp_path):
    router, backend, base = await setup(tmp_path)
    try:
        client = httpx.AsyncClient(trust_env=False, timeout=5)
        response = await client.send(client.build_request('GET', base + '/stream'), stream=True)
        lines = response.aiter_lines()
        assert await anext(lines) == 'event: snapshot'
        # Downstream disconnects abruptly
        await response.aclose()
        await client.aclose()
        # Allow event loop to process disconnection
        await asyncio.sleep(0.3)
        # Verify route is active and not stuck in held or looped tasks
        health = router.health()
        assert health['routes']['message']['held'] == 0
        assert health['routes']['message']['active'] == 0
    finally:
        await shutdown(router, backend)


async def test_rolling_backend_drain_keeps_messages_and_native_receipts(tmp_path):
    from collections import Counter
    from contextlib import closing

    from azimuthd.core.edge.ports.contracts import Part, Session, Target, TurnResult
    from azimuthd.core.custody.outbox import Delivery, Egress
    from azimuthd.core.host.composition.ledger import Store

    db = tmp_path / 'core.db'
    target = Target('mock', 'local')
    writes = Counter()
    entered, release = asyncio.Event(), asyncio.Event()

    class Terminal:
        async def send(self, _target, part, _key, _receipt, _checkpoint):
            writes[part.text] += 1
            return {'confirmed': True, 'message_id': 'native-' + part.text}

    async def receive(epoch, message):
        if epoch == 1:
            entered.set()
            await release.wait()
        key = message['id']
        with closing(Store(db)) as store:
            store.put_session(Session(key, target, str(tmp_path)))
            item = store.ingest(key, key, (Part('text', text=message['text']),))
            box = store.take_box(key)
            assert [entry.item_id for entry in box.items] == [item]
            store.consumed(box.turn_id, (item,))
            delivery = Egress(store).finish(box.turn_id, TurnResult(box.items[0].parts))
            assert await Delivery(store, {'mock': Terminal()}).once()
            receipt = store.delivery(delivery)['receipts'][0]['receipt']
            return {'item': item, 'delivery': delivery, 'receipt': receipt}

    router, old, base = await setup(tmp_path, receive=receive)
    new = old
    jobs = []
    try:
        async with httpx.AsyncClient(trust_env=False, timeout=6) as client:
            async def submit(index):
                response = await client.post(base + '/messages', json={'id': f'msg-{index}', 'text': f'body-{index}'})
                response.raise_for_status()
                return response.json()

            jobs.append(asyncio.create_task(submit(0)))
            await asyncio.wait_for(entered.wait(), 3)
            assert (await client.post(base + '/_router/suspend', json={'group': 'message'})).status_code == 200
            jobs.extend(asyncio.create_task(submit(index)) for index in range(1, 5))
            async with asyncio.timeout(3):
                while router.health()['routes']['message']['held'] == 0:
                    await asyncio.sleep(.01)
            assert not any(job.done() for job in jobs)
            release.set()
            assert (await jobs[0])['pid'] == 1
            await old.stop()
            new = await Backend(old.path, 2, receive).start()
            results = await asyncio.gather(*jobs)
            assert [r['pid'] for r in results] == [1, 2, 2, 2, 2]

        with closing(Store(db)) as store:
            assert store.db.execute('SELECT count(*) FROM inbox').fetchone()[0] == len(results)
            assert store.db.execute('SELECT count(*) FROM deliveries').fetchone()[0] == len(results)
            for index, r in enumerate(results):
                row = store.db.execute('SELECT state,source_key FROM inbox WHERE item_id=?', (r['item'],)).fetchone()
                assert tuple(row) == ('completed', f'msg-{index}')
                delivery = store.delivery(r['delivery'])
                assert delivery['state'] == 'delivered'
                assert delivery['receipts'][0]['receipt'] == r['receipt']
                assert r['receipt']['message_id'] == f'native-body-{index}'
            assert writes == Counter({f'body-{i}': 1 for i in range(len(results))})
    finally:
        release.set()
        for job in jobs:
            if not job.done():
                job.cancel()
        await asyncio.gather(*jobs, return_exceptions=True)
        await shutdown(router, new)
