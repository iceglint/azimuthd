"""Run the same contracts through the installed launcher with either backend."""
import asyncio
from contextlib import asynccontextmanager, closing
import json
import os
from pathlib import Path
import sys
import tempfile
import time

from aiohttp import web
import httpx
import pytest

from azimuthd.core.edge.http.control_server import Control
from azimuthd.core.edge.ports.contracts import Part, Session, Target
from azimuthd.core.edge.ports.control import process_birth, request
from azimuthd.core.host.composition.ledger import Store
from azimuthd.tools.process.native_runtime import runtime_path


@pytest.fixture
def root():
    with tempfile.TemporaryDirectory(prefix="router-") as directory:
        yield Path(directory)


@asynccontextmanager
async def router(root, routes, **extra):
    config = root / "router.json"
    config.write_text(json.dumps(dict(routes=routes, **extra)))
    native = runtime_path("router")
    proc = await asyncio.create_subprocess_exec(
        sys.executable, "-m", "azimuthd.router.service.daemon", "--config", config,
    )
    try:
        pid_file = root / "router-pid.json"
        async with asyncio.timeout(10):
            while not pid_file.exists():
                assert proc.returncode is None
                await asyncio.sleep(.01)
        assert json.loads(pid_file.read_text()) == {"pid": proc.pid, "birth": process_birth(proc.pid)}
        assert pid_file.stat().st_mode & 0o777 == 0o600
        if native:
            assert Path(f"/proc/{proc.pid}/exe").samefile(native)
        yield proc.pid
    finally:
        if proc.returncode is None:
            proc.terminate()
        await asyncio.wait_for(proc.wait(), 5)


@asynccontextmanager
async def endpoint(path, serve):
    app = web.Application()
    app.router.add_route("*", "/{path:.*}", serve)
    runner = web.AppRunner(app)
    await runner.setup()
    try:
        site = web.UnixSite(runner, str(path))
        await site.start()
        yield site
    finally:
        await runner.cleanup()


@asynccontextmanager
async def backend(path, epoch, uploading=None, stream_end=None):
    async def serve(req):
        if req.path == "/stream":
            reply = web.StreamResponse(headers={"Content-Type": "text/event-stream"})
            await reply.prepare(req)
            await reply.write(f"data: {epoch}\n\n".encode())
            await stream_end.wait()
            return reply
        total = 0
        async for chunk in req.content.iter_any():
            total += len(chunk)
            if uploading:
                uploading.set()
        return web.json_response({"pid": epoch, "size": total})

    async with endpoint(path, serve) as site:
        try:
            yield site
        finally:
            if stream_end:
                stream_end.set()


def local(path):
    return httpx.AsyncClient(transport=httpx.AsyncHTTPTransport(uds=str(path)),
                             base_url="http://localhost", timeout=5)


def report_rss(pid):
    values = Path(f"/proc/{pid}/status").read_text().splitlines()
    rss = next(int(line.split()[1]) for line in values if line.startswith("VmRSS:"))
    print(f"router RSS={rss} KiB")
    if runtime_path("router"):
        assert rss <= 15 * 1024


async def test_cutover_during_chunked_upload_and_sse(root, unused_tcp_port):
    upstream = root / "up"
    started, release, eof = asyncio.Event(), asyncio.Event(), asyncio.Event()
    route = {"listen": ["127.0.0.1", unused_tcp_port], "hold_timeout": .6,
             "upstream": str(upstream)}

    async def content():
        yield b"x" * 65536
        await release.wait()
        for _ in range(63):
            yield b"y" * 65536

    base = f"http://127.0.0.1:{unused_tcp_port}"
    async with router(root, {"message": route}) as pid, httpx.AsyncClient(
        base_url=base, trust_env=False, timeout=5
    ) as client, backend(upstream, 1, started, eof) as old:
        start = time.monotonic()
        async with client.stream("GET", "/stream") as stream:
            lines = stream.aiter_lines()
            assert await anext(lines) == "data: 1"
            print(f"first event={(time.monotonic() - start)*1000:.1f} ms")
            upload = asyncio.create_task(client.post("/upload", content=content()))
            try:
                await asyncio.wait_for(started.wait(), 4)
                group = {"group": "message"}
                status = await client.post("/_router/suspend", json=group)
                assert status.json()["routes"]["message"]["state"] == "suspended"
                queued = [asyncio.create_task(client.get("/next")) for _ in range(8)]
                await asyncio.sleep(.8)  # Old health is still 200 even past hold_timeout.
                assert not any(job.done() for job in queued)
                report_rss(pid)
            finally:
                release.set()
            assert (await upload).json() == {"pid": 1, "size": 4 * 1024**2}
            start = time.monotonic()
            await old.stop()
            eof.set()
            assert (await anext(lines)) == ""
            assert await anext(lines) == ": upstream-reloading"
            async with backend(upstream, 2, stream_end=asyncio.Event()):
                assert (await client.post("/_router/resume", json=group)).status_code == 200
                assert [r.json()["pid"] for r in await asyncio.gather(*queued)] == [2] * 8
                seen = []
                async with asyncio.timeout(4):
                    while "data: 2" not in seen:
                        seen.append(await anext(lines))
                print(f"8 requests and SSE cutover={(time.monotonic() - start)*1000:.1f} ms")
                report_rss(pid)


async def test_management_rotation_and_reload(root):
    token = root / "token"
    token.write_text("one\n")
    token.chmod(0o600)
    routes = {
        "data": {"listen": str(root / "front"), "upstream": str(root / "up")},
        "admin": {"protocol": "management", "listen": str(root / "admin")},
    }
    cfg = dict(admin_token_file=str(token))
    async with router(root, routes, **cfg), local(root / "front") as front, local(root / "admin") as admin:
        reload = "/_router/reload"
        headers = {"X-Cortex-Admin": "one"}
        assert (await front.post(reload, headers=headers)).status_code == 403
        assert (await admin.post(reload)).status_code == 403
        assert (await admin.get("/upstream")).status_code == 404
        token.chmod(0o644)
        assert (await admin.post(reload, headers=headers)).status_code == 403
        token.chmod(0o600)
        token.write_text("two")
        assert (await admin.post(reload, headers=headers)).status_code == 403
        headers["X-Cortex-Admin"] = "two"
        huge = await admin.post(reload, content=b"x" * 65537, headers=headers)
        assert huge.status_code == 413 and huge.json()["error"] == "router_invalid_control_body"
        headers["X-Azimuth-Admin"] = "one"
        assert (await admin.post(reload, headers=headers)).status_code == 403
        headers = {"X-Azimuth-Admin": "two"}
        routes["data"]["upstream"] = str(root / "next")
        (root / "router.json").write_text(json.dumps(dict(routes=routes, **cfg)))
        response = await admin.post(reload, headers=headers)
        assert response.json()["routes"]["data"]["upstream"] == str(root / "next")
        async with backend(root / "next", 2):
            assert (await front.get("/health")).json()["pid"] == 2
            routes["renamed"] = routes.pop("data")
            (root / "router.json").write_text(json.dumps(dict(routes=routes, **cfg)))
            result = await admin.post(reload, headers=headers)
            assert list(result.json()["routes"]) == ["renamed"]
            async with local(root / "front") as fresh:
                assert (await fresh.get("/health")).json()["pid"] == 2


async def test_rename_keeps_upload_and_barrier_on_both_connections(root):
    front, up = root / "front", root / "up"
    route = {"listen": str(front), "upstream": str(up), "group": "fixed"}
    group = {"group": "fixed"}
    started, finish = asyncio.Event(), asyncio.Event()

    async def upload():
        yield b"first"
        await finish.wait()
        yield b"last"

    async with router(root, {"old": route}), local(front) as admin, local(front) as keep, \
            local(front) as fresh, backend(up, 1, started) as old:
        previous = await keep.get("/before")
        connection = previous.extensions["network_stream"]
        pending = asyncio.create_task(admin.post("/upload", content=upload()))
        queued = []
        try:
            await asyncio.wait_for(started.wait(), 3)
            assert (await admin.post("/_router/suspend", json=group)).is_success
            (root / "router.json").write_text(json.dumps({"routes": {"new": route}}))
            status = (await admin.post("/_router/reload")).json()["routes"]
            print("rename:", status)
            assert list(status) == ["new"]
            assert status["new"]["state"] == "suspended" and status["new"]["active"] == 1
            queued = [asyncio.create_task(client.get("/pending")) for client in (keep, fresh)]
            async with asyncio.timeout(3):
                while (await admin.get("/_router/health")).json()["routes"]["new"]["held"] != 2:
                    assert not any(q.done() for q in queued)
                    await asyncio.sleep(.02)
            finish.set()
            assert (await pending).json() == {"pid": 1, "size": 9}
            await old.stop()
            async with backend(up, 2):
                a, b = await asyncio.gather(*queued)
                assert a.extensions["network_stream"] is connection
                assert a.json()["pid"] == b.json()["pid"] == 2
        finally:
            finish.set()
            for job in queued:
                job.cancel()
            await asyncio.gather(pending, *queued, return_exceptions=True)


async def test_pid_disappearing_on_same_socket_is_not_replacement(root):
    front, up = root / "front", root / "up"
    spec = {"listen": str(front), "upstream": str(up)}
    health, observed = {"pid": 7}, asyncio.Event()

    async def serve(req):
        if req.path == "/health" and not health:
            observed.set()
        return web.json_response(health if req.path == "/health" else {"pid": 7})

    async with endpoint(up, serve), router(root, {"data": spec}), local(front) as client:
        group = {"group": "data"}
        await client.post("/_router/suspend", json=group)
        health.clear()
        waiting = asyncio.create_task(client.get("/pending"))
        try:
            await asyncio.wait_for(observed.wait(), 3)
            await asyncio.sleep(.15)
            state = (await client.get("/_router/health")).json()["routes"]["data"]
            print("missing pid:", state)
            assert state["state"] == "suspended" and not waiting.done()
        finally:
            await client.post("/_router/resume", json=group)
            assert (await waiting).json()["pid"] == 7


async def test_auto_release_requires_new_identity_and_recovery_is_bounded(root):
    up = root / "up"
    route = {"listen": str(root / "front"), "hold_timeout": .5, "upstream": str(up)}
    async with router(root, {"message": route}), local(root / "front") as client:
        async with backend(up, 7):
            await client.post("/_router/suspend", json={"group": "message"})
            waiting = asyncio.create_task(client.get("/docs"))
        async with backend(up, 7):
            await asyncio.sleep(.22)
            assert not waiting.done()
        async with backend(up, 8):
            assert (await waiting).json()["pid"] == 8
        start = time.monotonic()
        timeout = await client.get("/docs")
        assert timeout.status_code == 504
        assert timeout.json()["error"] == "upstream_recovery_timeout"
        print(f"hold_timeout=.5, 504 after {time.monotonic()-start:.3f}s")
        async with backend(up, 9):
            async with asyncio.timeout(3):
                while (await client.get("/_router/health")).json()["routes"]["message"]["state"] != "active":
                    await asyncio.sleep(.03)
            assert (await client.get("/docs")).json()["pid"] == 9


async def test_control_registers_real_worker_not_router(root):
    front, back = root / "front", root / "back"
    spec = {"protocol": "control", "listen": str(front), "upstream": str(back)}
    with closing(Store(root / "db")) as store:
        store.put_session(Session("s", Target("mock", "local"), str(root)))
        store.ingest("s", "id", (Part("text", text="register"),))
        box = store.take_box("s")
        pid = os.getpid()
        store.db.execute("INSERT INTO workers(session_id,generation,pid,birth,state,updated) VALUES(?,?,?,?,?,?)",
                         ("s", "generation", pid, process_birth(pid), "running", 0))
        control = Control(store, back, api_base_url="http://localhost", router_pid_file=root / "router-pid.json")
        try:
            async with router(root, {"control": spec}):
                assert front.stat().st_mode & 0o777 == 0o600
                pending = asyncio.create_task(request(front, {"session_id": "s", "task_id": box.turn_id}))
                await asyncio.sleep(.15)
                assert not pending.done()
                await control.start()
                reply = await asyncio.wait_for(pending, 4)
                assert store.lease(reply["task_token"])["context"]["pid"] == pid
                with pytest.raises(PermissionError, match="router_peer_identity_mismatch"):
                    await request(back, {"_cortex_router_peer": {"pid": pid}})
        finally:
            await control.close()


async def test_live_health_socket_cannot_reset_missing_data_deadline(root):
    route = {"listen": str(root / "front"), "hold_timeout": .3,
             "upstream": str(root / "absent"), "health_socket": str(root / "health")}
    async with backend(root / "health", 1), router(root, {"message": route}), local(root / "front") as client:
        reply = await client.get("/unavailable", timeout=2)
        assert reply.status_code == 504
        assert reply.json()["error"] == "upstream_recovery_timeout"
        async with backend(root / "absent", 1):
            async with asyncio.timeout(3):
                while (await client.get("/_router/health")).json()["routes"]["message"]["state"] != "active":
                    await asyncio.sleep(.03)
            assert (await client.get("/health")).json()["pid"] == 1


async def test_sse_without_suspend_disconnect_releases_upstream(root):
    path = root / "up"
    route = {"listen": str(root / "front"), "upstream": str(path), "hold_timeout": 2}
    eof, released = asyncio.Event(), asyncio.Event()

    async def replacement(reader, writer):
        try:
            head = await reader.readuntil(b"\r\n\r\n")
            if head.startswith(b"GET /health "):
                writer.write(b'HTTP/1.1 200 OK\r\nContent-Length: 9\r\n\r\n{"pid":2}')
            else:
                writer.write(b"HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\n"
                             b"Transfer-Encoding: chunked\r\n\r\n9\r\ndata: 2\n\n\r\n")
                await writer.drain()
                await reader.read()
                released.set()
        except asyncio.IncompleteReadError:
            pass
        finally:
            writer.close()

    async with router(root, {"message": route}), local(root / "front") as client, backend(
        path, 1, stream_end=eof
    ) as old:
        async with client.stream("GET", "/stream") as stream:
            lines = stream.aiter_lines()
            assert await anext(lines) == "data: 1"
            await old.stop()
            eof.set()
            path.unlink(missing_ok=True)
            async with await asyncio.start_unix_server(replacement, path):
                async with asyncio.timeout(4):
                    while await anext(lines) != "data: 2":
                        pass
                await stream.aclose()
                await asyncio.wait_for(released.wait(), 3)
        state = (await client.get("/_router/health")).json()["routes"]["message"]
        assert state["held"] == state["active"] == 0


@pytest.mark.parametrize("outcome", ["slow_success", "persistent_eof"])
async def test_keyed_retry_and_chunked_health(root, outcome):
    path = root / "up"
    spec = {"listen": str(root / "front"), "upstream": str(path), "hold_timeout": .6}
    calls = []

    async def serve(req):
        if req.path == "/health":
            reply = web.StreamResponse()
            await reply.prepare(req)
            await reply.write(b'{"pid":')
            await reply.write(b'1}')
            return reply
        calls.append(await req.json())
        if outcome == "persistent_eof" or len(calls) == 1:
            transport = req.transport
            await asyncio.sleep(.02)
            transport.abort()
        else:
            await asyncio.sleep(.8)  # Already admitted; not part of the retry wait.
        return web.json_response(calls[-1])

    app = web.Application()
    app.router.add_route("*", "/{path:.*}", serve)
    runner = web.AppRunner(app)
    await runner.setup()
    try:
        await web.UnixSite(runner, str(path)).start()
        async with router(root, {"message": spec}), local(root / "front") as client:
            data = {"request_key": "request-1", "text": "任务"}
            start = time.monotonic()
            try:
                reply = await client.post("/submit", json=data, timeout=3)
            finally:
                print(f"{outcome}: {len(calls)} attempts in {time.monotonic()-start:.3f}s")
            if outcome == "persistent_eof":
                assert reply.status_code == 504
                assert reply.json()["error"] == "upstream_recovery_timeout"
                assert len(calls) > 1 and all(item == data for item in calls)
            else:
                assert reply.json() == data
                assert calls == [data, data]
    finally:
        await runner.cleanup()


async def test_resume_unhealthy_but_listening_starts_recovery_clock(root):
    spec = {"listen": str(root / "front"), "upstream": str(root / "up"),
            "health_socket": str(root / "missing"), "hold_timeout": .3}
    async with backend(root / "up", 1), router(root, {"message": spec}), local(root / "front") as client:
        group = {"group": "message"}
        assert (await client.post("/_router/suspend", json=group)).status_code == 200
        waiting = asyncio.create_task(client.get("/pending", timeout=3))
        await asyncio.sleep(.45)
        assert not waiting.done()
        start = time.monotonic()
        assert (await client.post("/_router/resume", json=group)).status_code == 200
        reply = await waiting
        print(f"unhealthy resume: {reply.status_code} after {time.monotonic()-start:.3f}s")
        assert reply.status_code == 504
        assert reply.json()["error"] == "upstream_recovery_timeout"


async def test_sse_outlives_recovery_timeout_and_header_eof_in_one_response(root):
    front, up = root / "front", root / "up"
    route = {"listen": str(front), "upstream": str(up), "hold_timeout": .35}
    eof = asyncio.Event()
    calls = 0

    async def replacement(req):
        nonlocal calls
        if req.path == "/health":
            return web.json_response({"pid": 2})
        calls += 1
        if calls == 1:
            req.transport.abort()
        if calls == 2:
            return web.Response(body=b"data: 2\n\n", content_type="text/event-stream")
        return web.Response(status=204)

    async with router(root, {"data": route}), local(front) as client, backend(up, 1, stream_end=eof) as old:
        async with client.stream("GET", "/stream") as stream:
            lines = stream.aiter_lines()
            assert await anext(lines) == "data: 1"
            await client.post("/_router/suspend", json={"group": "data"})
            await old.stop()
            eof.set()
            start = time.monotonic()
            assert (await client.get("/new", timeout=3)).status_code == 504
            print(f"new admission expired in {time.monotonic() - start:.3f}s")
            async with endpoint(up, replacement), asyncio.timeout(4):
                tail = [line async for line in lines]
            print("one response:", tail, "reconnects:", calls)
            assert calls == 3 and tail.count(": upstream-reloading") >= 2
            assert [line for line in tail if line and not line.startswith(":")] == ["data: 2"]


async def test_sse_discards_only_unfinished_event_before_reconnect(root):
    front, up = root / "front", root / "up"
    route = {"listen": str(front), "upstream": str(up)}
    calls = []
    payload = {"request_key": "subscription", "name": "进度"}

    async def serve(req):
        if req.path == "/health":
            return web.json_response({"pid": 1})
        calls.append(await req.json())
        if len(calls) == 1:
            response = web.StreamResponse(headers={"Content-Type": "text/event-stream"})
            await response.prepare(req)
            for part in (b"data: A\r", b"\n\r", b"\ndata: B\r\rdata: abc"):
                await response.write(part)
            return response
        if len(calls) == 2:
            return web.Response(body=b"data: C\n\n", content_type="text/event-stream")
        return web.Response(status=204)

    async with router(root, {"data": route}), local(front) as client, endpoint(up, serve), asyncio.timeout(4):
        async with client.stream("POST", "/stream", json=payload) as stream:
            lines = stream.aiter_lines()
            for expected in ("data: A", "", "data: B", "", ": upstream-reloading"):
                assert await anext(lines) == expected
            assert [line async for line in lines if line.startswith("data:")] == ["data: C"]
        assert calls == [payload] * 3


async def test_post_sse_without_key_executes_once(root):
    front, up = root / "front", root / "up"
    route = {"listen": str(front), "upstream": str(up)}
    calls = []

    async def serve(req):
        if req.path == "/health":
            return web.json_response({"pid": 1})
        calls.append(req.method)
        if len(calls) > 1:
            return web.Response(status=204)
        return web.Response(body=b"data: once\n\n", content_type="text/event-stream")

    async with router(root, {"data": route}), local(front) as client, endpoint(up, serve):
        reply = await client.post("/action")
        print("unkeyed SSE:", calls)
        assert calls == ["POST"] and reply.content == b"data: once\n\n"


async def test_sse_event_precedes_end_of_its_http_chunk(root):
    path = root / "up"
    spec = {"listen": str(root / "front"), "upstream": str(path)}
    release = asyncio.Event()

    async def serve(reader, writer):
        try:
            await reader.readuntil(b"\r\n\r\n")
            writer.write(b"HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\n"
                         b"Transfer-Encoding: chunked\r\n\r\n12\r\ndata: 1\n\n")
            await writer.drain()
            await release.wait()
            writer.write(b"data: 2\n\n\r\n")
            await writer.drain()
            await reader.read()
        except (ConnectionError, asyncio.IncompleteReadError):
            pass
        finally:
            writer.close()

    async with await asyncio.start_unix_server(serve, path), router(root, {"message": spec}), local(root / "front") as client:
        async with client.stream("GET", "/stream") as stream:
            lines = stream.aiter_lines()
            try:
                async with asyncio.timeout(2):
                    assert await anext(lines) == "data: 1"
                    assert await anext(lines) == ""
            finally:
                release.set()
            assert await anext(lines) == "data: 2"
