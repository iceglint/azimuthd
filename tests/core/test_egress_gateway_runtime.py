"""Exercise either selected gateway over real sockets, with no public traffic."""

import asyncio
from contextlib import AsyncExitStack, asynccontextmanager
from pathlib import Path
import shutil
import socket
import sys
import tempfile

import pytest

from azimuthd.core.authority.grant import GrantContext, Principal, compile_grant
from azimuthd.core.exposure.profile import compile_profile
from azimuthd.core.isolation.egress_gateway import WorkspaceFilterGateway


@asynccontextmanager
async def running(*, uds=None, **kwargs):
    gateway = WorkspaceFilterGateway(**kwargs)
    await gateway.start(uds=uds)
    try:
        yield uds or gateway.port
    finally:
        await gateway.close()


async def exchange(endpoint, request):
    if isinstance(endpoint, Path):
        reader, writer = await asyncio.open_unix_connection(endpoint)
    else:
        reader, writer = await asyncio.open_connection("127.0.0.1", endpoint)
    try:
        writer.write(request)
        return await asyncio.wait_for(reader.read(), 5)
    finally:
        writer.close()
        await writer.wait_closed()


def workspace_grant(**facts):
    return compile_grant(Principal("test:member"), "test:room", "semi_public", GrantContext(**facts))


@pytest.fixture
def service_grant():
    # The route table includes unpublished children. A data grant has no URL.
    grant = workspace_grant(
        service_mounts={"notes", "notes:admin", "files", "files:admin", "data"},
        public_mounts={"notes", "files", "data"},
        service_routes={"notes": "v1", "notes:admin": "v1/admin",
                        "files": "files", "files:admin": "files/admin"},
    )
    assert grant.services == {"notes", "files", "data"}
    return grant


async def test_native_ingress_callback_checks_path_even_without_live_lease(service_grant):
    ingress = ("127.0.0.1", 8080)
    results = iter([True, False])

    def current():
        return next(results)

    async def request(check, path):
        reader, writer = await asyncio.open_unix_connection(check)
        try:
            writer.write(path)
            writer.write_eof()
            return await asyncio.wait_for(reader.read(), 2)
        finally:
            writer.close()
            await writer.wait_closed()

    async with AsyncExitStack() as stack:
        gateway = WorkspaceFilterGateway(profile=service_grant, ingress_is_current=current)
        assert await gateway._native_callbacks(stack) == (None, None)

        gateway = WorkspaceFilterGateway(profile=service_grant, ingress=ingress)
        dns, static = await gateway._native_callbacks(stack)
        assert dns is None and Path(static).is_socket()
        assert await request(static, b"/v1/note") == b"1"
        assert await request(static, b"/v1/%61dmin") == b"0"

        gateway = WorkspaceFilterGateway(
            profile=service_grant, ingress=ingress, ingress_is_current=current, resolver=socket.getaddrinfo
        )
        dns, check = await gateway._native_callbacks(stack)
        assert check not in (static, dns) and Path(dns).is_socket()
        assert Path(check).is_absolute() and Path(check).parent.stat().st_mode & 0o077 == 0
        assert await request(check, b"/data") == b"0"
        assert await request(check, b"/v1/note") == b"1"
        assert await request(check, b"/v1/note") == b"0"
    assert not any(Path(p).exists() for p in (static, check, dns))


@pytest.mark.parametrize("uds", [False, True], ids=["tcp", "uds"])
async def test_ingress_uses_grant_routes_and_checks_each_request(uds, service_grant):
    received = []
    current = True

    def check():
        if current is None:
            raise PermissionError("lease missing")
        return current

    async def service(reader, writer):
        try:
            received.append((await reader.readuntil(b"\r\n\r\n")).splitlines()[0])
            writer.write(b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\n\r\nok")
            await writer.drain()
        finally:
            writer.close()

    with tempfile.TemporaryDirectory() as directory:
        async with (
            await asyncio.start_server(service, "127.0.0.1", 0) as server,
            running(profile=service_grant, ingress=server.sockets[0].getsockname(),
                    ingress_is_current=check, self_ips=frozenset(),
                    uds=Path(directory) / "gateway" if uds else None) as endpoint,
        ):
            origin = f"http://127.0.0.1:{server.sockets[0].getsockname()[1]}"

            async def get(path):
                return await exchange(endpoint, f"GET {path} HTTP/1.1\r\nHost: x\r\n\r\n".encode())

            assert (await get("/v1/note?q=a")).endswith(b"ok")
            assert (await get(origin + "/files/ok")).endswith(b"ok")
            for path in ("/notes", "/data", "/v1/admin", "/files/admin/item",
                         "/files/%61dmin/item", "/files//item", "/files/%252e%252e/other"):
                assert (await get(path)).startswith(b"HTTP/1.1 404"), path
            current = False
            assert (await get("/v1/note?q=a")).startswith(b"HTTP/1.1 404")
            current = None
            assert (await get(origin + "/files/ok")).startswith(b"HTTP/1.1 404")
    assert received == [b"GET /v1/note?q=a HTTP/1.1", b"GET /files/ok HTTP/1.1"]


@pytest.mark.parametrize("public", ["93.184.216.34", "2606:4700:4700::1111"])
@pytest.mark.parametrize("use_grant", [False, True])
async def test_rebinding_across_requests_and_proxy_authority(public, use_grant):
    lookups = []
    requests = []

    def resolve(host, port, **kwargs):
        lookups.append(host)
        ip = public if len(lookups) == 1 else "127.0.0.1"
        family = socket.AF_INET6 if ":" in ip else socket.AF_INET
        return [(family, socket.SOCK_STREAM, 6, "", (ip, port))]

    async def proxy(reader, writer):
        try:
            requests.append(await reader.readuntil(b"\r\n\r\n"))
            writer.write(b"HTTP/1.1 200 OK\r\n\r\n")
            requests.append(await reader.readuntil(b"\r\n\r\n"))
            writer.write(b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\n\r\nok")
            await writer.drain()
        finally:
            writer.close()

    async with (
        await asyncio.start_server(proxy, "127.0.0.1", 0) as upstream,
        running(
            upstream_proxy=upstream.sockets[0].getsockname(),
            profile=workspace_grant() if use_grant else None,
            # An explicit option cannot loosen the signed network scope.
            upstream_enforces_public_dns=use_grant,
            resolver=resolve,
            self_ips=frozenset(),
        ) as port,
    ):
        request = b"GET http://rebind.example/data HTTP/1.1\r\nHost: x\r\n\r\n"
        assert (await exchange(port, request)).endswith(b"ok")
        assert (await exchange(port, request)).startswith(b"HTTP/1.1 403")
    assert lookups == ["rebind.example"] * 2
    connect, origin = requests
    address = f"[{public}]" if ":" in public else public
    assert connect.startswith(f"CONNECT {address}:80 HTTP/1.1\r\n".encode())
    assert b"\r\nhost: rebind.example\r\n" in origin.lower()


async def test_fixed_ip_rejects_mixed_synthetic_answer():
    attempts = []

    def resolve(host, port, **kwargs):
        return [
            (socket.AF_INET, socket.SOCK_STREAM, 6, "", ("93.184.216.34", port)),
            (socket.AF_INET6, socket.SOCK_STREAM, 6, "", ("2001::1", port, 0, 0)),
        ]

    async def proxy(reader, writer):
        attempts.append(await reader.readuntil(b"\r\n\r\n"))
        writer.write(b"HTTP/1.1 200 OK\r\n\r\n")
        await writer.drain()
        writer.close()

    async with (
        await asyncio.start_server(proxy, "127.0.0.1", 0) as upstream,
        running(upstream_proxy=upstream.sockets[0].getsockname(),
                upstream_enforces_public_dns=False, resolver=resolve) as port,
    ):
        response = await exchange(port, b"CONNECT mixed.example:443 HTTP/1.1\r\nHost: x\r\n\r\n")
        assert not attempts
        assert response.startswith(b"HTTP/1.1 403")


@pytest.mark.parametrize("source", ["profile", "browser", "grant"])
async def test_trusted_proxy_skips_local_dns_but_direct_requires_validation(source):
    lookups = []
    attempts = []

    def resolve(host, port, **kwargs):
        lookups.append(host)
        if host == "missing.cn":
            raise socket.gaierror("offline")
        return [(socket.AF_INET, socket.SOCK_STREAM, 6, "", ("127.0.0.1", port))]

    async def proxy(reader, writer):
        try:
            head = await reader.readuntil(b"\r\n\r\n")
            attempts.append(head.splitlines()[0])
            if b"refused.example" in head:
                writer.write(b"HTTP/1.1 502 Bad Gateway\r\nContent-Length: 0\r\n\r\n")
            else:
                writer.write(b"HTTP/1.1 200 OK\r\n\r\n")
                await reader.readuntil(b"\r\n\r\n")
                writer.write(b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\n\r\nok")
            await writer.drain()
        finally:
            writer.close()

    options = {}
    if source == "profile":
        options.update(profile=compile_profile("semi_public"), upstream_enforces_public_dns=True)
    elif source == "grant":
        options.update(profile=workspace_grant(upstream_enforces_public_dns=True))
    async with (
        await asyncio.start_server(proxy, "127.0.0.1", 0) as server,
        running(
            upstream_proxy=server.sockets[0].getsockname(),
            resolver=resolve,
            self_ips=frozenset(),
            **options,
        ) as port,
    ):
        expected = []
        for host in ("overseas.example", "missing.cn", "poison.cn", "refused.example"):
            request = f"GET http://{host}/data HTTP/1.1\r\nHost: x\r\n\r\n".encode()
            response = await exchange(port, request)
            if host == "refused.example":
                assert response.startswith(b"HTTP/1.1 403")
            else:
                assert response.endswith(b"ok")
            expected.append(f"CONNECT {host}:80 HTTP/1.1".encode())
    assert attempts == expected
    assert lookups == ["missing.cn", "poison.cn", "refused.example"]


@pytest.mark.parametrize("remote_dns", [False, True])
async def test_concurrent_guard_and_framing(remote_dns):
    received = []

    async def sink(reader, writer):
        received.append(await reader.read(4096))
        writer.close()

    async with (
        await asyncio.start_server(sink, "127.0.0.1", 0) as server,
        running(
            self_ips=frozenset({"93.184.216.35", "2606:4700:4700::1111"}),
            allowed_local_endpoints=frozenset({server.sockets[0].getsockname()}),
            upstream_enforces_public_dns=remote_dns,
            upstream_proxy=server.sockets[0].getsockname(),
        ) as port,
    ):
        denied = [
            "127.0.0.1",
            "[::1]",
            "[::ffff:127.0.0.1]",
            "[::ffff:93.184.216.35]",
            "10.0.0.1",
            "172.16.0.1",
            "192.168.0.1",
            "169.254.169.254",
            "100.100.100.200",
            "93.184.216.35",
            "[2606:4700:4700::1111]",
            "[fe80::1]",
            "[fc00::1]",
            "[2002:7f00:1::1]",
            "[2001::1]",
            "localhost",
            "sub.localhost",
            "printer.local",
            "foo.internal",
            "router.home.arpa",
            "127.1",
            "0x7f000001",
        ]
        replies = await asyncio.gather(
            *(
                exchange(
                    port, f"{method} {target} HTTP/1.1\r\nHost: x\r\n\r\n".encode()
                )
                for host in denied
                for method, target in [
                    ("CONNECT", host + ":443"),
                    ("GET", f"http://{host}/"),
                ]
            )
        )
        assert all(r.startswith(b"HTTP/1.1 403") for r in replies)
        local = f"127.0.0.1:{server.sockets[0].getsockname()[1]}".encode()
        for headers in [
            b"Content-Length: 4\r\nTransfer-Encoding: chunked",
            b"Transfer-Encoding: chunked\r\nContent-Length: 4",
            b"Content-Length: 0\r\nContent-Length: 9",
            b"Host: duplicate",
        ]:
            request = b"POST http://" + local + b"/ HTTP/1.1\r\nHost: x\r\n" + headers
            assert (await exchange(port, request + b"\r\n\r\n0\r\n\r\n")).startswith(
                b"HTTP/1.1 400"
            )
        assert not received


async def test_uds_tunnel_early_bytes_and_half_close():
    async def echo(reader, writer):
        writer.write((await reader.read())[::-1])
        await writer.drain()
        writer.close()

    async with await asyncio.start_server(echo, "127.0.0.1", 0) as server:
        endpoint = server.sockets[0].getsockname()
        gateway = WorkspaceFilterGateway(
            allowed_local_endpoints=frozenset({endpoint}), self_ips=frozenset()
        )
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "gateway"
            await gateway.start(uds=path)
            try:
                assert path.stat().st_mode & 0o777 == 0o600
                reader, writer = await asyncio.open_unix_connection(path)
                payload = bytes(range(256)) * 1024
                writer.write(
                    f"CONNECT 127.0.0.1:{endpoint[1]} HTTP/1.1\r\nHost: x\r\n\r\n".encode()
                    + payload
                )
                await writer.drain()
                writer.write_eof()
                assert (await reader.readuntil(b"\r\n\r\n")).startswith(b"HTTP/1.1 200")
                assert await asyncio.wait_for(reader.read(), 5) == payload[::-1]
                writer.close()
                await writer.wait_closed()
            finally:
                await gateway.close()
            assert not path.exists()


async def test_gateway_shutdown_closes_active_tunnel():
    closed = asyncio.Event()

    async def hold(reader, writer):
        try:
            assert await reader.read() == b""
        finally:
            writer.close()
            closed.set()

    async with await asyncio.start_server(hold, "127.0.0.1", 0) as server:
        endpoint = server.sockets[0].getsockname()
        async with running(api_endpoint=endpoint, self_ips=frozenset()) as port:
            reader, writer = await asyncio.open_connection("127.0.0.1", port)
            writer.write(f"CONNECT 127.0.0.1:{endpoint[1]} HTTP/1.1\r\nHost: x\r\n\r\n".encode())
            assert (await reader.readuntil(b"\r\n\r\n")).startswith(b"HTTP/1.1 200")
        await asyncio.wait_for(closed.wait(), 5)
        assert await asyncio.wait_for(reader.read(), 5) == b""
        writer.close()
        await writer.wait_closed()


async def test_browser_wrapper_propagates_proxy_and_exit_status():
    child = """
import os, socket, sys
assert not {"HTTP_PROXY", "http_proxy", "HTTPS_PROXY", "https_proxy"} & os.environ.keys()
host, port = sys.argv[1].removeprefix("--proxy-server=http://").split(":")
assert host == "127.0.0.1"
with socket.create_connection((host, int(port)), 5) as client:
    client.sendall(b"GET http://127.0.0.1/ HTTP/1.1\\r\\nHost: x\\r\\n\\r\\n")
    assert client.recv(1024).startswith(b"HTTP/1.1 403")
sys.exit(23)
"""
    proc = await asyncio.create_subprocess_exec(
        sys.executable, "-m", "azimuthd.core.isolation.egress_gateway",
        "--upstream-proxy", "", "--", sys.executable, "-c", child,
    )
    assert await proc.wait() == 23


@pytest.mark.skipif(not shutil.which("bwrap"), reason="needs an offline network namespace")
async def test_offline_fallback():
    proc = await asyncio.create_subprocess_exec(
        "bwrap", "--unshare-net", "--die-with-parent", "--ro-bind", "/", "/",
        "--dev", "/dev", "--setenv", "TMPDIR", "/dev/shm", "--",
        sys.executable, __file__,
    )
    assert await proc.wait() == 0


async def offline_fallback(remote_dns):
    # No route off loopback: a direct attempt must fail immediately, regardless
    # of the host network. Neither retry may fetch a second DNS answer.
    assert [name for _, name in socket.if_nameindex()] == ["lo"]
    lookups = []
    attempts = []

    def resolve(host, port, **kwargs):
        lookups.append(host)
        return [(socket.AF_INET, socket.SOCK_STREAM, 6, "", ("93.184.216.34", port))]

    async def proxy(reader, writer):
        try:
            head = await reader.readuntil(b"\r\n\r\n")
            attempts.append(head.splitlines()[0])
            if len(attempts) == 1:
                writer.write(b"HTTP/1.1 200 OK\r\n\r\n")
                await reader.readuntil(b"\r\n\r\n")
                writer.write(b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\n\r\nok")
            else:
                writer.write(b"HTTP/1.1 502 Bad Gateway\r\nContent-Length: 0\r\n\r\n")
            await writer.drain()
        finally:
            writer.close()

    async with (
        await asyncio.start_server(proxy, "127.0.0.1", 0) as server,
        running(upstream_proxy=server.sockets[0].getsockname(),
                upstream_enforces_public_dns=remote_dns,
                resolver=resolve, self_ips=frozenset()) as port,
    ):
        direct_first = b"GET http://example.cn:8081/ HTTP/1.1\r\nHost: x\r\n\r\n"
        proxy_first = b"GET http://overseas.example:8082/ HTTP/1.1\r\nHost: x\r\n\r\n"
        assert (await exchange(port, direct_first)).endswith(b"ok")
        assert (await exchange(port, proxy_first)).startswith(b"HTTP/1.1 502")
    assert attempts == ([
        b"CONNECT example.cn:8081 HTTP/1.1",
        b"CONNECT overseas.example:8082 HTTP/1.1",
    ] if remote_dns else [
        b"CONNECT 93.184.216.34:8081 HTTP/1.1",
        b"CONNECT 93.184.216.34:8082 HTTP/1.1",
    ])
    assert lookups == ["example.cn", "overseas.example"]


if __name__ == "__main__":
    for mode in (False, True):
        asyncio.run(offline_fallback(mode))
