"""Workspace HTTP/CONNECT gateway and legacy browser proxy.

Allows arbitrary external public HTTP/HTTPS destinations (domestic/GitHub direct
first, other domains upstream CONNECT first, with reciprocal fallback), while
blocking loopback, RFC1918, link-local,
CGNAT/cloud-metadata, and this server's own local/public IPs except explicitly
configured local service-ingress endpoints.
"""

from __future__ import annotations

import argparse
from ipaddress import ip_address
from pathlib import Path
import asyncio
from contextlib import AsyncExitStack
from dataclasses import dataclass
from functools import partial
import json
import logging
import os
import socket
from tempfile import TemporaryDirectory
from typing import Callable, Iterable
from urllib.parse import urlsplit

import h11

from azimuthd.core.authority.grant import TurnGrant
from azimuthd.core.edge.ports.paths import setting as deployment_setting
from azimuthd.core.exposure.profile import ExposureProfile, profile_from_grant, published
from azimuthd.tools.process.environment import env_value
from azimuthd.tools.process.native_runtime import runtime_path
from azimuthd.tools.process.network_scope import (
    discover_host_self_ips,
    off_host,
    proxy_domain,
    resolve_addresses,
    resolve_public_target_ips,
)


def _parse_endpoint(raw: str) -> tuple[str, int] | None:
    val = str(raw or "").strip()
    if not val:
        return None
    parsed = urlsplit(val if "://" in val else "http://" + val)
    host = (parsed.hostname or "").strip().lower().rstrip(".")
    if not host:
        return None
    try:
        port = parsed.port or (443 if parsed.scheme.lower() == "https" else 80)
    except ValueError:
        return None
    return (host, int(port))


async def _pipe_half(
    reader: asyncio.StreamReader, writer: asyncio.StreamWriter
) -> None:
    try:
        while True:
            chunk = await reader.read(65536)
            if not chunk:
                break
            writer.write(chunk)
            await writer.drain()
    except OSError:
        pass
    finally:
        try:
            if writer.can_write_eof():
                writer.write_eof()
        except OSError:
            pass


async def _relay_bidirectional(
    a_reader: asyncio.StreamReader,
    a_writer: asyncio.StreamWriter,
    b_reader: asyncio.StreamReader,
    b_writer: asyncio.StreamWriter,
) -> None:
    await asyncio.gather(
        _pipe_half(a_reader, b_writer),
        _pipe_half(b_reader, a_writer),
        return_exceptions=True,
    )


_DIRECT_FIRST_SUFFIXES = (
    ".cn",
    *deployment_setting("QQ_EGRESS_DIRECT_SUFFIXES", "").split(),
    "bilibili.com",
    ".bilibili.com",
    ".hdslb.com",
    "b23.tv",
    ".b23.tv",
    "zhihu.com",
    ".zhihu.com",
    ".zhimg.com",
    "baidu.com",
    ".baidu.com",
    ".bdstatic.com",
    "qq.com",
    ".qq.com",
    ".gtimg.com",
    ".myqcloud.com",
    "weibo.com",
    ".weibo.com",
    "douyin.com",
    ".douyin.com",
    "163.com",
    ".163.com",
    ".126.net",
    "taobao.com",
    ".taobao.com",
    ".alicdn.com",
    "jd.com",
    ".jd.com",
    "github.com",
    ".github.com",
    "githubusercontent.com",
    ".githubusercontent.com",
)


def _prefers_direct_egress(host: str) -> bool:
    h = host.strip().lower().rstrip(".")
    return any(
        h == sfx.lstrip(".") if sfx.startswith(".") else h == sfx
        for sfx in _DIRECT_FIRST_SUFFIXES
    ) or any(h.endswith(sfx) for sfx in _DIRECT_FIRST_SUFFIXES if sfx.startswith("."))


@dataclass
class WorkspaceFilterGateway:
    allowed_local_endpoints: frozenset[tuple[str, int]] = frozenset()
    self_ips: frozenset[str] | None = None
    upstream_proxy: tuple[str, int] | None = None
    direct_connect_timeout: float = 4.0
    upstream_connect_timeout: float = 8.0
    header_timeout: float = 15.0
    resolver: Callable[..., list[tuple[object, ...]]] | None = None
    profile: ExposureProfile | TurnGrant | None = None
    ingress: tuple[str, int] | None = None
    api_endpoint: tuple[str, int] | None = None
    upstream_enforces_public_dns: bool | None = None
    ingress_is_current: Callable[[], bool] | None = None

    @property
    def _remote_dns(self) -> bool:
        if self.upstream_enforces_public_dns is None:
            return self.profile is None
        return self.upstream_enforces_public_dns is True

    def __post_init__(self) -> None:
        if isinstance(self.profile, TurnGrant):
            self.upstream_enforces_public_dns = self.profile.network.upstream_enforces_public_dns
            self.profile = profile_from_grant(self.profile)
        self._server: asyncio.AbstractServer | None = None
        self._native: AsyncExitStack | None = None
        self.port: int = 0
        self._clients = set()
        self._path = None
        if self.profile is not None and self.allowed_local_endpoints:
            raise ValueError("use only scoped API and ingress endpoints")
        if (
            self.profile
            and self.upstream_proxy in (self.api_endpoint, self.ingress)
            and self.upstream_proxy
        ):
            raise ValueError("upstream must not be a published endpoint")
        if self.ingress and (not self.profile or self.ingress == self.api_endpoint):
            raise ValueError("ingress requires a distinct profiled endpoint")
        for endpoint in (self.ingress, self.api_endpoint):
            if endpoint and not ip_address(endpoint[0]).is_loopback:
                raise ValueError("expected loopback")

    @property
    def proxy_url(self) -> str:
        return f"http://127.0.0.1:{self.port}"

    async def start(self, *, uds=None) -> str:
        if self._server or self._native:
            raise RuntimeError("gateway already started")
        binary = await asyncio.to_thread(runtime_path, "egress-gateway")
        if binary:
            return await self._start_native(binary, uds)
        if uds:
            path = Path(uds)
            sock = socket.socket(socket.AF_UNIX)
            try:
                sock.bind(str(path))
                self._server = await asyncio.start_unix_server(
                    self._handle_client, sock=sock, start_serving=False
                )
            except BaseException:
                sock.close()
                raise
            self._path = (path, path.stat().st_ino)
            try:
                path.chmod(0o600)
                await self._server.start_serving()
            except BaseException:
                await self.close()
                raise
            return str(path)
        self._server = await asyncio.start_server(self._handle_client, "127.0.0.1", 0)
        self.port = self._server.sockets[0].getsockname()[1]
        return self.proxy_url

    async def _start_native(self, binary, uds):
        async with AsyncExitStack() as stack:
            resolver, ingress_check = await self._native_callbacks(stack)
            ips = self.self_ips
            if ips is None:
                ips = await asyncio.to_thread(discover_host_self_ips)
            config = dict(
                uds=str(uds) if uds else None,
                resolver=resolver,
                self_ips=list(ips),
                api_endpoint=self.api_endpoint,
                ingress=self.ingress,
                ingress_check=ingress_check,
                allowed_local_endpoints=list(self.allowed_local_endpoints),
                upstream_proxy=self.upstream_proxy,
                upstream_enforces_public_dns=self._remote_dns,
                direct_suffixes=_DIRECT_FIRST_SUFFIXES,
                direct_connect_timeout=self.direct_connect_timeout,
                upstream_connect_timeout=self.upstream_connect_timeout,
                header_timeout=self.header_timeout,
            )
            proc = await asyncio.create_subprocess_exec(
                binary,
                "egress-gateway",
                stdin=asyncio.subprocess.PIPE,
                stdout=asyncio.subprocess.PIPE,
            )
            stack.push_async_callback(_stop_native, proc)
            proc.stdin.write(json.dumps(config).encode() + b"\n")
            await proc.stdin.drain()
            ready = await asyncio.wait_for(proc.stdout.readline(), 5)
            if not ready:
                raise RuntimeError("egress-gateway exited before binding")
            self.port = int(ready)
            self._native = stack.pop_all()
            return str(uds) if uds else self.proxy_url

    async def _native_callbacks(self, stack):
        """Keep callbacks private to this gateway, outside the tool's mounts."""
        if self.resolver is None and self.ingress is None:
            return None, None
        directory = Path(stack.enter_context(TemporaryDirectory(prefix="az-egress-"))).absolute()

        async def listen(name, handler):
            path = str(directory / name)
            server = await asyncio.start_unix_server(partial(self._reply, handler), path)
            await stack.enter_async_context(server)
            return path

        resolver = await listen("dns", self._answer_dns) if self.resolver is not None else None
        ingress_check = await listen("ingress", self._answer_ingress) if self.ingress else None
        return resolver, ingress_check

    async def _reply(self, handler, reader, writer):
        task = asyncio.current_task()
        self._clients.add(task)
        try:
            await handler(reader, writer)
            await writer.drain()
        except (OSError, ValueError):
            pass
        finally:
            writer.close()
            self._clients.discard(task)

    def _ingress_allowed(self, path: str) -> bool:
        """Both transports must match the signed route before checking the live lease."""
        if not published(self.profile, path):
            return False
        if self.ingress_is_current is None:
            return True
        try:
            return self.ingress_is_current() is True
        except Exception as exc:
            logging.getLogger(__name__).warning("Ingress check failed: %s", type(exc).__name__)
            return False

    async def _answer_ingress(self, reader, writer):
        # One raw URI path per connection, terminated by the native peer's write EOF.
        path = (await reader.read()).decode("ascii")
        writer.write(b"1" if self._ingress_allowed(path) else b"0")

    async def _answer_dns(self, reader, writer):
        host, port = json.loads(await reader.read())
        answers = await asyncio.to_thread(
            resolve_addresses, host, port, resolver=self.resolver
        )
        writer.write(json.dumps([str(addr) for addr in answers]).encode())

    async def close(self):
        if self._native:
            await self._native.aclose()
            self._native = None
        if self._server:
            self._server.close()
        if self._clients:
            clients = list(self._clients)
            for task in clients:
                task.cancel()
            await asyncio.gather(*clients, return_exceptions=True)
        if self._server:
            await self._server.wait_closed()
            self._server = None
        if self._path:
            path, inode = self._path
            if path.exists() and path.stat().st_ino == inode:
                path.unlink()
            self._path = None

    async def _resolve_targets(self, host: str, port: int, local: bool) -> list[str]:
        if local:
            try:
                return [str(ip_address(host))]
            except ValueError:
                addresses = await asyncio.to_thread(
                    resolve_addresses, host, port, resolver=self.resolver
                )
                return [str(addr) for addr in addresses]
        eff_self = (
            self.self_ips
            if self.self_ips is not None
            else await asyncio.to_thread(discover_host_self_ips)
        )
        return await asyncio.to_thread(
            resolve_public_target_ips,
            host,
            port,
            self_ips=eff_self,
            resolver=self.resolver,
            strict_batch=True,
        )

    async def _open_upstream_tunnel(
        self, host: str, port: int
    ) -> tuple[asyncio.StreamReader, asyncio.StreamWriter]:
        assert self.upstream_proxy is not None
        up_host, up_port = self.upstream_proxy
        reader, writer = await asyncio.wait_for(
            asyncio.open_connection(up_host, up_port),
            timeout=self.upstream_connect_timeout,
        )
        try:
            authority = (
                f"[{host}]:{port}"
                if ":" in host and not host.startswith("[")
                else f"{host}:{port}"
            )
            req = f"CONNECT {authority} HTTP/1.1\r\nHost: {authority}\r\nProxy-Connection: keep-alive\r\n\r\n"
            writer.write(req.encode("latin-1"))
            await writer.drain()
            head = await asyncio.wait_for(
                reader.readuntil(b"\r\n\r\n"), self.upstream_connect_timeout
            )
            if head.split(b"\r\n", 1)[0].split()[1:2] != [b"200"]:
                raise ConnectionError("upstream CONNECT rejected")
            return reader, writer
        except (asyncio.IncompleteReadError, asyncio.LimitOverrunError) as exc:
            writer.close()
            raise ConnectionError("invalid CONNECT response") from exc
        except BaseException:
            writer.close()
            await asyncio.gather(writer.wait_closed(), return_exceptions=True)
            raise

    async def _connect_validated(
        self,
        host: str,
        port: int,
        validated_ips: Iterable[str] | None = None,
        *,
        is_allowed_local: bool,
    ) -> tuple[asyncio.StreamReader, asyncio.StreamWriter]:
        # Only a trusted proxy resolves public names. Delay the one local
        # lookup until an attempt actually needs validated IP addresses.
        ips = list(validated_ips) if validated_ips is not None else None
        direct_first = _prefers_direct_egress(host)
        last = None
        for tunnel in (not direct_first, direct_first):
            if tunnel and (is_allowed_local or not self.upstream_proxy):
                continue
            delegated = tunnel and self._remote_dns and proxy_domain(host)
            if delegated:
                targets = [host]
            else:
                if ips is None:
                    try:
                        async with asyncio.timeout(self.header_timeout):
                            ips = await self._resolve_targets(host, port, is_allowed_local)
                    except (OSError, TimeoutError):
                        ips = []
                targets = ips
            for target in targets:
                if not (is_allowed_local or delegated) and not await asyncio.to_thread(off_host, targets):
                    ips = []
                    break
                try:
                    if tunnel:
                        return await self._open_upstream_tunnel(target, port)
                    return await asyncio.wait_for(
                        asyncio.open_connection(target, port), self.direct_connect_timeout
                    )
                except OSError as exc:
                    last = exc
        if not ips:
            raise PermissionError("no permitted destination")
        raise ConnectionError("connection failed") from last

    @staticmethod
    async def _send_error(writer: asyncio.StreamWriter, code: int, reason: str) -> None:
        body = f"{code} {reason}\n".encode("utf-8")
        resp = (
            f"HTTP/1.1 {code} {reason}\r\n"
            f"Content-Type: text/plain; charset=utf-8\r\n"
            f"Content-Length: {len(body)}\r\n"
            f"Connection: close\r\n\r\n"
        ).encode("latin-1") + body
        writer.write(resp)
        await writer.drain()

    async def _handle_client(self, reader, writer):
        task = asyncio.current_task()
        self._clients.add(task)
        remote = None
        try:
            incoming = h11.Connection(h11.SERVER)
            async with asyncio.timeout(self.header_timeout):
                head = await reader.readuntil(b"\r\n\r\n")
                incoming.receive_data(head)
                req = incoming.next_event()
            if not isinstance(req, h11.Request):
                raise ValueError("invalid request")
            tunnel = req.method == b"CONNECT"
            headers = dict(req.headers)
            if (
                b"transfer-encoding" in headers
                and (tunnel or b"content-length" in headers)
                or tunnel
                and headers.get(b"content-length", b"0") != b"0"
            ):
                raise ValueError("ambiguous framing")
            target = req.target.decode("ascii")
            # Origin-form is a reverse projection of ingress only. This lets
            # clients with ProxyHandler({}) use the exact same filtered socket.
            reverse = not tunnel and target.startswith("/") and self.ingress
            if reverse:
                address, port = self.ingress
                address = f"[{address}]" if ":" in address else address
                target = f"http://{address}:{port}{target}"
            url = urlsplit("http://" + target if tunnel else target)
            if (
                url.scheme != "http"
                or not url.hostname
                or url.username is not None
                or (tunnel and (url.path or url.query or url.fragment))
                or "%" in url.hostname
            ):
                raise ValueError("invalid target")
            host = url.hostname.lower().rstrip(".")
            port = url.port if url.port is not None else (443 if tunnel else 80)
            if not host or not port:
                raise ValueError("invalid address")
            endpoint = (host, port)
            path = url.path or "/"
            if endpoint == self.ingress and (tunnel or not self._ingress_allowed(path)):
                return await self._send_error(writer, 404, "Not Found")
            local = endpoint in self.allowed_local_endpoints or endpoint in (
                self.ingress,
                self.api_endpoint,
            )
            try:
                upstream, remote = await self._connect_validated(
                    host, port, is_allowed_local=local
                )
            except PermissionError:
                return await self._send_error(writer, 403, "Forbidden")
            if tunnel:
                writer.write(b"HTTP/1.1 200 Connection Established\r\n\r\n")
                await writer.drain()
                await _relay_bidirectional(reader, writer, upstream, remote)
                return
            origin = path + ("?" + url.query if url.query else "")
            await _forward_http(
                req, incoming, reader, writer, upstream, remote, origin, url.netloc
            )
        except (ValueError, h11.ProtocolError, asyncio.LimitOverrunError):
            if remote is None:
                await self._send_error(writer, 400, "Bad Request")
        except (OSError, asyncio.TimeoutError, asyncio.IncompleteReadError):
            if remote is None and not reader.at_eof():
                await self._send_error(writer, 502, "Bad Gateway")
        finally:
            self._clients.discard(task)
            for stream in (remote, writer):
                if stream:
                    stream.close()


async def _forward_http(
    req, incoming, reader, writer, upstream, remote, origin, authority
):
    # Reframe exactly one message. In particular never pipe a second request
    # under the first request's service authorization, even for chunked uploads.
    outgoing = h11.Connection(h11.CLIENT)
    strip = {
        b"host",
        b"keep-alive",
        b"te",
        b"trailer",
        b"proxy-authenticate",
        b"proxy-authorization",
        b"proxy-connection",
        b"connection",
        b"upgrade",
        b"expect",
        b"transfer-encoding",
        b"content-length",
    }
    for key, value in req.headers:
        if key == b"connection":
            strip.update(name.strip().lower() for name in value.split(b","))
    headers = [(k, v) for k, v in req.headers if k not in strip]
    source = dict(req.headers)
    if b"transfer-encoding" in source:
        headers.append((b"transfer-encoding", b"chunked"))
    elif b"content-length" in source:
        headers.append((b"content-length", source[b"content-length"]))
    headers.extend([(b"host", authority.encode("ascii")), (b"connection", b"close")])
    remote.write(
        outgoing.send(
            h11.Request(
                method=req.method, target=origin.encode("ascii"), headers=headers
            )
        )
    )
    await remote.drain()
    if incoming.they_are_waiting_for_100_continue:
        writer.write(b"HTTP/1.1 100 Continue\r\n\r\n")
        await writer.drain()

    async def upload():
        while True:
            event = incoming.next_event()
            if event is h11.NEED_DATA:
                incoming.receive_data(await reader.read(65536))
            elif isinstance(event, h11.Data):
                remote.write(outgoing.send(event))
                await remote.drain()
            elif isinstance(event, h11.EndOfMessage):
                remote.write(outgoing.send(h11.EndOfMessage()))
                await remote.drain()
                # No keepalive on this hop. Observe cancellation of long
                # service streams without consuming another HTTP request.
                if not incoming.trailing_data[0] and not await reader.read(1):
                    remote.write_eof()
                return
            else:
                raise ValueError("incomplete request")

    send = asyncio.create_task(upload())
    receive = asyncio.create_task(_pipe_half(upstream, writer))
    try:
        done, _ = await asyncio.wait(
            (send, receive), return_when=asyncio.FIRST_COMPLETED
        )
        if send in done:
            await send
        await receive
    finally:
        for task in (send, receive):
            task.cancel()
        await asyncio.gather(send, receive, return_exceptions=True)


async def _stop_native(proc):
    proc.stdin.close()
    try:
        await asyncio.wait_for(proc.wait(), 5)
    except (asyncio.CancelledError, TimeoutError):
        if proc.returncode is None:
            proc.kill()
        await proc.wait()
        raise


PublicEgressProxy = WorkspaceFilterGateway


async def _run_wrapped_command(args: argparse.Namespace) -> int:
    allowed_eps: set[tuple[str, int]] = set()
    for raw in args.allow_local_endpoint or []:
        parsed = _parse_endpoint(raw)
        if parsed is not None:
            allowed_eps.add(parsed)
    env_ingress = env_value("AZIMUTH_SERVICE_INGRESS_URL", "").strip()
    if env_ingress:
        parsed = _parse_endpoint(env_ingress)
        if parsed is not None:
            allowed_eps.add(parsed)

    upstream_raw = (
        args.upstream_proxy
        if args.upstream_proxy is not None
        else env_value("AZIMUTH_UPSTREAM_HTTP_PROXY", "")
    )
    upstream = _parse_endpoint(upstream_raw) if upstream_raw else None

    cmd = list(args.command)
    if cmd and cmd[0] == "--":
        cmd = cmd[1:]
    if not cmd:
        raise SystemExit("public_egress_proxy requires a target command after --")

    proxy = PublicEgressProxy(
        allowed_local_endpoints=frozenset(allowed_eps),
        upstream_proxy=upstream,
        direct_connect_timeout=args.direct_connect_timeout,
        upstream_connect_timeout=args.upstream_connect_timeout,
        header_timeout=args.header_timeout,
    )
    proxy_url = await proxy.start()
    try:
        full_cmd = [*cmd, f"--proxy-server={proxy_url}"]
        child_env = dict(os.environ)
        for key in (
            "HTTP_PROXY",
            "HTTPS_PROXY",
            "ALL_PROXY",
            "http_proxy",
            "https_proxy",
            "all_proxy",
            "NO_PROXY",
            "no_proxy",
        ):
            child_env.pop(key, None)
        proc = await asyncio.create_subprocess_exec(*full_cmd, env=child_env)
        return await proc.wait()
    finally:
        await proxy.close()


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description="Run Playwright MCP behind a local public-only HTTP/CONNECT egress guard proxy."
    )
    parser.add_argument(
        "--allow-local-endpoint",
        action="append",
        default=[],
        help="Explicitly permitted local host:port or URL (also reads AZIMUTH_SERVICE_INGRESS_URL).",
    )
    parser.add_argument(
        "--upstream-proxy",
        default=None,
        help="HTTP CONNECT proxy URL: overseas first, domestic/GitHub fallback (also reads CORTEX_UPSTREAM_HTTP_PROXY).",
    )
    parser.add_argument(
        "--direct-connect-timeout",
        type=float,
        default=4.0,
        help="Seconds per direct connection attempt (default: 4); not a response deadline.",
    )
    parser.add_argument(
        "--upstream-connect-timeout",
        type=float,
        default=8.0,
        help="Seconds per upstream connection/CONNECT read (default: 8).",
    )
    parser.add_argument(
        "--header-timeout",
        type=float,
        default=15.0,
        help="Seconds waiting for each client request/header line (default: 15); not a body/stream deadline.",
    )
    parser.add_argument("command", nargs=argparse.REMAINDER)
    args = parser.parse_args(argv)
    return asyncio.run(_run_wrapped_command(args))


if __name__ == "__main__":
    raise SystemExit(main())
