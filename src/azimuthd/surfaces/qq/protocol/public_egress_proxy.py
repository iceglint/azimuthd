"""Loopback HTTP/CONNECT egress guard proxy for public-group browser/MCP tools.

Allows arbitrary external public HTTP/HTTPS destinations (domestic/GitHub direct
first, other domains upstream CONNECT first, with reciprocal fallback), while
blocking loopback, RFC1918, link-local,
CGNAT/cloud-metadata, and this server's own local/public IPs except explicitly
configured local service-ingress endpoints.
"""
from __future__ import annotations

import argparse
import asyncio
from dataclasses import dataclass
import os
import sys
from typing import Callable, Iterable
from urllib.parse import urlsplit

from azimuthd.tools.environment import env_value
from azimuthd.tools.network_scope import discover_host_self_ips, resolve_public_target_ips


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


def _split_authority(authority: str, default_port: int) -> tuple[str, int] | None:
    parsed = urlsplit("http://" + authority.strip())
    host = (parsed.hostname or "").strip().lower().rstrip(".")
    if not host:
        return None
    try:
        port = parsed.port or default_port
    except ValueError:
        return None
    if not (1 <= int(port) <= 65535):
        return None
    return (host, int(port))


async def _pipe_half(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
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


from azimuthd.core.paths import setting as deployment_setting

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
class PublicEgressProxy:
    allowed_local_endpoints: frozenset[tuple[str, int]] = frozenset()
    self_ips: frozenset[str] | None = None
    upstream_proxy: tuple[str, int] | None = None
    direct_connect_timeout: float = 4.0
    upstream_connect_timeout: float = 8.0
    header_timeout: float = 15.0
    resolver: Callable[..., list[tuple[object, ...]]] | None = None

    def __post_init__(self) -> None:
        self._server: asyncio.AbstractServer | None = None
        self.port: int = 0

    @property
    def proxy_url(self) -> str:
        return f"http://127.0.0.1:{self.port}"

    async def start(self) -> str:
        self._server = await asyncio.start_server(
            self._handle_client, host="127.0.0.1", port=0
        )
        sockets = self._server.sockets or ()
        if not sockets:
            raise RuntimeError("Failed to bind loopback egress proxy")
        self.port = int(sockets[0].getsockname()[1])
        return self.proxy_url

    async def close(self) -> None:
        if self._server is not None:
            self._server.close()
            await self._server.wait_closed()
            self._server = None

    async def _resolve_targets(self, host: str, port: int) -> tuple[bool, list[str]]:
        if (host, port) in self.allowed_local_endpoints:
            return (True, [host])
        eff_self = self.self_ips if self.self_ips is not None else discover_host_self_ips()
        ips = await asyncio.to_thread(
            resolve_public_target_ips,
            host,
            port,
            self_ips=eff_self,
            resolver=self.resolver,
        )
        return (bool(ips), ips)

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
            authority = f"[{host}]:{port}" if ":" in host and not host.startswith("[") else f"{host}:{port}"
            req = f"CONNECT {authority} HTTP/1.1\r\nHost: {authority}\r\nProxy-Connection: keep-alive\r\n\r\n"
            writer.write(req.encode("latin-1"))
            await writer.drain()
            status_line = await asyncio.wait_for(
                reader.readline(), timeout=self.upstream_connect_timeout
            )
            parts = status_line.decode("latin-1", errors="replace").strip().split(" ", 2)
            if len(parts) < 2 or parts[1] != "200":
                raise ConnectionError(f"upstream CONNECT rejected: {status_line!r}")
            while True:
                hdr = await asyncio.wait_for(
                    reader.readline(), timeout=self.upstream_connect_timeout
                )
                if hdr in {b"\r\n", b"\n", b""}:
                    break
            return (reader, writer)
        except BaseException:
            writer.close()
            await asyncio.gather(writer.wait_closed(), return_exceptions=True)
            raise

    async def _connect_validated(
        self, host: str, port: int, validated_ips: Iterable[str], *, is_allowed_local: bool
    ) -> tuple[asyncio.StreamReader, asyncio.StreamWriter]:
        ips_list = list(validated_ips)
        if is_allowed_local or self.upstream_proxy is None:
            last_exc: BaseException | None = None
            for target_ip in ips_list:
                try:
                    return await asyncio.wait_for(
                        asyncio.open_connection(target_ip, port),
                        timeout=self.direct_connect_timeout,
                    )
                except (OSError, asyncio.TimeoutError) as exc:
                    last_exc = exc
            raise ConnectionError(str(last_exc or "connection failed"))

        # Domestic / NO_PROXY domains connect directly to validated IPs first;
        # overseas domains tunnel CONNECT host:port through upstream_proxy first
        # so CN DNS-poisoned A records (e.g. forged Facebook IPs for Wikipedia)
        # are resolved cleanly on the remote proxy node.
        if _prefers_direct_egress(host):
            for target_ip in ips_list:
                try:
                    return await asyncio.wait_for(
                        asyncio.open_connection(target_ip, port),
                        timeout=self.direct_connect_timeout,
                    )
                except (OSError, asyncio.TimeoutError):
                    pass
            return await self._open_upstream_tunnel(host, port)

        try:
            return await self._open_upstream_tunnel(host, port)
        except (OSError, asyncio.TimeoutError, ConnectionError) as up_exc:
            for target_ip in ips_list:
                try:
                    return await asyncio.wait_for(
                        asyncio.open_connection(target_ip, port),
                        timeout=self.direct_connect_timeout,
                    )
                except (OSError, asyncio.TimeoutError):
                    pass
            raise ConnectionError(str(up_exc)) from up_exc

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

    async def _handle_client(
        self, client_reader: asyncio.StreamReader, client_writer: asyncio.StreamWriter
    ) -> None:
        remote_writer: asyncio.StreamWriter | None = None
        try:
            req_line = await asyncio.wait_for(client_reader.readline(), timeout=self.header_timeout)
            if not req_line:
                return
            parts = req_line.decode("latin-1", errors="replace").rstrip("\r\n").split(" ")
            if len(parts) != 3:
                await self._send_error(client_writer, 400, "Bad Request")
                return
            method, target, version = parts
            headers: list[bytes] = []
            while True:
                line = await asyncio.wait_for(client_reader.readline(), timeout=self.header_timeout)
                if line in {b"\r\n", b"\n", b""}:
                    break
                headers.append(line)

            if method.upper() == "CONNECT":
                parsed_auth = _split_authority(target, 443)
                if parsed_auth is None:
                    await self._send_error(client_writer, 400, "Bad Request")
                    return
                host, port = parsed_auth
                allowed, ips = await self._resolve_targets(host, port)
                if not allowed:
                    await self._send_error(client_writer, 403, "Forbidden by public egress boundary")
                    return
                is_local = (host, port) in self.allowed_local_endpoints
                try:
                    remote_reader, remote_writer = await self._connect_validated(
                        host, port, ips, is_allowed_local=is_local
                    )
                except (OSError, asyncio.TimeoutError, ConnectionError):
                    await self._send_error(client_writer, 502, "Bad Gateway")
                    return
                client_writer.write(b"HTTP/1.1 200 Connection Established\r\n\r\n")
                await client_writer.drain()
                await _relay_bidirectional(
                    client_reader, client_writer, remote_reader, remote_writer
                )
                return

            parsed_url = urlsplit(target)
            if parsed_url.scheme.lower() != "http" or not parsed_url.hostname:
                await self._send_error(client_writer, 400, "Only absolute http:// or CONNECT supported")
                return
            if parsed_url.username is not None or parsed_url.password is not None:
                await self._send_error(client_writer, 403, "Forbidden credentials in URL")
                return
            try:
                port = parsed_url.port or 80
            except ValueError:
                await self._send_error(client_writer, 400, "Invalid port")
                return
            host = parsed_url.hostname.strip().lower().rstrip(".")
            allowed, ips = await self._resolve_targets(host, port)
            if not allowed:
                await self._send_error(client_writer, 403, "Forbidden by public egress boundary")
                return
            is_local = (host, port) in self.allowed_local_endpoints
            try:
                remote_reader, remote_writer = await self._connect_validated(
                    host, port, ips, is_allowed_local=is_local
                )
            except (OSError, asyncio.TimeoutError, ConnectionError):
                await self._send_error(client_writer, 502, "Bad Gateway")
                return

            origin_path = parsed_url.path or "/"
            if parsed_url.query:
                origin_path += "?" + parsed_url.query
            out_lines = [f"{method} {origin_path} {version}\r\n".encode("latin-1")]
            for hdr in headers:
                lower = hdr.lower()
                if lower.startswith((b"proxy-connection:", b"proxy-authorization:")):
                    continue
                if lower.startswith(b"connection:"):
                    continue
                out_lines.append(hdr)
            out_lines.append(b"Connection: close\r\n\r\n")
            remote_writer.writelines(out_lines)
            await remote_writer.drain()
            await _relay_bidirectional(
                client_reader, client_writer, remote_reader, remote_writer
            )
        except (OSError, asyncio.TimeoutError):
            pass
        finally:
            if remote_writer is not None:
                remote_writer.close()
                await asyncio.gather(remote_writer.wait_closed(), return_exceptions=True)
            client_writer.close()
            await asyncio.gather(client_writer.wait_closed(), return_exceptions=True)


async def _run_wrapped_command(args: argparse.Namespace) -> int:
    allowed_eps: set[tuple[str, int]] = set()
    for raw in args.allow_local_endpoint or []:
        parsed = _parse_endpoint(raw)
        if parsed is not None:
            allowed_eps.add(parsed)
    env_ingress = os.environ.get("QQ_AGENT_SERVICE_INGRESS_URL", "").strip()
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
        for key in ("HTTP_PROXY", "HTTPS_PROXY", "ALL_PROXY", "http_proxy", "https_proxy", "all_proxy", "NO_PROXY", "no_proxy"):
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
        help="Explicitly permitted local host:port or URL (also reads QQ_AGENT_SERVICE_INGRESS_URL).",
    )
    parser.add_argument(
        "--upstream-proxy",
        default=None,
        help="HTTP CONNECT proxy URL: overseas first, domestic/GitHub fallback (also reads CORTEX_UPSTREAM_HTTP_PROXY).",
    )
    parser.add_argument("--direct-connect-timeout", type=float, default=4.0,
                        help="Seconds per direct connection attempt (default: 4); not a response deadline.")
    parser.add_argument("--upstream-connect-timeout", type=float, default=8.0,
                        help="Seconds per upstream connection/CONNECT read (default: 8).")
    parser.add_argument("--header-timeout", type=float, default=15.0,
                        help="Seconds waiting for each client request/header line (default: 15); not a body/stream deadline.")
    parser.add_argument("command", nargs=argparse.REMAINDER)
    args = parser.parse_args(argv)
    return asyncio.run(_run_wrapped_command(args))


if __name__ == "__main__":
    raise SystemExit(main())
