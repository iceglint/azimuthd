"""Bounded OneBot media materialization; never fetch caller-supplied origins."""
import asyncio
import ipaddress
import os
from pathlib import Path
import socket
import stat

import httpx

from azimuthd.core.authority.grants.files.silk import SilkError, is_silk_v3, silk_has_complete_packets, voice_wav as decode_voice_wav


class GatewayError(Exception):
    def __init__(self, status, code):
        self.status, self.code = status, code
        super().__init__(code)


def http_url(raw, *, base=False):
    if not isinstance(raw, str) or any(ord(c) <= 32 for c in raw) or "\\" in raw:
        raise ValueError("invalid HTTP URL")
    url = httpx.URL(raw)
    if (url.scheme not in {"http", "https"} or not url.host or url.userinfo
            or url.fragment or (base and url.query)):
        raise ValueError("invalid HTTP URL")
    return url


def origin(url):
    return url.scheme, url.host, url.port or (443 if url.scheme == "https" else 80)


def public_ip(value):
    addr = ipaddress.ip_address(value)
    if isinstance(addr, ipaddress.IPv6Address) and addr.ipv4_mapped is not None:
        addr = addr.ipv4_mapped
    return addr.is_global and not (addr.is_multicast or addr.is_reserved)


async def limited(response, limit):
    length = response.headers.get("content-length")
    if length and length.isdigit() and int(length) > limit:
        raise GatewayError(413, "media_too_large")
    if response.headers.get("content-encoding", "identity").lower() != "identity":
        raise GatewayError(502, "encoded_response_not_supported")
    result = bytearray()
    async for chunk in response.aiter_raw(chunk_size=65536):
        result.extend(chunk)
        if len(result) > limit:
            raise GatewayError(413, "media_too_large")
    return bytes(result)


def read_local(raw, roots, limit):
    path = Path(raw)
    if not path.is_absolute() or ".." in path.parts:
        raise GatewayError(403, "media_path_not_allowed")
    for root in roots:
        if path == root or not path.is_relative_to(root):
            continue
        # Open every path component relative to an already opened directory.
        # No resolve-then-open race or FIFO/device blocking.
        parts = path.relative_to(root).parts
        try:
            directory_flags = os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW
            fd = os.open(root, directory_flags)
            try:
                for sub in parts[:-1]:
                    child = os.open(sub, directory_flags, dir_fd=fd)
                    os.close(fd)
                    fd = child
                media = os.open(parts[-1], os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK, dir_fd=fd)
                with os.fdopen(media, "rb") as file:
                    info = os.fstat(file.fileno())
                    if not stat.S_ISREG(info.st_mode) or info.st_nlink != 1:
                        raise GatewayError(403, "media_path_not_allowed")
                    if info.st_size > limit:
                        raise GatewayError(413, "media_too_large")
                    data = file.read(limit + 1)
            finally:
                os.close(fd)
        except FileNotFoundError as exc:
            raise GatewayError(404, "media_path_not_found") from exc
        except (ValueError, OSError) as exc:
            raise GatewayError(403, "media_path_not_allowed") from exc
        if len(data) > limit:
            raise GatewayError(413, "media_too_large")
        return data
    raise GatewayError(403, "media_path_not_allowed")


class Media:
    def __init__(self, client, roots, origins, limit, timeout):
        self.client, self.roots, self.origins = client, roots, origins
        self.limit, self.timeout = limit, timeout

    async def read(self, raw):
        try:
            async with asyncio.timeout(self.timeout):
                if raw.startswith("/"):
                    return await asyncio.to_thread(read_local, raw, self.roots, self.limit)
                return await self.download(raw)
        except (httpx.TimeoutException, TimeoutError) as exc:
            raise GatewayError(504, "media_timeout") from exc
        except (httpx.HTTPError, OSError) as exc:
            raise GatewayError(502, "media_fetch_failed") from exc

    async def download(self, raw):
        try:
            url = http_url(raw)
        except (ValueError, httpx.InvalidURL) as exc:
            raise GatewayError(403, "media_url_not_allowed") from exc
        scheme, hostname, port = origin(url)
        if (scheme, hostname, port) not in self.origins:
            raise GatewayError(403, "media_url_not_allowed")
        # Explicit IP origins are trusted operator choices (including LAN or
        # loopback). For DNS names, connect to a checked public address, not a
        # second DNS lookup, and retain Host and TLS certificate verification.
        try:
            ipaddress.ip_address(hostname)
        except ValueError:
            answers = await asyncio.get_running_loop().getaddrinfo(hostname, port, type=socket.SOCK_STREAM)
            addresses = list(dict.fromkeys(row[4][0] for row in answers))
            if not addresses or any(not public_ip(ip) for ip in addresses):
                raise GatewayError(403, "media_url_not_allowed")
        else:
            addresses = [hostname]
        for ip in addresses:
            try:
                async with self.client.stream(
                    "GET", url.copy_with(host=ip),
                    headers={"Host": url.netloc.decode("ascii"), "Accept-Encoding": "identity", "Cookie": ""},
                    extensions={"sni_hostname": url.raw_host.decode("ascii")},
                    follow_redirects=False,
                ) as response:
                    if response.status_code != 200:
                        raise GatewayError(502, "media_fetch_failed")
                    return await limited(response, self.limit)
            except httpx.ConnectError:
                if ip == addresses[-1]:
                    raise
        raise GatewayError(502, "media_fetch_failed")


def image_type(data):
    for header, mime in ((b"\x89PNG\r\n\x1a\n", "image/png"), (b"\xff\xd8\xff", "image/jpeg"),
                         (b"GIF87a", "image/gif"), (b"GIF89a", "image/gif"), (b"BM", "image/bmp")):
        if data.startswith(header):
            return mime
    if data.startswith(b"RIFF") and data[8:12] == b"WEBP":
        return "image/webp"
    raise GatewayError(415, "image_format_unsupported")


async def voice_wav(data, limit, timeout, directory):
    try:
        return await decode_voice_wav(data, limit, timeout, directory)
    except SilkError as exc:
        raise GatewayError(exc.status, exc.code) from exc
