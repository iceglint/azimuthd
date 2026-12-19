from __future__ import annotations

from azimuthd.surfaces.qq.gateway.protocol.media import http_user_agent
import asyncio
import ipaddress
import os
from pathlib import Path
import secrets
import shutil
import socket
import time
from typing import Any, Awaitable, Callable
from urllib.parse import urljoin, urlsplit, urlunsplit

import httpx

from azimuthd.surfaces.qq.product.configs import ControllerConfig, GroupBinding
from typing import TYPE_CHECKING
if TYPE_CHECKING:
    from azimuthd.surfaces.qq.product.business_store import BusinessStore

from azimuthd.surfaces.qq.gateway.protocol.attachments import ATTACHMENT_RETENTION_SECONDS, AttachmentService


class PublicPdfError(RuntimeError):
    pass


class PublicPdfNotAllowed(PublicPdfError):
    pass


class PublicPdfUnavailable(PublicPdfError):
    pass


class PublicPdfTransferLimit(PublicPdfError):
    pass


Resolver = Callable[[str, int], Awaitable[list[str]]]


async def _resolve_public_addresses(host: str, port: int) -> list[str]:
    infos = await asyncio.to_thread(
        socket.getaddrinfo,
        host,
        port,
        type=socket.SOCK_STREAM,
    )
    return sorted({str(info[4][0]) for info in infos})


def _canonical_url(value: str) -> str:
    parsed = urlsplit(str(value or "").strip())
    if parsed.scheme.lower() not in {"http", "https"} or not parsed.hostname:
        raise PublicPdfNotAllowed("public PDF URL must use HTTP or HTTPS")
    if parsed.username is not None or parsed.password is not None:
        raise PublicPdfNotAllowed("authenticated public PDF URLs are not allowed")
    try:
        port = parsed.port
    except ValueError as exc:
        raise PublicPdfNotAllowed("public PDF URL has an invalid port") from exc
    host = parsed.hostname.encode("idna").decode("ascii").lower()
    default_port = 443 if parsed.scheme.lower() == "https" else 80
    netloc = host if port in {None, default_port} else f"{host}:{port}"
    return urlunsplit((parsed.scheme.lower(), netloc, parsed.path or "/", parsed.query, ""))


def _pdf_name(url: str) -> str:
    name = Path(urlsplit(url).path).name
    if not name.lower().endswith(".pdf"):
        name = "public.pdf"
    name = "".join(char for char in name if ord(char) >= 32 and char not in {"/", "\\"})
    return (name or "public.pdf")[:180]


class PublicPdfService:
    def __init__(
        self,
        config: ControllerConfig,
        store: BusinessStore,
        *,
        client_factory=httpx.AsyncClient,
        resolver: Resolver = _resolve_public_addresses,
        clock=time.time,
        max_redirects: int = 5,
    ) -> None:
        self.config = config
        self.store = store
        self.client_factory = client_factory
        self.resolver = resolver
        self.clock = clock
        self.max_redirects = max(0, int(max_redirects))
        self._download_lock = asyncio.Lock()

    def _binding(self, task: dict[str, Any]) -> GroupBinding:
        binding = self.config.bindings.get(str(task.get("group_id") or ""))
        if binding is None or not binding.is_public:
            raise PublicPdfNotAllowed("public-link PDF input is available only to a public task")
        return binding

    async def _validate_public_url(self, url: str) -> tuple[str, list[str]]:
        canonical = _canonical_url(url)
        parsed = urlsplit(canonical)
        port = parsed.port or (443 if parsed.scheme == "https" else 80)
        try:
            addresses = await self.resolver(str(parsed.hostname), int(port))
        except Exception as exc:
            raise PublicPdfUnavailable("public PDF host could not be resolved") from exc
        if not addresses:
            raise PublicPdfUnavailable("public PDF host has no resolved address")
        for address in addresses:
            try:
                ip = ipaddress.ip_address(address)
            except ValueError as exc:
                raise PublicPdfNotAllowed("public PDF host resolved to an invalid address") from exc
            if (
                not ip.is_global
                or ip.is_private
                or ip.is_loopback
                or ip.is_link_local
                or ip.is_multicast
                or ip.is_reserved
                or ip.is_unspecified
            ):
                raise PublicPdfNotAllowed("public PDF URL resolved to a non-public address")
        return canonical, addresses

    @staticmethod
    def _pinned_request(url: str, address: str) -> tuple[str, str, str]:
        parsed = urlsplit(url)
        default_port = 443 if parsed.scheme == "https" else 80
        port = parsed.port or default_port
        original_host = str(parsed.hostname)
        host_header_name = f"[{original_host}]" if ":" in original_host else original_host
        host_header = (
            host_header_name if port == default_port else f"{host_header_name}:{port}"
        )
        address_name = f"[{address}]" if ":" in address else address
        pinned_netloc = address_name if port == default_port else f"{address_name}:{port}"
        pinned_url = urlunsplit(
            (parsed.scheme, pinned_netloc, parsed.path, parsed.query, "")
        )
        return pinned_url, host_header, original_host

    async def download(self, task: dict[str, Any], url: str) -> dict[str, Any]:
        async with self._download_lock:
            return await self._download_locked(task, url)

    async def _download_locked(self, task: dict[str, Any], url: str) -> dict[str, Any]:
        binding = self._binding(task)
        original_url, _ = await self._validate_public_url(url)
        now = float(self.clock())
        existing = self.store.find_downloaded_input(
            str(task["task_id"]),
            kind="public_pdf",
            original_name=original_url,
        )
        root = AttachmentService._public_input_root(binding)
        if (
            existing
            and existing.get("cleaned_at") is None
            and float(existing["expires_at"]) > now
        ):
            existing_path = Path(str(existing["path"]))
            if AttachmentService._regular_owned_file(existing_path, root):
                return {
                    "status": "ok",
                    "path": str(existing_path),
                    "url": original_url,
                    "bytes": int(existing["bytes"]),
                    "expires_at": float(existing["expires_at"]),
                    "retention_days": 14,
                    "idempotent": True,
                }

        usage = self.store.task_transfer_usage(str(task["task_id"]))
        transfer_budget = int(self.config.public_task_transfer_limit_bytes) - int(
            usage["total_bytes"]
        )
        workspace = binding.workspace.resolve()
        workspace.mkdir(parents=True, exist_ok=True)
        storage_budget = int(shutil.disk_usage(workspace).free) - int(
            self.config.attachment_min_free_bytes
        )
        if transfer_budget <= 0:
            raise PublicPdfTransferLimit(
                "public task attachment/artifact transfer limit is 100 MiB"
            )
        if storage_budget <= 0:
            raise PublicPdfUnavailable("insufficient workspace storage")

        task_directory = root / str(task["task_id"])
        task_directory.mkdir(parents=True, exist_ok=True)
        if task_directory.is_symlink() or task_directory.resolve().parent != root:
            raise PublicPdfNotAllowed("public PDF task directory is not controller-owned")
        index = self.store.next_public_input_index(str(task["task_id"]))
        target = task_directory / f"public-{abs(index):03d}-{_pdf_name(original_url)}"
        partial = task_directory / f".{secrets.token_hex(8)}.part"

        current_url = original_url
        written = 0
        response_url = original_url
        try:
            timeout = httpx.Timeout(connect=15, read=120, write=30, pool=15)
            for redirect_count in range(self.max_redirects + 1):
                current_url, addresses = await self._validate_public_url(current_url)
                pinned_url, host_header, sni_hostname = self._pinned_request(
                    current_url, addresses[0]
                )
                # A fresh client per hop prevents a pinned-IP TLS connection from
                # being reused for a different redirect hostname.
                async with self.client_factory(
                    timeout=timeout,
                    follow_redirects=False,
                    trust_env=False,
                    headers={
                        "Accept": "application/pdf",
                        "User-Agent": http_user_agent(),
                    },
                ) as client:
                    async with client.stream(
                        "GET",
                        pinned_url,
                        headers={"Host": host_header},
                        extensions={"sni_hostname": sni_hostname},
                    ) as response:
                        if response.status_code in {301, 302, 303, 307, 308}:
                            location = response.headers.get("location")
                            if not location or redirect_count >= self.max_redirects:
                                raise PublicPdfUnavailable("public PDF redirect limit exceeded")
                            current_url = urljoin(current_url, location)
                            continue
                        response.raise_for_status()
                        response_url = current_url
                        content_type = response.headers.get("content-type", "")
                        if content_type.split(";", 1)[0].strip().lower() != "application/pdf":
                            raise PublicPdfNotAllowed("public URL did not return PDF content")
                        content_length = response.headers.get("content-length")
                        if content_length:
                            try:
                                declared = int(content_length)
                            except ValueError:
                                declared = 0
                            if declared > transfer_budget:
                                raise PublicPdfTransferLimit(
                                    "public task attachment/artifact transfer limit is 100 MiB"
                                )
                            if declared > storage_budget:
                                raise PublicPdfUnavailable("public PDF exceeds workspace storage")
                        prefix = b""
                        with partial.open("xb") as output:
                            async for chunk in response.aiter_bytes():
                                if not chunk:
                                    continue
                                written += len(chunk)
                                if written > transfer_budget:
                                    raise PublicPdfTransferLimit(
                                        "public task attachment/artifact transfer limit is 100 MiB"
                                    )
                                if written > storage_budget:
                                    raise PublicPdfUnavailable(
                                        "public PDF exceeds workspace storage"
                                    )
                                if len(prefix) < 5:
                                    prefix += chunk[: 5 - len(prefix)]
                                    if len(prefix) >= 5 and prefix != b"%PDF-":
                                        raise PublicPdfNotAllowed(
                                            "public URL content does not have a PDF signature"
                                        )
                                output.write(chunk)
                        if prefix != b"%PDF-":
                            raise PublicPdfNotAllowed(
                                "public URL content does not have a PDF signature"
                            )
                        break
            else:  # pragma: no cover - loop always exits or raises
                raise PublicPdfUnavailable("public PDF redirect limit exceeded")
            os.replace(partial, target)
        except Exception:
            if partial.exists() and not partial.is_symlink():
                partial.unlink()
            raise

        expires_at = now + ATTACHMENT_RETENTION_SECONDS
        self.store.record_downloaded_attachment(
            task_id=str(task["task_id"]),
            part_index=index,
            kind="public_pdf",
            original_name=original_url,
            path=str(target),
            bytes_written=written,
            downloaded_at=now,
            expires_at=expires_at,
        )
        result = {
            "status": "ok",
            "path": str(target),
            "url": response_url,
            "bytes": written,
            "expires_at": expires_at,
            "retention_days": 14,
            "idempotent": False,
        }
        self.store.event(
            "public_pdf.downloaded",
            result,
            task_id=str(task["task_id"]),
            group_id=str(task["group_id"]),
            agent=str(task["agent"]),
        )
        return result
