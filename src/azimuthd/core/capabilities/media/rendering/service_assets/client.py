from __future__ import annotations

import json
import os
from pathlib import Path
import stat
from typing import Any
from urllib.parse import urlparse
from ipaddress import ip_address

import httpx


class RenderServiceError(RuntimeError):
    """Preserve the service's structured error for a caller to correct input."""

    def __init__(self, status_code: int, payload: dict[str, Any]):
        self.status_code = status_code
        self.payload = payload
        super().__init__(json.dumps(payload, ensure_ascii=False))


class RenderServiceClient:
    """Small generic client for catalog/health checks and named renderers."""

    def __init__(self, base_url: str = "http://127.0.0.1:8792") -> None:
        parsed = urlparse(base_url)
        try:
            is_local = ip_address(parsed.hostname or "").is_loopback
        except ValueError:
            is_local = parsed.hostname == "localhost"
        if (
            parsed.scheme != "http"
            or not is_local
            or parsed.username
            or parsed.password
            or parsed.query
            or parsed.fragment
        ):
            raise ValueError("render service URL must be plain HTTP loopback")
        self.base_url = base_url.rstrip("/")
        self.trust_env = False

    @staticmethod
    def _read_preview(source: Path) -> bytes:
        flags = os.O_RDONLY | getattr(os, "O_NOFOLLOW", 0)
        descriptor = os.open(source, flags)
        try:
            info = os.fstat(descriptor)
            if not stat.S_ISREG(info.st_mode) or info.st_size > 8 * 1024 * 1024:
                raise ValueError("preview must be a bounded regular file")
            data = os.read(descriptor, 8 * 1024 * 1024 + 1)
        finally:
            os.close(descriptor)
        if len(data) > 8 * 1024 * 1024:
            raise ValueError("preview exceeds render service limit")
        return data

    async def health(self) -> dict[str, Any]:
        async with httpx.AsyncClient(timeout=5, trust_env=self.trust_env) as client:
            response = await client.get(self.base_url + "/health")
            response.raise_for_status()
            return response.json()

    async def render_tool_trace(
        self,
        payload: dict[str, Any],
        destination: Path,
        previews: dict[str, Path] | None = None,
        *,
        version: int = 2,
    ) -> Path:
        if version not in {1, 2}:
            raise ValueError("unsupported tool-trace renderer version")
        payload_bytes = json.dumps(payload, ensure_ascii=False).encode()
        if len(payload_bytes) > 2 * 1024 * 1024:
            raise ValueError("payload exceeds render service limit")
        files: list[tuple[str, tuple[str, bytes, str]]] = [
            ("payload", ("payload.json", payload_bytes, "application/json"))
        ]
        preview_total = 0
        for ref, source in (previews or {}).items():
            data = self._read_preview(source)
            preview_total += len(data)
            if preview_total > 32 * 1024 * 1024:
                raise ValueError("previews exceed render service limit")
            files.append((f"preview.{ref}", (source.name, data, "application/octet-stream")))
        async with httpx.AsyncClient(timeout=25, trust_env=self.trust_env) as client:
            async with client.stream(
                "POST",
                self.base_url + f"/v1/renderers/tool-trace/v{version}/render",
                files=files,
            ) as response:
                response.raise_for_status()
                body = bytearray()
                async for chunk in response.aiter_bytes():
                    body.extend(chunk)
                    if len(body) > 32 * 1024 * 1024:
                        raise ValueError("render response exceeds service limit")
        destination.write_bytes(body)
        return destination

    async def render_daily_report(
        self, payload: dict[str, Any], destination: Path,
        resources: dict[str, Path] | None = None,
    ) -> Path:
        return await self._render_document(payload, destination, resources, renderer="daily-report")

    async def render_markdown(
        self, payload: dict[str, Any], destination: Path,
        resources: dict[str, Path] | None = None,
    ) -> Path:
        return await self._render_document(payload, destination, resources, renderer="markdown")

    async def _render_document(
        self,
        payload: dict[str, Any],
        destination: Path,
        resources: dict[str, Path] | None = None,
        *, renderer: str,
    ) -> Path:
        payload_bytes = json.dumps(payload, ensure_ascii=False).encode()
        if len(payload_bytes) > 512 * 1024:
            raise ValueError("payload exceeds render service limit")
        files: list[tuple[str, tuple[str, bytes, str]]] = [
            ("payload", ("payload.json", payload_bytes, "application/json"))
        ]
        resource_total = 0
        for ref, source in (resources or {}).items():
            data = self._read_preview(source)
            resource_total += len(data)
            if resource_total > 32 * 1024 * 1024:
                raise ValueError("resources exceed render service limit")
            files.append((f"resource.{ref}", (source.name, data, "application/octet-stream")))
        async with httpx.AsyncClient(timeout=25, trust_env=self.trust_env) as client:
            async with client.stream(
                "POST",
                self.base_url + f"/v1/renderers/{renderer}/v1/render",
                files=files,
            ) as response:
                if renderer == "markdown" and response.is_error:
                    await response.aread()
                    try:
                        error = response.json()
                    except ValueError:
                        response.raise_for_status()
                    raise RenderServiceError(response.status_code, error)
                response.raise_for_status()
                body = bytearray()
                async for chunk in response.aiter_bytes():
                    body.extend(chunk)
                    if len(body) > 32 * 1024 * 1024:
                        raise ValueError("render response exceeds service limit")
        destination.write_bytes(body)
        return destination
