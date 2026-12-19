from __future__ import annotations

from azimuthd.core.edge.ports.paths import setting as deployment_setting
import base64
import binascii
import json
import mimetypes
from pathlib import Path
from typing import Any
from urllib.parse import urlparse

import httpx

from typing import TYPE_CHECKING
if TYPE_CHECKING:
    from azimuthd.surfaces.qq.product.business_store import BusinessStore


def http_user_agent():
    from azimuthd.core.capabilities.plugins.plugin_registry import call
    return (deployment_setting("CORTEX_QQ_HTTP_USER_AGENT")
            or call(None, "qq_http_user_agent", default="Azimuthd/1"))


def image_urls(inbound: dict[str, Any]) -> list[str]:
    metadata = inbound.get("metadata")
    if not isinstance(metadata, dict):
        return []
    urls: list[str] = []
    for part in metadata.get("parts") or []:
        if not isinstance(part, dict) or part.get("type") != "image_url":
            continue
        direct = part.get("url")
        nested = part.get("image_url")
        value = direct or (nested.get("url") if isinstance(nested, dict) else None)
        if value:
            urls.append(str(value))
    return urls


def _suffix(content_type: str, url: str) -> str:
    mime = content_type.split(";", 1)[0].strip().lower()
    suffix = mimetypes.guess_extension(mime) if mime.startswith("image/") else None
    if suffix == ".jpe":
        suffix = ".jpg"
    if suffix:
        return suffix
    candidate = Path(urlparse(url).path).suffix.lower()
    if candidate and len(candidate) <= 8:
        return candidate
    return ".bin"


def _decode_data_url(url: str) -> tuple[bytes, str]:
    header, separator, payload = url.partition(",")
    if not separator or not header.startswith("data:image/"):
        raise ValueError("unsupported data URL")
    mime = header[5:].split(";", 1)[0]
    try:
        if ";base64" in header:
            return base64.b64decode(payload, validate=True), mime
        return payload.encode("utf-8"), mime
    except (ValueError, binascii.Error) as exc:
        raise ValueError("invalid image data URL") from exc


class MediaStore:
    def __init__(
        self,
        root: str | Path,
        audit: BusinessStore,
        *,
        client_factory=httpx.AsyncClient,
    ) -> None:
        self.root = Path(root).resolve()
        self.root.mkdir(parents=True, exist_ok=True)
        self.audit = audit
        self.client_factory = client_factory

    async def snapshot(
        self,
        *,
        task_id: str,
        group_id: str,
        agent: str,
        inbound: dict[str, Any],
    ) -> list[str]:
        urls = image_urls(inbound)
        if not urls:
            self.audit.event(
                "media.none", {"count": 0}, task_id=task_id, group_id=group_id, agent=agent
            )
            return []
        directory = self.root / task_id
        directory.mkdir(parents=True, exist_ok=True)
        paths: list[str] = []
        for index, url in enumerate(urls, start=1):
            if url.startswith("data:"):
                raw, content_type = _decode_data_url(url)
                final_url = "data:image"
                status_code = None
            elif url.startswith(("http://", "https://")):
                timeout = httpx.Timeout(connect=15, read=60, write=30, pool=15)
                async with self.client_factory(
                    timeout=timeout,
                    follow_redirects=True,
                    headers={"User-Agent": http_user_agent()},
                ) as client:
                    response = await client.get(url)
                    response.raise_for_status()
                raw = response.content
                content_type = response.headers.get("content-type", "")
                final_url = str(response.url)
                status_code = response.status_code
            else:
                raise ValueError("image URL must use http, https, or data")
            target = directory / f"{index:03d}{_suffix(content_type, url)}"
            target.write_bytes(raw)
            paths.append(str(target))
            self.audit.event(
                "media.snapshotted",
                {
                    "index": index,
                    "source_url": url,
                    "final_url": final_url,
                    "content_type": content_type,
                    "status_code": status_code,
                    "response_headers": dict(response.headers) if status_code is not None else {},
                    "bytes": len(raw),
                    "path": str(target),
                },
                task_id=task_id,
                group_id=group_id,
                agent=agent,
            )
        manifest = directory / "manifest.json"
        manifest.write_text(
            json.dumps(
                {"task_id": task_id, "source_urls": urls, "paths": paths},
                ensure_ascii=False,
                separators=(",", ":"),
            ),
            encoding="utf-8",
        )
        return paths
