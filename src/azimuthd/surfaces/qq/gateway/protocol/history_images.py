from __future__ import annotations

from azimuthd.surfaces.qq.gateway.protocol.media import http_user_agent
import asyncio
import json
from pathlib import Path
import time
from typing import Any, Callable, Mapping

import httpx

from azimuthd.surfaces.qq.product.configs import ControllerConfig, GroupBinding
from typing import TYPE_CHECKING
if TYPE_CHECKING:
    from azimuthd.surfaces.qq.product.business_store import BusinessStore

from azimuthd.surfaces.qq.gateway.protocol.media import _decode_data_url, _suffix
from azimuthd.surfaces.qq.gateway.protocol.identities import signed_message_id


CACHE_DIRECTORY = ".qq-history-images"


def _positive_id(value: Any) -> str:
    text = str(value or "").strip()
    return text if text.isdigit() and int(text) > 0 else ""


def _metadata(value: Any) -> dict[str, Any]:
    if isinstance(value, dict):
        return value
    if isinstance(value, str) and value:
        try:
            parsed = json.loads(value)
        except json.JSONDecodeError:
            return {}
        return parsed if isinstance(parsed, dict) else {}
    return {}


def _image_urls(message: Mapping[str, Any]) -> list[str]:
    metadata = _metadata(message.get("metadata"))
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


def _timestamp(value: Any, fallback: float) -> float:
    try:
        timestamp = float(value or 0)
    except (TypeError, ValueError):
        return fallback
    if timestamp <= 0:
        return fallback
    # Accept either Unix seconds or the millisecond values sometimes returned
    # by gateway history implementations.
    if timestamp > 100_000_000_000:
        timestamp /= 1000
    return timestamp


class HistoryImageArchive:
    """Best-effort rolling image cache for explicitly enabled public groups."""

    def __init__(
        self,
        config: ControllerConfig,
        audit: BusinessStore,
        *,
        client_factory=httpx.AsyncClient,
        now: Callable[[], float] = time.time,
    ) -> None:
        self.audit = audit
        self.client_factory = client_factory
        self.now = now
        self._bindings = {
            binding.group_id: binding
            for binding in config.bindings.values()
            if binding.archives_history_images
        }
        self._lock = asyncio.Lock()

    def enabled(self, binding: GroupBinding) -> bool:
        return self._bindings.get(binding.group_id) == binding

    @property
    def enabled_group_ids(self) -> tuple[str, ...]:
        return tuple(sorted(self._bindings))

    async def archive(
        self,
        binding: GroupBinding,
        message: Mapping[str, Any],
    ) -> dict[str, Any]:
        if not self.enabled(binding):
            return {"status": "disabled", "paths": []}
        group_id = _positive_id(message.get("chat_id"))
        message_id = signed_message_id(message.get("message_id"))
        if group_id != binding.group_id or not message_id:
            return {"status": "invalid_message", "paths": []}
        urls = _image_urls(message)
        if not urls:
            return {"status": "no_images", "paths": []}

        received_at = _timestamp(message.get("timestamp"), self.now())
        retention_days = binding.history_image_retention_days
        assert retention_days is not None
        expires_at = received_at + retention_days * 86400
        if expires_at <= self.now():
            return {"status": "expired", "paths": [], "expires_at": expires_at}

        async with self._lock:
            existing = self._paths_for(binding, message_id)
            if existing:
                return {
                    "status": "exists",
                    "paths": existing,
                    "expires_at": expires_at,
                }
            try:
                downloaded = await self._download(urls)
                directory = self._message_directory(binding, message_id, create=True)
                self._clear_partial_directory(directory)
                paths: list[str] = []
                names: list[str] = []
                for index, (raw, content_type, source_url) in enumerate(downloaded, start=1):
                    name = f"{index:03d}{_suffix(content_type, source_url)}"
                    target = directory / name
                    target.write_bytes(raw)
                    paths.append(str(target))
                    names.append(name)
                manifest = {
                    "group_id": binding.group_id,
                    "message_id": message_id,
                    "received_at": received_at,
                    "expires_at": expires_at,
                    "files": names,
                }
                (directory / "manifest.json").write_text(
                    json.dumps(manifest, ensure_ascii=False, separators=(",", ":")),
                    encoding="utf-8",
                )
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                self.audit.event(
                    "history_image.archive_failed",
                    {
                        "message_id": message_id,
                        "error_kind": type(exc).__name__,
                        "error": str(exc),
                    },
                    group_id=binding.group_id,
                    agent=binding.agent,
                )
                return {
                    "status": "error",
                    "paths": [],
                    "error_kind": type(exc).__name__,
                }

        self.audit.event(
            "history_image.archived",
            {
                "message_id": message_id,
                "count": len(paths),
                "bytes": sum(len(item[0]) for item in downloaded),
                "paths": paths,
                "expires_at": expires_at,
            },
            group_id=binding.group_id,
            agent=binding.agent,
        )
        return {"status": "archived", "paths": paths, "expires_at": expires_at}

    def paths_for(self, group_id: str, message_id: str) -> list[str]:
        binding = self._bindings.get(_positive_id(group_id))
        normalized_message_id = signed_message_id(message_id)
        if binding is None or not normalized_message_id:
            return []
        return self._paths_for(binding, normalized_message_id)

    def enrich_messages(
        self,
        group_id: str,
        messages: list[dict[str, Any]],
    ) -> list[dict[str, Any]]:
        if _positive_id(group_id) not in self._bindings:
            return messages
        enriched: list[dict[str, Any]] = []
        for message in messages:
            paths = self.paths_for(group_id, str(message.get("message_id") or ""))
            if not paths:
                enriched.append(message)
                continue
            item = dict(message)
            item["image_paths"] = paths
            item["metadata"] = {**_metadata(message.get("metadata")), "image_paths": paths}
            enriched.append(item)
        return enriched

    async def cleanup_expired(self) -> dict[str, int]:
        cleaned = 0
        skipped = 0
        async with self._lock:
            for binding in self._bindings.values():
                root = self._cache_root(binding, create=False)
                if root is None:
                    continue
                for directory in root.iterdir():
                    if directory.is_symlink() or not directory.is_dir():
                        skipped += 1
                        continue
                    manifest_path = directory / "manifest.json"
                    manifest = self._read_manifest(manifest_path)
                    try:
                        expires_at = float((manifest or {}).get("expires_at") or 0)
                    except (TypeError, ValueError):
                        expires_at = 0
                    if manifest is None or expires_at <= 0 or expires_at > self.now():
                        skipped += 1
                        continue
                    if not self._manifest_matches(binding, directory.name, manifest):
                        skipped += 1
                        continue
                    children = list(directory.iterdir())
                    if any(child.is_symlink() or not child.is_file() for child in children):
                        skipped += 1
                        continue
                    for child in children:
                        child.unlink()
                    directory.rmdir()
                    cleaned += 1
                    self.audit.event(
                        "history_image.expired",
                        {"message_id": directory.name},
                        group_id=binding.group_id,
                        agent=binding.agent,
                    )
        return {"cleaned": cleaned, "skipped": skipped}

    async def _download(self, urls: list[str]) -> list[tuple[bytes, str, str]]:
        results: list[tuple[bytes, str, str]] = []
        timeout = httpx.Timeout(connect=15, read=60, write=30, pool=15)
        async with self.client_factory(
            timeout=timeout,
            follow_redirects=True,
            headers={"User-Agent": http_user_agent()},
        ) as client:
            for url in urls:
                if url.startswith("data:"):
                    raw, content_type = _decode_data_url(url)
                elif url.startswith(("http://", "https://")):
                    response = await client.get(url)
                    response.raise_for_status()
                    raw = response.content
                    content_type = response.headers.get("content-type", "")
                else:
                    raise ValueError("image URL must use http, https, or data")
                results.append((raw, content_type, url))
        return results

    def _cache_root(self, binding: GroupBinding, *, create: bool) -> Path | None:
        root = binding.workspace / CACHE_DIRECTORY
        if root.is_symlink():
            raise ValueError(f"history image cache root must not be a symlink: {root}")
        if create:
            root.mkdir(parents=True, exist_ok=True)
        elif not root.exists():
            return None
        if not root.is_dir():
            raise ValueError(f"history image cache root must be a directory: {root}")
        return root

    def _message_directory(
        self,
        binding: GroupBinding,
        message_id: str,
        *,
        create: bool,
    ) -> Path:
        root = self._cache_root(binding, create=create)
        if root is None:
            return binding.workspace / CACHE_DIRECTORY / message_id
        directory = root / message_id
        if directory.is_symlink():
            raise ValueError(f"history image message directory must not be a symlink: {directory}")
        if create:
            directory.mkdir(exist_ok=True)
        return directory

    def _paths_for(self, binding: GroupBinding, message_id: str) -> list[str]:
        try:
            directory = self._message_directory(binding, message_id, create=False)
        except ValueError:
            return []
        if not directory.exists() or directory.is_symlink() or not directory.is_dir():
            return []
        manifest = self._read_manifest(directory / "manifest.json")
        if manifest is None or not self._manifest_matches(binding, message_id, manifest):
            return []
        try:
            expires_at = float(manifest.get("expires_at") or 0)
        except (TypeError, ValueError):
            return []
        if expires_at <= self.now():
            return []
        paths: list[str] = []
        for name in manifest.get("files") or []:
            if not isinstance(name, str) or Path(name).name != name:
                return []
            target = directory / name
            if target.is_symlink() or not target.is_file():
                return []
            paths.append(str(target))
        return paths

    @staticmethod
    def _read_manifest(path: Path) -> dict[str, Any] | None:
        if path.is_symlink() or not path.is_file():
            return None
        try:
            value = json.loads(path.read_text(encoding="utf-8"))
        except (OSError, json.JSONDecodeError):
            return None
        return value if isinstance(value, dict) else None

    @staticmethod
    def _manifest_matches(
        binding: GroupBinding,
        message_id: str,
        manifest: Mapping[str, Any],
    ) -> bool:
        return (
            str(manifest.get("group_id") or "") == binding.group_id
            and str(manifest.get("message_id") or "") == message_id
            and isinstance(manifest.get("files"), list)
        )

    @staticmethod
    def _clear_partial_directory(directory: Path) -> None:
        for child in directory.iterdir():
            if child.is_symlink() or not child.is_file():
                raise ValueError(f"unsafe entry in history image cache: {child}")
        for child in directory.iterdir():
            child.unlink()
