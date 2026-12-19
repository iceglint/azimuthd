from __future__ import annotations

from azimuthd.surfaces.qq.gateway.protocol.media import http_user_agent
from azimuthd.surfaces.qq.gateway.protocol.history_protocol import ID_CURSOR

import asyncio
import base64
import hashlib
from datetime import datetime
import json
import os
from pathlib import Path
import re
import secrets
import shutil
import time
from typing import Any, TYPE_CHECKING
from urllib.parse import unquote, urlsplit
from zoneinfo import ZoneInfo

from azimuthd.surfaces.qq.gateway.protocol.history_protocol import history_provider, history_payload

import httpx

from azimuthd.surfaces.qq.gateway.local_gateway_media import GatewayError, is_silk_v3, voice_wav
if TYPE_CHECKING:
    from azimuthd.surfaces.qq.product.business_store import BusinessStore
    from azimuthd.surfaces.qq.product.configs import ControllerConfig, GroupBinding
    from azimuthd.surfaces.qq.gateway.protocol.client import QQClient


ATTACHMENT_RETENTION_SECONDS = 14 * 24 * 60 * 60
ATTACHMENT_KINDS = {"file", "video"}
HISTORY_MEDIA_KINDS = {"file", "video", "image", "record"}
HISTORY_LOOKUP_PAGE_SIZE = 100
HISTORY_LOOKUP_MAX_PAGES = 100

VOICE_SUFFIXES = {
    "audio/amr": ".amr",
    "audio/mpeg": ".mp3",
    "audio/mp3": ".mp3",
    "audio/mp4": ".m4a",
    "audio/x-m4a": ".m4a",
    "audio/ogg": ".ogg",
    "audio/wav": ".wav",
    "audio/x-wav": ".wav",
    "audio/flac": ".flac",
}


class AttachmentError(RuntimeError):
    pass


class AttachmentNotFound(AttachmentError):
    pass


class AttachmentUnavailable(AttachmentError):
    pass


class AttachmentStorageFull(AttachmentError):
    pass


class AttachmentTransferLimit(AttachmentError):
    pass


def _voice_name(name: str, media_type: str) -> str:
    safe = _safe_name(name, "voice")
    suffix = VOICE_SUFFIXES.get(media_type.lower())
    if suffix:
        stem = Path(safe).stem or "voice"
        return f"{stem}{suffix}"
    return safe if Path(safe).suffix else f"{safe}.m4a"


def _cached_voice_format(path: Path) -> str | None:
    try:
        with path.open("rb") as source:
            return "silk" if is_silk_v3(source.read(10)) else "native"
    except OSError:
        return None


def _inbound_from_task(task: dict[str, Any]) -> dict[str, Any]:
    value = task.get("inbound_json")
    if isinstance(value, str):
        try:
            value = json.loads(value)
        except json.JSONDecodeError:
            return {}
    return value if isinstance(value, dict) else {}


def _default_media_name(part: dict[str, Any], index: int, kind: str) -> str:
    if kind == "image":
        return _image_name(part, index)
    if kind == "voice":
        return str(part.get("name") or "voice.m4a")
    return str(part.get("name") or ("video" if kind == "video" else "file"))


def _build_media_reference(
    part: dict[str, Any],
    *,
    index: int,
    kind: str,
    copy_keys: tuple[str, ...],
    include_nested_image_url: bool = False,
    copy_dicts: bool = False,
) -> dict[str, Any]:
    reference: dict[str, Any] = {
        "index": index,
        "kind": kind,
        "name": _default_media_name(part, index, kind),
    }
    size = part.get("size")
    try:
        if size is not None and int(size) >= 0:
            reference["size"] = int(size)
    except (TypeError, ValueError):
        pass
    if include_nested_image_url and kind == "image" and not part.get("url"):
        nested = part.get("image_url")
        image_url = nested.get("url") if isinstance(nested, dict) else None
        if image_url:
            reference["url"] = str(image_url)
    for key in copy_keys:
        if part.get(key) is not None:
            val = part[key]
            reference[key] = dict(val) if (copy_dicts and isinstance(val, dict)) else str(val)
    return reference


def _project_prompt_media_references(references: list[dict[str, Any]]) -> list[dict[str, Any]]:
    return [
        {key: value for key, value in ref.items() if key in {"index", "kind", "name", "size"}}
        for ref in references
    ]


def attachment_references(task: dict[str, Any]) -> list[dict[str, Any]]:
    inbound = _inbound_from_task(task)
    metadata = inbound.get("metadata")
    if not isinstance(metadata, dict):
        return []
    references: list[dict[str, Any]] = []
    for part in metadata.get("parts") or []:
        if not isinstance(part, dict) or part.get("type") != "attachment":
            continue
        kind = str(part.get("kind") or "").lower()
        if kind not in ATTACHMENT_KINDS:
            continue
        references.append(
            _build_media_reference(
                part,
                index=len(references) + 1,
                kind=kind,
                copy_keys=("url", "file_id", "busid"),
            )
        )
    return references


def prompt_attachment_references(task: dict[str, Any]) -> list[dict[str, Any]]:
    return _project_prompt_media_references(attachment_references(task))


def _message_metadata(message: dict[str, Any]) -> dict[str, Any]:
    value = message.get("metadata")
    if isinstance(value, str):
        try:
            value = json.loads(value)
        except json.JSONDecodeError:
            return {}
    return value if isinstance(value, dict) else {}


def _image_name(part: dict[str, Any], index: int) -> str:
    explicit = str(part.get("name") or "").strip()
    if explicit:
        return explicit
    nested = part.get("image_url")
    url = str(
        part.get("url")
        or (nested.get("url") if isinstance(nested, dict) else "")
        or ""
    )
    if url:
        candidate = unquote(urlsplit(url).path.rsplit("/", 1)[-1]).strip()
        if candidate:
            return candidate
    return f"image-{index}"


_HISTORY_MEDIA_KEYS = (
    "url", "file_id", "busid", "record_locator", "local_audio",
    "archive_state", "qq_transcript", "codex_transcript",
    "source_group_id", "source_message_id", "source_media_index",
)


def history_media_references(message: dict[str, Any]) -> list[dict[str, Any]]:
    """Return safe one-based downloadable-media references for one QQ row."""
    references: list[dict[str, Any]] = []
    for part in _message_metadata(message).get("parts") or []:
        if not isinstance(part, dict):
            continue
        part_type = str(part.get("type") or "").lower()
        if part_type in {"image_url", "image"}:
            kind = "image"
        elif part_type in {"qq_record", "voice"}:
            kind = "voice"
        elif part_type == "attachment":
            kind = str(part.get("kind") or "").lower()
            if kind not in ATTACHMENT_KINDS:
                continue
        else:
            continue
        references.append(
            _build_media_reference(
                part,
                index=len(references) + 1,
                kind=kind,
                copy_keys=_HISTORY_MEDIA_KEYS,
                include_nested_image_url=True,
                copy_dicts=True,
            )
        )
    return references


def prompt_history_media_references(message: dict[str, Any]) -> list[dict[str, Any]]:
    return _project_prompt_media_references(history_media_references(message))


def _is_signed_int(value: Any) -> bool:
    text = str(value or "").strip()
    if not text:
        return False
    digits = text[1:] if text.startswith("-") else text
    return digits.isascii() and digits.isdigit()


def message_has_forward(message: dict[str, Any] | None) -> bool:
    """Return True when a stored or live QQ message carries a merged forward."""
    if not isinstance(message, dict):
        return False
    if message.get("forwards"):
        return True
    for parts in (
        _message_metadata(message).get("parts"),
        message.get("parts"),
        message.get("message"),
    ):
        if isinstance(parts, list) and any(
            isinstance(part, dict)
            and str(part.get("type") or "").lower() in {"forward", "forward_text"}
            for part in parts
        ):
            return True
    raw_text = str(message.get("content") or message.get("text") or message.get("raw_message") or "")
    return raw_text.startswith(("[合并转发", "[CQ:forward"))


def context_media_references(message: dict[str, Any] | None) -> list[dict[str, Any]]:
    """Extract 1-based media references (including expanded forward nodes) from controller_context."""
    if not isinstance(message, dict):
        return []
    references: list[dict[str, Any]] = []
    for part in message.get("parts") or []:
        if not isinstance(part, dict):
            continue
        part_type = str(part.get("type") or "").lower()
        raw_kind = str(part.get("kind") or "").lower()
        if part_type == "voice" or raw_kind == "voice":
            kind = "voice"
        elif part_type == "media" and raw_kind in {"image", "file", "video"}:
            kind = raw_kind
        else:
            continue
        raw_idx = part.get("media_index")
        index = int(raw_idx) if isinstance(raw_idx, int) and raw_idx >= 1 else (len(references) + 1)
        reference = _build_media_reference(
            part,
            index=index,
            kind=kind,
            copy_keys=("url", "file_id", "busid", "record_locator"),
        )
        reference["_from_live_context"] = True
        origin = part.get("forward_origin")
        if isinstance(origin, dict):
            reference["forward_origin"] = dict(origin)
            node_path = origin.get("node_path")
            if isinstance(node_path, list):
                joined = "/".join(str(item) for item in node_path if str(item))
                if joined:
                    reference["forward_node"] = joined
        references.append(reference)
    references.sort(key=lambda item: int(item["index"]))
    return references


def _safe_name(value: str, kind: str) -> str:
    name = str(value or "").replace("\\", "/").rsplit("/", 1)[-1]
    name = "".join(char for char in name if ord(char) >= 32 and char != "\x7f").strip()
    name = re.sub(r"\s+", " ", name)
    if not name or name in {".", ".."}:
        name = "video" if kind == "video" else "voice.m4a" if kind == "voice" else "file"
    if len(name) > 180:
        suffix = Path(name).suffix[:20]
        name = name[: 180 - len(suffix)] + suffix
    return name


def _http_url(value: Any) -> str:
    text = str(value or "")
    return text if text.startswith(("http://", "https://")) else ""


class AttachmentService:
    def __init__(
        self,
        config: ControllerConfig,
        store: BusinessStore,
        *,
        qq: "QQClient | None" = None,
        client_factory=httpx.AsyncClient,
        clock=time.time,
    ) -> None:
        self.config = config
        self.store = store
        self.client_factory = client_factory
        self.qq = qq
        self.clock = clock
        self._download_lock = asyncio.Lock()

    def _binding_for_task(self, task: dict[str, Any]) -> GroupBinding:
        group_id = str(task.get("group_id") or "")
        binding = self.config.bindings.get(group_id)
        if binding is None:
            raise AttachmentNotFound("task is not bound to an Agent workspace")
        return binding

    def _cache_reusable(self,record,now):
        method=getattr(self.store,'cache_reusable',None)
        return method(record,now) if method else record and record.get('cleaned_at') is None and float(record['expires_at'])>now

    async def _napcat_action(self, action: str, payload: dict[str, Any]) -> Any:
        if self.config.napcat_base_url is None:
            raise AttachmentUnavailable("direct NapCat access is not configured")
        timeout = httpx.Timeout(connect=10, read=30, write=15, pool=10)
        async with self.client_factory(timeout=timeout) as client:
            response = await client.post(
                f"{self.config.napcat_base_url}/{action}", json=payload
            )
            response.raise_for_status()
            body = response.json()
        if body.get("status") != "ok" or int(body.get("retcode") or 0) != 0:
            raise AttachmentUnavailable(
                str(body.get("wording") or body.get("message") or action)
            )
        return body.get("data")

    async def _historical_message_data(
        self,
        group_id: str,
        message_id: str,
    ) -> dict[str, Any]:
        """Resolve an old OneBot message even after NapCat loses its ID map."""
        try:
            data = await self._napcat_action(
                "get_msg", {"message_id": int(message_id)}
            )
            if isinstance(data, dict):
                return data
        except AttachmentUnavailable:
            pass

        cursor: str | None = None
        seen_cursors: set[str] = set()
        for _page in range(HISTORY_LOOKUP_MAX_PAGES):
            payload: dict[str, Any] = {
                "group_id": str(group_id),
                "count": HISTORY_LOOKUP_PAGE_SIZE,
                "reverse_order": cursor is not None,
                "disable_get_url": True,
            }
            if cursor is not None:
                payload["message_seq"] = cursor
            try:
                page = await self._napcat_action(
                    "get_group_msg_history", payload
                )
            except Exception as exc:
                raise AttachmentUnavailable(
                    f"QQ history lookup is unavailable: {type(exc).__name__}"
                ) from exc
            messages = (
                page.get("messages")
                if isinstance(page, dict) and isinstance(page.get("messages"), list)
                else []
            )
            if not messages:
                break
            for message in messages:
                if (
                    isinstance(message, dict)
                    and str(message.get("message_id") or "") == str(message_id)
                ):
                    if isinstance(message.get("message"), list) and message["message"]:
                        return message
                    try:
                        refreshed = await self._napcat_action(
                            "get_msg", {"message_id": int(message_id)}
                        )
                    except Exception as exc:
                        raise AttachmentUnavailable(
                            f"QQ history message refresh failed: {type(exc).__name__}"
                        ) from exc
                    if isinstance(refreshed, dict):
                        return refreshed
                    break
            first = messages[0]
            next_cursor = (
                str(first.get("message_id") or "")
                if isinstance(first, dict)
                else ""
            )
            if not next_cursor or next_cursor in seen_cursors:
                break
            seen_cursors.add(next_cursor)
            cursor = next_cursor
        raise AttachmentUnavailable("historical QQ message was not found in group history")

    async def _expand_napcat_forward_nodes(
        self,
        nodes: list[Any],
        *,
        outer_message_id: str,
        root_part_index: int,
        path_prefix: list[str],
        media_counter: list[int],
        depth: int,
        seen_ids: set[str],
    ) -> list[dict[str, Any]]:
        if depth > 4:
            return []
        refs: list[dict[str, Any]] = []
        for ordinal, raw_node in enumerate(nodes, start=1):
            if not isinstance(raw_node, dict):
                continue
            node_path = [*path_prefix, f"n{ordinal}"]
            segments = raw_node.get("content")
            if not isinstance(segments, list):
                segments = raw_node.get("message")
            if not isinstance(segments, list):
                continue
            for pos, seg in enumerate(segments, start=1):
                if not isinstance(seg, dict):
                    continue
                seg_kind = str(seg.get("type") or "").strip().lower()
                seg_data = seg.get("data") if isinstance(seg.get("data"), dict) else {}
                if seg_kind == "image":
                    media_counter[0] += 1
                    idx = media_counter[0]
                    url = _http_url(seg_data.get("url")) or _http_url(seg_data.get("file"))
                    joined_path = "/".join(node_path)
                    ref: dict[str, Any] = {
                        "index": idx,
                        "kind": "image",
                        "name": _image_name(
                            {
                                "name": seg_data.get("file_name") or seg_data.get("name"),
                                "url": url,
                            },
                            idx,
                        ),
                        "forward_origin": {
                            "outer_message_id": str(outer_message_id),
                            "forward_part_index": root_part_index,
                            "node_path": list(node_path),
                            "node_part_index": pos,
                        },
                        "forward_node": joined_path,
                        "_from_live_context": True,
                    }
                    if url:
                        ref["url"] = url
                    refs.append(ref)
                elif seg_kind == "forward":
                    fid = str(seg_data.get("id") or seg_data.get("forward_id") or "").strip()
                    inline = seg_data.get("content")
                    child_nodes: list[Any] = []
                    next_seen = set(seen_ids)
                    if isinstance(inline, list):
                        child_nodes = inline
                    elif fid and fid not in next_seen:
                        next_seen.add(fid)
                        try:
                            fdata = await self._napcat_action("get_forward_msg", {"id": fid})
                            if isinstance(fdata, dict):
                                child_nodes = (
                                    fdata.get("messages")
                                    or fdata.get("content")
                                    or fdata.get("message")
                                    or []
                                )
                        except AttachmentUnavailable:
                            child_nodes = []
                    if child_nodes:
                        refs.extend(
                            await self._expand_napcat_forward_nodes(
                                child_nodes,
                                outer_message_id=outer_message_id,
                                root_part_index=root_part_index,
                                path_prefix=[*node_path, f"f{pos}"],
                                media_counter=media_counter,
                                depth=depth + 1,
                                seen_ids=next_seen,
                            )
                        )
        return refs

    async def _expanded_history_media_references(
        self,
        group_id: str,
        message_id: str,
        message: dict[str, Any] | None = None,
    ) -> list[dict[str, Any]]:
        if (
            self.qq is not None
            and hasattr(self.qq, "controller_context")
            and _is_signed_int(group_id)
            and _is_signed_int(message_id)
        ):
            try:
                snapshot = await self.qq.controller_context(
                    group_id=group_id,
                    current_message_id=message_id,
                    before=0,
                )
                refs = context_media_references(snapshot.get("current"))
                if refs:
                    return refs
            except Exception:
                pass
        if self.config.napcat_base_url is None:
            return []
        base_refs = history_media_references(message) if isinstance(message, dict) else []
        media_counter = [len(base_refs)]
        forward_specs: list[tuple[int, str, list[Any]]] = []
        if isinstance(message, dict):
            for pos, part in enumerate(_message_metadata(message).get("parts") or [], start=1):
                if isinstance(part, dict) and part.get("type") in {"forward_text", "forward"}:
                    fid = str(part.get("forward_id") or part.get("id") or "").strip()
                    inline = part.get("content") if isinstance(part.get("content"), list) else []
                    if fid or inline:
                        forward_specs.append((pos, fid, inline))
        if not forward_specs and _is_signed_int(message_id):
            try:
                raw_msg = await self._historical_message_data(group_id, message_id)
            except AttachmentUnavailable:
                raw_msg = {}
            media_counter = [0]
            base_refs = []
            for pos, seg in enumerate(raw_msg.get("message") or [], start=1):
                if not isinstance(seg, dict):
                    continue
                skind = str(seg.get("type") or "").lower()
                sdata = seg.get("data") if isinstance(seg.get("data"), dict) else {}
                if skind in HISTORY_MEDIA_KINDS:
                    media_counter[0] += 1
                    idx = media_counter[0]
                    mapped_kind = "voice" if skind == "record" else skind
                    url = _http_url(sdata.get("url")) or _http_url(sdata.get("file"))
                    item: dict[str, Any] = {
                        "index": idx,
                        "kind": mapped_kind,
                        "name": _image_name({"name": sdata.get("name"), "url": url}, idx)
                        if mapped_kind == "image"
                        else str(sdata.get("name") or sdata.get("file") or mapped_kind),
                        "_from_live_context": True,
                    }
                    if url:
                        item["url"] = url
                    base_refs.append(item)
                elif skind == "forward":
                    fid = str(sdata.get("id") or sdata.get("forward_id") or "").strip()
                    inline = sdata.get("content") if isinstance(sdata.get("content"), list) else []
                    if fid or inline:
                        forward_specs.append((pos, fid, inline))
        expanded: list[dict[str, Any]] = list(base_refs)
        for root_pos, fid, inline in forward_specs:
            nodes = list(inline)
            seen = set()
            if not nodes and fid:
                seen.add(fid)
                try:
                    fdata = await self._napcat_action("get_forward_msg", {"id": fid})
                    if isinstance(fdata, dict):
                        nodes = (
                            fdata.get("messages")
                            or fdata.get("content")
                            or fdata.get("message")
                            or []
                        )
                except AttachmentUnavailable:
                    nodes = []
            if nodes:
                expanded.extend(
                    await self._expand_napcat_forward_nodes(
                        nodes,
                        outer_message_id=message_id,
                        root_part_index=root_pos,
                        path_prefix=[],
                        media_counter=media_counter,
                        depth=1,
                        seen_ids=seen,
                    )
                )
        return expanded

    async def _source_url(
        self,
        task: dict[str, Any],
        reference: dict[str, Any],
        *,
        source_group_id: str | None = None,
        source_message_id: str | None = None,
        history_media: bool = False,
    ) -> str:
        group_id = str(source_group_id or task["group_id"])
        message_id = str(source_message_id or task["source_message_id"])
        if reference.get("forward_origin") or reference.get("forward_node"):
            direct_live = _http_url(reference.get("url"))
            if reference.get("_from_live_context") and direct_live:
                return direct_live
            expanded = await self._expanded_history_media_references(
                group_id, message_id, None
            )
            wanted_idx = int(reference["index"])
            wanted_node = reference.get("forward_node")
            for candidate in expanded:
                if int(candidate.get("index") or 0) != wanted_idx:
                    continue
                if wanted_node and candidate.get("forward_node") != wanted_node:
                    continue
                fresh_url = _http_url(candidate.get("url"))
                if fresh_url:
                    return fresh_url
            if direct_live:
                return direct_live
            raise AttachmentUnavailable("QQ forward attachment URL is unavailable")
        if self.config.napcat_base_url is None:
            if self.qq is None:
                raise AttachmentUnavailable("remote attachment resolver is unavailable")
            try:
                if history_media:
                    return await self.qq.resolve_attachment(
                        task,
                        reference,
                        source_group_id=group_id,
                        source_message_id=message_id,
                        history_media=True,
                    )
                return await self.qq.resolve_attachment(task, reference)
            except Exception as exc:
                direct = _http_url(reference.get("url"))
                if direct:
                    return direct
                raise AttachmentUnavailable(
                    f"QQ attachment URL is unavailable: {type(exc).__name__}"
                ) from exc
        kind = str(reference["kind"])
        if kind == "file" and reference.get("file_id"):
            payload: dict[str, Any] = {
                "group_id": int(group_id),
                "file_id": str(reference["file_id"]),
            }
            if reference.get("busid"):
                try:
                    payload["busid"] = int(str(reference["busid"]))
                except ValueError:
                    pass
            try:
                data = await self._napcat_action("get_group_file_url", payload)
                fresh = _http_url((data or {}).get("url"))
                if fresh:
                    return fresh
            except Exception as exc:
                self.store.event(
                    "attachment.url_refresh_failed",
                    {
                        "part_index": reference["index"],
                        "error_kind": type(exc).__name__,
                        "error": str(exc),
                    },
                    task_id=str(task["task_id"]),
                    group_id=str(task["group_id"]),
                    agent=str(task["agent"]),
                )

        direct = _http_url(reference.get("url"))
        if direct and kind != "image" and not history_media:
            return direct

        try:
            data = (
                await self._historical_message_data(group_id, message_id)
                if history_media
                else await self._napcat_action(
                    "get_msg", {"message_id": int(message_id)}
                )
            )
        except Exception as exc:
            if direct:
                return direct
            raise AttachmentUnavailable(
                f"QQ attachment URL is unavailable: {type(exc).__name__}"
            ) from exc
        wanted_occurrence = int(reference["index"])
        seen = 0
        counted_kinds = HISTORY_MEDIA_KINDS if history_media else ATTACHMENT_KINDS
        for segment in (data or {}).get("message") or []:
            if not isinstance(segment, dict):
                continue
            segment_kind = str(segment.get("type") or "").lower()
            if segment_kind not in counted_kinds:
                continue
            seen += 1
            if seen != wanted_occurrence:
                continue
            segment_data = segment.get("data")
            if isinstance(segment_data, dict):
                value = _http_url(segment_data.get("url")) or _http_url(
                    segment_data.get("file")
                )
                if value:
                    return value
        if direct:
            return direct
        raise AttachmentUnavailable("QQ attachment URL is unavailable")

    def _owned_roots(
        self, binding: GroupBinding, *, require_data_mount: bool = False
    ) -> tuple[Path, Path]:
        workspace = binding.workspace.resolve()
        root = workspace / ".qq-attachments"
        storage_mount = self.config.attachment_storage_mount
        if storage_mount is not None:
            if not os.path.ismount(storage_mount):
                raise AttachmentError("attachment storage mount is unavailable")
            expected = storage_mount / "downloads" / binding.group_id
            if expected.is_symlink() or (expected.exists() and not expected.is_dir()):
                raise AttachmentError("attachment storage target is unavailable")
            # Routes created after the data-disk migration have no pre-created
            # cache or workspace link. Materialize that same configured layout
            # on first use, only after checking the actual mount. Never replace
            # an existing directory/link belonging to a different layout.
            if root.is_symlink():
                if root.resolve() != expected.resolve():
                    raise AttachmentError("attachment root points to an unexpected target")
            elif root.exists():
                raise AttachmentError("attachment root is not the configured symlink")
            expected.mkdir(parents=True, exist_ok=True)
            try:
                root.symlink_to(expected, target_is_directory=True)
            except FileExistsError:
                pass  # Another request may have initialized this same route.
            if not root.is_symlink():
                raise AttachmentError("attachment root is not the configured symlink")
            try:
                resolved_root = root.resolve(strict=True)
                resolved_expected = expected.resolve(strict=True)
            except OSError as exc:
                raise AttachmentError("attachment storage target is unavailable") from exc
            if resolved_root != resolved_expected:
                raise AttachmentError("attachment root points to an unexpected target")
            return root, resolved_expected
        if require_data_mount:
            raise AttachmentError("attachment data-disk mount is not configured")
        root.mkdir(parents=True, exist_ok=True)
        if root.is_symlink() or not root.is_dir():
            raise AttachmentError("attachment root is not a real directory")
        if root.resolve() != root:
            raise AttachmentError("attachment root resolves outside the workspace")
        return root, root

    @staticmethod
    def _public_input_roots(binding: GroupBinding) -> tuple[Path, Path]:
        workspace = binding.workspace.resolve()
        root = workspace / ".qq-inputs"
        root.mkdir(parents=True, exist_ok=True)
        if root.is_symlink() or not root.is_dir() or root.resolve() != root:
            raise AttachmentError("public input root resolves outside the workspace")
        return root, root

    @staticmethod
    def _public_input_root(binding: GroupBinding) -> Path:
        root, _ = AttachmentService._public_input_roots(binding)
        return root

    def _roots_for_kind(self, binding: GroupBinding, kind: str) -> tuple[Path, Path]:
        return (
            self._public_input_roots(binding)
            if kind == "public_pdf"
            else self._owned_roots(binding)
        )

    @staticmethod
    def _physical_owned_path(
        path: Path,
        logical_root: Path,
        physical_root: Path,
    ) -> Path | None:
        try:
            relative = path.relative_to(logical_root)
        except ValueError:
            return None
        return physical_root / relative

    @staticmethod
    def _regular_owned_file(path: Path, root: Path) -> bool:
        try:
            path.relative_to(root)
        except ValueError:
            return False
        if path.is_symlink() or not path.is_file():
            return False
        current = path.parent
        while current != root:
            if current.is_symlink():
                return False
            current = current.parent
        return True

    @staticmethod
    def _remove_empty_ancestors(path: Path, root: Path) -> None:
        current = path
        while current != root:
            if current.is_symlink():
                return
            try:
                current.rmdir()
            except OSError:
                return
            current = current.parent

    async def download(self, task: dict[str, Any], part_index: int) -> dict[str, Any]:
        async with self._download_lock:
            return await self._download_locked(task, part_index)

    @staticmethod
    def _context_messages(
        snapshot: dict[str, Any], *, current_and_reply_only: bool = False
    ) -> list[tuple[str, dict[str, Any]]]:
        from azimuthd.surfaces.qq.gateway.protocol.history import iter_snapshot_tagged_messages
        return [
            (scope, message)
            for scope, message in iter_snapshot_tagged_messages(
                snapshot, current_and_reply_only=current_and_reply_only
            )
            if isinstance(message, dict)
        ]

    @staticmethod
    def _typed_failure(exc: Exception) -> tuple[str, str]:
        if isinstance(exc, AttachmentNotFound):
            return "not_found", type(exc).__name__
        if isinstance(exc, AttachmentStorageFull):
            return "insufficient_storage", type(exc).__name__
        if isinstance(exc, AttachmentTransferLimit):
            return "task_transfer_limit", type(exc).__name__
        if isinstance(exc, AttachmentUnavailable):
            return "source_unavailable", type(exc).__name__
        return "error", type(exc).__name__

    async def materialize_context_snapshot(
        self,
        task: dict[str, Any],
        snapshot: dict[str, Any],
        *,
        current_and_reply_only: bool = False,
    ) -> dict[str, Any]:
        """Eagerly prepare selected image/voice objects, fail-open per object."""
        now = float(self.clock())
        try:
            await self.cleanup_expired(now=now)
        except Exception as exc:
            self.store.event(
                "context_media.cleanup_failed",
                {"error_kind": type(exc).__name__},
                task_id=str(task["task_id"]),
                group_id=str(task["group_id"]),
                agent=str(task["agent"]),
            )
        for scope, message in self._context_messages(
            snapshot, current_and_reply_only=current_and_reply_only
        ):
            for part in message.get("parts") or []:
                if not isinstance(part, dict):
                    continue
                kind = str(part.get("kind") or "")
                if kind in {"file", "video"}:
                    part["materialization_status"] = "not_materialized"
                    continue
                if kind not in {"image", "voice"}:
                    continue
                try:
                    result = await self._materialize_context_part(
                        task=task,
                        message=message,
                        part=part,
                        scope=scope,
                        now=now,
                    )
                except Exception as exc:
                    status, error_kind = self._typed_failure(exc)
                    part["materialization_status"] = status
                    part["error_kind"] = error_kind
                    self.store.event(
                        "context_media.failed",
                        {
                            "source_group_id": str(message.get("group_id") or task["group_id"]),
                            "source_message_id": str(message.get("message_id") or ""),
                            "media_index": int(part.get("media_index") or 0),
                            "kind": kind,
                            "status": status,
                            "error_kind": error_kind,
                        },
                        task_id=str(task["task_id"]),
                        group_id=str(task["group_id"]),
                        agent=str(task["agent"]),
                    )
                else:
                    part["materialization_status"] = "ok"
                    part["local_path"] = str(result["path"])
                    part["expires_at"] = float(result["expires_at"])
        return snapshot

    async def current_voice_content(self, task: dict[str, Any], reference: dict[str, Any]) -> bytes:
        """Fetch only the task's current recording in a decoder-supported format."""
        async with self._download_lock:
            return await self._current_voice_content_locked(task, reference)

    async def history_voice_content(
        self,
        task: dict[str, Any],
        *,
        source_group_id: str,
        source_message_id: str,
        media_index: int,
    ) -> bytes:
        """Fetch one exact historical recording in a decoder-supported format."""

        async with self._download_lock:
            reference = await self._history_voice_reference(
                source_group_id=source_group_id,
                source_message_id=source_message_id,
                media_index=media_index,
            )
            return await self._current_voice_content_locked(
                task,
                reference,
                source_group_id=source_group_id,
                source_message_id=source_message_id,
            )

    async def _history_voice_reference(
        self,
        *,
        source_group_id: str,
        source_message_id: str,
        media_index: int,
    ) -> dict[str, Any]:
        if self.qq is None:
            raise AttachmentUnavailable("QQ history lookup is unavailable")
        try:
            message = await self.qq.message_by_id(
                source_group_id, source_message_id
            )
        except Exception as exc:
            raise AttachmentUnavailable(
                f"QQ history lookup failed: {type(exc).__name__}"
            ) from exc
        if message is None:
            raise AttachmentNotFound("historical QQ message was not found")
        references = history_media_references(message)
        if media_index < 1 or media_index > len(references):
            raise AttachmentNotFound(
                "downloadable media index does not exist on this historical message"
            )
        reference = references[media_index - 1]
        if reference.get("kind") != "voice":
            raise AttachmentNotFound("selected historical media is not voice")
        return reference

    async def history_voice_transcript(
        self,
        *,
        source_group_id: str,
        source_message_id: str,
        media_index: int,
        source: str,
    ) -> str:
        reference = await self._history_voice_reference(
            source_group_id=source_group_id,
            source_message_id=source_message_id,
            media_index=media_index,
        )
        value = reference.get(f"{source}_transcript")
        return str(value.get("text") or "").strip() if isinstance(value, dict) else ""

    async def _current_voice_content_locked(
        self,
        task: dict[str, Any],
        reference: dict[str, Any],
        *,
        source_group_id: str | None = None,
        source_message_id: str | None = None,
    ) -> bytes:
        limit = self.config.public_task_transfer_limit_bytes
        binding = self._binding_for_task(task)
        if binding.is_public:
            usage = self.store.task_transfer_usage(str(task["task_id"]))
            limit -= int(usage["total_bytes"])
            if limit <= 0:
                raise AttachmentTransferLimit(
                    "public task transfer limit is exhausted"
                )
        group_id = str(source_group_id or task["group_id"])
        message_id = str(source_message_id or task["source_message_id"])
        archived = await self._archive_first_voice_content(
            task,
            reference,
            source_group_id=group_id,
            source_message_id=message_id,
        )
        content, media_type = archived if archived is not None else (None, "audio/wav")
        if content is None and self.config.napcat_base_url is None:
            content, media_type = await self._voice_content(
                task, source_group_id=group_id,
                source_message_id=message_id,
                media_index=int(reference["index"]), part=reference, limit=limit,
            )
        elif content is None:
            locator = str(reference.get("record_locator") or reference.get("url") or "")
            if not locator:
                raise AttachmentUnavailable("voice_locator_missing")
            try:
                data = await self._napcat_action("get_record", {"file": locator, "out_format": "wav"})
            except AttachmentUnavailable:
                # message-ID gateway may keep an expired PTT URL in its media cache. Its
                # anchored history path rehydrates the original media node/URL;
                # get_msg alone only returns the same cached record. Retry once,
                # never switch to another recording or scan unrelated history.
                if history_provider(_inbound_from_task(task)) != ID_CURSOR:
                    raise
                source_id = message_id
                page = await self._napcat_action(
                    "get_group_msg_history",
                    history_payload(ID_CURSOR, group_id, source_id, 1),
                )
                matched = any(
                    isinstance(message, dict)
                    and str(message.get("message_id")) == source_id
                    and str(message.get("group_id")) == group_id
                    and any(isinstance(part, dict) and part.get("type") == "record"
                            and isinstance(part.get("data"), dict)
                            and locator in {part["data"].get("file"), part["data"].get("url")}
                            for part in message.get("message", []))
                    for message in page.get("messages", [])
                )
                if not matched:
                    raise AttachmentUnavailable("voice_source_refresh_mismatch")
                data = await self._napcat_action("get_record", {"file": locator, "out_format": "wav"})
            encoded = data.get("base64")
            if encoded:
                if len(encoded) > (limit + 2) // 3 * 4:
                    raise AttachmentTransferLimit("voice exceeds transfer limit")
                try:
                    content = base64.b64decode(encoded, validate=True)
                except (ValueError, TypeError) as exc:
                    raise AttachmentUnavailable("voice_invalid_base64") from exc
            else:
                value = str(data.get("url") or data.get("file") or "")
                if _http_url(value):
                    async with self.client_factory(timeout=30, follow_redirects=True) as client:
                        async with client.stream("GET", value) as response:
                            response.raise_for_status()
                            chunks = bytearray()
                            async for chunk in response.aiter_bytes():
                                chunks.extend(chunk)
                                if len(chunks) > limit:
                                    raise AttachmentTransferLimit("voice exceeds transfer limit")
                            content = bytes(chunks)
                else:
                    path = Path(value)
                    if not value or path.is_symlink() or not path.is_file():
                        raise AttachmentUnavailable("voice_download_unavailable")
                    if path.stat().st_size > limit:
                        raise AttachmentTransferLimit("voice exceeds transfer limit")
                    content = path.read_bytes()
        content, media_type = await self._normalize_voice(task, content, media_type, limit=limit)
        if len(content) > limit:
            raise AttachmentTransferLimit("voice exceeds transfer limit")
        # Persist acquired bytes under the existing managed-media retention policy.
        from azimuthd.surfaces.qq.gateway.protocol.voice_audit import VoiceAudit
        import uuid
        name = _voice_name('voice-' + uuid.uuid4().hex, media_type)
        now = self.clock()
        # This reserved ledger locator accounts for bytes even if archiving is
        # unavailable. It is never described as an available material path.
        path = binding.workspace / '.qq-attachments' / name
        physical_path = None
        archive_error = None
        try:
            logical_root, physical_root = self._owned_roots(binding)
            path = logical_root / name
            physical_path = physical_root / name
            physical_path.write_bytes(content)
        except Exception as exc:
            archive_error = exc
            if physical_path is not None:
                try:
                    physical_path.unlink(missing_ok=True)
                except OSError:
                    pass
        self.store.record_downloaded_attachment(
            task_id=str(task['task_id']),
            part_index=self.store.next_public_input_index(str(task['task_id'])),
            kind='voice', original_name='voice-' + str(reference['index']),
            path=str(path), bytes_written=len(content), downloaded_at=now,
            expires_at=now + ATTACHMENT_RETENTION_SECONDS)
        archive_fields = (
            {'path': str(path)} if archive_error is None else
            {'reserved_path': str(path), 'error_kind': type(archive_error).__name__,
             'error': str(archive_error), 'reason': 'voice_archive_failed'}
        )
        VoiceAudit(self.store).record(task, reference['index'], 'audio',
            'ok' if archive_error is None else 'failed',
            group_id=source_group_id, message_id=source_message_id,
            reference=reference, bytes=len(content), bytes_acquired=True,
            expires_at=now + ATTACHMENT_RETENTION_SECONDS, **archive_fields)
        return content

    async def _archive_first_voice_content(
        self,
        task: dict[str, Any],
        reference: dict[str, Any],
        *,
        source_group_id: str,
        source_message_id: str,
    ) -> tuple[bytes, str] | None:
        """Ask the identity-bound archive bridge before touching local QQ media."""
        if self.qq is None:
            return None
        try:
            content, media_type = await self.qq.download_voice(
                task,
                source_group_id=source_group_id,
                source_message_id=source_message_id,
                media_index=int(reference["index"]),
            )
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            if self.config.napcat_base_url is None:
                # The remote bridge already owns archive-to-source fallback;
                # repeating the same request cannot select a different source.
                raise AttachmentUnavailable(
                    f"remote QQ voice is unavailable: {type(exc).__name__}"
                ) from exc
            # The metadata can outlive a missing/corrupt archive. Preserve the
            # local OneBot source retrieval as the bounded recovery path.
            return None
        if content:
            return content, media_type
        if self.config.napcat_base_url is None:
            raise AttachmentUnavailable("voice_empty_download")
        return None

    async def _voice_content(
        self,
        task: dict[str, Any],
        *,
        source_group_id: str,
        source_message_id: str,
        media_index: int,
        part: dict[str, Any],
        limit: int,
        cached_silk: Path | None = None,
    ) -> tuple[bytes, str]:
        if cached_silk is not None:
            try:
                content = await asyncio.to_thread(cached_silk.read_bytes)
            except FileNotFoundError:
                pass
            else:
                if is_silk_v3(content):
                    return await self._normalize_voice(task, content, "audio/wav", limit=limit)
        content, mime = await self._fetch_voice_content(
            task, source_group_id=source_group_id, source_message_id=source_message_id,
            media_index=media_index, part=part,
        )
        return await self._normalize_voice(task, content, mime, limit=limit)

    async def _normalize_voice(self, task, content, mime, *, limit):
        if not content:
            raise AttachmentUnavailable("voice_empty_download")
        if is_silk_v3(content):
            _, physical_root = self._owned_roots(self._binding_for_task(task))
            available = shutil.disk_usage(physical_root).free - self.config.attachment_min_free_bytes - len(content)
            if available <= 44:
                raise AttachmentStorageFull("insufficient data-disk storage for voice decoding")
            try:
                return await voice_wav(content, min(available, limit), 30, physical_root), "audio/wav"
            except GatewayError as exc:
                if exc.status == 413:
                    if available < limit:
                        raise AttachmentStorageFull("decoded voice exceeds available storage") from exc
                    raise AttachmentTransferLimit("decoded voice exceeds transfer limit") from exc
                raise AttachmentUnavailable(exc.code) from exc
        if content[:4] == b"RIFF" and content[8:12] == b"WAVE":
            mime = "audio/wav"
        elif content[4:8] == b"ftyp":
            mime = "audio/mp4"
        elif content.startswith(b"ID3"):
            mime = "audio/mpeg"
        elif content.startswith(b"OggS"):
            mime = "audio/ogg"
        elif content.startswith(b"#!AMR"):
            mime = "audio/amr"
        elif content.startswith(b"fLaC"):
            mime = "audio/flac"
        return content, mime

    async def _fetch_voice_content(
        self,
        task: dict[str, Any],
        *,
        source_group_id: str,
        source_message_id: str,
        media_index: int,
        part: dict[str, Any],
    ) -> tuple[bytes, str]:
        if self.config.napcat_base_url is None:
            if self.qq is None:
                raise AttachmentUnavailable("remote voice bridge is unavailable")
            try:
                return await self.qq.download_voice(
                    task,
                    source_group_id=source_group_id,
                    source_message_id=source_message_id,
                    media_index=media_index,
                )
            except Exception as exc:
                raise AttachmentUnavailable(
                    f"remote QQ voice is unavailable: {type(exc).__name__}"
                ) from exc
        locator = str(part.get("record_locator") or "")
        direct_url = _http_url(part.get("url"))
        if not locator or not direct_url:
            data = await self._historical_message_data(
                source_group_id, source_message_id
            )
            seen = 0
            for segment in data.get("message") or []:
                if not isinstance(segment, dict):
                    continue
                kind = str(segment.get("type") or "").lower()
                if kind not in HISTORY_MEDIA_KINDS:
                    continue
                seen += 1
                if seen != media_index:
                    continue
                if kind != "record":
                    raise AttachmentNotFound("selected media is not a voice record")
                segment_data = segment.get("data") if isinstance(segment.get("data"), dict) else {}
                direct_url = direct_url or _http_url(segment_data.get("url"))
                locator = locator or str(
                    segment_data.get("file") or direct_url or ""
                )
                break
        if not locator:
            raise AttachmentUnavailable("voice record has no opaque source locator")
        self.store.event(
            "voice.source.request",
            {
                "source_group_id": source_group_id,
                "source_message_id": source_message_id,
                "media_index": media_index,
                "locator": "<redacted>",
                "format": "m4a",
            },
            task_id=str(task["task_id"]),
            group_id=str(task["group_id"]),
            agent=str(task["agent"]),
        )
        if direct_url:
            try:
                timeout = httpx.Timeout(connect=15, read=120, write=30, pool=15)
                async with self.client_factory(
                    timeout=timeout, follow_redirects=True
                ) as client:
                    response = await client.get(direct_url)
                response.raise_for_status()
                if response.content:
                    media_type = response.headers.get(
                        "content-type", "audio/mpeg"
                    ).split(";", 1)[0].strip().lower()
                    return response.content, media_type
            except httpx.HTTPError:
                pass
        data = await self._napcat_action("get_record", {"file": locator, "out_format": "m4a"})
        if encoded := data.get("base64"):
            try:
                return base64.b64decode(encoded, validate=True), "audio/mp4"
            except (ValueError, TypeError) as exc:
                raise AttachmentUnavailable("voice_invalid_base64") from exc
        value = str((data or {}).get("file") or (data or {}).get("url") or "")
        if value.startswith(("http://", "https://")):
            timeout = httpx.Timeout(connect=15, read=120, write=30, pool=15)
            async with self.client_factory(timeout=timeout, follow_redirects=True) as client:
                response = await client.get(value)
            response.raise_for_status()
            media_type = response.headers.get(
                "content-type", "audio/mp4"
            ).split(";", 1)[0].strip().lower()
            return response.content, media_type
        source = Path(value)
        if not value or source.is_symlink() or not source.is_file():
            raise AttachmentUnavailable("NapCat did not produce a readable m4a record")
        return source.read_bytes(), "audio/mp4"

    async def _materialize_context_part(
        self,
        *,
        task: dict[str, Any],
        message: dict[str, Any],
        part: dict[str, Any],
        scope: str,
        now: float,
    ) -> dict[str, Any]:
        binding = self._binding_for_task(task)
        logical_root, physical_root = self._owned_roots(
            binding, require_data_mount=True
        )
        source_group_id = str(message.get("group_id") or task["group_id"])
        source_message_id = str(message.get("message_id") or "")
        media_index = int(part.get("media_index") or 0)
        if not source_message_id or media_index < 1:
            raise AttachmentNotFound("context media identity is incomplete")
        existing = self.store.get_downloaded_history_media(
            str(task["task_id"]), source_group_id, source_message_id, media_index
        )
        cached_silk = None
        if self._cache_reusable(existing,now):
            existing_path = Path(str(existing["path"]))
            physical_existing = self._physical_owned_path(
                existing_path, logical_root, physical_root
            )
            if physical_existing is not None and self._regular_owned_file(physical_existing, physical_root):
                cached_format = _cached_voice_format(physical_existing) if part["kind"] == "voice" else "native"
                if cached_format == "native":
                    return {
                        "path": str(existing_path),
                        "bytes": int(existing["bytes"]),
                        "expires_at": float(existing["expires_at"]),
                        "idempotent": True,
                    }
                if cached_format == "silk":
                    cached_silk = physical_existing
        free = int(shutil.disk_usage(physical_root).free)
        storage_budget = free - int(self.config.attachment_min_free_bytes)
        if storage_budget <= 0:
            raise AttachmentStorageFull("insufficient data-disk storage")
        transfer_budget: int | None = None
        if binding.is_public:
            usage = self.store.task_transfer_usage(str(task["task_id"]))
            transfer_budget = int(self.config.public_task_transfer_limit_bytes) - int(
                usage["total_bytes"]
            )
            if transfer_budget <= 0:
                raise AttachmentTransferLimit("public task transfer limit is exhausted")
        zone = ZoneInfo(self.config.timezone)
        date = datetime.fromtimestamp(now, zone)
        relative_directory = Path(
            f"{date:%Y}", f"{date:%m}", f"{date:%d}", str(task["task_id"]), scope, source_message_id
        )
        task_directory = physical_root / relative_directory
        task_directory.mkdir(parents=True, exist_ok=True)
        if task_directory.is_symlink() or physical_root not in task_directory.resolve().parents:
            raise AttachmentError("context media directory is outside the owned data root")
        kind = str(part["kind"])
        voice_content: bytes | None = None
        voice_media_type = ""
        if kind == "voice":
            voice_content, voice_media_type = await self._voice_content(
                task,
                source_group_id=source_group_id,
                source_message_id=source_message_id,
                media_index=media_index,
                part=part,
                limit=min(storage_budget, transfer_budget) if transfer_budget is not None else storage_budget,
                cached_silk=cached_silk,
            )
            safe_name = _voice_name(
                str(part.get("name") or ""), voice_media_type
            )
        else:
            safe_name = _safe_name(str(part.get("name") or ""), kind)
        target = task_directory / f"{media_index:03d}-{safe_name}"
        if target.exists() or target.is_symlink():
            target = task_directory / f"{media_index:03d}-{secrets.token_hex(4)}-{safe_name}"
        partial = task_directory / f".{media_index:03d}-{secrets.token_hex(8)}.part"
        logical_target = logical_root / relative_directory / target.name
        written = 0
        try:
            if kind == "voice":
                assert voice_content is not None
                content = voice_content
                written = len(content)
                if written > storage_budget:
                    raise AttachmentStorageFull("voice exceeds available data-disk storage")
                if transfer_budget is not None and written > transfer_budget:
                    raise AttachmentTransferLimit("voice exceeds public task transfer limit")
                with partial.open("xb") as output:
                    output.write(content)
            else:
                url = await self._source_url(
                    task,
                    {**part, "index": media_index, "kind": kind},
                    source_group_id=source_group_id,
                    source_message_id=source_message_id,
                    history_media=True,
                )
                timeout = httpx.Timeout(connect=15, read=120, write=30, pool=15)
                async with self.client_factory(
                    timeout=timeout,
                    follow_redirects=True,
                    headers={"User-Agent": http_user_agent()},
                ) as client:
                    async with client.stream("GET", url) as response:
                        response.raise_for_status()
                        with partial.open("xb") as output:
                            async for chunk in response.aiter_bytes():
                                written += len(chunk)
                                if written > storage_budget:
                                    raise AttachmentStorageFull(
                                        "image exceeds available data-disk storage"
                                    )
                                if transfer_budget is not None and written > transfer_budget:
                                    raise AttachmentTransferLimit(
                                        "image exceeds public task transfer limit"
                                    )
                                output.write(chunk)
            os.replace(partial, target)
        except Exception:
            if partial.exists() and not partial.is_symlink():
                partial.unlink()
            raise
        expires_at = now + ATTACHMENT_RETENTION_SECONDS
        self.store.record_downloaded_history_media(
            task_id=str(task["task_id"]),
            source_group_id=source_group_id,
            source_message_id=source_message_id,
            media_index=media_index,
            kind=kind,
            original_name=str(part.get("name") or kind),
            path=str(logical_target),
            bytes_written=written,
            downloaded_at=now,
            expires_at=expires_at,
        )
        return {
            "path": str(logical_target),
            "bytes": written,
            "expires_at": expires_at,
            "idempotent": False,
        }

    async def download_history(
        self,
        task: dict[str, Any],
        *,
        source_group_id: str,
        source_message_id: str,
        media_index: int,
    ) -> dict[str, Any]:
        async with self._download_lock:
            return await self._download_locked(
                task,
                media_index,
                source_group_id=source_group_id,
                source_message_id=source_message_id,
            )

    async def list_group_files(self, task: dict[str, Any], folder_id: str | None = None) -> dict[str, Any]:
        binding = self._binding_for_task(task)
        payload = {"group_id": int(binding.group_id)}
        action = "get_group_root_files"
        if folder_id:
            action = "get_group_files_by_folder"
            payload["folder_id"] = folder_id
        data = await self._napcat_action(action, payload)
        if not isinstance(data, dict) or not isinstance(data.get("files"), list):
            raise AttachmentUnavailable("invalid group-file listing response")
        # Never expose provider URLs; callers select an exact file ID.
        fields = ("file_id", "file_name", "file_size", "busid", "upload_time", "modify_time")
        folders = ("folder_id", "folder_name", "total_file_count")
        return {"status": "ok", "group_id": binding.group_id, "folder_id": folder_id,
                "files": [{k: f[k] for k in fields if k in f} for f in data["files"] if isinstance(f, dict)],
                "folders": [{k: f[k] for k in folders if k in f} for f in data.get("folders", []) if isinstance(f, dict)],
                "coverage": "provider-returned directory listing; no recursive search"}

    async def download_group_file(self, task: dict[str, Any], file_id: str, folder_id: str | None = None) -> dict[str, Any]:
        async with self._download_lock:
            binding = self._binding_for_task(task)
            self._owned_roots(binding, require_data_mount=binding.is_public)
            listing = await self.list_group_files(task, folder_id)
            matches = [f for f in listing["files"] if f.get("file_id") == file_id]
            if len(matches) != 1:
                raise AttachmentNotFound("file ID missing or ambiguous in selected directory")
            f = matches[0]
            identity = json.dumps([file_id, f.get("modify_time"), f.get("file_size")])
            # Reserved non-message namespace in the existing media ledger, so
            # transfer accounting, retries and cleanup share one authority.
            key = "group-file-" + hashlib.sha256(identity.encode()).hexdigest()
            result = await self._download_locked(task, 1,
                source_group_id=binding.group_id, source_message_id=key,
                group_file_reference={"kind": "file", "name": f["file_name"],
                    "size": int(f["file_size"]), "file_id": file_id, "busid": f.get("busid")})
            result.pop("source_message_id", None)
            result.pop("media_index", None)
            result.update(source_kind="group_file", file_id=file_id, name=f["file_name"])
            return result

    async def _download_locked(
        self,
        task: dict[str, Any],
        part_index: int,
        *,
        source_group_id: str | None = None,
        source_message_id: str | None = None,
        group_file_reference: dict[str, Any] | None = None,
    ) -> dict[str, Any]:
        historical = source_group_id is not None or source_message_id is not None
        binding = self._binding_for_task(task)
        codex_managed = (
            str(task.get("agent") or "") == "codex" and binding.is_public
        )
        if historical:
            # A configured external attachment mount must be healthy before the
            # historical QQ lookup performs any network request. Validate it
            # again below immediately before using the physical target.
            self._owned_roots(binding, require_data_mount=codex_managed)
        if group_file_reference is not None:
            references = [group_file_reference]
        elif historical:
            if not source_group_id or not source_message_id:
                raise AttachmentNotFound("historical media requires group and message IDs")
            if self.qq is None:
                raise AttachmentUnavailable("QQ history lookup is unavailable")
            try:
                message = await self.qq.message_by_id(
                    source_group_id, source_message_id
                )
            except Exception as exc:
                raise AttachmentUnavailable(
                    f"QQ history lookup failed: {type(exc).__name__}"
                ) from exc
            if message is None:
                expanded = await self._expanded_history_media_references(
                    source_group_id, source_message_id, None
                )
                if not expanded:
                    raise AttachmentNotFound("historical QQ message was not found")
                references = expanded
            else:
                references = history_media_references(message)
                if (not references or part_index > len(references)) and message_has_forward(message):
                    expanded = await self._expanded_history_media_references(
                        source_group_id, source_message_id, message
                    )
                    if expanded:
                        references = expanded
        else:
            references = attachment_references(task)
        if part_index < 1 or part_index > len(references):
            location = "historical message" if historical else "task"
            raise AttachmentNotFound(
                f"downloadable media index does not exist on this {location}"
            )
        reference = references[part_index - 1]
        now = float(self.clock())
        await self.cleanup_expired(now=now)

        if historical:
            assert source_group_id is not None and source_message_id is not None
            existing = self.store.get_downloaded_history_media(
                str(task["task_id"]),
                source_group_id,
                source_message_id,
                part_index,
            )
        else:
            existing = self.store.get_downloaded_attachment(
                str(task["task_id"]), part_index
            )
        cached_silk = None
        if self._cache_reusable(existing,now):
            existing_path = Path(str(existing["path"]))
            logical_root, physical_root = self._owned_roots(
                binding, require_data_mount=codex_managed
            )
            physical_existing = self._physical_owned_path(
                existing_path, logical_root, physical_root
            )
            cached_format = None
            if physical_existing is not None and self._regular_owned_file(physical_existing, physical_root):
                cached_format = _cached_voice_format(physical_existing) if reference["kind"] == "voice" else "native"
                if cached_format == "silk":
                    cached_silk = physical_existing
            if cached_format == "native":
                result = {
                    "status": "ok",
                    "path": str(existing_path),
                    "bytes": int(existing["bytes"]),
                    "expires_at": float(existing["expires_at"]),
                    "retention_days": 14,
                    "idempotent": True,
                }
                if historical:
                    result.update(
                        {
                            "source_group_id": source_group_id,
                            "source_message_id": source_message_id,
                            "media_index": part_index,
                            "kind": str(reference["kind"]),
                        }
                    )
                return result

        workspace = binding.workspace.resolve()
        workspace.mkdir(parents=True, exist_ok=True)
        logical_root, physical_root = self._owned_roots(
            binding, require_data_mount=codex_managed
        )
        free = int(shutil.disk_usage(physical_root).free)
        storage_budget = free - int(self.config.attachment_min_free_bytes)
        transfer_budget: int | None = None
        if binding.is_public:
            usage = self.store.task_transfer_usage(str(task["task_id"]))
            transfer_budget = (
                int(self.config.public_task_transfer_limit_bytes)
                - int(usage["total_bytes"])
            )
        expected_size = reference.get("size")
        if storage_budget <= 0 or (
            isinstance(expected_size, int) and expected_size > storage_budget
        ):
            raise AttachmentStorageFull(
                f"insufficient workspace storage: free={free}, reserve={self.config.attachment_min_free_bytes}"
            )
        if transfer_budget is not None and (
            transfer_budget <= 0
            or (isinstance(expected_size, int) and expected_size > transfer_budget)
        ):
            raise AttachmentTransferLimit(
                "public task attachment/artifact transfer limit is 100 MiB"
            )

        if codex_managed:
            zone = ZoneInfo(self.config.timezone)
            date = datetime.fromtimestamp(now, zone)
            scope = "history" if historical else "current"
            identity = str(source_message_id or task["source_message_id"])
            directory = Path(
                f"{date:%Y}", f"{date:%m}", f"{date:%d}",
                str(task["task_id"]), scope, identity,
            )
        else:
            directory_name = str(task["task_id"])
            if historical:
                assert source_message_id is not None
                directory_name = f"{directory_name}-history-{source_message_id}"
            directory = Path(directory_name)
        task_directory = physical_root / directory
        task_directory.mkdir(parents=True, exist_ok=True)
        if (
            task_directory.is_symlink()
            or physical_root not in task_directory.resolve().parents
        ):
            raise AttachmentError("attachment task directory is not owned by the controller")
        voice_content: bytes | None = None
        voice_media_type = ""
        if reference["kind"] == "voice":
            if not historical or source_group_id is None or source_message_id is None:
                raise AttachmentNotFound("voice history identity is incomplete")
            voice_content, voice_media_type = await self._voice_content(
                task,
                source_group_id=source_group_id,
                source_message_id=source_message_id,
                media_index=part_index,
                part=reference,
                limit=min(storage_budget, transfer_budget) if transfer_budget is not None else storage_budget,
                cached_silk=cached_silk,
            )
            safe_name = _voice_name(
                str(reference.get("name") or ""), voice_media_type
            )
        else:
            safe_name = _safe_name(
                str(reference.get("name") or ""), str(reference["kind"])
            )
        target = task_directory / f"{part_index:03d}-{safe_name}"
        if target.exists() or target.is_symlink():
            target = task_directory / f"{part_index:03d}-{secrets.token_hex(4)}-{safe_name}"
        logical_target = logical_root / directory / target.name
        partial = task_directory / f".{part_index:03d}-{secrets.token_hex(8)}.part"

        timeout = httpx.Timeout(connect=15, read=120, write=30, pool=15)
        written = 0
        try:
            if reference["kind"] == "voice":
                assert voice_content is not None
                content = voice_content
                written = len(content)
                if written > storage_budget:
                    raise AttachmentStorageFull("voice exceeds available workspace storage")
                if transfer_budget is not None and written > transfer_budget:
                    raise AttachmentTransferLimit("voice exceeds public task transfer limit")
                with partial.open("xb") as output:
                    output.write(content)
            else:
                if group_file_reference is not None:
                    payload = {"group_id": int(source_group_id), "file_id": reference["file_id"]}
                    if reference.get("busid") is not None:
                        payload["busid"] = reference["busid"]
                    resolved = await self._napcat_action("get_group_file_url", payload)
                    url = _http_url(resolved.get("url"))
                    if not url:
                        raise AttachmentUnavailable("group file download URL is unavailable")
                else:
                    url = await self._source_url(
                        task, reference, source_group_id=source_group_id,
                        source_message_id=source_message_id, history_media=historical,
                    )
                async with self.client_factory(
                    timeout=timeout,
                    follow_redirects=True,
                    headers={"User-Agent": http_user_agent()},
                ) as client:
                    async with client.stream("GET", url) as response:
                        response.raise_for_status()
                        content_length = response.headers.get("content-length")
                        if content_length:
                            try:
                                if int(content_length) > storage_budget:
                                    raise AttachmentStorageFull(
                                        "attachment exceeds available workspace storage"
                                    )
                                if (
                                    transfer_budget is not None
                                    and int(content_length) > transfer_budget
                                ):
                                    raise AttachmentTransferLimit(
                                        "public task attachment/artifact transfer limit is 100 MiB"
                                    )
                            except ValueError:
                                pass
                        with partial.open("xb") as output:
                            async for chunk in response.aiter_bytes():
                                written += len(chunk)
                                if written > storage_budget:
                                    raise AttachmentStorageFull(
                                        "attachment exceeds available workspace storage"
                                    )
                                if transfer_budget is not None and written > transfer_budget:
                                    raise AttachmentTransferLimit(
                                        "public task attachment/artifact transfer limit is 100 MiB"
                                    )
                                output.write(chunk)
            if group_file_reference is not None and written != expected_size:
                raise AttachmentError("group file downloaded size does not match listing")
            os.replace(partial, target)
        except Exception:
            if partial.exists() and not partial.is_symlink():
                partial.unlink()
            raise

        expires_at = now + ATTACHMENT_RETENTION_SECONDS
        if historical:
            assert source_group_id is not None and source_message_id is not None
            self.store.record_downloaded_history_media(
                task_id=str(task["task_id"]),
                source_group_id=source_group_id,
                source_message_id=source_message_id,
                media_index=part_index,
                kind=str(reference["kind"]),
                original_name=str(reference["name"]),
                path=str(logical_target),
                bytes_written=written,
                downloaded_at=now,
                expires_at=expires_at,
            )
        else:
            self.store.record_downloaded_attachment(
                task_id=str(task["task_id"]),
                part_index=part_index,
                kind=str(reference["kind"]),
                original_name=str(reference["name"]),
                path=str(logical_target),
                bytes_written=written,
                downloaded_at=now,
                expires_at=expires_at,
            )
        result = {
            "status": "ok",
            "path": str(logical_target),
            "bytes": written,
            "expires_at": expires_at,
            "retention_days": 14,
            "idempotent": False,
        }
        if historical:
            result.update(
                {
                    "source_group_id": source_group_id,
                    "source_message_id": source_message_id,
                    "media_index": part_index,
                    "kind": str(reference["kind"]),
                }
            )
        self.store.event(
            "history_media.downloaded" if historical else "attachment.downloaded",
            {**result, "part_index": part_index, "kind": reference["kind"]},
            task_id=str(task["task_id"]),
            group_id=str(task["group_id"]),
            agent=str(task["agent"]),
        )
        return result

    async def cleanup_expired(self, *, now: float | None = None) -> dict[str, int]:
        timestamp = float(self.clock() if now is None else now)
        # Cache/legacy SQLite reads and filesystem traversal must not block all
        # groups' HTTP/intake loop. Finish an in-flight sweep even if the caller
        # is cancelled, so the download lock cannot release while it still runs.
        work = asyncio.create_task(asyncio.to_thread(self._cleanup_expired, timestamp))
        try:
            return await asyncio.shield(work)
        except asyncio.CancelledError:
            await work
            raise

    def _cleanup_expired(self, timestamp: float) -> dict[str, int]:
        cleaned = 0
        skipped = 0
        completed = []
        for kind, row, task in self.store.expired_downloads(now=timestamp):
            if task is None or str(task.get("group_id") or "") not in self.config.bindings:
                skipped += 1
                continue
            historical = kind == "downloaded_history_media"
            identity = ({"source_group_id": str(row["source_group_id"]),
                         "source_message_id": str(row["source_message_id"]),
                         "media_index": int(row["media_index"])} if historical
                        else {"part_index": int(row["part_index"])})
            event = "history_media" if historical else "attachment"
            try:
                binding = self._binding_for_task(task)
                logical_root, physical_root = (self._owned_roots(binding) if historical
                    else self._roots_for_kind(binding, str(row.get("kind") or "")))
                path = Path(str(row["path"]))
                physical_path = self._physical_owned_path(
                    path, logical_root, physical_root
                )
                if physical_path is None:
                    skipped += 1
                    continue
                if not physical_path.exists() and not physical_path.is_symlink():
                    completed.append((kind, row))
                    cleaned += 1
                    continue
                if not self._regular_owned_file(physical_path, physical_root):
                    skipped += 1
                    self.store.event(
                        event + ".cleanup_skipped",
                        {**identity, "reason": "unsafe_path"},
                        task_id=str(row["task_id"]),
                        group_id=str(task["group_id"]),
                        agent=str(task["agent"]),
                    )
                    continue
                physical_path.unlink()
                self._remove_empty_ancestors(physical_path.parent, physical_root)
                completed.append((kind, row))
                cleaned += 1
                self.store.event(
                    event + ".cleaned",
                    {**identity, "expired_at": row["expires_at"]},
                    task_id=str(row["task_id"]),
                    group_id=str(task["group_id"]),
                    agent=str(task["agent"]),
                )
            except Exception as exc:
                skipped += 1
                self.store.event(
                    event + ".cleanup_failed",
                    {
                        **identity,
                        "error_kind": type(exc).__name__,
                        "error": str(exc),
                    },
                    task_id=str(row["task_id"]),
                    group_id=str(task["group_id"]),
                    agent=str(task["agent"]),
                )
        self.store.mark_downloads_cleaned(completed, now=timestamp)
        return {"cleaned": cleaned, "skipped": skipped}
