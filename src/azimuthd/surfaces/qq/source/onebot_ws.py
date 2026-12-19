"""Native OneBot v11 WebSocket event ingress for cortex_qq (replaces astrbot + qqrelay)."""
from __future__ import annotations

from azimuthd.surfaces.qq.gateway.protocol.history_protocol import ID_CURSOR, provider_mode
from azimuthd.core.edge.ports.paths import setting as deployment_setting

from azimuthd.surfaces.qq.gateway.endpoints import gateway_url, onebot_http_url, onebot_ws_url

import asyncio
from contextlib import suppress
from dataclasses import dataclass
import ipaddress
import json
import logging
from pathlib import Path
import time
from typing import Any
from urllib.parse import urlsplit

import httpx
import websockets

log = logging.getLogger(__name__)

VOICE_TRANSCRIPT_RETRY_DELAYS_SECONDS = (1, 2, 4, 8, 15)
GROUP_RULE_REFRESH_SECONDS = 30
GROUP_RULE_REQUEST_TIMEOUT_SECONDS = 10
GROUP_ROLE_CACHE_TTL_SECONDS = 300
INGRESS_RETRY_INITIAL_SECONDS = 1.0
INGRESS_RETRY_MAX_SECONDS = 30.0
# The local bridge can listen again long before a 16–30s retry expires.
LOCAL_WS_RETRY_MAX_SECONDS = 2.0
REMOTE_WS_RETRY_MAX_SECONDS = 30.0
# Leave one normal recovery interval for the bridge's post-login member warmup.
ARCHIVE_RECONNECT_GRACE_SECONDS = GROUP_RULE_REFRESH_SECONDS
ARCHIVE_ERROR_RETRY_MAX_SECONDS = 4 * GROUP_RULE_REFRESH_SECONDS


def _is_loopback_ws(url: str) -> bool:
    host = urlsplit(url).hostname
    if host == "localhost":
        return True
    try:
        return ipaddress.ip_address(host or "").is_loopback
    except ValueError:
        return False


@dataclass(frozen=True)
class GroupRulesSnapshot:
    loaded: bool = False
    group_ids: frozenset[int] = frozenset()
    controller_owned_groups: frozenset[int] = frozenset()
    admin_trigger_only_groups: frozenset[int] = frozenset()
    super_admins: frozenset[int] = frozenset()
    commands: frozenset[str] = frozenset()
    commands_projected: bool = False


def _positive_int(value: Any, *, field: str) -> int:
    try:
        parsed = int(value)
    except (TypeError, ValueError) as exc:
        raise ValueError(f"{field} must be a positive integer") from exc
    if parsed <= 0:
        raise ValueError(f"{field} must be a positive integer")
    return parsed


def parse_group_rules_snapshot(
    payload: dict[str, Any],
    *,
    previous_commands: frozenset[str] = frozenset(),
) -> GroupRulesSnapshot:
    if not isinstance(payload, dict):
        raise ValueError("group rules payload must be an object")
    groups_raw = payload.get("groups")
    if not isinstance(groups_raw, dict):
        raise ValueError("group rules payload.groups must be an object")

    group_ids: set[int] = set()
    controller_owned: set[int] = set()
    admin_only: set[int] = set()
    for gid_raw, group_raw in groups_raw.items():
        gid = _positive_int(gid_raw, field="group id")
        if not isinstance(group_raw, dict):
            raise ValueError(f"group {gid} rules must be an object")
        group_ids.add(gid)
        if group_raw.get("controller_owned", False):
            controller_owned.add(gid)
        if group_raw.get("admin_trigger_only", False):
            admin_only.add(gid)

    admins_raw = payload.get("super_admins", [])
    super_admins = frozenset(
        _positive_int(value, field="super admin")
        for value in (admins_raw if isinstance(admins_raw, list) else [])
    )
    commands_raw = payload.get("commands")
    if commands_raw is None:
        commands = previous_commands
    else:
        commands = frozenset(
            str(value).strip().lower()
            for value in commands_raw
            if isinstance(value, str) and value.strip()
        )
    return GroupRulesSnapshot(
        loaded=True,
        group_ids=frozenset(group_ids),
        controller_owned_groups=frozenset(controller_owned),
        admin_trigger_only_groups=frozenset(admin_only),
        super_admins=super_admins,
        commands=commands,
        commands_projected=commands_raw is not None,
    )


def _http_value(*values: Any) -> str:
    for value in values:
        if isinstance(value, str) and value.startswith(("http://", "https://")):
            return value
    return ""


def _collect_forward_text(value: Any) -> list[str]:
    if isinstance(value, list):
        out: list[str] = []
        for item in value:
            out.extend(_collect_forward_text(item))
        return out
    if not isinstance(value, dict):
        return []
    if str(value.get("type") or "").lower() == "text":
        data = value.get("data")
        text = data.get("text") if isinstance(data, dict) else None
        return [str(text)] if text else []
    out = []
    for key in ("messages", "message", "content"):
        if key in value:
            out.extend(_collect_forward_text(value[key]))
    return out


def _count_forward_media(value: Any) -> int:
    if isinstance(value, list):
        return sum(_count_forward_media(item) for item in value)
    if not isinstance(value, dict):
        return 0
    if str(value.get("type") or "").lower() in {"image", "file", "video", "record"}:
        return 1
    total = 0
    for key in ("messages", "message", "content"):
        if key in value:
            total += _count_forward_media(value[key])
    return total


def _attachment_part(kind: str, raw_data: dict[str, Any]) -> dict[str, Any]:
    url = _http_value(raw_data.get("url"), raw_data.get("file"))
    name = next(
        (
            str(value)
            for value in (
                raw_data.get("file_name"),
                raw_data.get("name"),
                raw_data.get("file"),
            )
            if value
        ),
        "video" if kind == "video" else "file",
    )
    part: dict[str, Any] = {"type": "attachment", "kind": kind, "name": name}
    if url:
        part["url"] = url
    for source_key, target_key in (
        ("file_id", "file_id"),
        ("busid", "busid"),
        ("file_size", "size"),
        ("size", "size"),
    ):
        value = raw_data.get(source_key)
        if value is None or target_key in part:
            continue
        if target_key == "size":
            try:
                part[target_key] = max(0, int(value))
            except (TypeError, ValueError):
                pass
        else:
            part[target_key] = str(value)
    return part


def _attachment_label(part: dict[str, Any]) -> str:
    label = "视频" if part.get("kind") == "video" else "文件"
    name = str(part.get("name") or label)
    size = part.get("size")
    suffix = f"，{size} bytes" if isinstance(size, int) and size >= 0 else ""
    return f"[{label}：{name}{suffix}]"


def _text_projection(part: dict[str, Any]) -> str:
    kind = part.get("type")
    if kind == "attachment":
        return _attachment_label(part)
    if kind == "voice_transcript":
        text = str(part.get("text") or "").strip()
        return f"[QQ语音转写]\n{text}" if part.get("status") == "ok" and text else "[语音：QQ转写不可用]"
    if kind == "forward_text":
        text = str(part.get("text") or "").strip()
        status = str(part.get("status") or "")
        media_count = int(part.get("media_count") or 0)
        if status == "ok" and text:
            return f"[合并转发文字]\n{text}"
        if status == "media_only" and media_count > 0:
            return f"[合并转发：含 {media_count} 项媒体，无文字]"
        if status == "empty":
            return "[合并转发]"
        return "[合并转发：文字不可用]"
    return ""


def _content_summary(parts: list[dict[str, Any]], fallback_text: str) -> str:
    labels: list[str] = []
    for part in parts:
        kind = part.get("type")
        if kind in {"text", "qq_json_card"} and part.get("text"):
            labels.append(str(part["text"]))
        elif kind == "image_url":
            labels.append("[图片]")
        elif kind == "qq_face":
            labels.append(str(part.get("alt") or "[表情]"))
        elif kind == "qq_mface":
            labels.append(str(part.get("alt") or part.get("summary") or "[表情]"))
        else:
            projection = _text_projection(part)
            if projection:
                labels.append(projection)
    return "".join(labels) or fallback_text


def _openai_content_from_parts(parts: list[dict[str, Any]], fallback_text: str) -> Any:
    content_parts = []
    for part in parts:
        kind = part.get("type")
        if kind == "text" and part.get("text"):
            content_parts.append({"type": "text", "text": str(part["text"])})
        elif kind == "image_url":
            url = part.get("url") or (part.get("image_url") or {}).get("url")
            if url:
                content_parts.append({"type": "image_url", "image_url": {"url": str(url)}})
        else:
            projection = _text_projection(part)
            if projection:
                content_parts.append({"type": "text", "text": projection})
    if content_parts:
        if len(content_parts) == 1 and content_parts[0]["type"] == "text":
            return content_parts[0]["text"]
        return content_parts
    return fallback_text


def _content_has_image(content: Any) -> bool:
    return isinstance(content, list) and any(
        isinstance(part, dict) and part.get("type") == "image_url"
        for part in content
    )


def _reply_id_from_parts(parts: list[dict[str, Any]]) -> str:
    for part in parts:
        if part.get("type") == "reply" and part.get("id"):
            return str(part["id"])
    return ""


def _collect_image_url_parts(parts: Any, *, is_media_part, extract_image) -> list[dict[str, Any]]:
    out: list[dict[str, Any]] = []
    media_index = 0
    for part in parts or []:
        if not isinstance(part, dict):
            continue
        if is_media_part(part):
            media_index += 1
        extracted = extract_image(part, media_index)
        if extracted is not None:
            url, extra = extracted
            url_str = str(url)
            out.append({"type": "image_url", "url": url_str, "image_url": {"url": url_str}, **extra})
    return out


def _image_parts_from_napcat_message(message: dict[str, Any]) -> list[dict[str, Any]]:
    def _extract(part: dict[str, Any], media_index: int):
        if part.get("type") != "image":
            return None
        data = part.get("data") or {}
        url = _http_value(data.get("url"), data.get("file"), data.get("file_url"))
        return (url, {"source_media_index": media_index}) if url else None

    return _collect_image_url_parts(
        message.get("message"),
        is_media_part=lambda p: p.get("type") in {"image", "file", "video"},
        extract_image=_extract,
    )


def _image_parts_from_message_row(row: dict[str, Any]) -> list[dict[str, Any]]:
    metadata = row.get("metadata")
    if isinstance(metadata, str) and metadata:
        try:
            metadata = json.loads(metadata)
        except json.JSONDecodeError:
            metadata = {}
    if not isinstance(metadata, dict):
        metadata = {}

    def _extract(part: dict[str, Any], media_index: int):
        if part.get("type") != "image_url":
            return None
        url = part.get("url") or (part.get("image_url") or {}).get("url")
        if not url:
            return None
        extra = {key: part[key] for key in ("source_group_id", "source_message_id") if part.get(key)}
        extra["source_media_index"] = part.get("source_media_index") or media_index
        return url, extra

    return _collect_image_url_parts(
        metadata.get("parts"),
        is_media_part=lambda p: p.get("type") == "image_url" or (p.get("type") == "attachment" and p.get("kind") in {"file", "video"}),
        extract_image=_extract,
    )


def parse_onebot_parts(event: dict[str, Any], *, keep_image_file: bool = False) -> tuple[list[dict[str, Any]], list[str], str]:
    """Parse a raw OneBot v11 message event into (parts, at_list, fallback_text)."""
    parts: list[dict[str, Any]] = []
    at_list: list[str] = []
    plain_texts: list[str] = []
    segments = event.get("message")
    prev_was_at = False

    if isinstance(segments, list):
        for seg in segments:
            if not isinstance(seg, dict):
                continue
            kind = str(seg.get("type") or "").lower()
            data = seg.get("data") if isinstance(seg.get("data"), dict) else {}

            if kind == "reply":
                reply_id = data.get("id") or data.get("message_id") or data.get("msg_id")
                if reply_id is not None and str(reply_id).strip():
                    parts.append({"type": "reply", "id": str(reply_id).strip()})
                prev_was_at = False
                continue

            if kind == "at":
                qq = data.get("qq") or data.get("user_id")
                if qq is not None:
                    qq_str = str(qq).strip()
                    if qq_str:
                        at_part: dict[str, Any] = {"type": "at", "qq": qq_str}
                        at_name = str(data.get("name") or "").strip()
                        if at_name:
                            at_part["name"] = at_name
                        parts.append(at_part)
                        try:
                            at_list.append(str(int(qq_str)))
                        except ValueError:
                            pass
                prev_was_at = True
                continue

            if kind == "text":
                text = str(data.get("text") or "")
                if prev_was_at:
                    text = text.lstrip()
                prev_was_at = False
                if text:
                    parts.append({"type": "text", "text": text})
                    plain_texts.append(text)
                continue

            prev_was_at = False
            if kind in {"file", "video"}:
                parts.append(_attachment_part(kind, data))
                continue

            if kind == "record":
                voice_part: dict[str, Any] = {"type": "qq_record"}
                locator = str(data.get("file") or data.get("url") or "")
                if locator:
                    voice_part["record_locator"] = locator
                url = str(data.get("url") or "")
                if url:
                    voice_part["url"] = url
                name = data.get("file_name") or data.get("name")
                if name:
                    voice_part["name"] = str(name)
                parts.append(voice_part)
                continue

            if kind == "forward":
                forward_id = data.get("id")
                inline_text = "\n".join(_collect_forward_text(data.get("content"))).strip()
                forward_part: dict[str, Any] = {"type": "forward"}
                if forward_id:
                    forward_part["id"] = str(forward_id)
                if inline_text:
                    forward_part["text"] = inline_text
                parts.append(forward_part)
                continue

            if kind == "image":
                image_url = _http_value(data.get("url"), data.get("file"), data.get("file_url"))
                image_file = data.get("file") if keep_image_file else None
                if image_url or image_file:
                    parts.append({
                        "type": "image_url",
                        **({"url": image_url, "image_url": {"url": image_url}} if image_url else {}),
                        **({"file_id": str(image_file)} if image_file else {}),
                    })
                continue

            if kind in {"mface", "marketface"}:
                mface_data = {
                    key: str(value)
                    for key, value in data.items()
                    if key in {"emoji_package_id", "emoji_id", "key", "summary"} and value is not None
                }
                if mface_data.get("emoji_id"):
                    parts.append({
                        "type": "qq_mface",
                        **mface_data,
                        "alt": mface_data.get("summary") or "[表情]",
                    })
                continue

            if kind == "face":
                face_id = data.get("id") if data.get("id") is not None else data.get("face_id")
                if face_id is not None:
                    parts.append({"type": "qq_face", "id": str(face_id), "alt": "[表情]"})
                continue

    fallback_text = "".join(plain_texts).strip()
    if not fallback_text and not parts:
        fallback_text = str(event.get("raw_message") or "").strip()
    if not parts and fallback_text:
        parts.insert(0, {"type": "text", "text": fallback_text})
    return parts, at_list, fallback_text


def extract_sender_identity(event: dict[str, Any]) -> dict[str, str]:
    sender = event.get("sender") if isinstance(event.get("sender"), dict) else {}
    card = str(sender.get("card") or "").strip()
    nickname = str(sender.get("nickname") or "").strip()
    role = str(sender.get("role") or "").strip().lower()
    fallback = nickname or card or str(event.get("user_id") or "").strip()
    return {
        "group_card": card,
        "nickname": nickname,
        "fallback_name": fallback,
        "role": role,
    }


def extract_real_seq(event: dict[str, Any], onebot_implementation: str | None = None) -> str:
    impl = onebot_implementation or deployment_setting('QQ_ONEBOT_LEGACY_NAME', 'onebot')
    value = (event.get('message_seq') if provider_mode(impl) == ID_CURSOR else
             event.get('real_seq') or (event.get('message_seq') if impl == 'onebot' else None))
    text = str(value or "").strip()
    return text if text.isdigit() and int(text) > 0 else ""


class OneBotWsIngress:
    """Direct OneBot v11 WebSocket consumer recording into QQ Gateway (/api/inbound/record)."""

    keep_image_file = False

    def __init__(
        self,
        *,
        ws_url: str,
        qqbot_url: str | None = None,
        napcat_url: str | None = None,
        access_token: str = "",
        bot_user_ids: set[str] | None = None,
        onebot_implementation: str | None = None,
        on_error=None,
        on_recovered=None,
        http_client: httpx.AsyncClient | None = None,
        connect_fn=None,
    ) -> None:
        self.ws_url = ws_url
        self.qqbot_url = (qqbot_url or gateway_url()).rstrip("/")
        self.napcat_url = (napcat_url or onebot_http_url()).rstrip("/")
        self.access_token = access_token.strip()
        self.bot_user_ids = {str(x).strip() for x in (bot_user_ids or set()) if str(x).strip()}
        self.onebot_implementation = (onebot_implementation or deployment_setting('QQ_ONEBOT_LEGACY_NAME', 'onebot')).strip().lower()
        self.on_error = on_error
        self.on_recovered = on_recovered
        self._owned_client = http_client is None
        self.client = http_client or httpx.AsyncClient(timeout=25, trust_env=False)
        self._connect_fn = connect_fn or websockets.connect

        self._rules_snapshot = GroupRulesSnapshot()
        self._inbound_channels: set[str] = set()
        self._member_role_cache: dict[tuple[int, int], tuple[str, float]] = {}
        self._group_inbound_tails: dict[int, asyncio.Task[None]] = {}
        self._group_ingress_gaps: dict[int, int] = {}
        self._recording_failures: dict[int, dict[str, Any]] = {}
        self.archive_groups: dict[int, dict[str, Any]] = {}
        from azimuthd.surfaces.qq.product.archive_history import ARCHIVE_DB
        self.archive_db_path = ARCHIVE_DB
        self._archive_recovery: asyncio.Task[None] | None = None
        self._archive_active_group: int | None = None
        self._archive_ready_at = 0.0
        self._archive_retry: dict[int, tuple[int, float]] = {}
        self._archive_health: dict[int, dict[str, Any]] = {}
        self._archive_gap_retry: dict[int, dict] = {}

        self.connected = False
        self.self_id: str | None = None
        self.last_connected_at: float | None = None
        self.last_event_at: float | None = None
        self.last_heartbeat_at: float | None = None
        self.recorded_count = 0
        self.duplicate_count = 0
        self.failure: dict[str, Any] | None = None

    @classmethod
    def from_config(cls, qq_cfg: dict[str, Any], *, on_error=None, on_recovered=None) -> "OneBotWsIngress":
        ws_url = str(qq_cfg.get("onebot_ws_url") or onebot_ws_url()).strip()
        qqbot_url = str(qq_cfg.get("base_url") or qq_cfg.get("qqbot_base_url") or gateway_url()).strip()
        napcat_url = str(qq_cfg.get("napcat_base_url") or onebot_http_url()).strip()
        token = str(qq_cfg.get("onebot_token") or "").strip()
        token_file = qq_cfg.get("onebot_token_file")
        if not token and token_file:
            path = Path(str(token_file))
            if path.is_file():
                token = path.read_text(encoding="utf-8").strip()
        bot_id = str(qq_cfg.get("bot_user_id") or qq_cfg.get("bot_qq_id") or "").strip()
        impl = str(qq_cfg.get('onebot_implementation') or deployment_setting('QQ_ONEBOT_LEGACY_NAME', 'onebot')).strip().lower()
        return cls(
            ws_url=ws_url,
            qqbot_url=qqbot_url,
            napcat_url=napcat_url,
            access_token=token,
            bot_user_ids={bot_id} if bot_id else set(),
            onebot_implementation=impl,
            on_error=on_error,
            on_recovered=on_recovered,
        )

    def configure_archive(self, root: dict[str, Any]) -> None:
        """Read only the source-owned declarations without loading Core or Store."""
        try:
            path = Path(root.get("routes_file") or Path(root["state_dir"]) / "routes.json")
            routes = json.loads(path.read_text(encoding="utf-8"))
            # Match the Gateway: the canonical platform declaration wins over the legacy layout.
            groups = routes.get("platforms", {}).get("qq", routes.get("qq", {})).get("groups", {})
        except FileNotFoundError:
            groups = {}
        archive_groups = {}
        for key, row in groups.items():
            if not isinstance(row, dict) or row.get("archive_only") is not True:
                continue
            gid = _positive_int(key, field="archive group id")
            account = _positive_int(row.get("archive_expected_self_id"), field="archive account")
            archive_groups[gid] = {**row, "archive_expected_self_id": str(account)}
        self.archive_groups = archive_groups
        config = root["providers"]["qq"]
        if config.get("archive_db_path"):
            self.archive_db_path = Path(config["archive_db_path"])

    def health(self) -> dict[str, Any]:
        health = {
            "state": "degraded" if self.failure or self._recording_failures else ("ok" if self.connected else "starting"),
            "connected": self.connected,
            "ws_url": self.ws_url,
            "self_id": self.self_id,
            "last_connected_at": self.last_connected_at,
            "last_event_at": self.last_event_at,
            "last_heartbeat_at": self.last_heartbeat_at,
            "recorded_count": self.recorded_count,
            "duplicate_count": self.duplicate_count,
            "failure": self.failure,
            "recording_failures": dict(self._recording_failures),
        }
        if self.archive_groups:
            health["archive"] = {
                gid: {
                    **self._archive_health.get(gid, {"status": "pending"}),
                    **({"checking": True} if gid == self._archive_active_group else {}),
                }
                for gid in self.archive_groups
            }
        return health

    async def _cancel_archive_recovery(self) -> None:
        if task := self._archive_recovery:
            task.cancel()
            await asyncio.gather(task, return_exceptions=True)
            self._archive_recovery = None

    async def close(self) -> None:
        await self._cancel_archive_recovery()
        tasks = list(self._group_inbound_tails.values())
        if tasks:
            await asyncio.gather(*tasks, return_exceptions=True)
        if self._owned_client:
            await self.client.aclose()

    async def _napcat_post(self, action: str, payload: dict[str, Any]) -> Any:
        timeout = 25 if provider_mode(self.onebot_implementation) == ID_CURSOR and action == "fetch_ptt_text" else 15
        response = await self.client.post(f"{self.napcat_url}/{action}", json=payload, timeout=timeout)
        response.raise_for_status()
        body = response.json()
        if body.get("status") != "ok" or int(body.get("retcode") or 0) != 0:
            raise RuntimeError(str(body.get("wording") or body.get("message") or action))
        return body.get("data")

    async def _fetch_native_voice_text(self, message_id: str) -> str:
        retry_delays = () if provider_mode(self.onebot_implementation) == ID_CURSOR else VOICE_TRANSCRIPT_RETRY_DELAYS_SECONDS
        attempts = len(retry_delays) + 1
        for attempt in range(attempts):
            try:
                data = await self._napcat_post("fetch_ptt_text", {"message_id": int(message_id)})
                text = str((data or {}).get("text") or "").strip()
                if text:
                    return text
            except Exception as exc:
                log.debug("[onebot-ws] voice transcript unavailable msg=%s: %s", message_id, exc)
            if attempt < len(retry_delays):
                await asyncio.sleep(retry_delays[attempt])
        return ""

    async def _enrich_native_text_parts(self, parts: list[dict[str, Any]], message_id: str) -> list[dict[str, Any]]:
        enriched: list[dict[str, Any]] = []
        voice_result: dict[str, Any] | None = None
        voice_attempted = False
        for part in parts:
            kind = part.get("type")
            if kind == "qq_record":
                enriched.append(part)
                if not voice_attempted:
                    voice_attempted = True
                    text = await self._fetch_native_voice_text(message_id)
                    voice_result = {
                        "type": "voice_transcript",
                        "status": "ok" if text else "unavailable",
                        "text": text,
                    }
                enriched.append(dict(voice_result or {}))
                continue
            if kind == "forward":
                forward_text = str(part.get("text") or "").strip()
                forward_id = str(part.get("id") or part.get("forward_id") or "").strip()
                inline_content = part.get("content")
                media_count = _count_forward_media(inline_content) if inline_content is not None else 0
                resolved = bool(forward_text) or inline_content is not None
                if not forward_text and inline_content is not None:
                    forward_text = "\n".join(_collect_forward_text(inline_content)).strip()
                if not forward_text and forward_id:
                    try:
                        data = await self._napcat_post("get_forward_msg", {"id": forward_id})
                        resolved = isinstance(data, (dict, list))
                        forward_text = "\n".join(_collect_forward_text(data)).strip()
                        media_count = _count_forward_media(data)
                    except Exception as exc:
                        log.debug("[onebot-ws] forward-text unavailable id=%s: %s", forward_id, exc)
                status = (
                    "ok"
                    if forward_text
                    else ("media_only" if resolved and media_count > 0 else ("empty" if resolved else "unavailable"))
                )
                projected: dict[str, Any] = {
                    "type": "forward_text",
                    "status": status,
                    "text": forward_text,
                }
                if media_count > 0:
                    projected["media_count"] = media_count
                if forward_id:
                    projected["forward_id"] = forward_id
                enriched.append(projected)
                continue
            enriched.append(part)
        return enriched

    async def _lookup_replied_image_parts(
        self,
        *,
        chat_id: str,
        reply_message_id: str,
        limit: int = 80,
    ) -> list[dict[str, Any]]:
        if not chat_id or not reply_message_id:
            return []
        try:
            resp = await self.client.post(
                f"{self.napcat_url}/get_group_msg_history",
                json={"group_id": int(chat_id), "count": limit},
                timeout=5,
            )
            resp.raise_for_status()
            data = resp.json()
            for msg in data.get("data", {}).get("messages", []):
                if str(msg.get("message_id") or "") == str(reply_message_id):
                    return _image_parts_from_napcat_message(msg)
        except Exception as exc:
            log.debug("[onebot-ws] NapCat reply-image lookup failed: %s", exc)

        try:
            resp = await self.client.get(
                f"{self.qqbot_url}/api/messages/query",
                params={"chat_id": chat_id, "limit": limit},
                timeout=3,
            )
            resp.raise_for_status()
            data = resp.json()
            for row in data.get("messages", []):
                if str(row.get("message_id") or "") == str(reply_message_id):
                    return _image_parts_from_message_row(row)
        except Exception as exc:
            log.debug("[onebot-ws] message log reply-image lookup failed: %s", exc)
        return []

    async def _get_group_member_role(
        self,
        *,
        role_hint: str,
        group_id: int | None,
        sender_id: int | None,
    ) -> str:
        role = str(role_hint or "").strip().lower()
        if role:
            return role
        if group_id is None or sender_id is None:
            return ""
        now = time.monotonic()
        cache_key = (group_id, sender_id)
        cached = self._member_role_cache.get(cache_key)
        if cached and cached[1] > now:
            return cached[0]
        try:
            resp = await self.client.post(
                f"{self.napcat_url}/get_group_member_info",
                json={"group_id": group_id, "user_id": sender_id, "no_cache": False},
                timeout=5,
            )
            resp.raise_for_status()
            data = resp.json()
            member = data.get("data") if isinstance(data, dict) else {}
            role = str((member or {}).get("role") or "").lower()
            if role:
                self._member_role_cache[cache_key] = (role, now + GROUP_ROLE_CACHE_TTL_SECONDS)
                return role
        except Exception as exc:
            log.debug("[onebot-ws] member role lookup failed group=%s sender=%s: %s", group_id, sender_id, exc)
        return ""

    async def _prepare_group_inbound_parts(
        self,
        *,
        message_id: str,
        group_id: int,
        content: str,
        parts: list[dict[str, Any]] | None,
    ) -> list[dict[str, Any]]:
        # Keep only segments belonging to the current message itself. Quoted
        # message media stays on its original message in QQ view (`[image: mid:idx]`)
        # for on-demand GET /v1/media inspection rather than being
        # injected into the reply's own parts or `[图片]` summary.
        return await self._enrich_native_text_parts(
            [dict(part) for part in (parts or [])], message_id
        )

    async def _post_inbound(
        self,
        *,
        message_id: str,
        chat_id: str,
        sender_id: str,
        sender_name: str,
        content: str,
        message_type: str,
        at_list: list[str],
        parts: list[dict[str, Any]] | None = None,
        sender_role: str = "",
        metadata_extra: dict[str, Any] | None = None,
    ) -> bool:
        metadata: dict[str, Any] = {"at_list": list(at_list)} if at_list else {}
        metadata.update(dict(metadata_extra or {}))
        metadata["qq_onebot_implementation"] = self.onebot_implementation
        normalized_role = str(sender_role or "").strip().lower()
        if normalized_role:
            metadata["sender_role"] = normalized_role
        if parts:
            metadata["parts"] = parts
            metadata["content_format"] = "multipart"
            for part in parts:
                if part.get("type") == "reply" and part.get("id"):
                    metadata["reply_to"] = str(part["id"])
                    break

        payload = {
            "message_id": message_id,
            "chat_id": chat_id,
            "sender_id": sender_id,
            "sender_name": sender_name,
            "content": content,
            "message_type": message_type,
            "metadata": metadata,
        }
        try:
            resp = await self.client.post(
                f"{self.qqbot_url}/api/inbound/record",
                json=payload,
                timeout=5,
            )
            resp.raise_for_status()
            body = resp.json()
            if isinstance(body, dict) and body.get("status") == "duplicate":
                self.duplicate_count += 1
            else:
                self.recorded_count += 1
            return True
        except Exception as exc:
            log.warning("[onebot-ws] inbound post failed chat=%s msg=%s: %s", chat_id, message_id, exc)
            return False

    async def _post_group_inbound(
        self,
        *,
        message_id: str,
        group_id: int,
        sender_id: int | None,
        sender_name: str,
        sender_group_card: str,
        sender_nickname: str,
        sender_role: str,
        qq_real_seq: str,
        content: str,
        at_list: list[str],
        parts: list[dict[str, Any]] | None,
        prepared_parts_task: asyncio.Task[list[dict[str, Any]]] | None = None,
        ingress_gap_before: int = 0,
    ) -> bool:
        if prepared_parts_task is None:
            record_parts = await self._prepare_group_inbound_parts(
                message_id=message_id,
                group_id=group_id,
                content=content,
                parts=parts,
            )
        else:
            prepared = await asyncio.shield(prepared_parts_task)
            record_parts = [dict(part) for part in prepared]
        content = _content_summary(record_parts, content)
        role = await self._get_group_member_role(
            role_hint=sender_role,
            group_id=group_id,
            sender_id=sender_id,
        )
        metadata_extra: dict[str, Any] = {
            "qq_visible_v1": True,
            "sender_group_card": sender_group_card,
            "sender_nickname": sender_nickname,
        }
        if qq_real_seq:
            metadata_extra["qq_real_seq_v1"] = qq_real_seq
        if ingress_gap_before > 0:
            metadata_extra["ingress_gap_before_v1"] = ingress_gap_before
        return await self._post_inbound(
            message_id=message_id,
            chat_id=str(group_id),
            sender_id=str(sender_id) if sender_id is not None else "",
            sender_name=sender_group_card or sender_nickname or sender_name,
            content=content,
            message_type="group",
            at_list=list(at_list),
            parts=record_parts or None,
            sender_role=role,
            metadata_extra=metadata_extra,
        )

    async def record_archive_event(self, event: dict[str, Any], *, gateway_client=None,
                                   history: bool = False) -> str | bool:
        """Live and history share projection. The Gateway must acknowledge archive-only custody."""
        from azimuthd.surfaces.qq.product.archive_projection import archive_notice, parse_archive_parts

        try:
            group_id = int(event.get("group_id"))
        except (TypeError, ValueError):
            return False
        config = self.archive_groups.get(group_id)
        if config is None:
            return False
        self_id = event.get("self_id")
        if self_id is not None and str(self_id) != config["archive_expected_self_id"]:
            return False
        if event.get("post_type") == "notice":
            payload = archive_notice(event)
            if not payload:
                return False
        else:
            if event.get("message_type") != "group" or event.get("message_id") in (None, ""):
                return False
            timestamp = event.get("time")
            if not isinstance(timestamp, (int, float)) or not 0 < timestamp < float("inf"):
                return False
            message_id = str(event["message_id"])
            parts, at_list, fallback = parse_archive_parts(event)
            parts = await self._enrich_native_text_parts(parts, message_id)
            sender = extract_sender_identity(event)
            sender_raw = event["sender"] if isinstance(event.get("sender"), dict) else {}
            meta: dict[str, Any] = {
                "qq_visible_v1": True,
                "sender_group_card": sender["group_card"],
                "sender_nickname": sender["nickname"],
                "sender_role": sender["role"],
            }
            if real_seq := extract_real_seq(event, self.onebot_implementation):
                meta["qq_real_seq_v1"] = real_seq
            if parts:
                meta.update(parts=parts, content_format="multipart")
                if reply_to := _reply_id_from_parts(parts):
                    meta["reply_to"] = reply_to
            if at_list:
                meta["at_list"] = at_list
            payload = {
                "chat_id": str(group_id), "message_id": message_id,
                "sender_id": str(event.get("user_id") or sender_raw.get("user_id") or ""),
                "sender_name": sender["group_card"] or sender["nickname"] or sender["fallback_name"],
                "timestamp": timestamp, "message_type": "group",
                "content": _content_summary(parts, fallback), "metadata": meta,
            }
        payload["archive_only"] = True
        payload["metadata"]["qq_onebot_implementation"] = self.onebot_implementation
        payload["metadata"]["source"] = "onebot_archive_history" if history else "onebot_archive_live"
        client = self.client if gateway_client is None else gateway_client
        response = await client.post(f"{self.qqbot_url}/api/inbound/archive", json=payload, timeout=5)
        response.raise_for_status()
        body = response.json()
        if body.get("archive_only") is not True or body.get("status") not in {"recorded", "duplicate"}:
            return False
        status = body["status"]
        if status == "duplicate":
            self.duplicate_count += 1
        else:
            self.recorded_count += 1
        return status

    async def record_archive_history(self, event: dict[str, Any], *, gateway_client=None) -> str | bool:
        return await self.record_archive_event(event, gateway_client=gateway_client, history=True)

    def _schedule_archive_recovery(self) -> None:
        if not self.connected or not self.archive_groups or provider_mode(self.onebot_implementation) != ID_CURSOR:
            return
        if self._archive_recovery is not None and not self._archive_recovery.done():
            return
        from azimuthd.surfaces.qq.product.archive_history import recover_archive_history

        async def recover() -> None:
            # Only background history waits: WS reception and live archive writes
            # are ready immediately. A disconnect cancels this connection's round.
            await asyncio.sleep(max(0, self._archive_ready_at - time.monotonic()))
            for gid, config in self.archive_groups.items():
                failures, due = self._archive_retry.get(gid, (0, 0.0))
                if time.monotonic() < due:
                    continue
                self._archive_active_group = gid
                try:
                    result = await recover_archive_history(
                        db_path=self.archive_db_path, group_id=gid,
                        expected_self_id=config["archive_expected_self_id"],
                        call=self._napcat_post, record=self.record_archive_history,
                        count=config.get("archive_count", 100),
                        interval_seconds=config.get("archive_interval_seconds", .5),
                        start_seq=config.get("archive_start_seq"),
                        gap_retry=self._archive_gap_retry.setdefault(gid, {}),
                    )
                except Exception as exc:
                    result = {"status": "error", "error": f"{type(exc).__name__}: {exc}"}
                finally:
                    self._archive_active_group = None

                observed = {
                    "status": result["status"], "checked_at": time.time(),
                    **{key: result[key] for key in
                       ("pages", "recorded", "duplicates", "source_head_seq") if key in result},
                }
                if result["status"] in {"error", "account_mismatch", "source_stale", "upstream_empty"}:
                    delay = min(GROUP_RULE_REFRESH_SECONDS * 2 ** min(failures, 2),
                                ARCHIVE_ERROR_RETRY_MAX_SECONDS)
                    self._archive_retry[gid] = (failures + 1, time.monotonic() + delay)
                    observed["retry_not_before"] = observed["checked_at"] + delay
                    if error := result.get("error"):
                        observed["error"] = " ".join(str(error).split())[:300]
                    log.warning("OneBot archive history group=%s status=%s retry_after=%ss: %s",
                                gid, result["status"], delay, observed.get("error", ""))
                else:
                    self._archive_retry.pop(gid, None)
                self._archive_health[gid] = observed

        self._archive_recovery = asyncio.create_task(recover(), name="qq-archive-recovery")

    def _schedule_group_inbound(self, **envelope: Any) -> asyncio.Task[None]:
        group_id = int(envelope["group_id"])
        previous = self._group_inbound_tails.get(group_id)

        async def worker() -> None:
            if previous is not None:
                with suppress(Exception):
                    await previous
            gap = int(self._group_ingress_gaps.pop(group_id, 0))
            delay = INGRESS_RETRY_INITIAL_SECONDS
            while True:
                try:
                    if "archive_event" in envelope:
                        posted = await self.record_archive_event(envelope["archive_event"])
                    else:
                        posted = await self._post_group_inbound(**envelope, ingress_gap_before=gap)
                except Exception as exc:
                    log.warning("[onebot-ws] ordered group write failed: %s", exc)
                    posted = False
                if posted:
                    self._recording_failures.pop(group_id, None)
                    break
                # Preserve the actual source envelope and ordering, not just a
                # lost-message counter. Other groups/source reception continue.
                self._recording_failures[group_id] = {
                    'message_id': envelope['message_id'], 'code': 'gateway_record_failed'}
                await asyncio.sleep(delay)
                delay = min(INGRESS_RETRY_MAX_SECONDS, delay * 2)

        task = asyncio.create_task(worker())
        self._group_inbound_tails[group_id] = task

        def release(done: asyncio.Task[None]) -> None:
            if self._group_inbound_tails.get(group_id) is done:
                self._group_inbound_tails.pop(group_id, None)

        task.add_done_callback(release)
        return task

    async def refresh_rules(self) -> bool:
        refreshed = False
        try:
            resp = await self.client.get(
                f"{self.qqbot_url}/api/groups",
                timeout=GROUP_RULE_REQUEST_TIMEOUT_SECONDS,
            )
            resp.raise_for_status()
            data = resp.json()
            self._rules_snapshot = parse_group_rules_snapshot(
                data,
                previous_commands=self._rules_snapshot.commands,
            )
            refreshed = True
        except Exception as exc:
            log.debug("[onebot-ws] failed to refresh group rules: %s", exc)
        try:
            resp = await self.client.get(f"{self.qqbot_url}/api/inbound/channels", timeout=5)
            if resp.status_code == 200:
                data = resp.json()
                self._inbound_channels = {str(c) for c in data.get("channels", [])}
        except Exception as exc:
            log.debug("[onebot-ws] failed to refresh inbound channels: %s", exc)
        return refreshed

    async def handle_event(self, event: dict[str, Any]) -> None:
        if not isinstance(event, dict):
            return
        self.last_event_at = time.time()
        post_type = str(event.get("post_type") or "").lower()
        if event.get("self_id") is not None:
            self.self_id = str(event["self_id"])
            self.bot_user_ids.add(self.self_id)

        if post_type == "meta_event":
            if str(event.get("meta_event_type") or "").lower() == "heartbeat":
                self.last_heartbeat_at = self.last_event_at
            return

        if self.archive_groups and (post_type == "notice" or
                                    post_type in {"message", "message_sent"} and event.get("message_type") == "group"):
            try:
                group_id = int(event.get("group_id"))
            except (TypeError, ValueError):
                group_id = None
            config = self.archive_groups.get(group_id)
            if config is not None:
                if self.self_id is not None and self.self_id != config["archive_expected_self_id"]:
                    return
                if post_type == "notice":
                    from azimuthd.surfaces.qq.product.archive_projection import archive_notice
                    if not archive_notice(event):
                        return
                elif (event.get("message_id") in (None, "") or
                      not isinstance(event.get("time"), (int, float)) or not 0 < event["time"] < float("inf")):
                    log.warning("[onebot-ws] invalid live archive message identity group=%s", group_id)
                    return
                self._schedule_group_inbound(
                    group_id=group_id, message_id=str(event.get("message_id") or event.get("notice_type")),
                    archive_event=event,
                )
                return

        if post_type != "message":
            return

        sender_raw = event.get("user_id")
        if sender_raw is None and isinstance(event.get("sender"), dict):
            sender_raw = event["sender"].get("user_id")
        try:
            sender_id = int(sender_raw) if sender_raw is not None else None
        except (TypeError, ValueError):
            sender_id = None

        if sender_id is not None and str(sender_id) in self.bot_user_ids:
            return

        message_id = str(event.get("message_id") or "").strip()
        if not message_id:
            return

        message_type = str(event.get("message_type") or "").lower()
        raw_parts, at_list, msg_text = parse_onebot_parts(event, keep_image_file=self.keep_image_file)
        sender_identity = extract_sender_identity(event)

        if message_type == "group":
            try:
                group_id = int(event.get("group_id"))
            except (TypeError, ValueError):
                return
            prepared_parts_task = asyncio.create_task(
                self._prepare_group_inbound_parts(
                    message_id=message_id,
                    group_id=group_id,
                    content=msg_text,
                    parts=[dict(part) for part in raw_parts],
                )
            )
            self._schedule_group_inbound(
                message_id=message_id,
                group_id=group_id,
                sender_id=sender_id,
                sender_name=sender_identity["fallback_name"],
                sender_group_card=sender_identity["group_card"],
                sender_nickname=sender_identity["nickname"],
                sender_role=sender_identity["role"],
                qq_real_seq=extract_real_seq(event, self.onebot_implementation),
                content=_content_summary(raw_parts, msg_text),
                at_list=at_list,
                parts=[dict(part) for part in raw_parts],
                prepared_parts_task=prepared_parts_task,
            )
            return

        if message_type == "private" and sender_id is not None:
            private_chat_id = f"private:{sender_id}"
            if private_chat_id in self._inbound_channels:
                inbound_parts = await self._enrich_native_text_parts(raw_parts, message_id)
                summary_text = _content_summary(inbound_parts, msg_text)
                asyncio.create_task(
                    self._post_inbound(
                        message_id=message_id,
                        chat_id=private_chat_id,
                        sender_id=str(sender_id),
                        sender_name=sender_identity["fallback_name"],
                        content=summary_text,
                        message_type="private",
                        at_list=[],
                        parts=inbound_parts,
                    )
                )

    async def _rules_refresh_loop(self, stop: asyncio.Event) -> None:
        while not stop.is_set():
            try:
                await asyncio.wait_for(stop.wait(), timeout=GROUP_RULE_REFRESH_SECONDS)
            except TimeoutError:
                await self.refresh_rules()
                if self.connected:
                    self._schedule_archive_recovery()

    async def run(self, stop: asyncio.Event) -> None:
        await self.refresh_rules()
        refresh_task = asyncio.create_task(self._rules_refresh_loop(stop), name="qq-onebot-rules-refresh")
        delay = 1.0
        max_delay = LOCAL_WS_RETRY_MAX_SECONDS if _is_loopback_ws(self.ws_url) else REMOTE_WS_RETRY_MAX_SECONDS
        headers = {"Authorization": f"Bearer {self.access_token}"} if self.access_token else {}
        try:
            while not stop.is_set():
                try:
                    async with self._connect_fn(
                        self.ws_url,
                        additional_headers=headers or None,
                        ping_interval=20,
                        ping_timeout=20,
                    ) as ws:
                        self.connected = True
                        self.last_connected_at = time.time()
                        self.failure = None
                        delay = 1.0
                        self._archive_ready_at = time.monotonic() + ARCHIVE_RECONNECT_GRACE_SECONDS
                        self._schedule_archive_recovery()
                        if self.on_recovered:
                            res = self.on_recovered()
                            if asyncio.iscoroutine(res):
                                await res
                        while not stop.is_set():
                            recv_task = asyncio.create_task(ws.recv())
                            stop_task = asyncio.create_task(stop.wait())
                            done, pending = await asyncio.wait(
                                {recv_task, stop_task},
                                return_when=asyncio.FIRST_COMPLETED,
                            )
                            for task in pending:
                                task.cancel()
                            await asyncio.gather(*pending, return_exceptions=True)
                            if stop_task in done:
                                break
                            raw = recv_task.result()
                            payload = json.loads(raw)
                            await self.handle_event(payload)
                except asyncio.CancelledError:
                    raise
                except Exception as exc:
                    self.connected = False
                    self.failure = {"code": type(exc).__name__, "detail": str(exc), "at": time.time()}
                    await self._cancel_archive_recovery()
                    log.warning("OneBot WS ingress disconnected (%s): %s", type(exc).__name__, exc)
                    if self.on_error:
                        with suppress(Exception):
                            res = self.on_error(exc)
                            if asyncio.iscoroutine(res):
                                await res
                    try:
                        await asyncio.wait_for(stop.wait(), timeout=delay)
                    except TimeoutError:
                        pass
                    delay = min(max_delay, delay * 2)
        finally:
            self.connected = False
            refresh_task.cancel()
            with suppress(asyncio.CancelledError):
                await refresh_task
            await self.close()
