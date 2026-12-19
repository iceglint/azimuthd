"""Ordered, media-free projections for the QQ archive-only intake."""
from __future__ import annotations

import json
from typing import Any


_CARD_FIELDS = {
    "title": ("title", "name", "prompt"),
    "description": ("desc", "description", "summary", "content", "address"),
    "app": ("app", "appId", "appid"),
    "source": ("source", "sourceName", "appName", "publisher"),
    "url": ("jumpUrl", "jump_url", "url", "targetUrl", "target_url", "webUrl", "qqdocurl"),
    "target_id": ("targetId", "target_id", "docId", "doc_id", "bvid", "aid", "id", "uin", "groupCode"),
}


def _scalar(value: Any) -> str:
    return str(value).strip() if type(value) in (int, str) else ""


def _card_part(data: Any) -> dict[str, Any]:
    # Normal OneBot carries a JSON string in data.data; accept an already
    # decoded object as well. Unknown card views remain recoverable in payload.
    raw = data.get("data", data) if isinstance(data, dict) else data
    part: dict[str, Any] = {"type": "qq_json_card", "text": "[JSON 分享卡片]"}
    try:
        payload = json.loads(raw) if isinstance(raw, str) else raw
        # Keep the original string as a fallback for malformed/non-serializable
        # extensions instead of failing to ingest the rest of the message.
        json.dumps(payload, allow_nan=False)
    except (ValueError, TypeError, RecursionError):
        part["raw"] = raw if isinstance(raw, str) else str(raw)
        return part
    part["payload"] = payload
    if not isinstance(payload, dict):
        return part
    meta = payload.get("meta")
    meta = meta if isinstance(meta, dict) else {}
    view = _scalar(payload.get("view"))
    selected = meta.get(view)
    # QQ cards typically use meta.news, meta.music or meta.detail_1.
    # Location/contact and new provider views use the same generic envelope.
    cards = ([selected] if isinstance(selected, dict) else []) + [
        node for node in meta.values() if isinstance(node, dict) and node is not selected
    ]
    for field, names in _CARD_FIELDS.items():
        sources = (payload, *cards, meta) if field == "app" else (*cards, meta, payload)
        value = next(
            (value for obj in sources for key in names if (value := _scalar(obj.get(key)))),
            "",
        )
        if value:
            part[field] = value
    fields = list(dict.fromkeys(part[key] for key in _CARD_FIELDS if key in part))
    if fields:
        part["text"] = "[JSON 分享卡片：{}]".format("｜".join(fields))
    return part


def parse_archive_parts(event: dict[str, Any]) -> tuple[list[dict[str, Any]], list[str], str]:
    """Reuse ordinary normalization around archive card/image segments."""
    # Only the archive caller imports this module. Defer the reverse reference
    # to the call so the stable listener's import graph has no import-time cycle.
    from azimuthd.surfaces.qq.source.onebot_ws import parse_onebot_parts

    segments = event.get("message")
    if not isinstance(segments, list):
        return parse_onebot_parts(event)
    parts: list[dict[str, Any]] = []
    at_list: list[str] = []
    ordinary: list[Any] = []

    def flush() -> None:
        if ordinary:
            normalized, mentions, _ = parse_onebot_parts({"message": ordinary})
            parts.extend(normalized)
            at_list.extend(mentions)
            ordinary.clear()

    for segment in segments:
        kind = str(segment.get("type") or "").lower() if isinstance(segment, dict) else ""
        if kind not in {"json", "image"}:
            ordinary.append(segment)
            continue
        flush()
        data = segment.get("data")
        if kind == "json":
            parts.append(_card_part(data))
        else:
            normalized, _, _ = parse_onebot_parts({"message": [segment]})
            # Server history may have file identifiers but no usable live URL.
            # An image placeholder still belongs at this position in the chat.
            image = normalized[0] if normalized else {"type": "image_url"}
            if isinstance(data, dict):
                hints = {
                    key: value
                    for key in ("file", "file_id", "sub_type", "summary", "type", "emoji_id")
                    if type(value := data.get(key)) in (str, int)
                    and not (isinstance(value, str) and value.startswith(("base64://", "data:")))
                }
                if hints:
                    image["qq_image"] = hints
            parts.append(image)
    flush()
    if not parts:
        return parse_onebot_parts(event)
    fallback = "".join(part["text"] for part in parts if part["type"] in {"text", "qq_json_card"})
    return parts, at_list, fallback.strip()


def _onebot_id(value: Any, *, signed: bool = False) -> str:
    text = _scalar(value)
    digits = text.removeprefix("-") if signed else text
    if not digits.isascii() or not digits.isdigit():
        return ""
    try:
        number = int(text)
    except ValueError:
        return ""
    return str(number) if number else ""


def archive_notice(event: dict[str, Any]) -> dict[str, Any] | None:
    """Map notices to separate message rows, never replacing the target row."""
    if event.get("post_type") != "notice":
        return None
    kind = event.get("notice_type")
    if kind not in ("group_recall", "group_upload"):
        return None
    chat_id = _onebot_id(event.get("group_id"))
    timestamp = _onebot_id(event.get("time"))
    if not chat_id or not timestamp:
        return None
    user_id = _onebot_id(event.get("user_id"))
    metadata: dict[str, Any] = {"archive_notice": kind, "notice_time": int(timestamp)}
    if kind == "group_recall":
        original = _onebot_id(event.get("message_id"), signed=True)
        if not original:
            return None
        operator = _onebot_id(event.get("operator_id"))
        metadata.update(recalled_message_id=original, operator_id=operator, author_id=user_id)
        # One recall per native message identity in this group. Distinct from
        # signed numeric native IDs and stable under duplicate WS delivery.
        notice_id = f"qq-notice:group_recall:{chat_id}:{original}"
        content = f"[群消息撤回：{original}，操作者 {operator or '未知'}]"
        sender_id = operator
    else:
        file = event.get("file")
        if not isinstance(file, dict) or not (file_id := _scalar(file.get("id"))):
            return None
        metadata["file"] = file
        notice_id = f"qq-notice:group_upload:{chat_id}:{timestamp}:{user_id}:{file_id}"
        content = f"[群文件上传：{_scalar(file.get('name')) or file_id}]"
        sender_id = user_id
    return {
        "message_id": notice_id,
        "chat_id": chat_id,
        "sender_id": sender_id,
        "content": content,
        "timestamp": int(timestamp),
        "message_type": "group",
        "metadata": metadata,
    }
