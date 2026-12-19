from __future__ import annotations

import json
from typing import Any, Mapping

from typing import TYPE_CHECKING
if TYPE_CHECKING:
    from azimuthd.surfaces.qq.product.business_store import BusinessStore
    from azimuthd.surfaces.qq.gateway.protocol.client import QQClient

from azimuthd.surfaces.qq.gateway.protocol.attachments import prompt_history_media_references
from azimuthd.surfaces.qq.gateway.protocol.controller_metadata import controller_actor, controller_presentation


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


def _qq_message(row: Mapping[str, Any], bot_qq_id: str) -> dict[str, Any]:
    metadata = _metadata(row.get("metadata"))
    sender_id = str(row.get("sender_id") or "")
    role = str(metadata.get("role") or "").strip().lower()
    if role not in {"assistant", "user"}:
        role = "assistant" if sender_id == bot_qq_id else "user"
    if role == "assistant" and not sender_id:
        sender_id = bot_qq_id
    visible_text = metadata.get("visible_text")
    message = {
        "message_id": str(row.get("message_id") or ""),
        "group_id": str(row.get("chat_id") or ""),
        "sender_id": sender_id,
        "sender_name": str(row.get("sender_name") or ""),
        "role": role,
        "text": (
            visible_text
            if isinstance(visible_text, str)
            else str(row.get("content") or "")
        ),
        "reply_to": str(row.get("reply_to") or row.get("parent_id") or ""),
        "timestamp": float(row.get("timestamp") or 0),
        "message_type": str(row.get("message_type") or "text"),
        "metadata": metadata,
        "image_paths": [],
        "source": "qqbot",
    }
    from azimuthd.surfaces.qq.gateway.protocol.voice_audit import transcript_text
    derived = transcript_text(metadata.get('voice_materials_v1') or {})
    if derived:
        message['text'] += '\n\n' + derived
    message["media"] = prompt_history_media_references(message)
    return message


def _legacy_messages(
    tasks: list[dict[str, Any]], bot_qq_id: str
) -> list[dict[str, Any]]:
    messages: list[dict[str, Any]] = []
    for task in tasks:
        controller_metadata = _controller_history_metadata(task)
        source_message_id = str(task.get("source_message_id") or "")
        received_at = float(task.get("received_at") or 0)
        user_text = str(task.get("text") or "")
        if user_text or task.get("image_paths"):
            messages.append(
                {
                    "message_id": source_message_id or f"legacy-user:{task['task_id']}",
                    "group_id": str(task.get("group_id") or ""),
                    "sender_id": str(task.get("sender_id") or ""),
                    "sender_name": "",
                    "role": "user",
                    "text": user_text,
                    "reply_to": "",
                    "timestamp": received_at,
                    "message_type": "group",
                    "metadata": {
                        "source": "legacy_task",
                        "task_id": str(task.get("task_id") or ""),
                        "image_paths": task.get("image_paths") or [],
                        **controller_metadata,
                    },
                    "image_paths": task.get("image_paths") or [],
                    "source": "legacy_task",
                    "media": [],
                }
            )
        final_text = str(task.get("final_text") or "")
        if final_text:
            messages.append(
                {
                    "message_id": str(task.get("final_message_id") or "")
                    or f"legacy-final:{task['task_id']}",
                    "group_id": str(task.get("group_id") or ""),
                    "sender_id": bot_qq_id,
                    "sender_name": "QQ Agent",
                    "role": "assistant",
                    "text": final_text,
                    "reply_to": source_message_id,
                    "timestamp": float(task.get("completed_at") or received_at),
                    "message_type": "group",
                    "metadata": {
                        "source": "legacy_task",
                        "task_id": str(task.get("task_id") or ""),
                        "agent": str(task.get("agent") or ""),
                        **controller_metadata,
                    },
                    "image_paths": [],
                    "source": "legacy_task",
                    "media": [],
                }
            )
    return messages


def _controller_history_metadata(task: Mapping[str, Any]) -> dict[str, Any]:
    inbound = _task_inbound(task)
    source_controller = controller_actor(inbound)
    presentation = controller_presentation(inbound)
    if source_controller is None or presentation is None:
        return {}
    return {
        "actor_kind": "controller",
        "source_controller": dict(source_controller),
        "presentation": presentation,
    }


def _enrich_controller_provenance(
    messages: list[dict[str, Any]], tasks: list[dict[str, Any]]
) -> None:
    """Attach persisted C2C identity to matching QQ-backed history rows."""

    metadata_by_message_id: dict[str, dict[str, Any]] = {}
    for task in tasks:
        metadata = _controller_history_metadata(task)
        if not metadata:
            continue
        for key in ("source_message_id", "final_message_id"):
            message_id = str(task.get(key) or "").strip()
            if message_id:
                metadata_by_message_id[message_id] = metadata
    for message in messages:
        metadata = metadata_by_message_id.get(str(message.get("message_id") or ""))
        if metadata is None:
            continue
        message["metadata"] = {**message["metadata"], **metadata}


def merge_history(
    qq_rows: list[dict[str, Any]],
    legacy_tasks: list[dict[str, Any]],
    *,
    bot_qq_id: str,
    query: str = "",
    limit: int | None = 100,
    since: float | None = None,
    until: float | None = None,
    sender_id: str = "",
    message_id: str = "",
) -> list[dict[str, Any]]:
    """Prefer real QQ records and add only legacy messages missing from them."""
    real = [_qq_message(row, bot_qq_id) for row in qq_rows]
    legacy = _legacy_messages(legacy_tasks, bot_qq_id)
    _enrich_controller_provenance(real, legacy_tasks)
    archived_by_id = {
        message["message_id"]: message.get("image_paths") or []
        for message in legacy
        if message.get("message_id") and message.get("image_paths")
    }
    for message in real:
        archived_paths = archived_by_id.get(message["message_id"], [])
        if not archived_paths:
            continue
        message["image_paths"] = list(archived_paths)
        message["metadata"] = {
            **message["metadata"],
            "image_paths": list(archived_paths),
        }
    seen_ids = {message["message_id"] for message in real if message["message_id"]}
    merged = list(real)
    for message in legacy:
        legacy_message_id = message["message_id"]
        if legacy_message_id and legacy_message_id in seen_ids:
            continue
        merged.append(message)
        if legacy_message_id:
            seen_ids.add(legacy_message_id)
    needle = query.strip().casefold()
    if needle:
        merged = [message for message in merged if needle in message["text"].casefold()]
    if since is not None:
        merged = [
            message
            for message in merged
            if float(message.get("timestamp") or 0) >= float(since)
        ]
    if until is not None:
        merged = [
            message
            for message in merged
            if float(message.get("timestamp") or 0) < float(until)
        ]
    if sender_id:
        merged = [message for message in merged if str(message.get("sender_id") or "") == sender_id]
    if message_id:
        merged = [message for message in merged if str(message.get("message_id") or "") == message_id]
    merged.sort(
        key=lambda message: (
            float(message.get("timestamp") or 0),
            str(message.get("message_id") or ""),
        )
    )
    if limit is not None:
        merged = merged[-max(1, int(limit)) :]
    return merged


async def load_history(
    qq: QQClient,
    store: BusinessStore,
    *,
    bot_qq_id: str,
    group_id: str,
    query: str = "",
    limit: int | None = 100,
    since: float | None = None,
    until: float | None = None,
    sender_id: str = "",
    message_id: str = "",
    section_id: str | None = None,
) -> list[dict[str, Any]]:
    qq_arguments: dict[str, Any] = {
        "query": query,
        "limit": None if sender_id or message_id else limit,
    }
    if since is not None:
        qq_arguments["since"] = since
    if until is not None:
        qq_arguments["until"] = until
    # Work sections deliberately reconstruct from their own audited tasks.
    # Raw QQ history has no durable section label and would reintroduce prior
    # assignments into a newly isolated worker context.
    qq_rows = (
        []
        if section_id
        else await qq.message_history(group_id, **qq_arguments)
    )
    legacy_tasks = store.query_history(
        group_id,
        section_id=section_id,
        limit=None,
        since=since,
        until=until,
    )
    return merge_history(
        qq_rows,
        legacy_tasks,
        bot_qq_id=bot_qq_id,
        query=query,
        limit=limit,
        since=since,
        until=until,
        sender_id=sender_id,
        message_id=message_id,
    )


def select_recent(messages: list[dict[str, Any]], token_budget: int) -> list[dict[str, Any]]:
    prompt_messages: list[dict[str, Any]] = []
    seen_assistant_replies: set[str] = set()
    for message in reversed(messages):
        text = str(message.get("text") or "")
        if not text.strip():
            continue
        reply_to = str(message.get("reply_to") or "").strip()
        if message.get("role") == "assistant" and reply_to:
            if reply_to in seen_assistant_replies:
                continue
            seen_assistant_replies.add(reply_to)
        prompt_messages.append(message)
    prompt_messages.reverse()

    budget = max(1, int(token_budget))
    selected: list[dict[str, Any]] = []
    used = 0
    for message in reversed(prompt_messages):
        text = str(message.get("text") or "")
        ascii_count = sum(1 for character in text if ord(character) < 128)
        non_ascii_count = len(text) - ascii_count
        estimate = max(1, (ascii_count + 3) // 4 + non_ascii_count)
        if selected and used + estimate > budget:
            break
        selected.append(message)
        used += estimate
        if used >= budget:
            break
    selected.reverse()
    return selected


def _task_inbound(task: Mapping[str, Any]) -> dict[str, Any]:
    value = task.get("inbound_json")
    if isinstance(value, str):
        try:
            value = json.loads(value)
        except json.JSONDecodeError:
            return {}
    return value if isinstance(value, dict) else {}


def _fallback_parts(metadata: dict[str, Any]) -> list[dict[str, Any]]:
    raw_parts = metadata.get("parts") if isinstance(metadata.get("parts"), list) else []
    transcripts = [
        part
        for part in raw_parts
        if isinstance(part, dict) and part.get("type") == "voice_transcript"
    ]
    out: list[dict[str, Any]] = []
    media_index = 0
    voice_index = 0
    voice_count = sum(1 for p in raw_parts if isinstance(p,dict) and p.get('type') in {'qq_record','voice'})
    for position, part in enumerate(raw_parts, start=1):
        if not isinstance(part, dict):
            continue
        part_type = str(part.get("type") or "")
        if part_type == "text":
            out.append(
                {"type": "text", "text": str(part.get("text") or ""), "part_index": position}
            )
            continue
        if part_type == "reply":
            out.append(
                {
                    "type": "reply",
                    "message_id": str(part.get("message_id") or part.get("id") or ""),
                    "part_index": position,
                }
            )
            continue
        if part_type not in {"image_url", "attachment", "qq_record", "voice"}:
            continue
        media_index += 1
        kind = (
            "image"
            if part_type == "image_url"
            else "voice"
            if part_type in {"qq_record", "voice"}
            else str(part.get("kind") or "file")
        )
        item: dict[str, Any] = {
            "type": "voice" if kind == "voice" else "media",
            "kind": kind,
            "media_index": media_index,
            "part_index": position,
            "name": str(part.get("name") or kind),
        }
        nested = part.get("image_url")
        if part.get("url") or (isinstance(nested, dict) and nested.get("url")):
            item["url"] = str(
                part.get("url")
                or (nested.get("url") if isinstance(nested, dict) else "")
            )
        for key in ("file_id", "busid", "size", "record_locator"):
            if part.get(key) is not None:
                item[key] = part[key]
        if kind == "voice":
            transcript = transcripts[voice_index] if len(transcripts) == voice_count else {}
            voice_index += 1
            item["transcript"] = {
                "status": str(transcript.get("status") or "unavailable"),
                "text": str(transcript.get("text") or ""),
            }
        out.append(item)
    return out


def unavailable_context_snapshot(task: Mapping[str, Any], error_kind: str) -> dict[str, Any]:
    """Build the smallest truthful snapshot when qqbot context is unavailable."""
    inbound = _task_inbound(task)
    metadata = inbound.get("metadata") if isinstance(inbound.get("metadata"), dict) else {}
    parts = _fallback_parts(metadata)
    reply_to = str(metadata.get("reply_to") or "")
    if not reply_to:
        for part in parts:
            if part.get("type") == "reply" and part.get("message_id"):
                reply_to = str(part["message_id"])
                break
    current = {
        "message_id": str(task.get("source_message_id") or inbound.get("message_id") or ""),
        "group_id": str(task.get("group_id") or inbound.get("chat_id") or ""),
        "real_seq": None,
        "sender_id": str(task.get("sender_id") or inbound.get("sender_id") or ""),
        "sender_group_card": str(metadata.get("sender_group_card") or inbound.get("sender_name") or ""),
        "sender_nickname": str(metadata.get("sender_nickname") or ""),
        "role": "user",
        "text": str(task.get("text") or inbound.get("content") or ""),
        "reply_to": reply_to,
        "timestamp": float(inbound.get("timestamp") or task.get("received_at") or 0),
        "parts": parts,
        "source": "controller_task_fallback",
    }
    return {
        "schema": "qq-controller-context.v1",
        "group_id": current["group_id"],
        "current_message_id": current["message_id"],
        "requested_before": 10,
        "context_status": "unavailable",
        "source_status": {
            "source": "controller_task_fallback",
            "failure_kind": str(error_kind or "source_unavailable"),
        },
        "recent": [],
        "reply": (
            {"state": "unavailable", "target_message_id": reply_to}
            if reply_to
            else {"state": "none"}
        ),
        "current": current,
    }


async def load_context_snapshot(
    qq: QQClient, task: Mapping[str, Any], *, before: int = 10
) -> dict[str, Any]:
    try:
        return await qq.controller_context(
            group_id=str(task["group_id"]),
            current_message_id=str(task["source_message_id"]),
            before=before,
        )
    except Exception as exc:
        return unavailable_context_snapshot(task, type(exc).__name__)


def iter_snapshot_tagged_messages(
    snapshot: Mapping[str, Any],
    *,
    current_and_reply_only: bool = False,
    include_any_reply: bool = False,
    include_after_current: bool = False,
) -> list[tuple[str, Mapping[str, Any]]]:
    """Yield `(scope, message)` rows from a QQ context snapshot in deterministic order."""
    rows: list[tuple[str, Mapping[str, Any]]] = []
    if not current_and_reply_only:
        rows.extend(
            ("history", item)
            for item in snapshot.get("recent") or ()
            if isinstance(item, Mapping)
        )
    reply = snapshot.get("reply")
    if isinstance(reply, Mapping):
        reply_msg = reply.get("message")
        if include_any_reply:
            if isinstance(reply_msg, Mapping):
                rows.append(("history", reply_msg))
        elif reply.get("state") == "outside_window":
            if isinstance(reply_msg, Mapping):
                rows.append(("history", reply_msg))
        elif current_and_reply_only and reply.get("state") == "in_window":
            ordinal = int(reply.get("ordinal") or 0)
            recent = [row for row in snapshot.get("recent") or () if isinstance(row, Mapping)]
            if 1 <= ordinal <= len(recent):
                rows.append(("history", recent[ordinal - 1]))
    current = snapshot.get("current")
    if isinstance(current, Mapping):
        rows.append(("current", current))
    if include_after_current:
        rows.extend(
            ("after_current", item)
            for item in snapshot.get("after_current") or ()
            if isinstance(item, Mapping)
        )
    return rows


def snapshot_messages_in_render_order(snapshot: Mapping[str, Any]) -> list[dict[str, Any]]:
    return [
        message
        for _, message in iter_snapshot_tagged_messages(snapshot)
        if isinstance(message, dict)
    ]


def snapshot_local_inputs(
    snapshot: Mapping[str, Any],
    *,
    current_and_reply_only: bool = False,
    include_bindings: bool = False,
) -> list[dict[str, str]]:
    inputs: list[dict[str, str]] = []
    messages = [
        message
        for _, message in iter_snapshot_tagged_messages(
            snapshot, current_and_reply_only=current_and_reply_only
        )
        if isinstance(message, dict)
    ]
    for message in messages:
        for part in message.get("parts") or []:
            if not isinstance(part, dict) or part.get("materialization_status") != "ok":
                continue
            path = str(part.get("local_path") or "")
            kind = str(part.get("kind") or "")
            if not path:
                continue
            if kind == "image":
                if include_bindings:
                    inputs.append(
                        {
                            "type": "text",
                            "text": (
                                "QQ_MEDIA_BINDING_V1 "
                                f"message_id={message.get('message_id') or 'unknown'} "
                                f"media_index={int(part.get('media_index') or 0)} kind=image"
                            ),
                        }
                    )
                origin = part.get("forward_origin")
                if isinstance(origin, dict):
                    author = origin.get("node_author") if isinstance(origin.get("node_author"), dict) else {}
                    node_path = "/".join(str(value) for value in origin.get("node_path") or []) or "unknown"
                    inputs.append(
                        {
                            "type": "text",
                            "text": (
                                "FORWARDED_IMAGE_ORIGIN "
                                f"outer_message_id={origin.get('outer_message_id') or 'unknown'} "
                                f"node_path={node_path} "
                                f"author={author.get('name') or author.get('id') or 'unknown'}"
                            ),
                        }
                    )
                inputs.append({"type": "localImage", "path": path})
            elif kind == "voice":
                if include_bindings:
                    inputs.append(
                        {
                            "type": "text",
                            "text": (
                                "QQ_MEDIA_BINDING_V1 "
                                f"message_id={message.get('message_id') or 'unknown'} "
                                f"media_index={int(part.get('media_index') or 0)} kind=voice"
                            ),
                        }
                    )
                inputs.append({"type": "localAudio", "path": path})
    return inputs
