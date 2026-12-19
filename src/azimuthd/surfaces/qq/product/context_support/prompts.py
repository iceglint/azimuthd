from __future__ import annotations

from functools import wraps
from datetime import datetime
import json
from typing import Any
from zoneinfo import ZoneInfo

from azimuthd.surfaces.qq.product.context_support.prompt_policy import CONTROLLER_CONTEXT_HEADER, CodexPromptPolicy, PUBLIC_WORKSPACE_GUIDANCE, WORKSPACE_GUIDANCE, public_codex_policy, workspace_guidance


PRIVATE_TRUSTED_EVIDENCE_GUIDANCE = """私有群证据呈现：
- 私有 Controller QQ 群是可信交互界面。任务所需的 QQ 号、群内昵称、原始聊天文字、消息身份与关系默认原样保留；不得仅因内容显示在本群而自行匿名、遮盖、改成稳定代号、摘要删减或省略。
- 如认为具体字段需额外隐私或安全处理，处理前说明字段、风险和信息损失并取得明确同意；否则不处理。
- 更高优先级禁止仍有效，不授权披露凭据、哈希等受禁材料。因限制无法完整提供时，说明受影响证据及限制，不得静默修改后称为完整。"""

PRIVATE_TRUSTED_EVIDENCE_REMINDER = """私有群证据呈现：默认保留任务所需 QQ 号、昵称、原话及身份关系，不自行脱敏、删减或改代号；如需额外隐私/安全处理，先说明具体字段、风险和信息损失并获同意。更高优先级禁止仍有效，受限时明示，不静默修改。"""


def public_controller_context(
    *,
    task_id: str,
    group_id: str,
    source_message_id: str,
    sender_id: str,
    sender_role: str,
    structured_at: bool,
    service_ingress_available: bool,
    contextual_social_replies: bool,
    session_bootstrap: bool,
    allows_steer: bool,
    controller_message_targets: list[str] | None = None,
    actor_kind: str = "user",
    governance_approved: bool = False,
    source_controller: dict[str, Any] | None = None,
    resource_context: str = "",
    infrastructure_context: str = "",
    work_context: dict[str, Any] | None = None,
    reply_focus: dict[str, Any] | None = None,
    observation: dict[str, Any] | None = None,
) -> str:
    trusted_role = str(sender_role or "unknown").strip().lower() or "unknown"
    is_controller = actor_kind == "controller"
    payload = {
        "schema": "qq-agent-controller.public-task-context.v1",
        "task_id": str(task_id),
        "group_id": str(group_id),
        "source_message_id": str(source_message_id),
        "sender": {
            "id": str(sender_id),
            "role": trusted_role,
            "structured_at": False if is_controller else bool(structured_at),
            "g_eligible": False
            if is_controller
            else bool(governance_approved),
        },
        "capabilities": {
            "service_ingress": bool(service_ingress_available),
            "contextual_social_replies": bool(contextual_social_replies),
            "allows_steer": bool(allows_steer),
            "controller_message_targets": sorted(controller_message_targets or []),
        },
        "turn": {"session_bootstrap": bool(session_bootstrap)},
    }
    if resource_context:
        payload["resource_state_instruction"] = resource_context
    if infrastructure_context:
        payload["infrastructure_context"] = infrastructure_context
    if actor_kind == "observation":
        payload["actor"] = {"kind": "observation"}
        payload["sender"] = {"id": "", "role": "none", "structured_at": False, "g_eligible": False}
        payload["observation"] = dict(observation or {})
    if is_controller:
        payload["actor"] = {
            "kind": "controller",
            "source_controller": dict(source_controller or {}),
        }
        if work_context:
            payload["actor"]["work_context"] = dict(work_context)
    if reply_focus is not None:
        payload["task_facts"] = {"GROUP-REPLY-FACT-01": dict(reply_focus)}
    return CONTROLLER_CONTEXT_HEADER + "\n" + json.dumps(
        payload, ensure_ascii=False, separators=(",", ":"), sort_keys=True
    )


def _format_body(value: Any) -> list[str]:
    from azimuthd.core.cognition.projection.prompt_envelope import quote_message_anchors

    text = quote_message_anchors(str(value or ""))
    lines = text.splitlines() or ["（无文字）"]
    return [f"    {line}" for line in lines]


def _format_snapshot_message(
    label: str,
    message: dict[str, Any],
    member_labels: dict[str, str] | None = None,
) -> list[str]:
    name = _display_name(message, member_labels)
    lines = [
        f"[{label}] role={message.get('role') or 'user'} "
        f"message_id={message.get('message_id') or 'unknown'} "
        f"real_seq={message.get('real_seq') if message.get('real_seq') is not None else 'unknown'}",
        f"sender_name={json.dumps(name, ensure_ascii=False)}",
        f"sender_id={message.get('sender_id') or 'unknown'}",
    ]
    card = str(message.get("sender_group_card") or "")
    nickname = str(message.get("sender_nickname") or "")
    member_label = (member_labels or {}).get(str(message.get("sender_id") or ""))
    if member_label:
        lines.append(f"member_label={json.dumps(member_label, ensure_ascii=False)}")
    if card:
        lines.append(f"group_card={json.dumps(card, ensure_ascii=False)}")
    if nickname:
        lines.append(f"original_nickname={json.dumps(nickname, ensure_ascii=False)}")
    lines.append("body:")
    lines.extend(_format_body(message.get("text")))
    for part in message.get("parts") or []:
        if not isinstance(part, dict) or part.get("kind") not in {
            "image", "file", "video", "voice"
        }:
            continue
        kind = str(part.get("kind"))
        index = int(part.get("media_index") or 0)
        status = str(
            part.get("materialization_status")
            or ("not_materialized" if kind in {"file", "video"} else "unavailable")
        )
        identity = (
            f"group_id={message.get('group_id') or 'unknown'} "
            f"message_id={message.get('message_id') or 'unknown'} media_index={index}"
        )
        line = f"media[{index}] kind={kind} status={status} {identity}"
        if part.get("local_path"):
            line += f" local_path={json.dumps(str(part['local_path']), ensure_ascii=False)}"
        if part.get("error_kind"):
            line += f" error_kind={part['error_kind']}"
        lines.append(line)
        if kind == "voice":
            transcript = part.get("transcript") if isinstance(part.get("transcript"), dict) else {}
            lines.append(
                "voice_transcript "
                f"status={transcript.get('status') or 'unavailable'}:"
            )
            lines.extend(_format_body(transcript.get("text")))
    return lines


def reply_focus_fact(snapshot: dict[str, Any]) -> dict[str, Any]:
    recent = [row for row in snapshot.get("recent") or [] if isinstance(row, dict)]
    reply = snapshot.get("reply") if isinstance(snapshot.get("reply"), dict) else {"state": "none"}
    current = snapshot.get("current") if isinstance(snapshot.get("current"), dict) else None
    state = str(reply.get("state") or "none")
    fact: dict[str, Any] = {
        "state": state,
        "current_message_id": str((current or {}).get("message_id") or ""),
        "target_message_id": str(reply.get("target_message_id") or ""),
    }
    if state == "in_window":
        ordinal = int(reply.get("ordinal") or 0)
        fact["recent_ordinal"] = ordinal
        target = recent[ordinal - 1] if 1 <= ordinal <= len(recent) else None
        if target is None or str(target.get("message_id") or "") != fact["target_message_id"]:
            fact["state"] = "conflict"
    elif state == "outside_window":
        target = reply.get("message") if isinstance(reply.get("message"), dict) else None
        if target is None or str(target.get("message_id") or "") != fact["target_message_id"]:
            fact["state"] = "conflict"
    return fact


def _gap_before_info(message: dict[str, Any]) -> tuple[bool, int | None]:
    raw = message.get("gap_before")
    if raw is None or isinstance(raw, bool) or raw == 0:
        return False, None
    if isinstance(raw, dict):
        est = raw.get("omitted_estimate")
        if isinstance(est, int) and not isinstance(est, bool) and est > 0:
            return True, est
        return True, None
    if isinstance(raw, int):
        return (True, raw) if raw > 0 else (True, None)
    return False, None


def _format_standard_gap(omitted: int | None) -> str:
    if omitted is not None and omitted > 0:
        return f"--- [中间间隔 {omitted} 条群消息] ---"
    return "--- [中间间隔若干条群消息] ---"


def _format_compact_gap(omitted: int | None) -> str:
    return "GAP " + json.dumps(
        {"omitted_estimate": omitted}, ensure_ascii=False, separators=(",", ":")
    )


def format_qq_context(
    snapshot: dict[str, Any], member_labels: dict[str, str] | None = None
) -> str:
    """Pure deterministic formatter for one exact-current QQ snapshot."""
    source = snapshot.get("source_status") if isinstance(snapshot.get("source_status"), dict) else {}
    lines = [
        "QQ_CONTEXT_SNAPSHOT_V1",
        f"context_status={snapshot.get('context_status') or 'unavailable'} "
        f"source={source.get('source') or 'unknown'} "
        f"requested_before={int(snapshot.get('requested_before') or 0)}",
    ]
    if snapshot.get("context_mode"):
        lines.append(f"context_mode={snapshot['context_mode']}")
    if source.get("failure_kind"):
        lines.append(f"source_failure={source['failure_kind']}")
    recent = [row for row in snapshot.get("recent") or [] if isinstance(row, dict)]
    lines.append(f"recent_count={len(recent)}")
    for ordinal, message in enumerate(recent, start=1):
        has_gap, omitted = _gap_before_info(message)
        if has_gap:
            lines.append(_format_standard_gap(omitted))
        lines.extend(_format_snapshot_message(f"recent {ordinal:02d}", message, member_labels))
    reply = snapshot.get("reply") if isinstance(snapshot.get("reply"), dict) else {"state": "none"}
    reply_state = str(reply.get("state") or "none")
    reply_line = f"reply_state={reply_state}"
    if reply.get("target_message_id"):
        reply_line += f" target_message_id={reply['target_message_id']}"
    if reply.get("ordinal"):
        reply_line += f" recent_ordinal={int(reply['ordinal'])}"
    if reply.get("sender_id"):
        reply_line += f" target_sender_id={reply['sender_id']}"
    if reply.get("role"):
        reply_line += f" target_role={reply['role']}"
    lines.append(reply_line)
    if reply_state == "outside_window" and isinstance(reply.get("message"), dict):
        lines.extend(_format_snapshot_message("reply target outside window", reply["message"], member_labels))
    current = snapshot.get("current")
    if isinstance(current, dict):
        has_gap, omitted = _gap_before_info(current)
        if has_gap:
            lines.append(_format_standard_gap(omitted))
        lines.extend(_format_snapshot_message("current", current, member_labels))
    else:
        lines.append("[current] unavailable")
    after_current = [row for row in snapshot.get("after_current") or [] if isinstance(row, dict)]
    if after_current:
        lines.append(f"after_count={len(after_current)}")
        for ordinal, message in enumerate(after_current, start=1):
            has_gap, omitted = _gap_before_info(message)
            if has_gap:
                lines.append(_format_standard_gap(omitted))
            lines.extend(_format_snapshot_message(f"after {ordinal:02d}", message, member_labels))
    return "\n".join(lines)


def _display_name(message: dict[str, Any], member_labels: dict[str, str] | None) -> str:
    sender_id = str(message.get("sender_id") or "").strip()
    for raw in (
        (member_labels or {}).get(sender_id),
        message.get("sender_group_card"),
        message.get("sender_nickname"),
    ):
        name = str(raw or "").strip()
        if name and name != sender_id:
            return name
    return "群成员" if message.get("role") != "assistant" else "QQ Agent"


def _compact_media(message: dict[str, Any]) -> list[str]:
    values: list[str] = []
    message_id = str(message.get("message_id") or "unknown")
    for part in message.get("parts") or []:
        if not isinstance(part, dict) or part.get("kind") not in {"image", "file", "video", "voice"}:
            continue
        index = int(part.get("media_index") or 0)
        kind = str(part.get("kind"))
        status = str(part.get("materialization_status") or "available_by_tool")
        values.append(f"{message_id}:{index}:{kind}:{status}")
    return values


def _format_compact_forward_nodes(nodes: list[Any], prefix: str) -> list[str]:
    lines: list[str] = []
    for node in nodes:
        if not isinstance(node, dict):
            continue
        author = node.get("author") if isinstance(node.get("author"), dict) else {}
        path = "/".join(str(value) for value in node.get("node_path") or []) or "unknown"
        node_ref = f"{prefix}/{path}"
        payload: dict[str, Any] = {
            "ref": node_ref,
            "author_id": str(author.get("id") or "unknown"),
            "author_name": str(author.get("name") or ""),
            "text": str(node.get("text") or ""),
        }
        outer_message_id = prefix.split("/", 1)[0]
        media = [
            f"{outer_message_id}:{int(part.get('media_index') or 0)}:image:forward_node={path}"
            for part in node.get("parts") or []
            if isinstance(part, dict) and part.get("kind") == "image"
        ]
        if media:
            payload["media"] = media
        lines.append("FORWARD " + json.dumps(payload, ensure_ascii=False, separators=(",", ":")))
        for nested in node.get("forwards") or []:
            if isinstance(nested, dict):
                lines.extend(_format_compact_forward_nodes(nested.get("nodes") or [], node_ref))
    return lines


def _format_compact_record(
    record: str,
    message: dict[str, Any],
    member_labels: dict[str, str] | None,
    *,
    reply_to: str | None = None,
) -> list[str]:
    from azimuthd.surfaces.qq.product.context_support.qq_view import strip_raw_cq_codes
    payload: dict[str, Any] = {
        "record": record,
        "message_id": str(message.get("message_id") or "unknown"),
        "seq": message.get("real_seq"),
        "role": str(message.get("role") or "user"),
        "sender_name": _display_name(message, member_labels),
        "sender_id": str(message.get("sender_id") or "unknown"),
        "text": strip_raw_cq_codes(str(message.get("text") or "")),
    }
    if reply_to:
        payload["reply_to"] = reply_to
    media = _compact_media(message)
    if media:
        payload["media"] = media
    lines = [json.dumps(payload, ensure_ascii=False, separators=(",", ":"))]
    for forward in message.get("forwards") or []:
        if isinstance(forward, dict):
            lines.extend(_format_compact_forward_nodes(forward.get("nodes") or [], payload["message_id"]))
    return lines


def format_qq_context_compact(
    snapshot: dict[str, Any], member_labels: dict[str, str] | None = None
) -> str:
    """Compact deterministic projection with one body occurrence per message."""
    source = snapshot.get("source_status") if isinstance(snapshot.get("source_status"), dict) else {}
    recent = [row for row in snapshot.get("recent") or [] if isinstance(row, dict)]
    after_current = [row for row in snapshot.get("after_current") or [] if isinstance(row, dict)]
    header_payload: dict[str, Any] = {
        "context_status": snapshot.get("context_status") or "unavailable",
        "source": source.get("source") or "unknown",
        "requested_before": int(snapshot.get("requested_before") or 0),
        "recent_count": len(recent),
    }
    if after_current:
        header_payload["after_count"] = len(after_current)
    if snapshot.get("context_mode"):
        header_payload["context_mode"] = str(snapshot["context_mode"])
    lines = [
        "QQ_CONTEXT_COMPACT_V1",
        json.dumps(
            header_payload,
            ensure_ascii=False,
            separators=(",", ":"),
        ),
        "CHAT_HISTORY",
    ]
    for ordinal, message in enumerate(recent, start=1):
        has_gap, omitted = _gap_before_info(message)
        if has_gap:
            lines.append(_format_compact_gap(omitted))
        lines.extend(_format_compact_record(f"M{ordinal:02d}", message, member_labels))
    reply = snapshot.get("reply") if isinstance(snapshot.get("reply"), dict) else {"state": "none"}
    reply_state = str(reply.get("state") or "none")
    reply_target_id = str(reply.get("target_message_id") or "")
    if reply_state == "outside_window" and isinstance(reply.get("message"), dict):
        lines.append("REPLY_TARGET")
        lines.extend(_format_compact_record("REPLY", reply["message"], member_labels))
    current = snapshot.get("current")
    lines.append("CURRENT_INTERACTION")
    if isinstance(current, dict):
        has_gap, omitted = _gap_before_info(current)
        if has_gap:
            lines.append(_format_compact_gap(omitted))
        lines.extend(
            _format_compact_record(
                "CURRENT",
                current,
                member_labels,
                reply_to=reply_target_id if reply_state in {"in_window", "outside_window", "in_thread"} else None,
            )
        )
    else:
        lines.append(json.dumps({"record": "CURRENT", "state": "unavailable"}, separators=(",", ":")))
    if reply_state not in {"none", "in_window", "outside_window"}:
        reply_meta: dict[str, Any] = {"reply_state": reply_state, "target_message_id": reply_target_id}
        if reply.get("sender_id"):
            reply_meta["target_sender_id"] = str(reply["sender_id"])
        if reply.get("role"):
            reply_meta["target_role"] = str(reply["role"])
        lines.append(json.dumps(reply_meta, ensure_ascii=False, separators=(",", ":")))
    if after_current:
        lines.append("AFTER_CURRENT")
        for ordinal, message in enumerate(after_current, start=1):
            has_gap, omitted = _gap_before_info(message)
            if has_gap:
                lines.append(_format_compact_gap(omitted))
            lines.extend(_format_compact_record(f"A{ordinal:02d}", message, member_labels))
    return "\n".join(lines)


def format_history(rows: list[dict[str, Any]]) -> str:
    if not rows:
        return "（没有可注入的近期记录；更早记录可通过 query_history 查询。）"
    blocks: list[str] = []
    for row in rows:
        text = str(row.get("text") or "")
        if not text:
            continue
        if row.get("role") == "assistant":
            label = "助手"
        else:
            sender = str(row.get("sender_name") or row.get("sender_id") or "").strip()
            label = f"用户（{sender}）" if sender else "用户"
        blocks.append(f"{label}：{text}")
    return "\n".join(blocks) or "（近期记录没有可注入的文本内容。）"
