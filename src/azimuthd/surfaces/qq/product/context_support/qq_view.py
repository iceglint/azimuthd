"""Pure and meta projections for QQ group chat windows and on-demand history."""
from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timezone, timedelta
import json
from pathlib import Path
import re
from typing import Any, Mapping, Sequence

from azimuthd.core.cognition.projection.prompt_envelope import quote_message_anchors

_CST = timezone(timedelta(hours=8))
_CQ_AT_RE = re.compile(r"\[CQ:at,([^\]]*)\]")
_CQ_MEDIA_OR_REPLY_RE = re.compile(r"\[CQ:(?:image|record|video|file|reply),[^\]]*\]")
_CQ_JSON_RE = re.compile(r"\[CQ:json,data=([^\]]*)\]")
_CQ_ESCAPES = {"&#44;": ",", "&#91;": "[", "&#93;": "]", "&amp;": "&"}
_CQ_ESCAPE_RE = re.compile("|".join(map(re.escape, _CQ_ESCAPES)))
_CQ_KV_RE = re.compile(r"([a-zA-Z0-9_]+)=([^,\]]*)")
_SYNTHETIC_SUMMARY_NOISE_RE = re.compile(
    r"\[图片\]|\[image\]|\[reply\]|\[语音：[^\]]*\]|\[QQ语音转写\]\n?|\[(?:文件|视频|附件)：[^\]]*\]|\[合并转发(?:：[^\]]*)?\]\n?"
)


def strip_synthetic_media_labels(text: str) -> str:
    """Strip `_content_summary` synthetic media placeholders (`[图片]`, `[语音：...]`, `[文件：...]`, etc.)."""
    if not text or "[" not in text:
        return text
    return _SYNTHETIC_SUMMARY_NOISE_RE.sub("", text)


@dataclass(frozen=True)
class MemberTriple:
    qq_id: str
    stable_name: str
    current_name: str
    is_self: bool = False

    def as_list(self) -> list[str]:
        return [self.qq_id, self.stable_name, self.current_name]


def _fold_cq_json(match: re.Match[str]) -> str:
    data = _CQ_ESCAPE_RE.sub(lambda m: _CQ_ESCAPES[m[0]], match[1])
    try:
        card = json.loads(data)
    except (ValueError, RecursionError):
        card = None
    if not isinstance(card, dict):
        preview = " ".join(data.split())[:100]
        return f"[QQ小程序（解析失败）: {preview}{'…' if len(data) > 100 else ''}]"
    text: list[str] = []
    links: list[str] = []
    meta = card.get("meta")
    fields = [card]
    if isinstance(meta, dict):
        fields += [meta, *(p for p in meta.values() if isinstance(p, dict))]
    for keys, values in (
        (("title", "prompt", "desc", "description", "summary"), text),
        (("qqdocurl", "jumpUrl", "url"), links),
    ):
        for field in fields:
            for key in keys:
                value = field.get(key)
                if isinstance(value, str):
                    readable = " ".join(value.split())
                    if readable and readable not in values:
                        values.append(readable)
    return f"[QQ小程序: {' | '.join(text + links)}]" if text or links else "[QQ小程序]"


def strip_raw_cq_codes(text: str, *, roster_by_id: Mapping[str, MemberTriple] | None = None) -> str:
    """Replace raw `[CQ:at,...]` with `@name` and strip raw `[CQ:image/record/video/file/reply,...]`."""
    if not text or "[CQ:" not in text:
        return text

    def _replace_at(match: re.Match[str]) -> str:
        kv = dict(_CQ_KV_RE.findall(match.group(1)))
        qq = str(kv.get("qq") or kv.get("id") or "").strip()
        if qq.lower() == "all":
            return "@全体成员"
        if roster_by_id and qq in roster_by_id:
            return f"@{roster_by_id[qq].stable_name}"
        raw_name = str(kv.get("name") or "").strip().lstrip("@")
        if raw_name:
            return f"@{raw_name}"
        return f"@{qq}" if qq else ""

    cleaned = _CQ_AT_RE.sub(_replace_at, text)
    cleaned = _CQ_MEDIA_OR_REPLY_RE.sub("", cleaned)
    return _CQ_JSON_RE.sub(_fold_cq_json, cleaned)


def _load_workspace_subjects(workspace: Path | None) -> tuple[dict[str, str], dict[str, tuple[str, str]]]:
    """Return `(bots_by_qq, human_by_qq)` where `human_by_qq[qq] = (canonical_name, fallback_nick)`."""
    if workspace is None:
        return {}, {}
    path = Path(workspace) / "memory" / "profiles" / "subjects.json"
    if not path.is_file():
        return {}, {}
    try:
        data = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return {}, {}
    if not isinstance(data, dict) or data.get("schema") != "group-member-subjects-v1":
        return {}, {}

    bots: dict[str, str] = {}
    for row in data.get("excluded_non_human_accounts") or ():
        if isinstance(row, dict):
            qq = str(row.get("qq") or "").strip()
            label = str(row.get("label") or "").strip()
            if qq.isdigit() and label:
                bots[qq] = label

    humans: dict[str, tuple[str, str]] = {}
    for subj in data.get("subjects") or ():
        if not isinstance(subj, dict):
            continue
        canonical = str(subj.get("canonical_name") or "").strip()
        primary = str(subj.get("primary_qq") or "").strip()
        if primary.isdigit() and canonical:
            humans[primary] = (canonical, canonical)
        for acc in subj.get("accounts") or ():
            if isinstance(acc, dict):
                acc_qq = str(acc.get("qq") or "").strip()
                acc_nick = str(acc.get("nickname") or "").strip()
                if acc_qq.isdigit() and canonical:
                    humans[acc_qq] = (canonical, acc_nick or canonical)
    return bots, humans


def resolve_bot_mention_label(workspace: Path | None, bot_qq_id: str | None) -> str:
    """Resolve stable `@<label>` token for the group's bot identity."""
    clean_bot = str(bot_qq_id or "").strip()
    bots, _ = _load_workspace_subjects(workspace)
    if clean_bot and clean_bot in bots:
        return bots[clean_bot]
    return clean_bot or "bot"


def _collect_snapshot_messages(snapshot: Mapping[str, Any]) -> list[Mapping[str, Any]]:
    from azimuthd.surfaces.qq.gateway.protocol.history import iter_snapshot_tagged_messages
    return [
        msg
        for _, msg in iter_snapshot_tagged_messages(
            snapshot, include_any_reply=True, include_after_current=True
        )
    ]


def resolve_member_roster(
    messages: Sequence[Mapping[str, Any]],
    *,
    workspace: Path | None = None,
    bot_qq_id: str = "",
) -> tuple[list[MemberTriple], dict[str, MemberTriple]]:
    """Build `(qq_id, stable_name, current_name)` triples in deterministic participant order."""
    clean_bot = str(bot_qq_id or "").strip()
    bots, humans = _load_workspace_subjects(workspace)

    observed_order: list[str] = []
    latest_nick: dict[str, str] = {}
    latest_card: dict[str, str] = {}
    mention_name_hint: dict[str, str] = {}

    def _note_qq(qq: str) -> None:
        if qq and qq.isdigit() and int(qq) > 0 and qq not in observed_order:
            observed_order.append(qq)

    if clean_bot and clean_bot.isdigit():
        _note_qq(clean_bot)

    for msg in messages:
        if not isinstance(msg, Mapping):
            continue
        sender = str(msg.get("sender_id") or "").strip()
        if sender.isdigit() and int(sender) > 0:
            _note_qq(sender)
            nick = str(msg.get("sender_nickname") or "").strip()
            card = str(msg.get("sender_group_card") or "").strip()
            if nick and nick != sender:
                latest_nick[sender] = nick
            if card and card != sender:
                latest_card[sender] = card
        for part in msg.get("parts") or ():
            if isinstance(part, Mapping) and part.get("type") in {"at", "mention"}:
                data = part.get("data") if isinstance(part.get("data"), Mapping) else part
                qq = str(data.get("qq") or data.get("user_id") or "").strip()
                if qq.isdigit() and int(qq) > 0:
                    _note_qq(qq)
                    hint = str(data.get("name") or "").strip().lstrip("@")
                    if hint and hint != qq:
                        mention_name_hint[qq] = hint
        for raw_at in msg.get("at_user_ids") or ():
            qq = str(raw_at or "").strip()
            if qq.isdigit() and int(qq) > 0:
                _note_qq(qq)

    triples: list[MemberTriple] = []
    by_id: dict[str, MemberTriple] = {}
    for qq in observed_order:
        is_self = bool(clean_bot and qq == clean_bot)
        nick = latest_nick.get(qq, "")
        card = latest_card.get(qq, "")
        hint = mention_name_hint.get(qq, "")
        if qq in bots:
            stable = bots[qq]
            current = card or nick or hint or stable
        elif qq in humans:
            canonical, acc_nick = humans[qq]
            stable = canonical
            current = card or nick or hint or acc_nick or stable
        elif is_self:
            stable = nick or card or hint or "QQ Agent"
            current = card or nick or hint or stable
        else:
            stable = nick or card or hint or qq
            current = card or nick or hint or stable
        triple = MemberTriple(qq_id=qq, stable_name=stable, current_name=current, is_self=is_self)
        triples.append(triple)
        by_id[qq] = triple
    return triples, by_id


def _own_media_tokens(message: Mapping[str, Any]) -> tuple[list[str], list[str], bool]:
    """Return `(inline_tokens, meta_refs, has_own_image)` for media belonging to `message` itself."""
    msg_id = str(message.get("message_id") or "unknown").strip() or "unknown"
    inline_tokens: list[str] = []
    meta_refs: list[str] = []
    has_own_image = False
    media_counter = 0

    for part in message.get("parts") or ():
        if not isinstance(part, Mapping):
            continue
        src_mid = str(part.get("source_message_id") or "").strip()
        if src_mid and src_mid != msg_id:
            # Never attribute a quoted message's media to the replying message.
            continue
        p_type = str(part.get("type") or "").strip()
        p_kind = str(part.get("kind") or "").strip()
        is_image = (
            p_type in {"image", "image_url"}
            or p_kind == "image"
            or (p_type == "attachment" and str(part.get("mime_type") or "").startswith("image/"))
        )
        if is_image:
            media_counter += 1
            idx = int(part.get("media_index") or media_counter)
            has_own_image = True
            inline_tokens.append(f"[image: {msg_id}:{idx}]")
            meta_refs.append(f"{msg_id}:{idx}:image")
        elif p_type in {"voice", "qq_record"} or p_kind == "voice":
            media_counter += 1
            idx = int(part.get("media_index") or media_counter)
            transcript = part.get("transcript") if isinstance(part.get("transcript"), Mapping) else {}
            tr_text = str(transcript.get("text") or "").strip()
            if tr_text:
                inline_tokens.append(f"[voice: {msg_id}:{idx}] {tr_text}")
            else:
                inline_tokens.append(f"[voice: {msg_id}:{idx}]")
            meta_refs.append(f"{msg_id}:{idx}:voice")
        elif p_kind in {"file", "video"} or (p_type == "attachment" and p_kind):
            media_counter += 1
            idx = int(part.get("media_index") or media_counter)
            kind_label = p_kind or "file"
            name = str(part.get("name") or "").strip()
            if name and name != kind_label:
                inline_tokens.append(f"[{kind_label}: {msg_id}:{idx} {name}]")
            else:
                inline_tokens.append(f"[{kind_label}: {msg_id}:{idx}]")
            meta_refs.append(f"{msg_id}:{idx}:{kind_label}")
    return inline_tokens, meta_refs, has_own_image


def _extract_mentions(message: Mapping[str, Any]) -> list[str]:
    mentions: list[str] = []
    for part in message.get("parts") or ():
        if isinstance(part, Mapping) and part.get("type") in {"at", "mention"}:
            data = part.get("data") if isinstance(part.get("data"), Mapping) else part
            qq = str(data.get("qq") or data.get("user_id") or "").strip()
            if qq and qq not in mentions:
                mentions.append(qq)
    for raw_at in message.get("at_user_ids") or ():
        qq = str(raw_at or "").strip()
        if qq and qq not in mentions:
            mentions.append(qq)
    return mentions


_STRUCTURED_PART_TYPES = frozenset(
    {"at", "mention", "reply", "media", "voice", "forward", "forward_text", "image_url", "attachment", "qq_record", "qq_face", "qq_mface"}
)


def _reconstruct_message_text(
    message: Mapping[str, Any],
    roster_by_id: Mapping[str, MemberTriple],
    *,
    has_own_image: bool = False,
) -> str:
    parts = [p for p in (message.get("parts") or ()) if isinstance(p, Mapping)]
    has_structured_parts = any(p.get("type") in _STRUCTURED_PART_TYPES for p in parts)
    has_text_parts = any(
        (p.get("type") == "text" and str(p.get("text") or ""))
        or p.get("type") in {"qq_face", "qq_mface"}
        for p in parts
    )

    def _render_at(qq: str, hint: str = "") -> str:
        if qq.lower() == "all":
            return "@全体成员"
        if qq in roster_by_id:
            return f"@{roster_by_id[qq].stable_name}"
        clean_hint = hint.strip().lstrip("@")
        return f"@{clean_hint}" if clean_hint else f"@{qq}"

    if has_structured_parts or (has_text_parts and len(parts) > 1):
        segments: list[str] = []
        prev_was_at = False
        for p in parts:
            ptype = p.get("type")
            if ptype in {"at", "mention"}:
                data = p.get("data") if isinstance(p.get("data"), Mapping) else p
                qq = str(data.get("qq") or data.get("user_id") or "").strip()
                if qq:
                    if segments and not segments[-1].endswith((" ", "\n")):
                        segments.append(" ")
                    segments.append(_render_at(qq, str(data.get("name") or "")))
                    prev_was_at = True
            elif ptype in {"qq_face", "qq_mface"}:
                face_txt = str(p.get("alt") or p.get("summary") or "[表情]")
                if prev_was_at and face_txt and not face_txt[0].isspace():
                    segments.append(" ")
                segments.append(face_txt)
                prev_was_at = False
            elif ptype == "text":
                raw_t = strip_raw_cq_codes(str(p.get("text") or ""), roster_by_id=roster_by_id)
                if not raw_t:
                    continue
                if prev_was_at and not raw_t[0].isspace():
                    segments.append(" ")
                segments.append(raw_t)
                prev_was_at = False
        if not has_text_parts:
            # Fallback only for rows where text was not split into `parts`, after
            # stripping `_content_summary` media placeholders (`[图片]`, `[语音：...]`, etc.).
            fallback_t = strip_synthetic_media_labels(
                strip_raw_cq_codes(str(message.get("text") or ""), roster_by_id=roster_by_id)
            ).strip()
            if fallback_t:
                if segments and fallback_t not in "".join(segments):
                    segments.append(" ")
                if fallback_t not in "".join(segments):
                    segments.append(fallback_t)
        rendered = "".join(segments).strip()
    else:
        raw_text = strip_raw_cq_codes(str(message.get("text") or ""), roster_by_id=roster_by_id)
        if has_own_image:
            raw_text = strip_synthetic_media_labels(raw_text)
        at_ids = [str(x).strip() for x in (message.get("at_user_ids") or ()) if str(x).strip()]
        prefix_ats = [_render_at(qq) for qq in at_ids if _render_at(qq) not in raw_text]
        if prefix_ats and raw_text.strip():
            rendered = f"{' '.join(prefix_ats)} {raw_text.lstrip()}"
        elif prefix_ats:
            rendered = " ".join(prefix_ats)
        else:
            rendered = raw_text

    return quote_message_anchors(rendered.strip("\r"))


def format_reply_preview_snippet(
    target_message: Mapping[str, Any],
    roster_by_id: Mapping[str, MemberTriple],
    *,
    max_chars: int = 72,
    omit_text: bool = False,
) -> str:
    """Compact single-line quote preview preserving media tokens on the quoted message."""
    media_tokens, _, has_own_image = _own_media_tokens(target_message)
    body = "" if omit_text else _reconstruct_message_text(
        target_message, roster_by_id, has_own_image=has_own_image
    )
    single_line = " ".join(line.strip() for line in body.splitlines() if line.strip()).strip()
    if len(single_line) > max_chars:
        single_line = single_line[: max_chars - 1].rstrip() + "…"
    pieces = [*media_tokens, single_line] if (media_tokens and single_line) else (media_tokens or ([single_line] if single_line else []))
    return " ".join(pieces).strip()


def _format_forward_lines(nodes: Sequence[Any], outer_msg_id: str, indent: str = "    ") -> list[str]:
    lines: list[str] = []
    for node in nodes:
        if not isinstance(node, Mapping):
            continue
        author = node.get("author") if isinstance(node.get("author"), Mapping) else {}
        aid = str(author.get("id") or "unknown").strip() or "unknown"
        aname = " ".join(str(author.get("name") or "").splitlines()).strip()
        path = "/".join(str(v) for v in (node.get("node_path") or ())) or "1"
        ntext = quote_message_anchors(strip_raw_cq_codes(str(node.get("text") or "")).strip())
        nmedia = [
            f"[image: {outer_msg_id}:{int(part.get('media_index') or 0)}:forward_node={path}]"
            for part in (node.get("parts") or ())
            if isinstance(part, Mapping) and part.get("kind") == "image"
        ]
        who = f"{aid}({aname})" if aname and aname != aid else aid
        body_parts = [p for p in (ntext, " ".join(nmedia)) if p]
        summary = " ".join(body_parts) if body_parts else "[转发节点]"
        summary_lines = summary.splitlines()
        lines.append(f"{indent}[转发 {who}] {summary_lines[0]}")
        for cont in summary_lines[1:]:
            lines.append(f"{indent}  {cont}")
        for nested in node.get("forwards") or ():
            if isinstance(nested, Mapping):
                lines.extend(_format_forward_lines(nested.get("nodes") or (), outer_msg_id, indent=indent + "  "))
    return lines


def format_message_pure_lines(
    message: Mapping[str, Any],
    roster_by_id: Mapping[str, MemberTriple],
    *,
    reply_lookup: Mapping[str, Mapping[str, Any]] | None = None,
    in_thread_bot_reply_ids: set[str] | None = None,
    line_indent: str = "  ",
) -> list[str]:
    sender_id = str(message.get("sender_id") or "unknown").strip() or "unknown"
    media_tokens, _, has_own_image = _own_media_tokens(message)
    text_body = _reconstruct_message_text(message, roster_by_id, has_own_image=has_own_image)

    reply_to = str(message.get("reply_to") or message.get("reply_to_message_id") or "").strip()
    reply_prefix = ""
    if reply_to:
        target = (reply_lookup or {}).get(reply_to)
        if target is not None:
            t_sender = str(target.get("sender_id") or "unknown").strip() or "unknown"
            omit_t = bool(in_thread_bot_reply_ids and reply_to in in_thread_bot_reply_ids)
            snippet = format_reply_preview_snippet(target, roster_by_id, omit_text=omit_t)
            if snippet:
                escaped = snippet.replace('"', "'")
                reply_prefix = f'(回复 {t_sender} "{escaped}") '
            else:
                reply_prefix = f"(回复 {t_sender}) "
        else:
            reply_prefix = f"(回复 msg:{reply_to}) "

    combined_pieces: list[str] = []
    if text_body.strip():
        combined_pieces.append(text_body.strip())
    if media_tokens:
        combined_pieces.append(" ".join(media_tokens))

    # Stored forward fallback when expanded `forwards` tree is absent
    forwards = [f for f in (message.get("forwards") or ()) if isinstance(f, Mapping)]
    if not forwards:
        for part in message.get("parts") or ():
            if isinstance(part, Mapping) and part.get("type") in {"forward", "forward_text"}:
                stext = str(part.get("stored_text") or part.get("text") or "").strip()
                if stext:
                    combined_pieces.append(f"[合并转发] {stext}")

    full_body = quote_message_anchors(f"{reply_prefix}{' '.join(combined_pieces)}".strip())
    body_lines = full_body.splitlines() if full_body else [""]
    member = roster_by_id.get(sender_id)
    name = member.current_name if member else ""
    if not name or name == sender_id:
        name = "QQ Agent" if message.get("role") == "assistant" else "群成员"
    out = [f"{line_indent}{json.dumps(name, ensure_ascii=False)} [{sender_id}] {body_lines[0]}".rstrip()]
    cont_indent = line_indent + "    "
    for cont in body_lines[1:]:
        out.append(f"{cont_indent}{cont}")

    msg_id = str(message.get("message_id") or "unknown")
    for fwd in forwards:
        out.extend(_format_forward_lines(fwd.get("nodes") or (), msg_id, indent=cont_indent))
    return out


def _gap_before_count(message: Mapping[str, Any]) -> tuple[bool, int | None]:
    raw = message.get("gap_before")
    if raw is None or isinstance(raw, bool) or raw == 0:
        return False, None
    if isinstance(raw, Mapping):
        est = raw.get("omitted_estimate")
        if isinstance(est, int) and not isinstance(est, bool) and est > 0:
            return True, est
        return True, None
    if isinstance(raw, int):
        return (True, raw) if raw > 0 else (True, None)
    return False, None


def format_qq_view_pure(
    snapshot: Mapping[str, Any],
    *,
    workspace: Path | None = None,
    bot_qq_id: str = "",
    include_current: bool = False,
) -> str:
    """Render a readable name before the machine sender ID in each message."""
    all_msgs = _collect_snapshot_messages(snapshot)
    triples, by_id = resolve_member_roster(all_msgs, workspace=workspace, bot_qq_id=bot_qq_id)

    reply_lookup: dict[str, Mapping[str, Any]] = {}
    for m in all_msgs:
        mid = str(m.get("message_id") or "").strip()
        if mid:
            reply_lookup[mid] = m

    reply_obj = snapshot.get("reply") if isinstance(snapshot.get("reply"), Mapping) else {}
    reply_state = str(reply_obj.get("state") or "none")
    reply_target_id = str(reply_obj.get("target_message_id") or "").strip()
    in_thread_bot_ids: set[str] = set()
    if reply_state == "in_thread" and reply_target_id and not reply_obj.get("external_display"):
        t_msg = reply_lookup.get(reply_target_id)
        is_bot = (
            str(reply_obj.get("role") or "") == "assistant"
            or (bot_qq_id and str(reply_obj.get("sender_id") or "") == str(bot_qq_id))
            or (t_msg is not None and (t_msg.get("role") == "assistant" or (bot_qq_id and str(t_msg.get("sender_id") or "") == str(bot_qq_id))))
        )
        if is_bot and not (t_msg is not None and t_msg.get("_external_display")):
            in_thread_bot_ids.add(reply_target_id)

    header = "[QQ_VIEW_PURE]"
    if snapshot.get("context_mode"):
        header += f" context_mode={snapshot['context_mode']}"
    lines: list[str] = [header, "members:"]
    if triples:
        for t in triples:
            suffix = " [self]" if t.is_self else ""
            lines.append(
                f"  {t.qq_id}: ({json.dumps(t.stable_name, ensure_ascii=False)}, "
                f"{json.dumps(t.current_name, ensure_ascii=False)}){suffix}"
            )
    else:
        lines.append("  (none)")

    recent = [row for row in (snapshot.get("recent") or ()) if isinstance(row, Mapping)]
    current = snapshot.get("current") if isinstance(snapshot.get("current"), Mapping) else None
    timeline = [*recent, *([current] if (include_current and current is not None) else [])]

    lines.append("history:")
    if timeline:
        for msg in timeline:
            has_gap, omitted = _gap_before_count(msg)
            if has_gap:
                if omitted is not None and omitted > 0:
                    lines.append(f"  --- [中间间隔 {omitted} 条群消息] ---")
                else:
                    lines.append("  --- [中间间隔若干条群消息] ---")
            lines.extend(
                format_message_pure_lines(
                    msg,
                    by_id,
                    reply_lookup=reply_lookup,
                    in_thread_bot_reply_ids=in_thread_bot_ids,
                )
            )
    else:
        lines.append("  (无新增群聊消息)")

    # If the quoted target is outside `recent` (e.g. message-ID gateway-resolved old message or
    # unseen non-bot quote in incremental mode), surface it once in `quoted:` so media
    # tokens and original wording are never lost even when not in `history:`.
    recent_ids = {str(m.get("message_id") or "") for m in timeline}
    if (
        not include_current
        and reply_target_id
        and reply_target_id not in recent_ids
        and reply_target_id not in in_thread_bot_ids
        and reply_target_id in reply_lookup
    ):
        lines.append("quoted:")
        lines.extend(
            format_message_pure_lines(
                reply_lookup[reply_target_id],
                by_id,
                reply_lookup=reply_lookup,
                in_thread_bot_reply_ids=in_thread_bot_ids,
            )
        )

    after_current = [row for row in (snapshot.get("after_current") or ()) if isinstance(row, Mapping)]
    if after_current:
        lines.append("after_current:")
        for msg in after_current:
            has_gap, omitted = _gap_before_count(msg)
            if has_gap and omitted:
                lines.append(f"  --- [中间间隔 {omitted} 条群消息] ---")
            lines.extend(
                format_message_pure_lines(
                    msg,
                    by_id,
                    reply_lookup=reply_lookup,
                    in_thread_bot_reply_ids=in_thread_bot_ids,
                )
            )
    return "\n".join(lines)


def _format_iso_ts(raw_ts: Any) -> str | None:
    if raw_ts is None or raw_ts == "":
        return None
    if isinstance(raw_ts, (int, float)) and not isinstance(raw_ts, bool):
        val = float(raw_ts)
        if val > 1e12:
            val /= 1000.0
        return datetime.fromtimestamp(val, _CST).isoformat(timespec="seconds")
    text = str(raw_ts).strip()
    try:
        val = float(text)
        if val > 1e12:
            val /= 1000.0
        return datetime.fromtimestamp(val, _CST).isoformat(timespec="seconds")
    except ValueError:
        return text or None


def _summarize_forwards(forwards: Sequence[Mapping[str, Any]]) -> dict[str, Any]:
    count = 0
    preview = ''
    def iter_nodes(trees):
        return (node for tree in trees if isinstance(tree, Mapping)
                for node in tree.get("nodes") or () if isinstance(node, Mapping))

    stack = [iter_nodes(forwards)]
    while stack:
        node = next(stack[-1], None)
        if node is None:
            stack.pop()
            continue
        count += 1
        if len(preview) <= 200:
            text = " ".join(strip_raw_cq_codes(str(node.get("text") or "")).split())
            if text:
                preview = (preview + " / " if preview else "") + text[:201]
        if nested := node.get("forwards"):
            stack.append(iter_nodes(nested))
    return {"node_count": count, "preview": preview[:199] + "…" if len(preview) > 200 else preview}


def format_qq_view_meta(
    messages: Sequence[Mapping[str, Any]],
    *,
    group_id: str,
    workspace: Path | None = None,
    bot_qq_id: str = "",
    next_cursor: str | None = None,
    has_more: bool = False,
    full: bool = False,
    max_text_chars: int = 0,
) -> dict[str, Any]:
    """Typed history; meta-full preserves the former meta fields and nested forwards."""
    triples, by_id = resolve_member_roster(messages, workspace=workspace, bot_qq_id=bot_qq_id)
    out_messages: list[dict[str, Any]] = []
    for msg in messages:
        if not isinstance(msg, Mapping):
            continue
        msg_id = str(msg.get("message_id") or "").strip()
        sender_id = str(msg.get("sender_id") or "unknown").strip() or "unknown"
        triple = by_id.get(sender_id) or MemberTriple(sender_id, sender_id, sender_id)
        _, media_refs, has_own_image = _own_media_tokens(msg)
        text_body = (str(msg.get('text') or '') if msg.get('_governance_native') else
                     _reconstruct_message_text(msg, by_id, has_own_image=has_own_image))
        reply_to = str(msg.get("reply_to") or msg.get("reply_to_message_id") or "").strip() or None
        mentions = _extract_mentions(msg)
        item: dict[str, Any] = {
            "msg_id": msg_id,
            "seq": msg.get("real_seq"),
            "ts": _format_iso_ts(msg.get("timestamp")),
            "sender": triple.as_list(),
            "reply_to": reply_to,
            "mentions": mentions,
            "text": _history_preview(text_body, msg_id, max_text_chars),
            "media": media_refs,
        }
        if msg.get('_governance_native'):
            item['role'] = msg.get('role') or 'user'
            if msg.get('_governance_forward_unavailable'):
                item['forward_unavailable'] = True
        forwards = [f for f in (msg.get("forwards") or ()) if isinstance(f, Mapping)]
        if full:
            if forwards:
                item["forwards"] = forwards
        else:
            if triple.current_name == triple.stable_name:
                item["sender"] = item["sender"][:2]
            for key in ("seq", "reply_to", "mentions", "media"):
                if item[key] is None or item[key] == []:
                    del item[key]
            if forwards:
                item["forward_summary"] = _summarize_forwards(forwards)
        out_messages.append(item)
    return {
        "view": "meta-full" if full else "meta",
        **({"forward_expansion": "view=meta-full (optional around=<msg_id>)"}
           if not full and any("forward_summary" in msg for msg in out_messages) else {}),
        "group_id": str(group_id),
        "members": [
            {
                "qq_id": t.qq_id,
                "stable_name": t.stable_name,
                "current_name": t.current_name,
                **({"is_self": True} if t.is_self else {}),
            }
            for t in triples
        ],
        "messages": out_messages,
        "next_cursor": next_cursor,
        "has_more": bool(has_more),
    }


def format_qq_view_compact(
    messages: Sequence[Mapping[str, Any]],
    *,
    group_id: str,
    workspace: Path | None = None,
    bot_qq_id: str = "",
    next_cursor: str | None = None,
    has_more: bool = False,
    max_text_chars: int = 800,
) -> dict[str, Any]:
    """Render compact line-per-message view (`mid | MM-DD HH:MM | sender | text`) under tool inline limits."""
    _, by_id = resolve_member_roster(messages, workspace=workspace, bot_qq_id=bot_qq_id)
    lines: list[str] = []
    for msg in messages:
        if not isinstance(msg, Mapping):
            continue
        msg_id = str(msg.get("message_id") or "").strip() or "unknown"
        sender_id = str(msg.get("sender_id") or "unknown").strip() or "unknown"
        triple = by_id.get(sender_id) or MemberTriple(sender_id, sender_id, sender_id)
        who = f"{triple.stable_name}(bot)" if triple.is_self else f"{triple.stable_name}({sender_id})"
        iso_ts = _format_iso_ts(msg.get("timestamp")) or ""
        short_ts = iso_ts[5:16].replace("T", " ") if len(iso_ts) >= 16 else iso_ts
        reply_to = str(msg.get("reply_to") or msg.get("reply_to_message_id") or "").strip()
        reply_tag = f" reply:{reply_to}" if reply_to else ""
        _, media_refs, has_own_image = _own_media_tokens(msg)
        raw_text = _reconstruct_message_text(msg, by_id, has_own_image=has_own_image)
        flat = " ".join(part.strip() for part in raw_text.splitlines() if part.strip())
        flat = _history_preview(flat, msg_id, max_text_chars)
        media_tag = f" [media:{','.join(media_refs)}]" if media_refs else ""
        fwd_count = sum(len(f.get("nodes") or ()) for f in (msg.get("forwards") or ()) if isinstance(f, Mapping))
        fwd_tag = f" [forward:{fwd_count} nodes]" if fwd_count else ""
        body = (flat + media_tag + fwd_tag).strip() or "[empty]"
        lines.append(f"{msg_id} | {short_ts} | {who}{reply_tag} | {body}")
    return {
        "view": "compact",
        "group_id": str(group_id),
        "rendered": "\n".join(lines),
        "count": len(lines),
        "next_cursor": next_cursor,
        "has_more": bool(has_more),
    }


def project_qq_history_view(
    messages: Sequence[Mapping[str, Any]],
    *,
    view: str = "meta",
    group_id: str,
    workspace: Path | None = None,
    bot_qq_id: str = "",
    next_cursor: str | None = None,
    has_more: bool = False,
    max_text_chars: int | None = None,
) -> dict[str, Any]:
    """Project sanitized QQ history rows into `pure`, `compact`, `meta`, or `meta-full` response payloads."""
    norm_view = str(view or "meta").strip().lower()
    if norm_view == "pure":
        rendered = format_qq_view_pure(
            {"recent": list(messages), "current": None, "reply": {"state": "none"}},
            workspace=workspace,
            bot_qq_id=bot_qq_id,
            include_current=False,
        )
        return {
            "view": "pure",
            "group_id": str(group_id),
            "rendered": rendered,
            "count": len(messages),
            "next_cursor": next_cursor,
            "has_more": bool(has_more),
        }
    if norm_view == "compact":
        return format_qq_view_compact(
            messages,
            group_id=str(group_id),
            workspace=workspace,
            bot_qq_id=bot_qq_id,
            next_cursor=next_cursor,
            has_more=has_more,
            max_text_chars=800 if max_text_chars is None else max_text_chars,
        )
    return format_qq_view_meta(
        messages,
        group_id=str(group_id),
        workspace=workspace,
        bot_qq_id=bot_qq_id,
        next_cursor=next_cursor,
        has_more=has_more,
        full=norm_view == "meta-full",
        max_text_chars=max_text_chars or 0,
    )


def _history_preview(text, mid, maximum):
    from azimuthd.core.edge.ports.history_query import preview
    return preview(text, mid, maximum)
