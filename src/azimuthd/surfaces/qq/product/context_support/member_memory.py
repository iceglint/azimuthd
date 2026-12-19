from __future__ import annotations

from dataclasses import dataclass
from pathlib import Path
import os
import re
from typing import Any, Mapping
from azimuthd.core.edge.ports.contracts import ContextSection


GROUP_SHARED_MEMORY_MAX_BYTES = 4500

SOURCE_RE = re.compile(
    r"^- \[[^]]+\]\s+(?P<date>[^|]+?)"
    r"\|\s*group=(?P<group>\d+)\s*\|\s*message=(?P<message>\d+)"
    r"\s*\|\s*sender=(?P<sender>\d+)\s*$",
    re.MULTILINE,
)
DATE_HEADING_RE = re.compile(r"^##\s+(?P<date>\d{4}-\d{2}-\d{2})\b.*$", re.MULTILINE)
TOPIC_RE = re.compile(r"^#\s+([^\n]+)", re.MULTILINE)
_ASCII_WORD_RE = re.compile(r"^[A-Za-z0-9_.-]+$")
_CJK_RE = re.compile(r"[\u4e00-\u9fff]")
_CQ_AT_RE = re.compile(r"\[CQ:at,([^\]]*)\]")
_CQ_STRIP_RE = re.compile(r"\[CQ:(?:image|record|video|file|reply|face|mface),[^\]]*\]")
_CQ_KV_RE = re.compile(r"([a-zA-Z0-9_]+)=([^,\]]*)")


@dataclass(frozen=True)
class MemberIdentity:
    qq_id: str
    label: str
    roles: tuple[str, ...]


@dataclass(frozen=True)
class MemoryUnit:
    topic: str
    summary: str
    date: str
    sources: tuple[dict[str, str], ...]
    source_path: str


@dataclass(frozen=True)
class MemberReference:
    identity: MemberIdentity
    state: str
    units: tuple[MemoryUnit, ...]
    notes: tuple[str, ...]
    omitted_units: int = 0


@dataclass(frozen=True)
class MemberContext:
    members: tuple[MemberReference, ...]
    labels: dict[str, str]
    profile_mode: bool = False
    profile_payload: str = ""
    profile_sections: tuple[ContextSection, ...] = ()


def _outer_messages(snapshot: Mapping[str, Any]) -> list[tuple[str, dict[str, Any]]]:
    rows: list[tuple[str, dict[str, Any]]] = []
    for row in snapshot.get("recent") or []:
        if isinstance(row, dict):
            rows.append(("recent", row))
    reply = snapshot.get("reply")
    if isinstance(reply, dict) and reply.get("state") == "outside_window":
        row = reply.get("message")
        if isinstance(row, dict):
            rows.append(("reply_target", row))
    current = snapshot.get("current")
    if isinstance(current, dict):
        rows.append(("current", current))
    return rows


def _is_sentence_card(card: str) -> bool:
    value = card.strip()
    if not value:
        return False
    if len(value) >= 12:
        return True
    return any(
        token in value
        for token in ("，", "。", "？", "！", "：", ":", "[", "]", "进度", "汇报", "组会", "本周", "明天")
    )


def _display_name(message: Mapping[str, Any]) -> str:
    card = str(message.get("sender_group_card") or "").strip()
    nick = str(message.get("sender_nickname") or "").strip()
    if card and nick and card != nick and _is_sentence_card(card) and not _is_sentence_card(nick):
        return nick
    return card or nick or "成员"


def verified_member_identities(snapshot: Mapping[str, Any]) -> tuple[MemberIdentity, ...]:
    """Return only outer-snapshot participants, keyed by verified QQ identity."""
    rows = _outer_messages(snapshot)
    by_id: dict[str, dict[str, Any]] = {}
    for role, message in rows:
        qq_id = str(message.get("sender_id") or "").strip()
        if not qq_id.isdigit() or int(qq_id) <= 0:
            continue
        record = by_id.setdefault(qq_id, {"names": [], "roles": []})
        name = _display_name(message)
        if name and name != "成员":
            record["names"].append(name)
        if role not in record["roles"]:
            record["roles"].append(role)

    # A later card or nickname is the current display label for the same QQ.
    base_names = {
        qq_id: (record["names"][-1] if record["names"] else "成员")
        for qq_id, record in by_id.items()
    }
    duplicate_names = {
        name
        for name in base_names.values()
        for _ in [1]
        if sum(1 for value in base_names.values() if value == name) > 1
    }

    def priority(item: tuple[str, dict[str, Any]]) -> tuple[int, int]:
        qq_id, record = item
        roles = record["roles"]
        if "current" in roles:
            tier = 0
        elif "reply_target" in roles:
            tier = 1
        else:
            tier = 2
        last_index = max(
            index
            for index, (_, message) in enumerate(rows)
            if str(message.get("sender_id") or "") == qq_id
        )
        return tier, -last_index

    identities: list[MemberIdentity] = []
    for qq_id, record in sorted(by_id.items(), key=priority):
        name = base_names[qq_id]
        label = f"{name}（QQ尾号{qq_id[-4:]}）" if name in duplicate_names else name
        identities.append(
            MemberIdentity(qq_id=qq_id, label=label, roles=tuple(record["roles"]))
        )
    return tuple(identities)


def _safe_read(
    path: Path, *, byte_limit: int, allowed_root: Path | None = None
) -> tuple[str, str | None]:
    if allowed_root is not None:
        try:
            path.resolve(strict=True).relative_to(allowed_root.resolve(strict=True))
        except (OSError, ValueError):
            return "", "outside_memory_root"
    try:
        data = path.read_bytes()
    except OSError as exc:
        return "", type(exc).__name__
    if len(data) > byte_limit:
        return "", "file_too_large"
    try:
        return data.decode("utf-8"), None
    except UnicodeDecodeError:
        return "", "invalid_utf8"


def _topic(text: str, path: Path) -> str:
    match = TOPIC_RE.search(text)
    if not match:
        return path.parent.name
    value = match.group(1).strip()
    return value.split("—", 1)[0].strip() or path.parent.name


def _section(text: str, heading: str) -> str:
    marker = f"## {heading}"
    start = text.find(marker)
    if start < 0:
        return ""
    start = text.find("\n", start)
    if start < 0:
        return ""
    end = text.find("\n## ", start + 1)
    return text[start + 1 : end if end >= 0 else len(text)].strip()


def _summary_text(block: str) -> str:
    paragraphs: list[str] = []
    for paragraph in re.split(r"\n\s*\n", block):
        value = " ".join(line.strip() for line in paragraph.splitlines()).strip()
        if not value or value.startswith(("- [", "- 审核", "审核")):
            continue
        if value.startswith("## "):
            continue
        paragraphs.append(value)
    return " ".join(paragraphs).strip()


def _sources(block: str, qq_id: str) -> tuple[dict[str, str], ...]:
    found: list[dict[str, str]] = []
    for match in SOURCE_RE.finditer(block):
        if match.group("sender") != qq_id:
            continue
        found.append(
            {
                key: match.group(key).strip()
                for key in ("date", "group", "message", "sender")
            }
        )
    return tuple(found)


def _material_units(
    path: Path, qq_id: str, *, byte_limit: int, memory_root: Path
) -> tuple[list[MemoryUnit], list[str]]:
    text, error = _safe_read(
        path, byte_limit=byte_limit, allowed_root=memory_root
    )
    if error:
        return [], [f"{path.parent.name}:无法读取({error})"]
    topic = _topic(text, path)
    units: list[MemoryUnit] = []
    notes: list[str] = []

    natural = _section(text, "自然总结")
    source_block = _section(text, "来源")
    if natural:
        sources = _sources(source_block, qq_id)
        if sources:
            if not re.match(r"\d{4}-\d{2}-\d{2}\b", sources[-1]["date"]):
                notes.append(f"{topic}:来源日期未知")
            units.append(
                MemoryUnit(
                    topic,
                    _summary_text(natural),
                    sources[-1]["date"],
                    sources,
                    str(path),
                )
            )
        else:
            notes.append(f"{topic}:缺少可核对来源")

    dated = list(DATE_HEADING_RE.finditer(text))
    for index, match in enumerate(dated):
        end = dated[index + 1].start() if index + 1 < len(dated) else len(text)
        block = text[match.end() : end]
        summary = _summary_text(block.split("- [", 1)[0])
        sources = _sources(block, qq_id)
        if summary and sources:
            if not re.match(r"\d{4}-\d{2}-\d{2}\b", sources[-1]["date"]):
                notes.append(f"{topic}@{match.group('date')}:来源日期未知")
            units.append(
                MemoryUnit(topic, summary, match.group("date"), sources, str(path))
            )
        elif summary:
            notes.append(f"{topic}@{match.group('date')}:缺少可核对来源")

    if not natural and not dated:
        notes.append(f"{topic}:未知格式")
    return units, notes


def _fit_complete(text: str, limit: int) -> str:
    if len(text) <= limit:
        return text
    sentences = re.split(r"(?<=[。！？!?])", text)
    selected = ""
    for sentence in sentences:
        if not sentence:
            continue
        if len(selected) + len(sentence) > limit:
            break
        selected += sentence
    return selected.strip()


def load_member_context(
    workspace: Path,
    snapshot: Mapping[str, Any],
    *,
    per_person_chars: int = 500,
    total_chars: int = 3000,
    max_units_per_person: int = 2,
    file_byte_limit: int = 128_000,
    cross_group_impressions_dir: Path | None = None,
    subjects_identity_map_path: Path | None = None,
    bot_qq_id: str = '',
    shared_topics_dir: Path | None = None,
) -> MemberContext:
    from azimuthd.surfaces.qq.gateway.protocol.profile_store import enabled
    if cross_group_impressions_dir or enabled(workspace):
        return _load_profiles(workspace, snapshot, impressions_dir=cross_group_impressions_dir,
                              identity_map=subjects_identity_map_path, bot_qq_id=bot_qq_id,
                              shared_topics_dir=shared_topics_dir)
    identities = verified_member_identities(snapshot)
    memory_root = Path(workspace) / "memory"
    remaining = max(1, int(total_chars))
    references: list[MemberReference] = []

    for identity in identities:
        profile = memory_root / "profiles" / f"{identity.qq_id}.md"
        material_root = memory_root / "materials"
        paths = (
            sorted(material_root.glob(f"*/{identity.qq_id}.md"))
            if material_root.is_dir()
            else []
        )
        notes: list[str] = []
        if profile.exists():
            _, error = _safe_read(
                profile,
                byte_limit=file_byte_limit,
                allowed_root=memory_root,
            )
            if error:
                notes.append(f"profile:无法读取({error})")
        units: list[MemoryUnit] = []
        for path in paths:
            parsed, issues = _material_units(
                path,
                identity.qq_id,
                byte_limit=file_byte_limit,
                memory_root=memory_root,
            )
            units.extend(parsed)
            notes.extend(issues)

        # Keep one general unit first and then the newest dated addition.
        ordered = []
        if units:
            ordered.append(units[0])
            ordered.extend(sorted(units[1:], key=lambda unit: unit.date, reverse=True))
        chosen: list[MemoryUnit] = []
        person_remaining = min(max(1, int(per_person_chars)), remaining)
        for unit in ordered:
            if len(chosen) >= max_units_per_person or person_remaining <= 0:
                break
            fitted = _fit_complete(unit.summary, person_remaining)
            if not fitted:
                notes.append(f"{unit.topic}:内容因预算省略，可按来源继续查询")
                continue
            chosen.append(
                MemoryUnit(unit.topic, fitted, unit.date, unit.sources, unit.source_path)
            )
            person_remaining -= len(fitted)
            remaining -= len(fitted)

        omitted = max(0, len(units) - len(chosen))
        if units and not chosen:
            state = "omitted_by_budget"
        elif chosen:
            state = "reference_available"
        elif notes:
            state = "reference_unavailable"
        else:
            state = "no_reference_data"
        references.append(
            MemberReference(identity, state, tuple(chosen), tuple(notes), omitted)
        )

    return MemberContext(
        members=tuple(references),
        labels={reference.identity.qq_id: reference.identity.label for reference in references},
    )


def format_member_context(context: MemberContext, *, compact: bool = False) -> str:
    if context.profile_mode:
        return context.profile_payload
    lines = [
        "MEMBER_CONTEXT_COMPACT_V1" if compact else "MEMBER_CONTEXT_REFERENCE_V1",
        "这些人物简介是简短、可能不完整且未审核的参考；原话只证明对应成员当时说过什么，不自动证明长期性格。",
    ]
    for reference in context.members:
        identity = reference.identity
        lines.append(
            f"[member] label={identity.label!r} qq_id={identity.qq_id} "
            f"roles={','.join(identity.roles) or 'participant'} state={reference.state}"
        )
        for unit in reference.units:
            lines.append(
                f"topic={unit.topic!r} date={unit.date or 'unknown'} "
                f"summary={unit.summary!r}"
            )
            if not compact:
                source_values = ",".join(
                    f"group={source['group']}/message={source['message']}"
                    f"/sender={source['sender']}/date={source['date']}"
                    for source in unit.sources
                )
                lines.append(f"source_set={source_values}")
        for note in reference.notes:
            lines.append(f"note={note!r}")
        if reference.omitted_units:
            lines.append(f"more_topics_omitted={reference.omitted_units}")
    if not context.members:
        lines.append("[member] state=no_verified_outer_participants")
    return "\n".join(lines)


def _term_in_text(term: str, text: str, *, word_boundary: bool = False) -> bool:
    t = term.strip()
    if len(t) < 2 or not text:
        return False
    if word_boundary or _ASCII_WORD_RE.match(t):
        pattern = re.compile(rf"(?<![A-Za-z0-9_]){re.escape(t)}(?![A-Za-z0-9_])", re.IGNORECASE)
        if not pattern.search(text):
            return False
        if word_boundary and len(t) == 2 and t.isascii() and not _CJK_RE.search(text):
            return False
        return True
    return t in text


def _build_subject_indexes(subjects_data: Mapping[str, Any]):
    by_qq: dict[str, tuple[dict[str, Any], dict[str, Any]]] = {}
    for subj in subjects_data.get("subjects") or ():
        if not isinstance(subj, dict):
            continue
        primary = str(subj.get("primary_qq") or "").strip()
        accounts = subj.get("accounts") or ()
        if primary:
            by_qq[primary] = (subj, {"qq": primary, "role": "primary", "nickname": ""})
        for acc in accounts:
            if isinstance(acc, dict):
                qq = str(acc.get("qq") or "").strip()
                if qq:
                    by_qq[qq] = (subj, acc)
    parody_by_pair: dict[tuple[str, str], dict[str, Any]] = {}
    parody_by_card: dict[str, dict[str, Any]] = {}
    for item in subjects_data.get("parody_card_registry") or ():
        if isinstance(item, dict):
            card = str(item.get("card") or "").strip()
            worn_by = str(item.get("worn_by_qq") or "").strip()
            if card:
                parody_by_card[card] = item
                if worn_by:
                    parody_by_pair[(worn_by, card)] = item
    return by_qq, parody_by_pair, parody_by_card


def _latest_sender_names(snapshot: Mapping[str, Any]) -> dict[str, tuple[str, str]]:
    latest: dict[str, tuple[str, str]] = {}
    for _, message in _outer_messages(snapshot):
        qq = str(message.get("sender_id") or "").strip()
        if not qq:
            continue
        prev_nick, prev_card = latest.get(qq, ("", ""))
        nick = str(message.get("sender_nickname") or "").strip() or prev_nick
        if "sender_group_card" in message and message.get("sender_group_card") is not None:
            card = str(message.get("sender_group_card") or "").strip()
        else:
            card = prev_card
        latest[qq] = (nick, card)
    return latest


def _format_subject_label(
    qq_id: str,
    fallback_label: str,
    by_qq: Mapping[str, tuple[dict[str, Any], dict[str, Any]]],
    parody_by_pair: Mapping[tuple[str, str], dict[str, Any]],
    parody_by_card: Mapping[str, dict[str, Any]],
    latest_names: Mapping[str, tuple[str, str]],
) -> str:
    hit = by_qq.get(qq_id)
    if hit is None:
        return fallback_label
    subj, acc = hit
    base = str(subj.get("canonical_name") or "").strip() or fallback_label
    primary_qq = str(subj.get("primary_qq") or qq_id).strip()
    obs_nick, obs_card = latest_names.get(qq_id, ("", ""))
    nick = obs_nick or str(acc.get("nickname") or "").strip()
    card = obs_card
    extras: list[str] = []
    if qq_id != primary_qq:
        alt_tag = f"{nick} {qq_id}".strip() if nick and nick != base else qq_id
        extras.append(f"当前发言小号:{alt_tag}")
    elif nick and nick != base and nick != card and nick != qq_id:
        extras.append(f"QQ昵称:{nick}")
    if card and card != base and card != qq_id:
        parody = parody_by_pair.get((qq_id, card)) or parody_by_card.get(card)
        if parody is not None and str(parody.get("owner_primary_qq") or primary_qq) == primary_qq:
            ref_name = str(parody.get("referenced_canonical_name") or "他人").strip()
            extras.append(f"玩梗名片:{card}［调侃{ref_name}，号主为{base}］")
        elif _is_sentence_card(card):
            short_card = f"{card[:16]}…" if len(card) > 16 else card
            extras.append(f"状态名片:{short_card}")
        elif card != nick:
            extras.append(f"名片:{card}")
    return f"{base}（{'；'.join(extras)}）" if extras else base


def _bot_parody_cards(
    subjects_data: Mapping[str, Any],
    bots: Mapping[str, str],
) -> set[str]:
    cards: set[str] = set()
    for item in subjects_data.get("parody_card_registry") or ():
        if not isinstance(item, Mapping):
            continue
        owner_qq = str(item.get("owner_primary_qq") or item.get("worn_by_qq") or "").strip()
        card = str(item.get("card") or "").strip()
        if card and owner_qq in bots:
            cards.add(card)
    return cards


def _clean_focus_text(
    text: str,
    *,
    bots: Mapping[str, str] | None = None,
    by_qq: Mapping[str, tuple[dict[str, Any], dict[str, Any]]] | None = None,
    bot_parody_cards: set[str] | None = None,
) -> str:
    if not text:
        return ""
    bot_map = bots or {}
    qq_map = by_qq or {}
    parody_cards = bot_parody_cards or set()

    def _replace_at(match: re.Match[str]) -> str:
        kv = dict(_CQ_KV_RE.findall(match.group(1)))
        qq = str(kv.get("qq") or kv.get("id") or "").strip()
        if qq in bot_map:
            return ""
        if qq in qq_map:
            canonical = str(qq_map[qq][0].get("canonical_name") or "").strip()
            return f"@{canonical}" if canonical else f"@{qq}"
        name = str(kv.get("name") or "").strip().lstrip("@")
        if name and name in parody_cards:
            return ""
        return f"@{name}" if name else ""

    cleaned = _CQ_AT_RE.sub(_replace_at, text)
    cleaned = _CQ_STRIP_RE.sub("", cleaned)
    for card in sorted(parody_cards, key=len, reverse=True):
        cleaned = cleaned.replace(f"@{card}", "").replace(card, "")
    for bot_label in sorted({lbl.strip() for lbl in bot_map.values() if lbl.strip()}, key=len, reverse=True):
        cleaned = re.sub(
            rf"(?:^|\s)@{re.escape(bot_label)}(?=\s|$)",
            " ",
            cleaned,
            flags=re.IGNORECASE,
        )
    return cleaned.strip()


def _scan_focus_texts(
    snapshot: Mapping[str, Any],
    *,
    bots: Mapping[str, str] | None = None,
    by_qq: Mapping[str, tuple[dict[str, Any], dict[str, Any]]] | None = None,
    bot_parody_cards: set[str] | None = None,
) -> str:
    from azimuthd.surfaces.qq.gateway.protocol.history import iter_snapshot_tagged_messages

    def _collect(rows) -> list[str]:
        out: list[str] = []
        for row in rows:
            if isinstance(row, Mapping) and row.get("text"):
                txt = _clean_focus_text(
                    str(row["text"]),
                    bots=bots,
                    by_qq=by_qq,
                    bot_parody_cards=bot_parody_cards,
                )
                if txt:
                    out.append(txt)
        return out

    primary = [msg for _, msg in reversed(iter_snapshot_tagged_messages(snapshot, current_and_reply_only=True))]
    chunks = _collect(primary)
    if not chunks:
        recent_tail = [
            row for row in (snapshot.get("recent") or [])[-5:]
            if isinstance(row, Mapping) and row.get("role") != "assistant"
        ]
        chunks = _collect(recent_tail)
    return "\n".join(chunks)


def _match_references_and_hints(
    workspace: Path,
    subjects_data: Mapping[str, Any],
    text: str,
    *,
    exclude_primary_qqs: set[str],
) -> tuple[list[dict[str, Any]], list[str]]:
    from azimuthd.surfaces.qq.gateway.protocol.profile_store import root

    if not text or not subjects_data:
        return [], []
    referenced: list[dict[str, Any]] = []
    seen_primary: set[str] = set(exclude_primary_qqs)
    profiles_root = root(workspace)

    for subj in subjects_data.get("subjects") or ():
        if not isinstance(subj, dict):
            continue
        primary_qq = str(subj.get("primary_qq") or "").strip()
        if not primary_qq or primary_qq in seen_primary:
            continue
        candidate_terms: list[str] = []
        for term in subj.get("unambiguous_match_terms") or ():
            if isinstance(term, str) and term.strip():
                candidate_terms.append(term.strip())
        for acc in subj.get("accounts") or ():
            if isinstance(acc, dict):
                acc_nick = str(acc.get("nickname") or "").strip()
                if len(acc_nick) >= 2 and acc_nick not in candidate_terms:
                    candidate_terms.append(acc_nick)
        for card in subj.get("historical_cards") or ():
            if isinstance(card, str) and card.strip() and not _is_sentence_card(card):
                if card.strip() not in candidate_terms:
                    candidate_terms.append(card.strip())

        matched = [t for t in candidate_terms if _term_in_text(t, text)]
        alias_text = text
        for excluded in subj.get("short_alias_exclusions") or ():
            if isinstance(excluded, str):
                alias_text = alias_text.replace(excluded, "")
        for term in subj.get("contextual_short_aliases") or ():
            if isinstance(term, str) and _term_in_text(term, alias_text, word_boundary=True):
                matched.append(term)
        if matched:
            seen_primary.add(primary_qq)
            profile_exists = (profiles_root / f"{primary_qq}.md").exists()
            referenced.append(
                {
                    "qq_id": primary_qq,
                    "canonical_name": str(subj.get("canonical_name") or primary_qq),
                    "matched_terms": matched[:3],
                    "path": f"memory/profiles/{primary_qq}.md",
                    "profile_exists": profile_exists,
                }
            )

    hints: list[str] = []
    matched_rule_terms: set[str] = set()
    for rule in subjects_data.get("disambiguation_rules") or ():
        if not isinstance(rule, dict):
            continue
        wb = bool(rule.get("word_boundary"))
        rule_terms = [str(t) for t in (rule.get("terms") or ())]
        hits = [t for t in rule_terms if _term_in_text(t, text, word_boundary=wb)]
        if hits:
            matched_rule_terms.update(hits)
            hint = str(rule.get("hint") or "").strip()
            if hint and hint not in hints:
                hints.append(hint)
    for parody in subjects_data.get("parody_card_registry") or ():
        if not isinstance(parody, dict):
            continue
        card = str(parody.get("card") or "").strip()
        if card and len(card) >= 3 and card not in matched_rule_terms and card in text:
            note = str(parody.get("note") or "").strip()
            if note and note not in hints:
                hints.append(f"名片/称呼“{card}”：{note}")
    return referenced, hints


def _load_profiles(workspace: Path, snapshot: Mapping[str, Any], *, impressions_dir=None,
                   identity_map=None, bot_qq_id='', shared_topics_dir=None) -> MemberContext:
    import json
    from azimuthd.surfaces.qq.gateway.protocol.profile_store import ProfileError, _excluded_bot_ids, _load_subjects, _resolve_primary_qq, cross_group_primary, read_base_impression, read_profile, root, split_profile_layers

    raw_identities = verified_member_identities(snapshot)
    try:
        subjects_data = _load_subjects(workspace)
    except ProfileError:
        subjects_data = {}
    bots = _excluded_bot_ids(workspace)
    if bot_qq_id:
        bots.setdefault(bot_qq_id, '助手')
    by_qq, parody_by_pair, parody_by_card = _build_subject_indexes(subjects_data)
    bot_parody_cards = _bot_parody_cards(subjects_data, bots)
    latest_names = _latest_sender_names(snapshot)

    labels: dict[str, str] = {}
    human_identities: list[MemberIdentity] = []
    for member in raw_identities:
        if member.qq_id in bots:
            bot_label = bots[member.qq_id]
            self_bot = any(str(b.get("qq")) == member.qq_id and b.get("reason") == "assistant_self"
                           for b in subjects_data.get("excluded_non_human_accounts", ()) if isinstance(b, dict))
            labels[member.qq_id] = f"{bot_label}（助手自身）" if self_bot else f"{bot_label}（非人类账号）"
            continue
        rich_label = _format_subject_label(
            member.qq_id, member.label, by_qq, parody_by_pair, parody_by_card, latest_names
        )
        labels[member.qq_id] = rich_label
        human_identities.append(MemberIdentity(qq_id=member.qq_id, label=rich_label, roles=member.roles))

    lines: list[str | ContextSection] = ["MEMBER_PROFILE_V1"]
    current = next((member for member in human_identities if "current" in member.roles), None)
    current_primary: str | None = None
    if current is not None:
        try:
            current_primary = _resolve_primary_qq(workspace, current.qq_id)
        except ProfileError:
            current_primary = current.qq_id
        header: dict[str, Any] = {"qq_id": current_primary, "label": current.label, "role": "current"}
        if current_primary != current.qq_id:
            header["speaking_qq_id"] = current.qq_id
        subj_hit = by_qq.get(current.qq_id)
        if subj_hit is not None and subj_hit[0].get("canonical_name"):
            header["canonical_name"] = subj_hit[0]["canonical_name"]
        lines.append(json.dumps(header, ensure_ascii=False))
        if impressions_dir:
            try:
                impression = read_base_impression(
                    impressions_dir, cross_group_primary(current.qq_id, identity_map),
                    max_bytes=128_000,
                )
            except (ProfileError, OSError, UnicodeError):
                impression = ''
            if impression:
                lines.append(ContextSection(
                    'base_impression',
                    '[BASE_IMPRESSION]\n无来源背景印象，不是历史对话事实：不知出处，不可编造曾经交谈。\n'
                    f'{impression}\n[/BASE_IMPRESSION]',
                    'member background impression',
                ))
        try:
            profile = read_profile(workspace, current_primary)
            layers = split_profile_layers(profile.body)
            profile_meta: dict[str, Any] = {
                "profile_state": "available" if profile.exists else "not_created",
                "revision": profile.revision,
            }
            if layers.is_layered:
                profile_meta["understanding_scope"] = "hot_card_only"
                profile_meta["full_profile_path"] = f"memory/profiles/{current_primary}.md"
            lines.append(json.dumps(profile_meta, ensure_ascii=False))
            if layers.hot_card:
                lines.append(ContextSection(
                    'member_hot_card', f'[CURRENT_UNDERSTANDING]\n{layers.hot_card}\n[/CURRENT_UNDERSTANDING]',
                    'member profile', static_key=f'member_hot_card:{current_primary}',
                    static_version=str(profile.revision),
                ))
        except (ProfileError, OSError, UnicodeError):
            lines.append(json.dumps({"profile_state": "unavailable"}, ensure_ascii=False))
    else:
        lines.append("没有当前提问者；先读群聊，再按已确认 QQ 查阅 profile。")

    profiles_root = root(workspace)
    others: list[dict[str, Any]] = []
    seen_other_primary: set[str] = {current_primary} if current_primary else set()
    for member in human_identities:
        if member is current:
            continue
        primary = _resolve_primary_qq(workspace, member.qq_id) if member.qq_id.isdigit() else member.qq_id
        if primary in seen_other_primary:
            continue
        seen_other_primary.add(primary)
        others.append(
            {
                "qq_id": primary,
                "label": member.label,
                "path": f"memory/profiles/{primary}.md",
                "profile_exists": (profiles_root / f"{primary}.md").exists(),
            }
        )
    lines.append("OTHER_MEMBER_PROFILE_PATHS=" + json.dumps(others, ensure_ascii=False))

    focus_text = _scan_focus_texts(
        snapshot,
        bots=bots,
        by_qq=by_qq,
        bot_parody_cards=bot_parody_cards,
    )
    referenced, hints = _match_references_and_hints(
        workspace,
        subjects_data,
        focus_text,
        exclude_primary_qqs={current_primary} if current_primary else set(),
    )
    if referenced:
        lines.append("REFERENCED_MEMBER_PROFILES=" + json.dumps(referenced, ensure_ascii=False))
    if hints:
        lines.append("ALIAS_DISAMBIGUATION_HINTS=" + json.dumps(hints, ensure_ascii=False))

    caution_entries: list[dict[str, Any]] = []
    seen_caution_pqq: set[str] = set()
    caution_candidates: list[tuple[str, str]] = []
    if current_primary:
        caution_candidates.append((current_primary, "current"))
    for member in human_identities:
        if member is current:
            continue
        pqq = _resolve_primary_qq(workspace, member.qq_id) if member.qq_id.isdigit() else member.qq_id
        caution_candidates.append((pqq, "participant"))
    for ref_item in referenced:
        caution_candidates.append((str(ref_item.get("qq_id") or ""), "referenced"))
    for cand_pqq, role_name in caution_candidates:
        if not cand_pqq or cand_pqq in seen_caution_pqq:
            continue
        subj_pair = by_qq.get(cand_pqq)
        if subj_pair is None:
            continue
        subj_obj = subj_pair[0]
        raw_cautions = [c for c in (subj_obj.get("attribution_cautions") or ()) if isinstance(c, Mapping)]
        linked_topics = [
            f"memory/topics/{str(slug).strip()}.md"
            for slug in (subj_obj.get("linked_topics") or ())
            if str(slug).strip()
        ]
        if not raw_cautions:
            continue
        seen_caution_pqq.add(cand_pqq)
        compact_cautions = []
        for c in raw_cautions:
            item_c: dict[str, Any] = {
                "kind": str(c.get("kind") or "caution"),
                "summary": str(c.get("summary") or ""),
            }
            if role_name == "current" and c.get("source_fingerprints"):
                item_c["source_fingerprints"] = [str(x) for x in (c.get("source_fingerprints") or ())[:3]]
            if c.get("verification_rule"):
                item_c["verification_rule"] = str(c.get("verification_rule") or "")
            compact_cautions.append(item_c)
        caution_entries.append(
            {
                "qq_id": cand_pqq,
                "canonical_name": str(subj_obj.get("canonical_name") or cand_pqq),
                "role": role_name,
                "cautions": compact_cautions,
                "linked_topic_paths": linked_topics,
            }
        )
    if caution_entries:
        lines.append("ATTRIBUTION_CAUTION=" + json.dumps(caution_entries, ensure_ascii=False))

    lines.append("更多资料：memory/profiles/README.md、memory/profiles/index.md；按主号 QQ 读取对应文件，必要时查询原始群史。")

    shared = workspace / "memory/group-shared-l2.md"
    try:
        if shared.resolve().is_relative_to(workspace.resolve()):
            with shared.open("rb") as handle:
                raw_shared = handle.read(GROUP_SHARED_MEMORY_MAX_BYTES + 1)  # taskbook budget: 4,500 UTF-8 bytes
                shared_version = str(os.fstat(handle.fileno()).st_mtime_ns)
            if 0 < len(raw_shared) <= GROUP_SHARED_MEMORY_MAX_BYTES and (shared_text := raw_shared.decode("utf-8").strip()):
                lines.append(ContextSection(
                    "group_shared_l2", f"[GROUP_SHARED_MEMORY_V1]\n{shared_text}\n[/GROUP_SHARED_MEMORY_V1]",
                    "group shared memory", static_key="group_shared_l2", static_version=shared_version,
                    continuation_text="[GROUP_SHARED_MEMORY_V1 unchanged]",
                ))
    except (OSError, UnicodeError):
        pass

    from azimuthd.surfaces.qq.gateway.protocol.topic_store import load_topic_radar

    radar_text, topic_records = load_topic_radar(workspace, shared_topics_dir=shared_topics_dir)
    if radar_text:
        lines.append(ContextSection(
            'topic_radar', f'[GROUP_TOPIC_RADAR_V1]\n{radar_text}\n[/GROUP_TOPIC_RADAR_V1]',
            'topic store', static_key='topic_radar', continuation_text='[GROUP_TOPIC_RADAR_V1 unchanged]',
        ))
    if topic_records and focus_text:
        matched_topics: list[dict[str, Any]] = []
        for rec in topic_records:
            hits = [term for term in rec["aliases"] if _term_in_text(term, focus_text)]
            if hits:
                matched_topics.append(
                    {
                        "slug": rec["slug"],
                        "title": rec["title"],
                        "status": rec["status"],
                        "matched_terms": hits,
                        "path": rec["path"],
                    }
                )
        if matched_topics:
            lines.append("MATCHED_TOPIC_PROFILES=" + json.dumps(matched_topics, ensure_ascii=False))

    sections = []
    dynamic_lines = []
    for line in lines:
        if isinstance(line, ContextSection):
            if dynamic_lines:
                sections.append(ContextSection('member_profile', '\n'.join(dynamic_lines), 'member profile'))
                dynamic_lines.clear()
            sections.append(line)
        else:
            dynamic_lines.append(line)
    if dynamic_lines:
        sections.append(ContextSection('member_profile', '\n'.join(dynamic_lines), 'member profile'))
    return MemberContext((), labels, True, '\n'.join(
        line if isinstance(line, str) else line.text for line in lines), tuple(sections))
