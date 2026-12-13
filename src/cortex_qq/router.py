"""Stateless QQ reply-chain attribution, public 5-min reuse, and private subthread routing."""
from __future__ import annotations

import asyncio
import inspect
import json
import logging
import os
from contextlib import closing
from pathlib import Path
import re
import sqlite3
import time
from .fast_role import FastUnavailable, call as call_fast_structured, configured as configured_fast
from typing import Any

import httpx

from cortex.contracts import Session
from cortex_qq.bindings import (
    DEFAULT_QQ_CONTEXT_WINDOW_K,
    DEFAULT_QQ_PUBLIC_REPLY_REUSE_SECONDS,
    DEFAULT_QQ_PUBLIC_ROUTER_MAX_CANDIDATES,
    DEFAULT_QQ_PUBLIC_UNQUOTED_SHORT_BURST_SECONDS,
    DEFAULT_QQ_REPLY_CHAIN_MAX_HOPS,
    DEFAULT_QQ_ROUTER_MAX_CANDIDATES,
    DEFAULT_QQ_ROUTER_TIMEOUT_SECONDS,
    _resolve_qq_tuning,
    build_subthread_session,
    refresh_private_session,
    qq_session_key,
)
from cortex_qq.protocol.identities import extract_receipt_message_ids, signed_message_id

log = logging.getLogger(__name__)

_CQ_REPLY_RE = re.compile(r'\[CQ:reply,[^\]]*?\bid=(-?\d+)\b')

CONTINUATION_MARKERS: tuple[str, ...] = (
    '补充',
    '另外',
    '对了',
    '还有',
    '更正',
    '顺便',
    '以及',
    '刚才',
)

PUBLIC_FOLLOWUP_SCHEMA: dict[str, Any] = {
    'type': 'object',
    'properties': {
        'decision': {'type': 'string', 'enum': ['steer', 'new_request']},
        'reason': {'type': 'string'},
    },
    'required': ['decision', 'reason'],
    'additionalProperties': False,
}

PRIVATE_ROUTER_SCHEMA: dict[str, Any] = {
    'type': 'object',
    'properties': {
        'action': {'type': 'string', 'enum': ['steer', 'resume', 'new_thread']},
        'session_id': {'type': ['string', 'null']},
        'title': {'type': ['string', 'null']},
        'reason': {'type': 'string'},
    },
    'required': ['action', 'session_id', 'title', 'reason'],
    'additionalProperties': False,
}

PUBLIC_ROUTER_SCHEMA: dict[str, Any] = {
    'type': 'object',
    'properties': {
        'action': {'type': 'string', 'enum': ['steer', 'resume', 'new_request']},
        'session_id': {'type': ['string', 'null']},
        'reason': {'type': 'string'},
    },
    'required': ['action', 'session_id', 'reason'],
    'additionalProperties': False,
}

PUBLIC_FOLLOWUP_SYSTEM_PROMPT = (
    '你是 QQ 公开群并发消息分类器。同一用户在本群有一条仍在处理中的请求，随后又发来一条未挂引用的新消息。'
    '请结合在途用户消息、助手最近回复摘要、已运行耗时以及是否处于工具/检索执行中，判断新消息应选择 "steer" 还是 "new_request"：\n'
    '1. 催促（如“图呢/发快点/好了没/怎么还没出”）、更正（如“发错了/改错字/不是这个/重发”）、或明确针对当前在途任务的补充与追问，'
    '一律判 "steer"（即使已运行时间较长或正在工具检索中，只要是在催促、更正或补充同一任务，也必须判 "steer"）。\n'
    '2. 明显换题的独立新问题或新请求（尤其是在途已耗时较长或正在执行工具检索，而新消息与在途任务及助手最近回复毫无关联时），判 "new_request"。\n'
    '只输出符合 JSON Schema 的对象。'
)

PUBLIC_ROUTER_SYSTEM_PROMPT = (
    '你是 QQ 公开群同人短线程路由器。输入中的候选线程全部属于当前发送者本人（已做跨人隔离）。'
    '请结合各候选线程的 status、age_seconds、had_tools、in_tool_execution、用户首尾消息摘要、助手最近回复摘要与新消息，'
    '在 "steer"、"resume"、"new_request" 中做唯一决策：\n'
    '1. 当某候选线程 status 为 "running" 或 "queued"（在途），且新消息是对该在途任务的催促、更正或同题补充时，选择 "steer" 并返回其 session_id（不要仅因已运行较久就拒绝催促）；'
    '若新消息与在途任务无关，则不要误并。\n'
    '2. 当某候选线程 status 为 "idle"（已完成），且新消息明确延续该线程话题、追问其检索/查图结果或承接未完上下文时（尤其是 had_tools=true 的检索线程，即便中间插过其他闲聊），'
    '选择 "resume" 并精准返回对应 session_id。\n'
    '3. 当新消息开启独立新话题、无关闲聊或与所有候选均不相关时，选择 "new_request"（session_id 设为 null）。绝不要把无关新问题硬塞进旧线程。\n'
    '只输出符合 JSON Schema 的对象。'
)

PRIVATE_ROUTER_SYSTEM_PROMPT = (
    '你是 QQ 群后台任务子线程路由器。根据候选子线程摘要、最近群聊上下文与当前新消息，选择最合适的路由动作：\n'
    '1. 当候选子线程 status 为 "running"、"queued" 或 "waiting_wakeup"（后台 GPU/异步作业在途），且新消息是在继续、补充、修正或询问该在途任务时，选择 "steer" 并返回其 session_id。\n'
    '2. 当候选子线程 status 为 "idle"（或 "waiting_wakeup"），且新消息明确延续该已有话题或任务时，选择 "resume" 并返回其 session_id；优先匹配近期活跃或带在途后台任务的线程，不要误把当前任务路由给早已结项的陈旧线程。\n'
    '3. 当新消息开启独立的新问题、新话题或新任务时，选择 "new_thread"（session_id 设为 null，并提供简洁 title）。绝不要把无关话题强塞进旧线程。'
)


def _coerce_metadata(event: dict[str, Any] | None, metadata: dict[str, Any] | str | None) -> dict[str, Any]:
    raw = metadata if metadata is not None else (event.get('metadata') if isinstance(event, dict) else None)
    if isinstance(raw, dict):
        return raw
    if isinstance(raw, str) and raw.strip():
        try:
            parsed = json.loads(raw)
            return parsed if isinstance(parsed, dict) else {}
        except ValueError:
            return {}
    return {}


def extract_reply_to(event: dict[str, Any] | None, metadata: dict[str, Any] | None = None) -> str | None:
    """Extract normalized signed integer QQ reply_to message ID from event or metadata."""
    if not isinstance(event, dict):
        return None
    meta = _coerce_metadata(event, metadata)

    direct_candidates = (
        event.get('reply_to'),
        event.get('reply_to_message_id'),
        event.get('parent_id'),
        meta.get('reply_to'),
        meta.get('reply_to_message_id'),
        meta.get('parent_id'),
    )
    for raw in direct_candidates:
        if raw is None or isinstance(raw, (dict, list)):
            continue
        mid = signed_message_id(raw)
        if mid:
            return mid

    part_lists = [
        meta.get('parts'),
        event.get('parts'),
        event.get('content') if isinstance(event.get('content'), list) else None,
        event.get('text') if isinstance(event.get('text'), list) else None,
        event.get('message') if isinstance(event.get('message'), list) else None,
    ]
    for parts in part_lists:
        if not isinstance(parts, list):
            continue
        for part in parts:
            if not isinstance(part, dict) or part.get('type') != 'reply':
                continue
            data = part.get('data') if isinstance(part.get('data'), dict) else part
            for key in ('id', 'message_id', 'reply_to', 'seq'):
                val = data.get(key) if key in data else part.get(key)
                mid = signed_message_id(val)
                if mid:
                    return mid

    for field in ('text', 'content', 'raw_message'):
        val = event.get(field)
        if isinstance(val, str) and '[CQ:reply,' in val:
            matched = _CQ_REPLY_RE.search(val)
            if matched:
                mid = signed_message_id(matched.group(1))
                if mid:
                    return mid
    return None


def _is_observation_or_internal(session_id: str, session: Session | None = None) -> bool:
    if not session_id or session_id.startswith('qq:obs:') or ':s:c2c-' in session_id or ':s:sched-' in session_id:
        return True
    if session is None:
        return False
    cfg = session.config
    return bool(
        cfg.get('observation')
        or cfg.get('hidden_c2c')
        or cfg.get('scheduled_isolated')
        or cfg.get('execution_base_session')
        or cfg.get('channel_template')
    )


def _verified_group_session(store, group_id: str, session_id: str | None) -> Session | None:
    if not session_id or session_id.startswith('qq:obs:'):
        return None
    try:
        session = store.session(str(session_id))
    except KeyError:
        return None
    if session.config.get('calibration_control_only') or _is_observation_or_internal(session.session_id, session):
        return None
    if session.target.platform != 'qq' or str(session.target.channel) != str(group_id):
        return None
    return session


def _matches_request_domain(session, route):
    if not session or not (route or {}).get('_schema_v3'):
        return bool(session)
    cfg = session.config
    return (bool(cfg.get('public')) == (route['access'] == 'public')
            and bool(cfg.get('semi_public')) == (route['access'] == 'semi_public')
            and Path(session.workspace).resolve() == Path(route['workspace']).resolve())


def _receipt_matches_message_id(receipt: dict[str, Any], target_mid: str, raw_mid: str) -> bool:
    candidates = {m for m in (target_mid, raw_mid) if m}
    if not candidates:
        return False
    for raw_val in extract_receipt_message_ids(receipt, normalize=False, include_all_keys=True):
        if raw_val in candidates or signed_message_id(raw_val) in candidates:
            return True
    return False


def lookup_session_by_message_id(store, group_id: str, message_id: str) -> str | None:
    """Resolve a QQ message_id in group_id to its non-observation Cortex session_id (0ms SQLite)."""
    gid = str(group_id or '').strip()
    raw_mid = str(message_id or '').strip()
    mid = signed_message_id(message_id)
    if not gid or (not mid and not raw_mid):
        return None

    # Step 1: Inbound inbox lookup
    lookup_mids = [m for m in dict.fromkeys([mid, raw_mid]) if m]
    for candidate_mid in lookup_mids:
        skey = f'qq:{gid}:{candidate_mid}'
        rows = store.db.execute(
            'SELECT session_id FROM inbox WHERE source_key = ? ORDER BY created DESC',
            (skey,),
        ).fetchall()
        for row in rows:
            verified = _verified_group_session(store, gid, row['session_id'])
            if verified is not None:
                return verified.session_id

    # Step 2: Outbound delivery_parts + deliveries lookup
    for needle in lookup_mids:
        rows = store.db.execute(
            """
            SELECT d.mode, d.source_session, d.request, d.target_item, dp.receipt
            FROM delivery_parts dp
            JOIN deliveries d ON d.delivery_id = dp.delivery_id
            WHERE json_extract(d.target, '$.platform') = 'qq'
              AND json_extract(d.target, '$.channel') = ?
              AND dp.receipt IS NOT NULL
              AND instr(dp.receipt, ?) > 0
            ORDER BY d.created DESC
            """,
            (gid, needle),
        ).fetchall()
        for row in rows:
            try:
                receipt = json.loads(row['receipt'] or '{}')
            except ValueError:
                continue
            if not isinstance(receipt, dict) or not _receipt_matches_message_id(receipt, mid, raw_mid):
                continue
            mode = row['mode']
            if mode == 'c2c':
                try:
                    req = json.loads(row['request'] or '{}')
                except ValueError:
                    req = {}
                cand_sid = (req.get('target_session') or req.get('legacy_target_session')) if isinstance(req, dict) else None
                if not cand_sid and row['target_item']:
                    irow = store.db.execute(
                        'SELECT session_id FROM inbox WHERE item_id = ?',
                        (row['target_item'],),
                    ).fetchone()
                    cand_sid = irow['session_id'] if irow else None
                # NEVER return source_session for c2c deliveries.
                verified = _verified_group_session(store, gid, cand_sid)
                if verified is not None:
                    return verified.session_id
            elif mode == 'display':
                verified = _verified_group_session(store, gid, row['source_session'])
                if verified is not None:
                    return verified.session_id
    return None


async def _fetch_gateway_message(
    group_id: str,
    message_id: str,
    *,
    qqbot_base_url: str | None = None,
    qqbot_headers: dict[str, str] | None = None,
    gateway=None,
    timeout: float = DEFAULT_QQ_ROUTER_TIMEOUT_SECONDS,
) -> dict[str, Any] | None:
    try:
        if gateway is not None:
            row = await asyncio.wait_for(
                gateway.message_by_id(group_id, message_id),
                timeout=float(timeout),
            )
            return row if isinstance(row, dict) else None
        if not qqbot_base_url:
            return None
        url = qqbot_base_url.rstrip('/') + '/api/messages/get'
        async with httpx.AsyncClient(timeout=float(timeout), trust_env=False) as client:
            resp = await client.get(
                url,
                params={'chat_id': str(group_id), 'message_id': str(message_id)},
                headers=qqbot_headers or None,
            )
            if resp.status_code != 200:
                return None
            body = resp.json()
            if not isinstance(body, dict) or body.get('status') != 'ok':
                return None
            row = body.get('message')
            return row if isinstance(row, dict) else None
    except Exception:
        return None


async def _fetch_recent_group_messages(
    group_id: str,
    *,
    qqbot_base_url: str | None = None,
    qqbot_headers: dict[str, str] | None = None,
    limit: int = DEFAULT_QQ_CONTEXT_WINDOW_K,
    timeout: float = DEFAULT_QQ_ROUTER_TIMEOUT_SECONDS,
) -> list[dict[str, Any]]:
    if not qqbot_base_url or limit <= 0:
        return []
    try:
        url = qqbot_base_url.rstrip('/') + '/api/messages/query'
        async with httpx.AsyncClient(timeout=float(timeout), trust_env=False) as client:
            resp = await client.get(
                url,
                params={'chat_id': str(group_id), 'offset': 0, 'limit': int(limit)},
                headers=qqbot_headers or None,
            )
            if resp.status_code != 200:
                return []
            body = resp.json()
            rows = body.get('messages') if isinstance(body, dict) else None
            if not isinstance(rows, list):
                return []
            compact: list[dict[str, Any]] = []
            for r in rows[-int(limit):]:
                if not isinstance(r, dict):
                    continue
                mid_str = str(r.get('message_id') or r.get('id') or '')
                txt = str(r.get('content') or r.get('text') or '').strip()
                compact.append({
                    'message_id': mid_str,
                    'sender_id': str(r.get('sender_id') or ''),
                    'sender_name': str(r.get('sender_name') or ''),
                    'reply_to': extract_reply_to(r),
                    'text': txt,
                })
            return compact
    except Exception:
        return []


def _lookup_transient_assistant_session(store, group_id: str, row: dict[str, Any]) -> str | None:
    from .external_display import lookup_external_display_by_message_id

    row_mid = row.get('message_id') or row.get('id')
    if row_mid and lookup_external_display_by_message_id(store.db, group_id, row_mid) is not None:
        return None
    meta = _coerce_metadata(row, row.get('metadata'))
    role = str(meta.get('role') or row.get('role') or '').strip().lower()
    if role != 'assistant':
        return None
    raw_ts = row.get('timestamp')
    try:
        ts = float(raw_ts)
    except (TypeError, ValueError):
        return None
    if ts <= 0:
        return None
    exact_matches = store.db.execute(
        """
        SELECT DISTINCT t.session_id
        FROM turns t
        JOIN sessions s USING(session_id)
        WHERE json_extract(s.data, '$.target.platform') = 'qq'
          AND json_extract(s.data, '$.target.channel') = ?
          AND coalesce(json_extract(s.data, '$.config.observation'), 0) = 0
          AND t.started <= ?
          AND (t.finished IS NULL OR t.finished >= ?)
        """,
        (str(group_id), ts, ts),
    ).fetchall()
    exact_valid = [
        verified.session_id
        for r in exact_matches
        if (verified := _verified_group_session(store, group_id, r['session_id'])) is not None
    ]
    if len(exact_valid) == 1:
        return exact_valid[0]
    if len(exact_valid) > 1:
        return None

    skew_matches = store.db.execute(
        """
        SELECT DISTINCT t.session_id
        FROM turns t
        JOIN sessions s USING(session_id)
        WHERE json_extract(s.data, '$.target.platform') = 'qq'
          AND json_extract(s.data, '$.target.channel') = ?
          AND coalesce(json_extract(s.data, '$.config.observation'), 0) = 0
          AND t.started <= ?
          AND (t.finished IS NULL OR t.finished >= ?)
        """,
        (str(group_id), ts + 1.0, ts - 1.0),
    ).fetchall()
    skew_valid = [
        verified.session_id
        for r in skew_matches
        if (verified := _verified_group_session(store, group_id, r['session_id'])) is not None
    ]
    return skew_valid[0] if len(skew_valid) == 1 else None


async def _walk_quoted_reply_chain(
    group_id: str,
    reply_to_mid: str | None,
    lookup_by_mid,
    *,
    on_root_row=None,
    qqbot_base_url: str | None = None,
    qqbot_headers: dict[str, str] | None = None,
    gateway=None,
    max_hops: int = DEFAULT_QQ_REPLY_CHAIN_MAX_HOPS,
    timeout: float = DEFAULT_QQ_ROUTER_TIMEOUT_SECONDS,
):
    gid = str(group_id or '').strip()
    current_mid = signed_message_id(reply_to_mid) or str(reply_to_mid or '').strip()
    if not gid or not current_mid:
        return None
    direct = lookup_by_mid(gid, current_mid)
    if direct is not None:
        return direct
    hops_limit = max(0, int(max_hops))
    if hops_limit <= 0 or (gateway is None and not qqbot_base_url):
        return None
    visited: set[str] = {current_mid}
    deadline = asyncio.get_running_loop().time() + float(timeout)
    for _ in range(hops_limit):
        remaining = deadline - asyncio.get_running_loop().time()
        if remaining <= 0:
            break
        row = await _fetch_gateway_message(
            gid,
            current_mid,
            qqbot_base_url=qqbot_base_url,
            qqbot_headers=qqbot_headers,
            gateway=gateway,
            timeout=remaining,
        )
        if not row:
            break
        parent_mid = extract_reply_to(row)
        if not parent_mid:
            return on_root_row(gid, row) if on_root_row is not None else None
        if parent_mid in visited:
            break
        visited.add(parent_mid)
        found = lookup_by_mid(gid, parent_mid)
        if found is not None:
            return found
        current_mid = parent_mid
    return None


async def resolve_quoted_session(
    store,
    group_id: str,
    reply_to_mid: str | None,
    *,
    qqbot_base_url: str | None = None,
    qqbot_headers: dict[str, str] | None = None,
    gateway=None,
    max_hops: int = DEFAULT_QQ_REPLY_CHAIN_MAX_HOPS,
    timeout: float = DEFAULT_QQ_ROUTER_TIMEOUT_SECONDS,
) -> str | None:
    """Resolve reply_to_mid to a Cortex session, walking up to max_hops parent reply links."""
    return await _walk_quoted_reply_chain(
        group_id,
        reply_to_mid,
        lambda gid, mid: lookup_session_by_message_id(store, gid, mid),
        on_root_row=lambda gid, row: _lookup_transient_assistant_session(store, gid, row),
        qqbot_base_url=qqbot_base_url,
        qqbot_headers=qqbot_headers,
        gateway=gateway,
        max_hops=max_hops,
        timeout=timeout,
    )


async def resolve_quoted_external_display(
    store,
    group_id: str,
    reply_to_mid: str | None,
    *,
    qqbot_base_url: str | None = None,
    qqbot_headers: dict[str, str] | None = None,
    gateway=None,
    max_hops: int = DEFAULT_QQ_REPLY_CHAIN_MAX_HOPS,
    timeout: float = DEFAULT_QQ_ROUTER_TIMEOUT_SECONDS,
):
    """Resolve `reply_to_mid` (walking up reply hops) to an `ExternalDisplayRecord` if quoted."""
    from .external_display import lookup_external_display_by_message_id

    return await _walk_quoted_reply_chain(
        group_id,
        reply_to_mid,
        lambda gid, mid: lookup_external_display_by_message_id(store.db, gid, mid),
        qqbot_base_url=qqbot_base_url,
        qqbot_headers=qqbot_headers,
        gateway=gateway,
        max_hops=max_hops,
        timeout=timeout,
    )


def is_g_eligible(sender_id: str, metadata: dict[str, Any] | None) -> bool:
    """Match prompts.py G-class eligibility (trusted group owner role)."""
    sender = str(sender_id or '').strip()
    if not sender or sender.startswith(('external:', 'companion:')):
        return False
    meta = metadata if isinstance(metadata, dict) else {}
    role = str(meta.get('sender_role') or '').strip().lower()
    return role == 'owner' or meta.get('configured_approver') is True


def session_had_g_eligible_owner(store, session_id: str) -> bool:
    """Return True if any prior user inbox item in session_id had G-eligible owner authority."""
    rows = store.db.execute(
        "SELECT actor, source_context FROM inbox WHERE session_id = ? AND kind = 'user'",
        (session_id,),
    ).fetchall()
    for row in rows:
        try:
            ctx = json.loads(row['source_context'] or '{}')
        except ValueError:
            ctx = {}
        meta = ctx.get('metadata') if isinstance(ctx, dict) and isinstance(ctx.get('metadata'), dict) else {}
        if is_g_eligible(str(row['actor'] or ''), meta):
            return True
    return False


def _session_user_actors(store, session_id: str) -> set[str]:
    """Return distinct non-empty user sender IDs recorded in inbox for session_id."""
    rows = store.db.execute(
        "SELECT DISTINCT actor FROM inbox WHERE session_id = ? AND kind = 'user'",
        (session_id,),
    ).fetchall()
    return {str(row['actor'] or '').strip() for row in rows if str(row['actor'] or '').strip()}


def _truncate_snippet(text: str, max_chars: int | None) -> str:
    cleaned = str(text or '').strip()
    if max_chars is not None and max_chars > 0 and len(cleaned) > max_chars:
        return cleaned[:max_chars].rstrip() + '…'
    return cleaned


def _session_snippets(
    store,
    session_id: str,
    *,
    include_c2c_first: bool = True,
    max_chars: int | None = None,
) -> tuple[str, str, str, str]:
    """Extract (first_user_snippet, last_user_snippet, last_assistant_snippet, last_actor)."""
    first_kind_sql = "kind IN ('user', 'c2c')" if include_c2c_first else "kind = 'user'"
    first_user_row = store.db.execute(
        f'SELECT parts, actor FROM inbox WHERE session_id = ? AND {first_kind_sql} ORDER BY created ASC, rowid ASC LIMIT 1',
        (session_id,),
    ).fetchone()
    last_user_row = store.db.execute(
        "SELECT parts, actor FROM inbox WHERE session_id = ? AND kind = 'user' ORDER BY created DESC, rowid DESC LIMIT 1",
        (session_id,),
    ).fetchone()
    last_turn_row = store.db.execute(
        "SELECT result FROM turns WHERE session_id = ? AND state = 'completed' AND result IS NOT NULL ORDER BY finished DESC, rowid DESC LIMIT 1",
        (session_id,),
    ).fetchone()

    first_snippet = _parts_text_snippet(first_user_row['parts']) if first_user_row else ''
    last_snippet = _parts_text_snippet(last_user_row['parts']) if last_user_row else first_snippet
    assistant_snippet = _turn_result_snippet(last_turn_row['result']) if last_turn_row else ''
    if not assistant_snippet:
        last_deliv = store.db.execute(
            "SELECT parts FROM deliveries WHERE source_session = ? AND mode = 'display' ORDER BY created DESC, rowid DESC LIMIT 1",
            (session_id,),
        ).fetchone()
        if last_deliv:
            assistant_snippet = _parts_text_snippet(last_deliv['parts'])

    last_actor = str(
        (last_user_row['actor'] if last_user_row else (first_user_row['actor'] if first_user_row else '')) or ''
    )
    return (
        _truncate_snippet(first_snippet, max_chars),
        _truncate_snippet(last_snippet, max_chars),
        _truncate_snippet(assistant_snippet, max_chars),
        last_actor,
    )


def _inflight_turn_elapsed_seconds(store, session_id: str, now: float) -> float | None:
    row = store.db.execute(
        "SELECT started FROM turns WHERE session_id = ? AND state IN ('running', 'presenting') ORDER BY started DESC, rowid DESC LIMIT 1",
        (session_id,),
    ).fetchone()
    if row is not None and row['started'] is not None:
        return round(max(0.0, float(now) - float(row['started'])), 1)
    pending = store.db.execute(
        "SELECT MIN(created) AS earliest FROM inbox WHERE session_id = ? AND state IN ('preparing', 'queued', 'staged')",
        (session_id,),
    ).fetchone()
    if pending is not None and pending['earliest'] is not None:
        return round(max(0.0, float(now) - float(pending['earliest'])), 1)
    return None


def _session_is_inflight(store, session_id: str) -> bool:
    if store.active_turn(session_id) is not None:
        return True
    active_turn = store.db.execute(
        "SELECT 1 FROM turns WHERE session_id = ? AND state IN ('running', 'presenting') LIMIT 1",
        (session_id,),
    ).fetchone()
    if active_turn is not None:
        return True
    pending_inbox = store.db.execute(
        "SELECT 1 FROM inbox WHERE session_id = ? AND state IN ('preparing', 'queued', 'staged') LIMIT 1",
        (session_id,),
    ).fetchone()
    return pending_inbox is not None


_CORTEX_INTERNAL_TAG_RE = re.compile(r'\[\[cortex:[^\]]*\]\]')


def _parts_items_snippet(parts: Any) -> str:
    if not isinstance(parts, list):
        return ''
    chunks: list[str] = []
    for p in parts:
        if not isinstance(p, dict):
            continue
        kind = p.get('kind')
        if kind in ('text', 'markdown') and p.get('text'):
            if str(p.get('source') or '') == 'qq:empty-bot-mention':
                chunks.append('[空 @]')
            else:
                cleaned = _CORTEX_INTERNAL_TAG_RE.sub('', str(p['text'])).strip()
                if cleaned:
                    chunks.append(cleaned)
        elif kind in ('image', 'audio', 'file'):
            chunks.append(f"[{kind}:{p.get('name') or ''}]")
    return ' '.join(c for c in chunks if c).strip()


def _parts_text_snippet(raw_parts: str | None) -> str:
    if not raw_parts:
        return ''
    try:
        parts = json.loads(raw_parts)
    except ValueError:
        return ''
    return _parts_items_snippet(parts)


def _turn_result_snippet(raw_result: str | None) -> str:
    if not raw_result:
        return ''
    try:
        parsed = json.loads(raw_result)
    except ValueError:
        return ''
    if not isinstance(parsed, dict) or parsed.get('disposition') == 'no_reply':
        return ''
    return _parts_items_snippet(parsed.get('parts'))


def _deterministic_public_followup_fallback(
    text: str,
    elapsed_seconds: float,
    reuse_seconds: float = float(DEFAULT_QQ_PUBLIC_REPLY_REUSE_SECONDS),
) -> tuple[str, str]:
    cleaned = str(text or '').strip()
    if cleaned.startswith(CONTINUATION_MARKERS) and elapsed_seconds <= float(reuse_seconds):
        return 'steer', 'deterministic_fallback_continuation_marker'
    return 'new_request', 'deterministic_fallback_independent'


async def classify_public_inflight_followup(
    *,
    prior_messages: list[str],
    new_text: str,
    elapsed_seconds: float,
    last_assistant_snippet: str | None = None,
    inflight_elapsed_seconds: float | None = None,
    in_tool_execution: bool = False,
    timeout: float = DEFAULT_QQ_ROUTER_TIMEOUT_SECONDS,
    reuse_seconds: float = float(DEFAULT_QQ_PUBLIC_REPLY_REUSE_SECONDS),
    state_path: Path | str | None = None,
    env: dict[str, str] | None = None,
    router_fn=None,
    context_info: dict[str, Any] | None = None,
    route=None,
    root=None,
) -> tuple[str, str]:
    """Classify whether an unquoted public message from the same actor steers their in-flight turn."""
    route = {**(route or {}), 'scope': 'public'}
    assistant_summary = _truncate_snippet(last_assistant_snippet or '', 280)
    turn_elapsed = round(max(0.0, float(inflight_elapsed_seconds)), 1) if inflight_elapsed_seconds is not None else None
    if router_fn is not None:
        payload = {
            'kind': 'public_inflight',
            'prior_messages': prior_messages,
            'text': new_text,
            'elapsed_seconds': round(elapsed_seconds, 2),
            'inflight_elapsed_seconds': turn_elapsed,
            'in_tool_execution': bool(in_tool_execution),
            'last_assistant_snippet': assistant_summary,
            **(context_info or {}),
        }
        res = router_fn(payload)
        if inspect.isawaitable(res):
            res = await res
        if isinstance(res, str) and res in ('steer', 'new_request'):
            return res, 'injected_router_fn'
        if isinstance(res, dict):
            decision = res.get('decision') or res.get('action')
            if decision in ('steer', 'new_request'):
                return str(decision), str(res.get('reason') or 'injected_router_fn')

    prompt_body: dict[str, Any] = {
        'inflight_user_messages': prior_messages,
        'elapsed_seconds_since_last_message': round(max(0.0, elapsed_seconds), 1),
        'inflight_turn_elapsed_seconds': turn_elapsed,
        'in_tool_execution': bool(in_tool_execution),
        'last_assistant_reply_snippet': assistant_summary,
        'new_incoming_message': str(new_text or ''),
    }
    prompt = json.dumps(prompt_body, ensure_ascii=False)
    try:
        parsed = await call_fast_structured(
            prompt=prompt,
            system_prompt=PUBLIC_FOLLOWUP_SYSTEM_PROMPT,
            schema=PUBLIC_FOLLOWUP_SCHEMA,
            timeout=timeout,
            state_path=state_path,
            env=env,
            role=configured_fast(route, root), route=route, root=root,
        )
        decision = parsed.get('decision')
        if decision in ('steer', 'new_request'):
            return str(decision), str(parsed.get('reason') or 'llm_classifier')
    except Exception as exc:
        log.debug('Public in-flight classifier fell back deterministically: %s', exc)
    return _deterministic_public_followup_fallback(new_text, elapsed_seconds, reuse_seconds=reuse_seconds)


def _tuning_for_call(
    route: dict[str, Any] | None,
    config=None,
    root: dict[str, Any] | None = None,
    session: Session | None = None,
    group_id: str | None = None,
) -> dict[str, Any]:
    binding = None
    if config is not None and group_id and hasattr(config, 'bindings'):
        binding = config.bindings.get(str(group_id))
    return _resolve_qq_tuning(
        route,
        binding,
        root,
        session.config if session is not None else None,
    )


def _router_state_path(root: dict[str, Any] | None) -> Path | None:
    if isinstance(root, dict) and root.get('state_dir'):
        return Path(str(root['state_dir'])) / 'provider-availability.json'
    return None


def _agy_step_input_tokens(metadata_blob: bytes) -> int | None:
    from cortex_harness.agy_background import fields

    usage_blob: bytes | None = None
    for num, wire, val in fields(metadata_blob):
        if num == 9:
            usage_blob = val if wire == 2 else None
    if not usage_blob:
        return None
    fresh = write = cached = 0
    for num, wire, val in fields(usage_blob):
        if wire != 0:
            continue
        if num == 2:
            fresh = int(val or 0)
        elif num == 4:
            write = int(val or 0)
        elif num == 5:
            cached = int(val or 0)
    total_inp = fresh + cached + write
    return total_inp if total_inp > 0 else None


def _session_native_id(store, session: Session) -> str:
    native_id = str(session.native_session_id or '').strip()
    if native_id:
        return native_id
    try:
        row = store.db.execute(
            'SELECT native_session_id FROM turns WHERE session_id = ? AND native_session_id IS NOT NULL '
            'ORDER BY started DESC, rowid DESC LIMIT 1',
            (session.session_id,),
        ).fetchone()
        if row and row[0]:
            return str(row[0]).strip()
    except sqlite3.Error:
        pass
    return ''


def _resolve_agy_conversation_db(
    store,
    session: Session,
    *,
    route: dict[str, Any] | None = None,
    config=None,
) -> Path | None:
    if session.harness != 'agy':
        return None
    native_id = _session_native_id(store, session)
    if not native_id:
        return None
    cfg = session.config or {}
    account = cfg.get('agy_account_id')
    if cfg.get('public') and account:
        from cortex_harness.agy_accounts import public_account_home, valid_account_id
        base = (getattr(getattr(config, 'agy', None), 'home', None)
                or (((route or {}).get('configuration') or {}).get('agy') or {}).get('home')
                or (((cfg.get('harnesses') or {}).get('agy') or {}).get('environment') or {}).get('HOME')
                or cfg.get('agy_home'))
        if base and valid_account_id(account):
            home = public_account_home(base, account)
            db_path = home / '.gemini/antigravity-cli/conversations' / f'{native_id}.db'
            if db_path.is_file():
                return db_path
        return None
    homes: list[str] = []
    for cand in (
        cfg.get('agy_home'),
        (((cfg.get('harnesses') or {}).get('agy') or {}).get('environment') or {}).get('HOME'),
        (cfg.get('environment') or {}).get('HOME'),
        (((route or {}).get('configuration') or {}).get('agy') or {}).get('home'),
        getattr(getattr(config, 'agy', None), 'home', None),
        str(Path.home()),
    ):
        if cand and str(cand) not in homes:
            homes.append(str(cand))
    for home in homes:
        db_path = Path(home) / '.gemini' / 'antigravity-cli' / 'conversations' / f'{native_id}.db'
        if db_path.is_file():
            return db_path
    return None


def _inspect_session_tool_activity(
    store,
    session: Session,
    *,
    route: dict[str, Any] | None = None,
    config=None,
    is_running: bool = False,
) -> tuple[bool, bool]:
    """Read-only probe of (had_tools, in_tool_execution) from native DB or session config."""
    cfg = session.config or {}
    explicit_had = cfg.get('had_tools')
    explicit_in = cfg.get('in_tool_execution')
    if isinstance(explicit_had, bool) and (not is_running or isinstance(explicit_in, bool)):
        return explicit_had, (bool(explicit_in) if is_running else False)

    had_tools = bool(explicit_had) if isinstance(explicit_had, bool) else False
    in_tool_execution = bool(explicit_in) if (is_running and isinstance(explicit_in, bool)) else False

    db_path = _resolve_agy_conversation_db(store, session, route=route, config=config)
    if db_path is not None:
        try:
            with closing(sqlite3.connect(db_path.resolve().as_uri() + '?mode=ro', uri=True, timeout=0.5)) as con:
                cols = {r[1] for r in con.execute('PRAGMA table_info(steps)').fetchall()}
                if 'step_type' in cols:
                    if not had_tools:
                        had_tools = bool(
                            con.execute('SELECT 1 FROM steps WHERE step_type = 132 LIMIT 1').fetchone()
                        )
                    if is_running and not in_tool_execution and 'status' in cols:
                        last_in_row = con.execute(
                            'SELECT COALESCE(MAX(idx), -1) FROM steps WHERE step_type = 14'
                        ).fetchone()
                        last_in_idx = int(last_in_row[0]) if last_in_row and last_in_row[0] is not None else -1
                        active_tool = con.execute(
                            'SELECT 1 FROM steps WHERE idx > ? AND step_type = 132 '
                            'AND status NOT IN (3, 4, 6, 7, 12) LIMIT 1',
                            (last_in_idx,),
                        ).fetchone()
                        if active_tool is not None:
                            in_tool_execution = True
                            had_tools = True
                        else:
                            select_payload = ', step_payload' if 'step_payload' in cols else ', NULL'
                            latest = con.execute(
                                f'SELECT idx, step_type, status{select_payload} FROM steps '
                                'WHERE idx > ? ORDER BY idx DESC LIMIT 1',
                                (last_in_idx,),
                            ).fetchone()
                            if latest is not None:
                                _lidx, ltype, lstatus, lpayload = latest
                                if ltype == 132:
                                    in_tool_execution = True
                                    had_tools = True
                                elif ltype == 15:
                                    if lpayload:
                                        from cortex_harness.agy_background import planner_has_tool_calls
                                        if planner_has_tool_calls(lpayload):
                                            in_tool_execution = True
                                            had_tools = True
                                    if not in_tool_execution and lstatus not in (3, 4, 6, 7, 12):
                                        turn_had_tool = con.execute(
                                            'SELECT 1 FROM steps WHERE idx > ? AND step_type = 132 LIMIT 1',
                                            (last_in_idx,),
                                        ).fetchone()
                                        if turn_had_tool is not None:
                                            in_tool_execution = True
                                            had_tools = True
        except (OSError, sqlite3.Error, ValueError, TypeError):
            pass

    if not had_tools and session.harness == 'codex':
        native_id = _session_native_id(store, session)
        codex_home = cfg.get('codex_home') or (route or {}).get('codex_home')
        if native_id and codex_home:
            sess_root = Path(str(codex_home)) / 'sessions'
            if sess_root.is_dir():
                try:
                    for path in sess_root.rglob(f'*{native_id}*.jsonl'):
                        if not path.is_file():
                            continue
                        with open(path, 'rb') as fh:
                            fh.seek(0, os.SEEK_END)
                            size = fh.tell()
                            fh.seek(max(0, size - 65536))
                            tail = fh.read()
                        if b'"function_call"' in tail or b'"custom_tool_call"' in tail:
                            had_tools = True
                            break
                except (OSError, ValueError, TypeError):
                    pass

    return had_tools, (in_tool_execution if is_running else False)


def _session_last_input_tokens(
    store,
    session: Session,
    *,
    route: dict[str, Any] | None = None,
    config=None,
) -> int | None:
    cfg = session.config or {}
    explicit = cfg.get('last_input_tokens')
    if isinstance(explicit, int) and explicit > 0:
        return explicit

    db_path = _resolve_agy_conversation_db(store, session, route=route, config=config)
    if db_path is not None:
        try:
            with closing(sqlite3.connect(db_path.resolve().as_uri() + '?mode=ro', uri=True, timeout=0.5)) as con:
                rows = con.execute(
                    'SELECT metadata FROM steps WHERE metadata IS NOT NULL ORDER BY idx DESC LIMIT 8'
                ).fetchall()
            for (blob,) in rows:
                if blob:
                    inp = _agy_step_input_tokens(bytes(blob))
                    if inp is not None:
                        return inp
        except (OSError, sqlite3.Error, ValueError, TypeError):
            pass

    native_id = _session_native_id(store, session)
    if native_id and session.harness == 'codex':
        codex_home = cfg.get('codex_home') or (route or {}).get('codex_home')
        if codex_home:
            sess_root = Path(str(codex_home)) / 'sessions'
            if sess_root.is_dir():
                try:
                    for path in sess_root.rglob(f'*{native_id}*.jsonl'):
                        if not path.is_file():
                            continue
                        with open(path, 'rb') as fh:
                            fh.seek(0, os.SEEK_END)
                            size = fh.tell()
                            fh.seek(max(0, size - 65536))
                            tail = fh.read().splitlines()
                        for raw in reversed(tail):
                            if b'"token_usage_record"' not in raw:
                                continue
                            rec = json.loads(raw)
                            payload = rec.get('payload') or {}
                            if payload.get('thread_id') == native_id:
                                inp = (payload.get('usage') or {}).get('input_tokens')
                                if isinstance(inp, int) and inp > 0:
                                    return inp
                except (OSError, ValueError, TypeError):
                    pass

    try:
        trow = store.db.execute(
            "SELECT context_decision FROM turns WHERE session_id = ? AND state = 'completed' "
            "AND context_decision IS NOT NULL ORDER BY finished DESC LIMIT 1",
            (session.session_id,),
        ).fetchone()
        if trow and trow[0]:
            dec = json.loads(trow[0])
            prev_inp = dec.get('previous_input_tokens')
            if isinstance(prev_inp, int) and prev_inp > 0:
                return prev_inp
    except (sqlite3.Error, ValueError, TypeError):
        pass
    return None


def _public_session_reuse_cap_exceeded(
    store,
    session: Session,
    *,
    max_turns: int,
    max_input_tokens: int,
    route: dict[str, Any] | None = None,
    config=None,
) -> tuple[bool, dict[str, Any]]:
    if max_turns > 0:
        completed_turns = int(
            store.db.execute(
                "SELECT COUNT(*) FROM turns WHERE session_id = ? AND state = 'completed'",
                (session.session_id,),
            ).fetchone()[0]
            or 0
        )
        if completed_turns >= max_turns:
            return True, {
                'cap_reason': 'max_turns_reached',
                'completed_turns': completed_turns,
                'max_turns': max_turns,
            }
    if max_input_tokens > 0:
        last_inp = _session_last_input_tokens(store, session, route=route, config=config)
        if last_inp is not None and last_inp >= max_input_tokens:
            return True, {
                'cap_reason': 'max_input_tokens_reached',
                'last_input_tokens': last_inp,
                'max_input_tokens': max_input_tokens,
            }
    return False, {}


def _latest_actor_inflight_public_session(store, group_id: str, actor: str):
    return store.db.execute(
        """
        SELECT i.session_id, MAX(i.created) AS last_created
        FROM inbox i
        JOIN sessions s ON s.session_id = i.session_id
        WHERE i.session_id LIKE ?
          AND i.actor = ?
          AND i.kind = 'user'
          AND coalesce(json_extract(s.data, '$.config.observation'), 0) = 0
          AND coalesce(json_extract(s.data, '$.config.compacted'), 0) = 0
          AND (
            i.state IN ('preparing', 'queued', 'staged')
            OR EXISTS (
              SELECT 1 FROM turns t
              WHERE t.session_id = i.session_id
                AND t.state IN ('running', 'presenting')
            )
          )
        GROUP BY i.session_id
        ORDER BY last_created DESC
        LIMIT 1
        """,
        (f'qq:{group_id}:req:%', actor),
    ).fetchone()


def list_public_actor_candidates(
    store,
    group_id: str,
    *,
    sender_id: str,
    metadata: dict[str, Any] | None = None,
    route: dict[str, Any] | None = None,
    config=None,
    now: float | None = None,
    unquoted_reuse_seconds: float,
    candidate_window_seconds: float,
    max_turns: int,
    max_input_tokens: int,
    max_candidates: int = DEFAULT_QQ_PUBLIC_ROUTER_MAX_CANDIDATES,
    short_burst_seconds: float = float(DEFAULT_QQ_PUBLIC_UNQUOTED_SHORT_BURST_SECONDS),
) -> tuple[list[dict[str, Any]], tuple[str, dict[str, Any]] | None]:
    """Collect same-actor eligible public req:* sessions (in-flight + recent completed)."""
    gid = str(group_id)
    actor = str(sender_id or '').strip()
    if not actor:
        return [], None
    current_now = float(now if now is not None else time.time())
    sender_g_eligible = bool(is_g_eligible(actor, metadata))
    tool_window = max(float(candidate_window_seconds), float(unquoted_reuse_seconds))
    chat_window = min(float(unquoted_reuse_seconds), tool_window) if candidate_window_seconds > 0 else float(unquoted_reuse_seconds)

    rows = store.db.execute(
        """
        SELECT i.session_id, MAX(i.created) AS last_inbox_ts
        FROM inbox i
        JOIN sessions s ON s.session_id = i.session_id
        WHERE i.session_id LIKE ?
          AND i.actor = ?
          AND i.kind = 'user'
          AND coalesce(json_extract(s.data, '$.config.observation'), 0) = 0
          AND coalesce(json_extract(s.data, '$.config.compacted'), 0) = 0
          AND NOT EXISTS (
            SELECT 1 FROM inbox p
            WHERE p.session_id = i.session_id
              AND p.kind IN ('provider','automatic')
              AND json_extract(p.source_context, '$.origin') = 'scheduled'
          )
        GROUP BY i.session_id
        ORDER BY MAX(i.created) DESC, MAX(i.rowid) DESC
        LIMIT 24
        """,
        (f'qq:{gid}:req:%', actor),
    ).fetchall()

    candidates: list[dict[str, Any]] = []
    first_capped: tuple[str, dict[str, Any]] | None = None

    for row in rows:
        sid = str(row['session_id'])
        session = _verified_group_session(store, gid, sid)
        if not _matches_request_domain(session, route) or session.config.get('compacted'):
            continue
        if _session_user_actors(store, sid) != {actor}:
            continue
        if bool(session_had_g_eligible_owner(store, sid)) != sender_g_eligible:
            continue

        active_turn = store.db.execute(
            "SELECT started FROM turns WHERE session_id = ? AND state IN ('running', 'presenting') ORDER BY started DESC, rowid DESC LIMIT 1",
            (sid,),
        ).fetchone()
        pending_inbox = store.db.execute(
            "SELECT 1 FROM inbox WHERE session_id = ? AND state IN ('preparing', 'queued', 'staged') LIMIT 1",
            (sid,),
        ).fetchone()
        is_running = active_turn is not None or store.active_turn(sid) is not None
        is_queued = pending_inbox is not None
        last_inbox_ts = float(row['last_inbox_ts'] or 0.0)

        if is_running:
            status = 'running'
            activity_ts = max(last_inbox_ts, float(active_turn['started'] or 0.0) if active_turn else 0.0)
            age_seconds = round(max(0.0, current_now - last_inbox_ts), 1) if last_inbox_ts > 0 else 0.0
            inflight_elapsed = _inflight_turn_elapsed_seconds(store, sid, current_now)
        elif is_queued:
            status = 'queued'
            activity_ts = last_inbox_ts
            age_seconds = round(max(0.0, current_now - last_inbox_ts), 1) if last_inbox_ts > 0 else 0.0
            inflight_elapsed = _inflight_turn_elapsed_seconds(store, sid, current_now)
        else:
            last_turn = store.db.execute(
                'SELECT state, coalesce(finished, started) AS ts FROM turns WHERE session_id = ? ORDER BY started DESC, rowid DESC LIMIT 1',
                (sid,),
            ).fetchone()
            if last_turn is None or last_turn['state'] != 'completed' or last_turn['ts'] is None:
                continue
            status = 'idle'
            activity_ts = float(last_turn['ts'])
            if current_now < activity_ts - 5.0:
                continue
            age_seconds = round(max(0.0, current_now - activity_ts), 1)
            inflight_elapsed = None

        had_tools, in_tool_execution = _inspect_session_tool_activity(
            store, session, route=route, config=config, is_running=is_running
        )

        if status == 'idle':
            allowed_window = tool_window if had_tools else chat_window
            if age_seconds > allowed_window:
                continue

        capped, cap_meta = _public_session_reuse_cap_exceeded(
            store,
            session,
            max_turns=max_turns,
            max_input_tokens=max_input_tokens,
            route=route,
            config=config,
        )
        if capped:
            if first_capped is None:
                first_capped = (sid, cap_meta)
            continue

        first_snip, last_snip, assistant_snip, _ = _session_snippets(
            store, sid, include_c2c_first=False, max_chars=280
        )
        candidates.append({
            'session_id': sid,
            'status': status,
            'age_seconds': age_seconds,
            'had_tools': had_tools,
            'in_tool_execution': in_tool_execution,
            'inflight_elapsed_seconds': inflight_elapsed,
            'last_activity_ts': activity_ts,
            'first_user_snippet': first_snip,
            'last_user_snippet': last_snip,
            'last_assistant_snippet': assistant_snip,
        })

    limit = max(1, int(max_candidates))
    if len(candidates) <= limit:
        candidates.sort(
            key=lambda c: (
                0 if c['status'] in ('running', 'queued') else (1 if c['had_tools'] else 2),
                -float(c['last_activity_ts']),
            )
        )
        return candidates, first_capped

    inflight_cands = sorted(
        [c for c in candidates if c['status'] in ('running', 'queued')],
        key=lambda c: -float(c['last_activity_ts']),
    )
    tool_cands = sorted(
        [c for c in candidates if c['status'] == 'idle' and c['had_tools']],
        key=lambda c: -float(c['last_activity_ts']),
    )
    chat_cands = sorted(
        [c for c in candidates if c['status'] == 'idle' and not c['had_tools']],
        key=lambda c: -float(c['last_activity_ts']),
    )

    selected: list[dict[str, Any]] = []
    selected.extend(inflight_cands[:limit])
    # Preserve an ultra-recent short-burst chat if present so 3 older tool threads do not crowd out a 10s reply.
    reserve_recent_chat = (
        chat_cands[0]
        if chat_cands and float(chat_cands[0]['age_seconds']) <= float(short_burst_seconds) and len(selected) < limit
        else None
    )
    tool_slots = max(0, limit - len(selected) - (1 if reserve_recent_chat is not None else 0))
    selected.extend(tool_cands[:tool_slots])
    if reserve_recent_chat is not None and len(selected) < limit:
        selected.append(reserve_recent_chat)
    selected_ids = {c['session_id'] for c in selected}
    for pool in (tool_cands, chat_cands):
        for cand in pool:
            if len(selected) >= limit:
                break
            if cand['session_id'] not in selected_ids:
                selected.append(cand)
                selected_ids.add(cand['session_id'])
    return selected[:limit], first_capped


def _deterministic_public_router_fallback(
    candidates: list[dict[str, Any]],
    text: str,
    *,
    short_burst_seconds: float,
    unquoted_reuse_seconds: float,
    reply_reuse_seconds: float,
) -> tuple[str, str | None, str]:
    """Conservative fallback when fast structured public router fails; never restores 180s blind reuse."""
    cleaned = str(text or '').strip()
    has_marker = cleaned.startswith(CONTINUATION_MARKERS)

    active_cands = [c for c in candidates if c['status'] in ('running', 'queued')]
    if active_cands:
        newest_active = min(active_cands, key=lambda c: float(c['age_seconds']))
        if has_marker and float(newest_active['age_seconds']) <= float(reply_reuse_seconds):
            return 'steer', newest_active['session_id'], 'fallback_inflight_continuation_marker'
        return 'new_request', None, 'fallback_inflight_independent'

    idle_cands = [c for c in candidates if c['status'] == 'idle']
    if idle_cands:
        newest_idle = min(idle_cands, key=lambda c: float(c['age_seconds']))
        age = float(newest_idle['age_seconds'])
        if has_marker and age <= float(unquoted_reuse_seconds):
            return 'resume', newest_idle['session_id'], 'fallback_continuation_marker'
        burst_limit = min(float(short_burst_seconds), 15.0) if float(short_burst_seconds) > 0 else 0.0
        if burst_limit > 0 and age <= burst_limit:
            return 'resume', newest_idle['session_id'], 'fallback_short_burst'
    return 'new_request', None, 'fallback_new_request'


async def route_public_message(
    store,
    group_id: str,
    *,
    sender_id: str,
    text: str,
    reply_to_mid: str | None = None,
    metadata: dict[str, Any] | None = None,
    route: dict[str, Any] | None = None,
    config=None,
    root: dict[str, Any] | None = None,
    qqbot_base_url: str | None = None,
    qqbot_headers: dict[str, str] | None = None,
    gateway=None,
    router_fn=None,
    now: float | None = None,
) -> tuple[Session | None, str | None, dict[str, Any]]:
    """Route an inbound message in a per-request public QQ group."""
    gid = str(group_id)
    tuning = _tuning_for_call(route, config, root, group_id=gid)
    reuse_seconds = float(tuning['qq_public_reply_reuse_seconds'])
    unquoted_reuse_seconds = float(tuning['qq_public_unquoted_reuse_seconds'])
    candidate_window_seconds = float(tuning['qq_public_candidate_window_seconds'])
    public_max_candidates = int(tuning['qq_public_router_max_candidates'])
    short_burst_seconds = float(tuning['qq_public_unquoted_short_burst_seconds'])
    max_turns = int(tuning['qq_public_reuse_max_turns'])
    max_input_tokens = int(tuning['qq_public_reuse_max_input_tokens'])
    router_timeout = float(tuning['qq_router_timeout_seconds'])
    max_hops = int(tuning['qq_reply_chain_max_hops'])
    current_now = float(now if now is not None else time.time())
    base_url = qqbot_base_url or (getattr(config, 'qqbot_base_url', None) if config is not None else None)
    actor = str(sender_id or '').strip()

    if reply_to_mid:
        quoted_sid = await resolve_quoted_session(
            store,
            gid,
            reply_to_mid,
            qqbot_base_url=base_url,
            qqbot_headers=qqbot_headers,
            gateway=gateway,
            max_hops=max_hops,
            timeout=router_timeout,
        )
        if quoted_sid and quoted_sid.startswith(f'qq:{gid}:req:'):
            quoted_session = _verified_group_session(store, gid, quoted_sid)
            if _matches_request_domain(quoted_session, route) and not quoted_session.config.get('compacted'):
                # Governance boundary: non-owner cannot inherit G-eligible owner session.
                if session_had_g_eligible_owner(store, quoted_sid) and not is_g_eligible(sender_id, metadata):
                    return None, None, {'reason': 'g_eligible_isolation_new_request', 'quoted_session_id': quoted_sid}
                # Phase 1 strict same-actor isolation: never merge or steer another member's req:* session.
                session_actors = _session_user_actors(store, quoted_sid)
                if not session_actors:
                    return None, None, {'reason': 'new_request', 'quoted_session_id': quoted_sid}
                if not actor or session_actors != {actor}:
                    return None, None, {'reason': 'cross_actor_reply_new_request', 'quoted_session_id': quoted_sid}
                if _session_is_inflight(store, quoted_sid):
                    capped, cap_meta = _public_session_reuse_cap_exceeded(
                        store,
                        quoted_session,
                        max_turns=max_turns,
                        max_input_tokens=max_input_tokens,
                        route=route,
                        config=config,
                    )
                    if capped:
                        return None, None, {
                            'reason': 'reply_cap_new_request',
                            'quoted_session_id': quoted_sid,
                            'was_inflight': True,
                            **cap_meta,
                        }
                    return quoted_session, 'steer', {'reason': 'reply_inflight', 'session_id': quoted_sid}
                row = store.db.execute(
                    "SELECT MAX(coalesce(finished, started)) FROM turns WHERE session_id = ? AND state = 'completed'",
                    (quoted_sid,),
                ).fetchone()
                last_finished = row[0] if row else None
                if last_finished is not None and (current_now - float(last_finished)) <= reuse_seconds:
                    capped, cap_meta = _public_session_reuse_cap_exceeded(
                        store,
                        quoted_session,
                        max_turns=max_turns,
                        max_input_tokens=max_input_tokens,
                        route=route,
                        config=config,
                    )
                    if capped:
                        return None, None, {'reason': 'reply_cap_new_request', 'quoted_session_id': quoted_sid, **cap_meta}
                    return quoted_session, 'steer', {'reason': 'reply_5min_reuse', 'session_id': quoted_sid}
                return None, None, {'reason': 'reply_expired_new_request', 'quoted_session_id': quoted_sid}
        return None, None, {'reason': 'new_request'}

    # reply_to_mid is None
    if not actor:
        return None, None, {'reason': 'new_request'}

    async def _classify_single_inflight(inflight_sid: str, last_created: float) -> tuple[Session | None, str | None, dict[str, Any]]:
        inflight_session = _verified_group_session(store, gid, inflight_sid)
        if not _matches_request_domain(inflight_session, route) or inflight_session.config.get('compacted'):
            return None, None, {'reason': 'new_request'}
        if session_had_g_eligible_owner(store, inflight_sid) and not is_g_eligible(sender_id, metadata):
            return None, None, {'reason': 'g_eligible_isolation_new_request'}
        if _session_user_actors(store, inflight_sid) != {actor}:
            return None, None, {'reason': 'new_request'}
        capped, cap_meta = _public_session_reuse_cap_exceeded(
            store,
            inflight_session,
            max_turns=max_turns,
            max_input_tokens=max_input_tokens,
            route=route,
            config=config,
        )
        if capped:
            return None, None, {'reason': 'unquoted_cap_new_request', 'previous_session_id': inflight_sid, **cap_meta}
        user_rows = store.db.execute(
            "SELECT parts FROM inbox WHERE session_id = ? AND kind = 'user' ORDER BY created ASC, rowid ASC",
            (inflight_sid,),
        ).fetchall()
        prior_msgs = [s for s in (_parts_text_snippet(r['parts']) for r in user_rows) if s]
        _, _, assistant_snip, _ = _session_snippets(store, inflight_sid, include_c2c_first=False, max_chars=280)
        turn_elapsed = _inflight_turn_elapsed_seconds(store, inflight_sid, current_now)
        is_running = (
            store.active_turn(inflight_sid) is not None
            or store.db.execute(
                "SELECT 1 FROM turns WHERE session_id = ? AND state IN ('running', 'presenting') LIMIT 1",
                (inflight_sid,),
            ).fetchone() is not None
        )
        _, in_tool_execution = _inspect_session_tool_activity(
            store, inflight_session, route=route, config=config, is_running=is_running
        )
        decision, cls_reason = await classify_public_inflight_followup(
            prior_messages=prior_msgs,
            new_text=text,
            route=route, root=root,
            elapsed_seconds=max(0.0, current_now - last_created),
            last_assistant_snippet=assistant_snip,
            inflight_elapsed_seconds=turn_elapsed,
            in_tool_execution=in_tool_execution,
            timeout=router_timeout,
            reuse_seconds=reuse_seconds,
            state_path=_router_state_path(root),
            router_fn=router_fn,
            context_info={'group_id': gid, 'sender_id': actor, 'inflight_session_id': inflight_sid},
        )
        if decision == 'steer':
            return inflight_session, 'steer', {
                'reason': 'same_actor_inflight_steer',
                'session_id': inflight_sid,
                'classifier_reason': cls_reason,
                'candidate_count': 1,
                'inflight_elapsed_seconds': turn_elapsed,
                'in_tool_execution': in_tool_execution,
            }
        return None, None, {
            'reason': 'new_request',
            'classifier_reason': cls_reason,
            'candidate_count': 1,
        }

    # Gate: when unquoted reuse is disabled (0), keep legacy behavior (in-flight same-actor check only).
    if unquoted_reuse_seconds <= 0:
        inflight_row = _latest_actor_inflight_public_session(store, gid, actor)
        if inflight_row is not None:
            return await _classify_single_inflight(
                str(inflight_row['session_id']),
                float(inflight_row['last_created'] or current_now),
            )
        return None, None, {'reason': 'new_request'}

    # Defense-in-depth: if an owner somehow exists in an in-flight session of this non-owner, isolate immediately.
    owner_joined_inflight = _latest_actor_inflight_public_session(store, gid, actor)
    if (
        owner_joined_inflight is not None
        and session_had_g_eligible_owner(store, str(owner_joined_inflight['session_id']))
        and not is_g_eligible(sender_id, metadata)
    ):
        return None, None, {'reason': 'g_eligible_isolation_new_request'}

    effective_candidate_window = (
        candidate_window_seconds
        if candidate_window_seconds > 0
        else max(reuse_seconds, unquoted_reuse_seconds)
    )
    candidates, first_capped = list_public_actor_candidates(
        store,
        gid,
        sender_id=actor,
        metadata=metadata,
        route=route,
        config=config,
        now=current_now,
        unquoted_reuse_seconds=unquoted_reuse_seconds,
        candidate_window_seconds=effective_candidate_window,
        max_turns=max_turns,
        max_input_tokens=max_input_tokens,
        max_candidates=public_max_candidates,
        short_burst_seconds=short_burst_seconds,
    )
    if not candidates:
        if first_capped is not None:
            return None, None, {
                'reason': 'unquoted_cap_new_request',
                'previous_session_id': first_capped[0],
                **first_capped[1],
            }
        return None, None, {'reason': 'new_request'}

    # Single in-flight candidate with no idle candidates -> reuse enhanced single-inflight classifier directly.
    if len(candidates) == 1 and candidates[0]['status'] in ('running', 'queued'):
        last_created_row = store.db.execute(
            "SELECT MAX(created) FROM inbox WHERE session_id = ? AND kind = 'user'",
            (candidates[0]['session_id'],),
        ).fetchone()
        last_created = float(last_created_row[0]) if last_created_row and last_created_row[0] is not None else current_now
        return await _classify_single_inflight(candidates[0]['session_id'], last_created)

    # Zero-model pre-filter: no in-flight turn, no recent tool/retrieval candidate, and past short-burst threshold -> 0ms new_request.
    has_inflight = any(c['status'] in ('running', 'queued') for c in candidates)
    has_tool_thread = any(c['had_tools'] for c in candidates)
    min_age_seconds = min(float(c['age_seconds']) for c in candidates)
    if not has_inflight and not has_tool_thread and min_age_seconds > short_burst_seconds:
        return None, None, {
            'reason': 'unquoted_prefilter_new_request',
            'candidate_count': len(candidates),
            'elapsed_seconds': round(min_age_seconds, 1),
            'short_burst_seconds': short_burst_seconds,
        }

    # Same-actor multi-candidate router uses only the configured fast role.
    candidate_map = {c['session_id']: c for c in candidates}
    prompt_candidates = [
        {k: v for k, v in c.items() if k != 'last_activity_ts'}
        for c in candidates
    ]

    def _select_candidate(chosen_sid: str, cls_reason: str, *, route_source: str) -> tuple[Session, str, dict[str, Any]]:
        cand = candidate_map[chosen_sid]
        session = store.session(chosen_sid)
        if cand['status'] in ('running', 'queued'):
            return session, 'steer', {
                'reason': 'same_actor_inflight_steer',
                'session_id': chosen_sid,
                'classifier_reason': cls_reason,
                'candidate_count': len(candidates),
                'router_action': 'steer',
                'inflight_elapsed_seconds': cand['inflight_elapsed_seconds'],
                'in_tool_execution': bool(cand['in_tool_execution']),
                'route_source': route_source,
            }
        return session, 'steer', {
            'reason': 'same_actor_unquoted_reuse',
            'session_id': chosen_sid,
            'elapsed_seconds': round(float(cand['age_seconds']), 1),
            'had_tools': bool(cand['had_tools']),
            'classifier_reason': cls_reason,
            'candidate_count': len(candidates),
            'router_action': 'resume',
            'route_source': route_source,
        }

    try:
        if router_fn is not None:
            payload = {
                'kind': 'public_route',
                'group_id': gid,
                'sender_id': actor,
                'text': str(text or ''),
                'candidates': prompt_candidates,
            }
            parsed = router_fn(payload)
            if inspect.isawaitable(parsed):
                parsed = await parsed
        else:
            prompt = json.dumps(
                {
                    'group_id': gid,
                    'sender_id': actor,
                    'new_incoming_message': str(text or ''),
                    'candidate_threads': prompt_candidates,
                },
                ensure_ascii=False,
            )
            parsed = await call_fast_structured(
                prompt=prompt,
                system_prompt=PUBLIC_ROUTER_SYSTEM_PROMPT,
                schema=PUBLIC_ROUTER_SCHEMA,
                timeout=router_timeout,
                state_path=_router_state_path(root),
                role=configured_fast(route, root), route={**(route or {}), 'scope': 'public'}, root=root,
            )

        if not isinstance(parsed, dict):
            raise ValueError('public router returned non-dict')
        action = parsed.get('action')
        chosen_sid = parsed.get('session_id')
        cls_reason = str(parsed.get('reason') or 'public_llm_router')

        if action in ('steer', 'resume') and isinstance(chosen_sid, str) and chosen_sid in candidate_map:
            return _select_candidate(chosen_sid, cls_reason, route_source='public_llm_router')
        if action == 'new_request':
            return None, None, {
                'reason': 'unquoted_router_new_request',
                'classifier_reason': cls_reason,
                'candidate_count': len(candidates),
                'router_action': 'new_request',
                'route_source': 'public_llm_router',
            }
        raise ValueError(f'invalid public router decision: action={action!r} session_id={chosen_sid!r}')
    except Exception as exc:
        if not isinstance(exc, FastUnavailable):
            log.debug('Public multi-candidate router fell back deterministically: %s', type(exc).__name__)
        fb_action, fb_sid, fb_reason = _deterministic_public_router_fallback(
            candidates,
            text,
            short_burst_seconds=short_burst_seconds,
            unquoted_reuse_seconds=unquoted_reuse_seconds,
            reply_reuse_seconds=reuse_seconds,
        )
        if fb_action in ('steer', 'resume') and fb_sid and fb_sid in candidate_map:
            return _select_candidate(fb_sid, fb_reason, route_source='public_router_fallback')
        return None, None, {
            'reason': 'unquoted_fallback_new_request',
            'classifier_reason': fb_reason,
            'candidate_count': len(candidates),
            'router_action': 'new_request',
            'route_source': 'public_router_fallback',
        }


def list_candidate_threads(
    store,
    group_id: str,
    *,
    max_candidates: int = DEFAULT_QQ_ROUTER_MAX_CANDIDATES,
    now: float | None = None,
    workspace_generation: int | None = None,
) -> list[dict[str, Any]]:
    """Collect and summarize candidate persistent task threads in a private/semi-public QQ group."""
    gid = str(group_id)
    current_now = float(now if now is not None else time.time())
    active_route = {'workspace_generation': workspace_generation}
    root_sid = qq_session_key(gid, active_route)
    sub_prefix = f'qq:{gid}:s:'

    candidates: list[dict[str, Any]] = []
    for session in store.channel_sessions('qq', gid, durable=True):
        sid = session.session_id
        if _is_observation_or_internal(sid, session) or session.config.get('ephemeral'):
            continue
        if session.config.get('workspace_generation') != workspace_generation:
            continue
        if sid != root_sid and not sid.startswith(sub_prefix):
            continue

        turn_stats = store.db.execute(
            """
            SELECT
              COUNT(*) AS turn_count,
              MAX(CASE WHEN state IN ('running', 'presenting') THEN 1 ELSE 0 END) AS is_running,
              MAX(coalesce(finished, started)) AS last_turn_ts
            FROM turns
            WHERE session_id = ?
            """,
            (sid,),
        ).fetchone()
        inbox_stats = store.db.execute(
            """
            SELECT
              COUNT(*) AS item_count,
              MAX(CASE WHEN state IN ('preparing', 'queued', 'staged') THEN 1 ELSE 0 END) AS is_queued,
              MAX(created) AS last_inbox_ts
            FROM inbox
            WHERE session_id = ? AND kind IN ('user', 'c2c', 'provider')
            """,
            (sid,),
        ).fetchone()

        turn_count = int(turn_stats['turn_count'] or 0)
        item_count = int(inbox_stats['item_count'] or 0)
        wakeup_stats = None
        try:
            wakeup_stats = store.db.execute(
                """
                SELECT COUNT(*) AS armed_count, MAX(updated_at) AS last_wakeup_ts
                FROM wakeups
                WHERE session_id = ? AND state = 'armed'
                """,
                (sid,),
            ).fetchone()
        except sqlite3.OperationalError:
            wakeup_stats = None
        has_armed_wakeup = bool(wakeup_stats and int(wakeup_stats['armed_count'] or 0) > 0)
        if turn_count == 0 and item_count == 0 and not has_armed_wakeup:
            # Exclude empty pre-created root qq:<gid> or unused empty shells.
            continue

        is_running = bool(turn_stats['is_running'])
        is_queued = bool(inbox_stats['is_queued'])
        status = (
            'running' if is_running else
            'queued' if is_queued else
            'waiting_wakeup' if has_armed_wakeup else
            'idle'
        )

        last_ts = max(
            float(turn_stats['last_turn_ts'] or 0.0),
            float(inbox_stats['last_inbox_ts'] or 0.0),
            float((wakeup_stats['last_wakeup_ts'] if wakeup_stats else 0.0) or 0.0),
        )
        age_seconds = round(max(0.0, current_now - last_ts), 1) if last_ts > 0 else 0.0

        first_snippet, last_snippet, assistant_snippet, last_actor = _session_snippets(
            store, sid, include_c2c_first=True, max_chars=None
        )
        title = str(session.config.get('thread_title') or '').strip() or first_snippet or sid

        candidates.append({
            'session_id': sid,
            'title': title,
            'status': status,
            'has_armed_wakeup': has_armed_wakeup,
            'age_seconds': age_seconds,
            'last_activity_ts': last_ts,
            'last_actor': last_actor,
            'first_user_snippet': first_snippet,
            'last_user_snippet': last_snippet,
            'last_assistant_snippet': assistant_snippet,
        })

    from .external_display import load_external_display_records

    existing_sids = {c['session_id'] for c in candidates}
    for rec in load_external_display_records(store.db, gid, since_updated=max(0.0, current_now - 2 * 86400.0)):
        if workspace_generation and rec.updated < workspace_generation:
            continue
        sub_sid = qq_session_key(gid, active_route, rec.root_mid)
        if sub_sid in existing_sids:
            continue
        existing_sids.add(sub_sid)
        ext_title = rec.title or rec.source_label or f'外部推送简报 ({rec.root_mid})'
        ext_snippet = (rec.full_text[:240].strip() if rec.full_text else ext_title)
        candidates.append({
            'session_id': sub_sid,
            'title': ext_title,
            'status': 'idle',
            'has_armed_wakeup': False,
            'is_external_display': True,
            'age_seconds': round(max(0.0, current_now - rec.updated), 1) if rec.updated > 0 else 0.0,
            'last_activity_ts': rec.updated,
            'last_actor': '',
            'first_user_snippet': '',
            'last_user_snippet': '',
            'last_assistant_snippet': ext_snippet,
        })

    def _cand_rank(c: dict[str, Any]) -> tuple[int, float]:
        st = c['status']
        if st in ('running', 'queued'):
            bucket = 0
        elif st == 'waiting_wakeup':
            bucket = 1
        elif float(c['age_seconds']) <= 86400.0:
            bucket = 2
        else:
            bucket = 3
        return (bucket, -float(c['last_activity_ts']))

    candidates.sort(key=_cand_rank)
    return candidates[: max(1, int(max_candidates))]


def _deterministic_private_fallback(
    candidates: list[dict[str, Any]],
    sender_id: str,
    reuse_seconds: float = float(DEFAULT_QQ_PUBLIC_REPLY_REUSE_SECONDS),
    *,
    focus_reuse_seconds: float = 21600.0,
    stale_seconds: float = 86400.0,
) -> tuple[str, str | None, str]:
    actor = str(sender_id or '').strip()
    active_statuses = ('running', 'queued', 'waiting_wakeup')
    active_cands = [c for c in candidates if c['status'] in active_statuses]
    if active_cands:
        if actor:
            for cand in active_cands:
                if cand['last_actor'] == actor:
                    return 'steer', cand['session_id'], 'fallback_actor_running'
        # Multi-member collaborative groups: prefer the currently active/in-flight thread
        # over fragmenting into an isolated new thread when the fast router times out.
        return 'steer', active_cands[0]['session_id'], 'fallback_active_thread'

    idle_candidates = [
        c for c in candidates
        if c['status'] == 'idle' and not c.get('is_external_display')
    ]
    if idle_candidates:
        if actor:
            for cand in idle_candidates:
                if cand['last_actor'] == actor and float(cand['age_seconds']) <= max(float(reuse_seconds), float(stale_seconds)):
                    return 'resume', cand['session_id'], 'fallback_recent_actor_thread'
        latest_idle = idle_candidates[0]
        if float(latest_idle['age_seconds']) <= max(float(reuse_seconds), float(focus_reuse_seconds)):
            return 'resume', latest_idle['session_id'], 'fallback_recent_thread'
    return 'new_thread', None, 'fallback_new_thread'


async def route_private_message(
    store,
    group_id: str,
    *,
    message_id: str,
    sender_id: str,
    text: str,
    reply_to_mid: str | None = None,
    metadata: dict[str, Any] | None = None,
    source_context: dict[str, Any] | None = None,
    route: dict[str, Any],
    config=None,
    root: dict[str, Any] | None = None,
    qqbot_base_url: str | None = None,
    qqbot_headers: dict[str, str] | None = None,
    gateway=None,
    router_fn=None,
    now: float | None = None,
) -> tuple[Session, str, dict[str, Any]]:
    """Route an inbound message in a persistent private/semi-public QQ group."""
    gid = str(group_id)
    mid = signed_message_id(message_id) or str(message_id).strip()
    tuning = _tuning_for_call(route, config, root, group_id=gid)
    window_k = int(tuning['qq_context_window_k'])
    reuse_seconds = float(tuning['qq_public_reply_reuse_seconds'])
    router_timeout = float(tuning['qq_router_timeout_seconds'])
    max_candidates = int(tuning['qq_router_max_candidates'])
    max_hops = int(tuning['qq_reply_chain_max_hops'])
    base_url = qqbot_base_url or (getattr(config, 'qqbot_base_url', None) if config is not None else None)

    workspace_generation = route.get('workspace_generation')
    # 1. Explicit reply_to -> 0ms deterministic routing into existing thread (or shared external briefing subthread)
    if reply_to_mid:
        quoted_sid = await resolve_quoted_session(
            store,
            gid,
            reply_to_mid,
            qqbot_base_url=base_url,
            qqbot_headers=qqbot_headers,
            gateway=gateway,
            max_hops=max_hops,
            timeout=router_timeout,
        )
        if quoted_sid and (quoted_sid in (f'qq:{gid}', qq_session_key(gid, route)) or quoted_sid.startswith(f'qq:{gid}:s:')):
            session = refresh_private_session(store, quoted_sid, route, config, root)
            return session, 'steer', {'reason': 'reply_to_existing_thread', 'session_id': session.session_id}
        ext_rec = await resolve_quoted_external_display(
            store,
            gid,
            reply_to_mid,
            qqbot_base_url=base_url,
            qqbot_headers=qqbot_headers,
            gateway=gateway,
            max_hops=max_hops,
            timeout=router_timeout,
        )
        if ext_rec is not None and ext_rec.root_mid:
            ext_title = ext_rec.title or ext_rec.source_label or None
            session = build_subthread_session(
                store,
                route,
                config,
                root,
                thread_id=ext_rec.root_mid,
                title=ext_title,
                source_context=source_context,
            )
            return session, 'steer', {
                'reason': 'reply_to_external_display',
                'session_id': session.session_id,
                'delivery_id': ext_rec.delivery_id,
            }

    # 2. Gather candidate task threads in gid
    candidates = list_candidate_threads(store, gid, max_candidates=max_candidates, now=now,
                                        workspace_generation=workspace_generation)
    if not candidates:
        # CRITICAL 0ms FAST-PATH: brand-new group / first task thread -> zero subprocess/network calls
        fresh = build_subthread_session(
            store,
            route,
            config,
            root,
            thread_id=mid,
            source_context=source_context,
        )
        return fresh, 'steer', {'reason': 'first_subthread_fastpath', 'session_id': fresh.session_id}

    # 3. Stateless Lightweight LLM Router (>= 1 candidate threads)
    candidate_map = {c['session_id']: c for c in candidates}
    prompt_candidates = [
        {k: v for k, v in c.items() if k not in ('last_activity_ts', 'is_external_display')}
        for c in candidates
    ]

    try:
        if router_fn is not None:
            payload = {
                'kind': 'private_route',
                'group_id': gid,
                'message_id': mid,
                'sender_id': str(sender_id or ''),
                'text': str(text or ''),
                'candidates': prompt_candidates,
            }
            parsed = router_fn(payload)
            if inspect.isawaitable(parsed):
                parsed = await parsed
        else:
            recent_messages = await _fetch_recent_group_messages(
                gid,
                qqbot_base_url=base_url,
                qqbot_headers=qqbot_headers,
                limit=window_k,
                timeout=router_timeout,
            )
            if workspace_generation:
                from cortex.workspace_history import admitted_message_ids
                allowed = admitted_message_ids(store.path, 'qq', gid, workspace_generation,
                                               (m.get('message_id') for m in recent_messages))
                recent_messages = [m for m in recent_messages if str(m.get('message_id', '')) in allowed]
            if recent_messages:
                from .external_display import index_external_displays_by_mid, load_external_display_records
                ext_map = index_external_displays_by_mid(load_external_display_records(store.db, gid))
                for rmsg in recent_messages:
                    rmid = signed_message_id(rmsg.get('message_id')) or str(rmsg.get('message_id') or '').strip()
                    if rmid in ext_map and not rmsg.get('text'):
                        rec = ext_map[rmid]
                        label = rec.title or rec.source_label or '外部简报'
                        snippet = rec.full_text[:180].strip() if rec.full_text else ''
                        rmsg['text'] = f'[外部推送: {label}] {snippet}'.strip()
            prompt = json.dumps(
                {
                    'group_id': gid,
                    'incoming_message': {
                        'message_id': mid,
                        'sender_id': str(sender_id or ''),
                        'sender_name': str((metadata or {}).get('sender_name') or ''),
                        'text': str(text or ''),
                    },
                    'candidate_threads': prompt_candidates,
                    'recent_group_messages': recent_messages,
                },
                ensure_ascii=False,
            )
            parsed = await call_fast_structured(
                prompt=prompt,
                system_prompt=PRIVATE_ROUTER_SYSTEM_PROMPT,
                schema=PRIVATE_ROUTER_SCHEMA,
                timeout=router_timeout,
                state_path=_router_state_path(root),
                role=configured_fast(route, root), route=route, root=root,
            )

        if not isinstance(parsed, dict):
            raise ValueError('router returned non-dict')
        action = parsed.get('action')
        chosen_sid = parsed.get('session_id')
        chosen_title = parsed.get('title')
        router_reason = str(parsed.get('reason') or '')

        if action in ('steer', 'resume') and isinstance(chosen_sid, str) and chosen_sid in candidate_map:
            cand_title = str(candidate_map[chosen_sid].get('title') or '').strip() or None
            session = refresh_private_session(store, chosen_sid, route, config, root, title=cand_title)
            return session, 'steer', {
                'reason': f'router_{action}',
                'session_id': session.session_id,
                'router_reason': router_reason,
            }
        if action == 'new_thread':
            fresh = build_subthread_session(
                store,
                route,
                config,
                root,
                thread_id=mid,
                title=str(chosen_title).strip() if chosen_title else None,
                source_context=source_context,
            )
            return fresh, 'steer', {
                'reason': 'router_new_thread',
                'session_id': fresh.session_id,
                'router_reason': router_reason,
            }
        raise ValueError(f'invalid router decision: action={action!r} session_id={chosen_sid!r}')
    except Exception as exc:
        if not isinstance(exc, FastUnavailable):
            log.debug('Private subthread router fell back deterministically: %s', type(exc).__name__)
        fb_action, fb_sid, fb_reason = _deterministic_private_fallback(
            candidates, sender_id, reuse_seconds=reuse_seconds
        )
        if fb_action in ('steer', 'resume') and fb_sid and fb_sid in candidate_map:
            session = refresh_private_session(store, fb_sid, route, config, root)
            return session, 'steer', {'reason': fb_reason, 'session_id': session.session_id}
        fresh = build_subthread_session(
            store,
            route,
            config,
            root,
            thread_id=mid,
            source_context=source_context,
        )
        return fresh, 'steer', {'reason': fb_reason, 'session_id': fresh.session_id}
