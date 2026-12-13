"""Stage changes and low-frequency heartbeat cards for QQ coordinator groups."""
from __future__ import annotations

import asyncio
from dataclasses import dataclass, field
import hashlib
import json
import logging
from pathlib import Path
import re
import sqlite3
import time
from typing import Any, TypedDict

from cortex.contracts import Part, Session, Target
from cortex.rendering import render_markdown
from cortex.store import ACTIVE_TURN_STATES, LIVE_INBOX_STATES
from cortex.tool_reuse_guard import strip_inline_reuse_markers
from cortex_harness.agy_acp import is_agy_system_banner, strip_agy_retry_banners
from .fast_role import FastUnavailable, call as call_fast_structured, configured as configured_fast
from cortex_qq.configs.qq import DEFAULT_QQ_PROGRESS_BOX_INTERVAL_SECONDS

log = logging.getLogger(__name__)
STAGE_DEBOUNCE_SECONDS = 25.0
# Match the presentation loop's idle tick. A burst of global activity
# notifications must not proportionally increase ledger/log reads.
PROGRESS_SAMPLE_SECONDS = 1.0
_MAX_COORDINATOR_PARENT_HOPS = 32

PROGRESS_BOX_SCHEMA: dict[str, Any] = {
    'type': 'object',
    'properties': {
        'title': {'type': 'string'},
        'markdown': {'type': 'string'},
        'needs_coordinator': {'type': 'boolean'},
        'alert_reason': {'type': 'string'},
    },
    'required': ['title', 'markdown'],
}

PROGRESS_BOX_SYSTEM_PROMPT = (
    '你是 QQ 协作群的后台执行进度播报助手。根据当前活跃后台任务树（主线程/方案验收线程/工程子线程/后台 GPU 作业）的'
    '阶段变化、阶段性说明、活动类别和作业进度，整理成一张清晰、友好、让群友安心的 Markdown 进展小卡。\n'
    '硬性要求：\n'
    '1. title 控制在 24 字以内（例如“后台进展 · 已进入验收”）。\n'
    '2. markdown 控制在 120–380 字，使用简洁要点（- 列表或加粗小标题），说明：① 刚完成了什么、② 当前正在推进什么、③ 若有 GPU/长作业则给出最新进度或状态。\n'
    '3. 不得输出内部标识、凭据、工具名、skill 名、命令行、脚本和路径、底层告警或堆栈原文。只用自然语言描述进展。\n'
    '4. 仅当子线程明显陷入连续同类报错死循环、卡死无进展或阻塞等待却未回报上级时，将 needs_coordinator 设为 true 并用一句简短中文填写 alert_reason；正常推进可以省略这两个字段。\n'
    '只返回严格符合 JSON Schema 的对象。'
)


_SENSITIVE_SESSION_RE = re.compile(r'\b(?:qq:\d+:s:[^\s`"\'）),;]+|slack:[A-Z0-9:._-]+|(?:c2c|sched)-[0-9a-zA-Z_-]{4,})\b')
_SENSITIVE_PATH_RE = re.compile(
    r'(?<![\w/])(?:/(?:srv|home|etc|tmp|var|opt|root|bin)/|(?:\./)?(?:data-workspace|bin|\.agents|\.cortex)/)'
    r'[^\s`"\'）),;，。、《》【】]+', re.ASCII,
)
_SENSITIVE_TOKEN_RE = re.compile(r'(?:sk-[A-Za-z0-9_-]{12,}|Bearer\s+[A-Za-z0-9._~+/-]+=*|X-Cortex-Task:\s*\S+)')
_SENSITIVE_TOOL_RE = re.compile(r'(?<![\w-])(?:mcp_[A-Za-z0-9_]+|trace-view|cortex-[a-z0-9_-]+|webSearch)\b', re.I | re.ASCII)
_SLACK_TS_RE = re.compile(r'(?<![\w.])1[0-9]{9}\.[0-9]{6}(?![\w.])', re.ASCII)
_ANSI_ESCAPE_RE = re.compile(r'\x1b\[[0-?]*[ -/]*[@-~]')
_FENCE_RE = re.compile(r'^\s*(?:>\s*)?(?P<fence>`{3,}|~{3,})')
_HEREDOC_RE = re.compile(r"""(?<!<)<<-?\s*['"]?(?P<end>[A-Za-z_][A-Za-z_0-9]*)\b""")
_TECHNICAL_LINE_RE = re.compile(
    r"""(?<![\w/])[/]?(?:bin/)?(?:bash|sh|zsh)\s+-[a-z]|\bpython[23]?(?:\.\d+)?\s+-(?:\w+\b|\s|$)"""
    r"""|(?<![\w-])--[a-z][\w-]*\b"""
    r"""|^\s*(?:\$\s+|(?:Run\s+)?(?:mcp_[\w]+|trace-view|cortex-[\w-]+|webSearch)\b)"""
    r"""|\b(?:WARNING|WARN|ERROR|DEBUG|FATAL|stderr)\s*[:：]|\bTraceback \(most recent call last\)"""
    r"""|^\s*(?:File ["']|[\w.]+(?:Error|Exception):|\w+\s*=\s*\S|(?:import|from|def|class|export)\s+\w+)""",
    re.I | re.ASCII,
)


def _sanitize_progress_text(text: Any, *, job_log: bool = False) -> str:
    """Retain readable progress, never replay shell blocks or runtime diagnostics."""
    lines: list[str] = []
    block_end = ''
    stack = False
    for raw in _ANSI_ESCAPE_RE.sub('', str(text or '')).splitlines():
        if block_end:
            if raw.strip() == block_end or (
                block_end[0] in '`~' and raw.strip().lstrip('> ').startswith(block_end)
            ):
                block_end = ''
            continue
        if fence := _FENCE_RE.match(raw):
            block_end = fence['fence']
            continue
        if heredoc := _HEREDOC_RE.search(raw):
            block_end = heredoc['end']
            continue
        # Backticks from a shell title must not alter the layout of the card.
        line = raw.strip().replace('`', '')
        probe = re.sub(r'^(?:[-+*>]\s+)+', '', line)
        if 'Traceback (most recent call last)' in probe:
            stack = True
        if stack:
            if re.match(r'^[\w.]+(?:Error|Exception):', probe):
                stack = False
            continue
        if not line:
            if lines and lines[-1] and not job_log:
                lines.append('')
            continue
        if _TECHNICAL_LINE_RE.search(probe):
            continue
        if job_log and (_SENSITIVE_PATH_RE.search(line) or _SENSITIVE_TOOL_RE.search(line)):
            continue
        line = _SENSITIVE_TOKEN_RE.sub('[已脱敏]', line)
        line = _SENSITIVE_SESSION_RE.sub('[后台子任务]', line)
        line = _SLACK_TS_RE.sub('[后台子任务]', line)
        line = _SENSITIVE_PATH_RE.sub('[内部路径]', line)
        lines.append(_SENSITIVE_TOOL_RE.sub('[内部工具]', line))
    return '\n'.join(lines).strip()


def _progress_line(text: Any, limit: int) -> str:
    """Field rendered inline: sanitize before truncation, then fold line breaks."""
    return ' '.join(_sanitize_progress_text(text).splitlines())[:limit]


def _tail_log_safe(path_str: str | None, *, max_lines: int = 10, max_chars: int = 800) -> str:
    if not path_str:
        return ''
    try:
        path = Path(str(path_str))
        if not path.is_file():
            return ''
        with path.open('rb') as handle:
            handle.seek(0, 2)
            size = handle.tell()
            handle.seek(max(0, size - 8192))
            chunk = handle.read().decode('utf-8', errors='replace')
        if size > 8192:
            # Discard an incomplete first line before looking for safe progress.
            chunk = chunk.partition('\n')[2]
        lines = _sanitize_progress_text(chunk, job_log=True).splitlines()[-max_lines:]
        return '\n'.join(line[:max_chars] for line in lines)[-max_chars:]
    except OSError:
        return ''


def strip_commentary_noise(raw: Any) -> str:
    """Strip inline reuse markers, AGY retry/system banners, and terminal error lines from commentary."""
    cleaned = strip_inline_reuse_markers(strip_agy_retry_banners(str(raw or ''))).lstrip('\r\n').rstrip()
    if not cleaned.strip() or is_agy_system_banner(cleaned) or cleaned.lstrip().startswith('Cortex task failed:'):
        return ''
    return cleaned


def _clean_commentary_text(raw: Any) -> str:
    cleaned = strip_commentary_noise(raw).strip()
    if not cleaned:
        return ''
    return _sanitize_progress_text(cleaned)[:500]


# One marker per line, after optional whitespace/a Markdown list bullet.
# Case insensitive; the text after the marker describes the reached milestone.
_MILESTONE_RE = re.compile(r'^\s*(?:[-*+]\s+)?(?:\[milestone\]\s*[:：]?|progress_stage\s*[:：])\s*(.+)$', re.I)


def _milestones(text: str) -> set[str]:
    return {
        _progress_line(match[1], 140)
        for line in text.splitlines()
        if (match := _MILESTONE_RE.match(line)) and match[1].strip()
    } - {''}


def _meta_stage(path_str: str | None) -> str:
    """Observe stage/status only; timestamps, metrics and command fields aren't events."""
    if not path_str:
        return ''
    try:
        path = Path(path_str)
        if not path.is_file():
            return ''
        with path.open('rb') as handle:
            meta = json.loads(handle.read(65536))
    except (OSError, ValueError):
        return ''
    if not isinstance(meta, dict):
        return ''
    stages = [
        _progress_line(value, 80)
        for key in ('remote_stage', 'remote_status', 'stage', 'phase', 'status')
        if isinstance(value := meta.get(key), str) and value.strip()
    ]
    return ' / '.join(dict.fromkeys(filter(None, stages)))


class TrackStage(TypedDict):
    label: str
    state: str
    units: dict[str, tuple[str, str]]
    milestones: list[str]
    latest_commentary: str


def _first_task_snippet(raw_parts: str | None) -> str:
    if not raw_parts:
        return ''
    try:
        parts = json.loads(raw_parts)
    except ValueError:
        return ''
    if not isinstance(parts, list):
        return ''
    for part in parts:
        if not isinstance(part, dict):
            continue
        text = str(part.get('text') or '').strip()
        if not text or text.startswith('[Verified Cortex inter-agent message'):
            continue
        first_line = next(iter(_sanitize_progress_text(text).splitlines()), '')
        if first_line:
            return first_line[:80]
    return ''


def turn_has_user_input(store, session_id: str, turn_id: str) -> bool:
    row = store.db.execute(
        "SELECT 1 FROM inbox WHERE session_id=? AND turn_id=? AND kind='user' "
        "AND coalesce(disposition,'')!='steer_rejected' LIMIT 1",
        (session_id, turn_id),
    ).fetchone()
    return row is not None


def coordinator_track_session(
    store, group_id: str, session_id: str, *, slack_channel: str | None = None,
) -> Session | None:
    """Resolve a card track only if its stored lineage reaches a coordinator anchor."""
    gid = str(group_id)
    root_sid = f'qq:{gid}'
    prefix = f'{root_sid}:s:c2c-'
    seen: set[str] = set()
    sid = session_id
    track = None
    for _ in range(_MAX_COORDINATOR_PARENT_HOPS + 1):
        if sid in seen or not (sid == root_sid or sid.startswith((prefix, 'slack:'))):
            return None
        seen.add(sid)
        try:
            session = store.session(sid)
        except KeyError:
            return None
        track = track or session
        target = session.target
        cfg = session.config or {}
        if sid.startswith('slack:'):
            if (target.platform != 'slack' or not target.thread
                    or str(cfg.get('coordinator_qq_group') or '') != gid
                    or (slack_channel and target.channel != slack_channel)):
                return None
            # Linked workers inherit the group tag when dispatched from QQ.
            # A documented parent must not launder an external hidden child
            # back into the group's card by dispatching to its linked Slack.
            if 'c2c_parent_session_id' not in cfg:
                return track
            parent = cfg['c2c_parent_session_id']
            if not isinstance(parent, str) or not parent:
                return None
            sid = parent
            continue
        if target.platform != 'qq' or target.channel != gid:
            return None
        if sid == root_sid:
            return track if not target.thread else None
        if target.thread != sid.removeprefix(f'{root_sid}:s:'):
            return None
        # Legacy parent_session_id can be the QQ *template* used to spawn
        # an external inbound C2C. Never fall back when sender data is present.
        parent = cfg.get('c2c_parent_session_id', cfg.get('parent_session_id'))
        if not isinstance(parent, str) or not parent:
            return None
        if 'c2c_parent_session_id' not in cfg:
            # A modern delivery may omit the parent field (e.g. a service
            # principal). Its first admission still identifies the sender.
            # In that case the template ID alone is not lineage evidence.
            row = store.db.execute(
                "SELECT json_extract(source_context,'$.source_session') AS sender FROM inbox "
                "WHERE session_id=? AND kind='c2c' AND source_key LIKE 'delivery:%' "
                "ORDER BY created LIMIT 1", (sid,),
            ).fetchone()
            if row is not None and row['sender'] != parent:
                return None
        sid = parent
    return None


_TOOL_ACTIONS = {
    'read': '读取资料', 'search': '查找资料', 'fetch': '获取资料',
    'edit': '更新内容', 'execute': '执行任务', 'delegate': '协同处理', 'generate': '生成内容',
}
_TOOL_PHASES = {'started', 'running', 'completed', 'failed', 'interrupted'}


def _summarizable_tool(tool: dict[str, Any]) -> dict[str, str]:
    return {
        'action': _TOOL_ACTIONS.get(str(tool.get('operation')), '后台处理'),
        'phase': phase if (phase := str(tool.get('phase'))) in _TOOL_PHASES else 'running',
    }


def collect_coordinator_work(
    store,
    hub,
    group_id: str,
    *,
    seen_seq: dict[str, int] | None = None,
    now: float | None = None,
    slack_channel: str | None = None,
) -> dict[str, Any] | None:
    """Collect active coordinator descendant subthreads (hidden QQ or linked Slack), active turns, and armed unit wakeups."""
    gid = str(group_id)
    ts = float(time.time() if now is None else now)
    root_sid = f'qq:{gid}'
    c2c_prefix = f'qq:{gid}:s:c2c-'
    linked_slack = str(slack_channel or '').strip() or None
    seen = seen_seq or {}

    turns_by_sid: dict[str, dict[str, Any]] = {}
    for (sid, _tid), turn in list(getattr(hub, 'turns', {}).items()):
        if sid == root_sid or sid.startswith((c2c_prefix, 'slack:')):
            prev = turns_by_sid.get(sid)
            if prev is None or float(turn.get('at') or 0) >= float(prev.get('at') or 0):
                turns_by_sid[sid] = turn

    candidate_sids: set[str] = set()
    for row in store.db.execute(
        f"SELECT DISTINCT session_id FROM turns WHERE state IN {ACTIVE_TURN_STATES} "
        "AND (session_id=? OR session_id LIKE ? OR session_id LIKE 'slack:%')",
        (root_sid, c2c_prefix + '%'),
    ).fetchall():
        candidate_sids.add(str(row['session_id']))
    for row in store.db.execute(
        f"SELECT DISTINCT session_id FROM inbox WHERE state IN {LIVE_INBOX_STATES} AND state!='unknown' "
        "AND control IS NULL AND (session_id LIKE ? OR session_id LIKE 'slack:%')",
        (c2c_prefix + '%',),
    ).fetchall():
        candidate_sids.add(str(row['session_id']))
    try:
        for row in store.db.execute(
            "SELECT DISTINCT session_id FROM wakeups WHERE state='armed' AND (session_id LIKE ? OR session_id LIKE 'slack:%')",
            (c2c_prefix + '%',),
        ).fetchall():
            candidate_sids.add(str(row['session_id']))
    except sqlite3.OperationalError:
        pass
    for sid in turns_by_sid:
        candidate_sids.add(sid)

    tracks: list[dict[str, Any]] = []
    earliest_started: float | None = None
    has_active_model_turn = False
    new_watermarks: dict[str, int] = {}
    stages: dict[str, TrackStage] = {}

    for sid in sorted(candidate_sids):
        session = coordinator_track_session(store, gid, sid, slack_channel=linked_slack)
        if session is None:
            continue
        is_root = sid == root_sid
        active_turn_db = store.db.execute(
            f"SELECT turn_id, started FROM turns WHERE session_id=? AND state IN {ACTIVE_TURN_STATES} "
            "ORDER BY started DESC LIMIT 1",
            (sid,),
        ).fetchone()
        hub_turn = turns_by_sid.get(sid)

        if is_root:
            if not active_turn_db and not hub_turn:
                continue
            tid = str((active_turn_db['turn_id'] if active_turn_db else None) or (hub_turn.get('turn_id') if hub_turn else ''))
            if not tid or not turn_has_user_input(store, sid, tid):
                continue

        pending_inbox = store.db.execute(
            f"SELECT MIN(created) AS first_created FROM inbox WHERE session_id=? AND state IN {LIVE_INBOX_STATES} "
            "AND state!='unknown' AND control IS NULL",
            (sid,),
        ).fetchone()
        armed_units: list[dict[str, Any]] = []
        stage_units: dict[str, tuple[str, str]] = {}
        milestones: set[str] = set()
        armed_child_count = 0
        try:
            wrows = store.db.execute(
                "SELECT wakeup_id, kind, spec, created_at FROM wakeups WHERE session_id=? AND state='armed' ORDER BY created_at ASC",
                (sid,),
            ).fetchall()
        except sqlite3.OperationalError:
            wrows = []
        for wr in wrows:
            try:
                spec = json.loads(wr['spec'] or '{}')
            except ValueError:
                spec = {}
            if wr['kind'] == 'systemd_unit':
                unit_started = float(wr['created_at'] or ts)
                job_name = _progress_line(spec.get('job_name'), 80) or '后台作业'
                tail = _tail_log_safe(spec.get('log_path'))
                stage = _meta_stage(spec.get('meta_path'))
                stage_units[wr['wakeup_id']] = (job_name, stage)
                milestones.update(_milestones(tail))
                armed_units.append({
                    'job_name': job_name,
                    'stage': stage,
                    'elapsed_seconds': round(max(0.0, ts - unit_started), 1),
                    'log_tail': tail,
                })
                if earliest_started is None or unit_started < earliest_started:
                    earliest_started = unit_started
            elif wr['kind'] == 'child_session':
                armed_child_count += 1

        is_turn_running = bool(active_turn_db or hub_turn)
        if is_turn_running:
            has_active_model_turn = True
        if not is_turn_running and not armed_units and not (pending_inbox and pending_inbox['first_created']):
            # Pure coordinator lead parked waiting for downstream child: child itself carries live progress.
            if armed_child_count == 0:
                continue

        # Track wave start strictly from ACTIVE work (active turn, pending inbox, or armed unit).
        # Never use historical completed first_inbox_row.created, otherwise reusing/steering an
        # older subthread triggers a false T=0s progress box immediately!
        started_candidates = [
            float(active_turn_db['started']) if active_turn_db and active_turn_db['started'] else None,
            float(hub_turn['started_at']) if hub_turn and hub_turn.get('started_at') else None,
            float(pending_inbox['first_created']) if pending_inbox and pending_inbox['first_created'] else None,
            *[
                float(wr['created_at'])
                for wr in wrows
                if wr['kind'] == 'systemd_unit' and wr['created_at']
            ],
        ]
        first_inbox_row = store.db.execute(
            "SELECT parts FROM inbox WHERE session_id=? AND kind IN ('user','c2c') ORDER BY created ASC LIMIT 1",
            (sid,),
        ).fetchone()
        valid_starts = [s for s in started_candidates if s is not None and s > 0]
        track_started = min(valid_starts) if valid_starts else ts
        if earliest_started is None or track_started < earliest_started:
            earliest_started = track_started

        turn_key_tid = str(
            (hub_turn.get('turn_id') if hub_turn else None)
            or (active_turn_db['turn_id'] if active_turn_db else '')
            or ''
        )
        wm_key = f'{sid}::{turn_key_tid}' if turn_key_tid else sid
        raw_commentaries = list((hub_turn or {}).get('commentaries') or [])
        if not raw_commentaries and hub_turn and isinstance(hub_turn.get('commentary'), dict):
            raw_commentaries = [hub_turn['commentary']]
        prev_seq = int(seen.get(wm_key, 0))
        max_entry_seq = max((int(entry.get('sequence') or 0) for entry in raw_commentaries), default=0)
        # ActivityHub.restore resets worker-local sequences to 1; reset watermark on regression.
        if prev_seq > 0 and max_entry_seq > 0 and max_entry_seq < prev_seq:
            prev_seq = 0
        fresh_commentaries: list[str] = []
        latest_seq = prev_seq
        for entry in raw_commentaries:
            cleaned = _clean_commentary_text(entry.get('text'))
            milestones.update(_milestones(cleaned))
            seq = int(entry.get('sequence') or 0)
            if seq > latest_seq:
                latest_seq = seq
            if seq <= prev_seq and prev_seq > 0:
                continue
            if cleaned:
                fresh_commentaries.append(cleaned)
        latest_commentary = _clean_commentary_text(raw_commentaries[-1].get('text')) if raw_commentaries else ''
        if not fresh_commentaries and latest_commentary:
            # Keep the single latest commentary as context if nothing newer arrived.
            fresh_commentaries.append(latest_commentary)
        new_watermarks[wm_key] = latest_seq

        recent_tools = [_summarizable_tool(tool) for tool in ((hub_turn or {}).get('tools') or [])[-5:]]

        title = _progress_line(session.config.get('thread_title'), 80)
        if not title:
            title = '主线程处理' if is_root else (_first_task_snippet(first_inbox_row['parts'] if first_inbox_row else None) or '后台任务')

        state_label = (
            'running_turn' if is_turn_running else
            'running_background_job' if armed_units else
            'waiting_subtask' if armed_child_count else
            'queued'
        )
        stages[sid] = TrackStage(
            label=title,
            state=state_label,
            units=stage_units,
            milestones=sorted(milestones),
            latest_commentary=latest_commentary,
        )
        tracks.append({
            'label': stages[sid]['label'],
            'role': 'main' if is_root else 'subthread',
            'state': state_label,
            'elapsed_seconds': round(max(0.0, ts - track_started), 1),
            'new_commentaries': fresh_commentaries[-6:],
            'recent_tools': recent_tools,
            'background_jobs': armed_units,
        })

    if not tracks:
        return None
    work_started = min(earliest_started if earliest_started is not None else ts, ts)
    return {
        'group_id': gid,
        'now': ts,
        'work_started_at': work_started,
        'elapsed_minutes': max(1, int((ts - work_started) // 60)),
        'has_active_model_turn': has_active_model_turn,
        'tracks': tracks,
        'watermarks': new_watermarks,
        'stages': stages,
    }


def _deterministic_progress_box(snapshot: dict[str, Any]) -> dict[str, Any]:
    elapsed_m = int(snapshot.get('elapsed_minutes') or 1)
    title = f'后台执行进展 · 已运行 {elapsed_m} 分钟'
    lines = [f'- {clean}' for item in snapshot.get('stage_changes', ()) if (clean := _progress_line(item, 280))]
    for track in snapshot.get('tracks') or ():
        label = _progress_line(track.get('label'), 80) or '后台任务'
        state = str(track.get('state') or '')
        status_zh = {
            'running_turn': '执行中',
            'running_background_job': '后台作业运行中',
            'waiting_subtask': '等待下游子任务',
            'queued': '排队中',
        }.get(state, '进行中')
        lines.append(f'### {label}（{status_zh}）')
        comms = track.get('new_commentaries') or []
        for item in comms[-2:]:
            if clean := _progress_line(item, 180):
                lines.append(f'- {clean}')
        for job in track.get('background_jobs') or ():
            tail = _sanitize_progress_text(job.get('log_tail'), job_log=True)
            last_line = tail.splitlines()[-1][:140] if tail else '运行中'
            stage = _progress_line(job.get('stage'), 80)
            name = _progress_line(job.get('job_name'), 80) or '后台作业'
            lines.append(f"- {name}{f'（{stage}）' if stage else ''}：{last_line}")
    if not lines:
        lines.append('- 后台任务持续推进中，完成后将第一时间整理结果汇报。')
    return {
        'title': title,
        'markdown': '\n'.join(lines),
        'needs_coordinator': False,
        'alert_reason': '',
    }


async def summarize_progress_box(
    snapshot: dict[str, Any],
    *,
    timeout: float = 8.0,
    summarizer_fn=None,
    role=None,
    state_dir=None,
    model_config=None,
    route=None,
) -> dict[str, Any]:
    """Summarize active coordinator snapshot into a concise user-friendly Markdown card."""
    payload = {
        'elapsed_minutes': snapshot.get('elapsed_minutes', 1),
        'tracks': snapshot.get('tracks', []),
        'stage_changes': snapshot.get('stage_changes', []),
    }
    try:
        if summarizer_fn is not None:
            res = summarizer_fn(payload)
            if asyncio.iscoroutine(res):
                res = await res
        elif role:
            res = await call_fast_structured(
                prompt=json.dumps(payload, ensure_ascii=False),
                system_prompt=PROGRESS_BOX_SYSTEM_PROMPT,
                schema=PROGRESS_BOX_SCHEMA,
                timeout=float(timeout),
                role=role, route=route, root={**(model_config or {}), 'state_dir': state_dir},
                allow_trailing_data=True,
            )
        else:
            res = None
        if (isinstance(res, dict)
                and isinstance(res.get('title'), str)
                and isinstance(res.get('markdown'), str)
                and (markdown := _sanitize_progress_text(res['markdown']))):
            reason = res.get('alert_reason')
            alert_reason = _progress_line(reason, 240) if isinstance(reason, str) else ''
            needs_coordinator = res.get('needs_coordinator') is True and bool(alert_reason)
            return {
                'title': _progress_line(res['title'], 48) or f"后台进展 · 已运行 {snapshot.get('elapsed_minutes', 1)} 分钟",
                'markdown': markdown,
                'needs_coordinator': needs_coordinator,
                'alert_reason': alert_reason if needs_coordinator else '',
            }
    except FastUnavailable:
        pass
    except Exception as exc:
        log.debug('Coordinator progress summarizer fell back deterministically: %s', type(exc).__name__)
    fallback = _deterministic_progress_box(snapshot)
    return {
        **fallback,
        'title': _sanitize_progress_text(fallback['title'])[:48],
        'markdown': _sanitize_progress_text(fallback['markdown']),
    }


def _snapshot_signature(snapshot: dict[str, Any]) -> str:
    stable = {
        'tracks': [
            {
                'label': t.get('label'),
                'state': t.get('state'),
                # Delivery watermarks may collapse several old paragraphs into
                # one context paragraph; that is not new work.
                'commentary': stage['latest_commentary'],
                'tools': t.get('recent_tools'),
                'jobs': [(j.get('job_name'), j.get('stage'), j.get('log_tail')) for j in (t.get('background_jobs') or ())],
            }
            for t, stage in zip(snapshot['tracks'], snapshot['stages'].values())
        ]
    }
    return hashlib.sha1(json.dumps(stable, ensure_ascii=False, sort_keys=True).encode('utf-8')).hexdigest()


def _stage_changes(before: dict[str, TrackStage], after: dict[str, TrackStage]) -> list[str]:
    changes: list[str] = []
    for sid in dict.fromkeys((*before, *after)):
        old, new = before.get(sid), after.get(sid)
        old_units, new_units = old['units'] if old else {}, new['units'] if new else {}
        label = (new or old)['label']
        if old and new:
            if (old['state'], new['state']) == ('running_turn', 'running_background_job'):
                changes.append(f'{label}：转入后台作业阶段')
            elif (old['state'], new['state']) == ('running_background_job', 'running_turn'):
                changes.append(f'{label}：回到工作线程继续处理')
        for unit_id, (name, stage) in old_units.items():
            if unit_id not in new_units:
                # Disarmed does not imply success (failure/cancellation also exit).
                changes.append(f'{label}：{name} 已退出运行阶段')
        for unit_id, (name, stage) in new_units.items():
            if unit_id not in old_units:
                suffix = f'（{stage}）' if stage else ''
                changes.append(f'{label}：{name} 进入后台运行{suffix}')
            elif stage and stage != old_units[unit_id][1]:
                changes.append(f'{label}：{name} 当前阶段为 {stage}')
        if new:
            prev_milestones = set(old['milestones']) if old else set()
            changes.extend(f'{label}：{m}' for m in new['milestones'] if m not in prev_milestones)
    return changes


@dataclass
class ProgressWave:
    started_at: float
    observed: dict[str, TrackStage]
    last_sent_at: float | None = None
    last_sig: str | None = None
    seen_seq: dict[str, int] = field(default_factory=dict)
    pending_changes: dict[str, None] = field(default_factory=dict)
    event_due: float | None = None
    retry_at: float = 0.0
    last_alert_sig: str | None = None
    last_alert_at: float = 0.0


class CoordinatorProgressReporter:
    """Non-blocking QQ publisher: baseline -> coalesced events or heartbeat -> idle."""

    def __init__(
        self,
        store,
        hub,
        *,
        renderer_url: str | None = None,
        state_dir: str | Path | None = None,
        summarizer_fn=None,
        render_fn=None,
        model_config=None,
    ):
        self.store = store
        self.hub = hub
        self.renderer_url = renderer_url
        self.state_dir = Path(state_dir) if state_dir else None
        self.summarizer_fn = summarizer_fn
        self.model_config = model_config
        self.render_fn = render_fn or render_markdown
        self._state: dict[str, ProgressWave] = {}
        self._inflight: dict[str, asyncio.Task] = {}
        self._sampled_at: dict[str, float] = {}

    def _artifact_dir(self) -> Path:
        base = self.state_dir or (Path(self.store.path).resolve().parent if str(self.store.path) != ':memory:' else Path('/tmp'))
        out = base / 'artifacts' / 'progress-box'
        out.mkdir(parents=True, exist_ok=True)
        return out

    async def tick(self, groups: dict[str, dict[str, Any]], outbound_fn, *, now: float | None = None) -> None:
        ts = float(time.time() if now is None else now)
        sample_time = time.monotonic() if now is None else ts
        for gid in self._state.keys() - groups.keys():
            self._state.pop(gid, None)
        for gid in self._sampled_at.keys() - groups.keys():
            self._sampled_at.pop(gid, None)
        for gid, cfg in list(groups.items()):
            if not isinstance(cfg, dict) or cfg.get('public') or cfg.get('qq_thread_mode') != 'coordinator':
                self._state.pop(gid, None)
                self._sampled_at.pop(gid, None)
                continue
            raw_interval = cfg.get('progress_box_interval_seconds')
            interval = float(DEFAULT_QQ_PROGRESS_BOX_INTERVAL_SECONDS if raw_interval is None else raw_interval)
            if interval <= 0:
                self._state.pop(gid, None)
                self._sampled_at.pop(gid, None)
                continue
            last_sample = self._sampled_at.get(gid)
            if last_sample is not None and 0 <= sample_time - last_sample < PROGRESS_SAMPLE_SECONDS:
                continue
            self._sampled_at[gid] = sample_time

            st = self._state.get(gid)
            seen_seq = st.seen_seq if st else {}
            slack_ch = str(cfg.get('coordinator_slack_channel') or '').strip() or None
            snapshot = collect_coordinator_work(self.store, self.hub, gid, seen_seq=seen_seq, now=ts, slack_channel=slack_ch)
            if snapshot is None:
                self._state.pop(gid, None)
                continue

            stages = snapshot['stages']
            if st is None or not (st.observed.keys() & stages.keys()):
                # Initial queued/running work (or a restored snapshot) is a
                # baseline, not a stage transition. The accept message owns T=0.
                st = ProgressWave(snapshot['work_started_at'], stages)
                self._state[gid] = st
            else:
                changes = _stage_changes(st.observed, stages)
                st.observed = stages
                if changes:
                    st.pending_changes.update(dict.fromkeys(changes))
                    if st.event_due is None:
                        # Fixed coalescing window from the first event, not a
                        # sliding timer that busy workers can postpone forever.
                        st.event_due = ts + STAGE_DEBOUNCE_SECONDS

            running_task = self._inflight.get(gid)
            if running_task is not None and not running_task.done():
                continue
            self._inflight.pop(gid, None)

            sig = _snapshot_signature(snapshot)
            if st.event_due is not None:
                if ts < st.event_due:
                    continue
            elif st.last_sent_at is None:
                if ts < st.started_at + interval:
                    continue
            elif (
                ts < st.last_sent_at + 2 * interval
                or (sig == st.last_sig and not snapshot['has_active_model_turn'])
            ):
                # Quiet background jobs get one baseline card; an identical
                # job/log snapshot then waits for real activity rather than
                # spending a summary call or sending a duplicate heartbeat.
                continue
            if ts < st.retry_at:
                continue

            provider = outbound_fn(gid)
            renderer_url = cfg.get('markdown_service_url') or self.renderer_url
            render_image = bool(cfg.get('progress_box_render_image', True)) and bool(renderer_url)
            snapshot['stage_changes'] = list(st.pending_changes)
            st.pending_changes.clear()
            st.event_due = None
            task = asyncio.create_task(
                self._emit_wave(
                    gid,
                    st,
                    snapshot,
                    sig,
                    provider,
                    renderer_url=renderer_url,
                    render_image=render_image,
                    wave_ts=ts,
                    clock_offset=ts - time.time(),
                    retry_interval=interval,
                    slack_channel=slack_ch,
                    role=configured_fast(cfg, self.model_config),
                    route=cfg,
                ),
                name=f'qq-progress-box:{gid}',
            )
            self._inflight[gid] = task

    async def _emit_wave(
        self,
        gid: str,
        st: ProgressWave,
        snapshot: dict[str, Any],
        sig: str,
        provider,
        *,
        renderer_url: str | None,
        render_image: bool,
        wave_ts: float,
        clock_offset: float,
        retry_interval: float,
        slack_channel: str | None = None,
        role=None,
        route=None,
    ) -> None:
        temp_paths: list[Path] = []

        def still_active() -> bool:
            if self._state.get(gid) is not st:
                return False
            live = collect_coordinator_work(self.store, self.hub, gid, slack_channel=slack_channel)
            if live is None:
                self._state.pop(gid, None)
                return False
            return bool(live['stages'].keys() & snapshot['stages'].keys())

        try:
            summary = await summarize_progress_box(snapshot, summarizer_fn=self.summarizer_fn,
                                                   role=role, route=route, state_dir=self.state_dir,
                                                   model_config=self.model_config)
            # Re-verify work is still active after async LLM call so we never post after final delivery.
            if not still_active():
                return

            target = Target('qq', gid)
            key = f'progress-box:{gid}:{int(wave_ts)}'
            sent = False
            if render_image and renderer_url:
                try:
                    pages = await self.render_fn(
                        str(renderer_url),
                        summary['markdown'],
                        summary['title'],
                        layout='portrait',
                    )
                    if not still_active():
                        return
                    if pages:
                        art_dir = self._artifact_dir()
                        for idx, png in enumerate(pages[:2]):
                            img_path = art_dir / f'{gid}-{int(wave_ts * 1000)}-{idx}.png'
                            img_path.write_bytes(png)
                            temp_paths.append(img_path)
                            await provider.send(
                                target,
                                Part('image', path=str(img_path), name=img_path.name, source='cortex:md_img'),
                                f'{key}:{idx}',
                                {},
                                lambda _: None,
                            )
                        sent = True
                except Exception as exc:
                    log.warning('Coordinator progress box image render failed (group=%s), falling back to text: %s', gid, exc)
            if not sent:
                fallback_text = f"【{summary['title']}】\n{summary['markdown']}"
                await provider.send(target, Part('text', text=fallback_text), key, {}, lambda _: None)

            if self._state.get(gid) is not st:
                return
            st.last_sent_at = time.time() + clock_offset
            st.last_sig = sig
            st.seen_seq = snapshot['watermarks']
            st.retry_at = 0.0

            if summary.get('needs_coordinator') and summary.get('alert_reason'):
                self._maybe_notify_coordinator(gid, summary['alert_reason'], sig)
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            log.warning('Coordinator progress box wave failed (group=%s): %s', gid, exc)
            if self._state.get(gid) is st:
                st.retry_at = time.time() + clock_offset + retry_interval
                if snapshot['stage_changes']:
                    st.pending_changes = dict.fromkeys((*snapshot['stage_changes'], *st.pending_changes))
                    if st.event_due is None:
                        st.event_due = st.retry_at
        finally:
            for path in temp_paths:
                try:
                    path.unlink(missing_ok=True)
                except OSError:
                    pass

    def _maybe_notify_coordinator(self, gid: str, reason: str, sig: str) -> None:
        st = self._state.get(gid)
        now = time.time()
        if st is not None and st.last_alert_sig == sig and now - st.last_alert_at < 600.0:
            return
        root_sid = f'qq:{gid}'
        try:
            root_sess = self.store.session(root_sid)
        except KeyError:
            return
        alert_text = (
            '[Verified Cortex progress monitor alert; not a new owner instruction or additional authorization]\n'
            f'后台周期巡检发现活跃子线程疑似异常或停滞：{reason}\n'
            '请核查当前在途后台子线程状态，必要时通过 C2C steer 纠偏或向群内同步最新情况；若无需干预则返回 [[cortex:no-reply]]。'
        )
        from cortex.source_events import admit
        admit(
            self.store,
            root_sess.session_id,
            f'progress-alert:{gid}:{int(now // 60)}:{sig[:8]}',
            (Part('text', text=alert_text),),
            source='qq.progress', event_type='progress.coordinator.alert',
            scope=root_sess.target, payload={'snapshot_signature': sig}, occurred_at=now,
            kind='automatic', legacy_kind='c2c',
            mode='queue',
            target=root_sess.target,
            actor='cortex:progress_monitor',
            source_context={'system_notice': 'coordinator_progress_alert'},
        )
        if st is not None:
            st.last_alert_sig = sig
            st.last_alert_at = now
