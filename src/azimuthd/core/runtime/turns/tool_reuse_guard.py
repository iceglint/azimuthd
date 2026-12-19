"""In-thread observation and pre-delivery gate for workspace tool reuse necessity.

Implements the three-step in-thread constraint:
  1. Scoped detection of substantive ad-hoc inline/temp glue scripts (ignoring existing bin/tools & routine CLIs);
  2. Zero-extra-turn mid-turn nudge when supported by the live backend (Codex inject_items / DSH PostToolUse bridge);
  3. Synchronous pre-stage gate in turn_pipeline for non-AGY backends:
     - Pass immediately when <workspace>/bin/* was created/updated in this turn;
     - Pass (after stripping marker) on a specific, objective first-time `verdict="one-off"`;
     - Falsify `one-off` automatically on 2nd occurrence of the same normalized target in the workspace;
     - Otherwise run at most 1 warm-session continuation preserving the original draft reply.
     - AGY stages the original reply and only records an audit candidate for offline reuse.

All diagnostic/fingerprint records live inside the existing bounded Journal
(`operational-audit.sqlite3`: 50k rows / 16 MiB / 30d TTL) — 0 new databases or tables.
"""
from __future__ import annotations

import asyncio

from contextlib import closing
from dataclasses import replace
import json
import logging
from pathlib import Path
import re
import sqlite3
import time
from typing import Any

from azimuthd.core.edge.ports.contracts import Part, TurnResult

log = logging.getLogger(__name__)

AUDIT_KIND = 'tool_reuse.check'
REUSE_CHECK_RE = re.compile(
    r'(?m)^[ \t]*`?\[\[cortex:reuse-check\b((?:(?!\]\])[\s\S])*)\]\]`?[ \t]*$'
    r'|(?<!`)\[\[cortex:reuse-check\b((?:(?!\]\])[\s\S])*)\]\](?!`)',
    re.IGNORECASE,
)
ATTR_RE = re.compile(
    r'([a-zA-Z_][a-zA-Z0-9_-]*)\s*=\s*(?:"([^"]*)"|\'([^\']*)\'|“([^”]*)”|‘([^’]*)’|([^\s"\'“”‘’]+))'
)
KEEP_DRAFT_RE = re.compile(
    r'(?m)^[ \t]*`?\[\[cortex:keep-draft\]\]`?[ \t]*$|(?<!`)\[\[cortex:keep-draft\]\](?!`)',
    re.IGNORECASE,
)
APPEND_NOTE_RE = re.compile(
    r'(?m)^[ \t]*`?\[\[cortex:append-note\]\]`?[ \t]*$|(?<!`)\[\[cortex:append-note\]\](?!`)',
    re.IGNORECASE,
)

GENERIC_INVALID_TARGETS = frozenset({
    '', 'none', 'null', 'tmp', 'temp', 'test', 'script', 'command', 'bash', 'python',
    'one-off', 'oneoff', 'adhoc', 'ad-hoc', 'task', 'turn', '临时', '脚本', '一次性', '测试',
})

ROUTINE_PREFIXES = (
    'rg ', 'rg\t', 'grep ', 'ls', 'pwd', 'cat ', 'head ', 'tail ', 'sed -n', 'wc ', 'stat ', 'find ',
    'git status', 'git diff', 'git log', 'git show', 'git branch', 'git worktree', 'git rev-parse',
    'pytest', 'python -m pytest', 'python3 -m pytest',
    'python -m py_compile', 'python3 -m py_compile', 'bash -n ',
    'python -m azimuthd.core.host.lifecycle.cli', 'python3 -m azimuthd.core.host.lifecycle.cli',
    'systemctl status', 'systemctl show', 'journalctl ',
)

INLINE_SCRIPT_RE = re.compile(
    r'(?:^|[;&|()\s])(?:/[\w./-]+/)?(?:python3?|node|ruby|perl)\s+(?:-[A-Za-z]*c\b|-e\b|-\s*<<|<<)',
    re.MULTILINE,
)
TMP_SCRIPT_RE = re.compile(
    r'(?:(?:python3?|bash|sh)\s+["\']?/tmp/[\w.-]+\.(?:py|sh|mjs|js)\b|(?<![\w/])/tmp/[\w.-]+\.(?:py|sh)\b)',
)
GLUE_SIGNAL_RE = re.compile(
    r'\b(?:urllib|httpx|requests|aiohttp|socket|sqlite3|subprocess|paramiko|websocket|'
    r'ssh|scp|rsync|docker|kubectl|curl|feishu|lark|qqbot|didi|amap|bilibili|sync)\b',
    re.IGNORECASE,
)


def snapshot_workspace_bin(workspace: str | Path | None) -> dict[str, tuple[int, int]]:
    """Return {filename: (mtime_ns, size)} for candidate scripts in <workspace>/bin."""
    if not workspace:
        return {}
    bin_dir = Path(workspace) / 'bin'
    if not bin_dir.is_dir():
        return {}
    snap: dict[str, tuple[int, int]] = {}
    try:
        for entry in bin_dir.iterdir():
            if entry.name.startswith('.') or entry.name.lower() == 'readme.md':
                continue
            if entry.is_file():
                st = entry.stat()
                snap[entry.name] = (st.st_mtime_ns, st.st_size)
    except OSError:
        return {}
    return snap


def diff_workspace_bin(
    before: dict[str, tuple[int, int]],
    after: dict[str, tuple[int, int]],
) -> list[str]:
    """Return sorted script names created or modified in <workspace>/bin during the turn."""
    changed: list[str] = []
    for name, meta in after.items():
        if before.get(name) != meta:
            changed.append(name)
    return sorted(changed)


def is_adhoc_glue_command(command: str | None, workspace: str | Path | None = None) -> bool:
    """Detect substantive ad-hoc inline/temp glue scripts while ignoring existing bin/tools & routine CLIs."""
    if not command or not isinstance(command, str):
        return False
    cmd = command.strip()
    if len(cmd) < 20:
        return False

    first_line = cmd.splitlines()[0].strip()
    if any(first_line == p.strip() or first_line.startswith(p) for p in ROUTINE_PREFIXES):
        if '<<' not in cmd and ' -c ' not in cmd and '/tmp/' not in cmd:
            return False

    # Direct invocation of existing shared tools or workspace bin scripts is tool REUSE, not ad-hoc glue
    from azimuthd.core.edge.ports.paths import resolve_shared_tools_dir, setting
    routine = setting('CORTEX_ROUTINE_READONLY_COMMANDS', ())
    if isinstance(routine, str):
        routine = routine.split(',')
    if any(prefix and (cmd == prefix or cmd.startswith(prefix + ' ')) for prefix in routine):
        return False
    tools = resolve_shared_tools_dir()
    if tools and str(tools) + '/' in cmd and '<<' not in cmd and 'python3 -c' not in cmd:
        return False
    if workspace:
        ws_bin = str((Path(workspace) / 'bin').resolve())
        ws_raw_bin = str(Path(workspace) / 'bin')
        if (cmd.startswith(ws_bin + '/') or cmd.startswith(ws_raw_bin + '/') or cmd.startswith('./bin/') or cmd.startswith('bin/')):
            if '<<' not in cmd and 'cat >' not in cmd and 'tee ' not in cmd:
                return False
        # Commands explicitly writing/chmodding <workspace>/bin/* are solidifying a tool
        if (ws_bin in cmd or ws_raw_bin in cmd or 'bin/' in cmd) and ('chmod +x' in cmd or '# 用途' in cmd):
            return False

    if TMP_SCRIPT_RE.search(cmd):
        return True

    if INLINE_SCRIPT_RE.search(cmd):
        if len(cmd) >= 140 or GLUE_SIGNAL_RE.search(cmd):
            return True
        return False

    # Direct sqlite3 CLI or multi-stage ssh+rsync glue
    if re.search(r'(?:^|[;&|\s])sqlite3\s+\S+', cmd):
        return True
    if len(cmd) >= 120 and ('rsync ' in cmd or ('ssh ' in cmd and ('python' in cmd or 'docker' in cmd or '&&' in cmd))):
        return True

    return False


def normalize_target_key(raw_target: str) -> str:
    s = (raw_target or '').strip().casefold()
    s = re.sub(r'[\s_/\\:.,;|]+', '-', s)
    s = re.sub(r'[^a-z0-9\u4e00-\u9fff-]+', '', s)
    s = re.sub(r'-{2,}', '-', s).strip('-')
    return s[:80]


def parse_reuse_markers(text: str) -> list[dict[str, str]]:
    markers: list[dict[str, str]] = []
    if not text:
        return markers
    for m in REUSE_CHECK_RE.finditer(text):
        attr_blob = m.group(1) if m.group(1) is not None else (m.group(2) or '')
        attrs: dict[str, str] = {}
        for am in ATTR_RE.finditer(attr_blob):
            k = am.group(1).lower()
            v = next((g for g in am.groups()[1:] if g is not None), '')
            attrs[k] = v.strip()
        markers.append(attrs)
    return markers


def strip_inline_reuse_markers(text: str) -> str:
    """Remove internal [[cortex:reuse-check ...]], [[cortex:keep-draft]], [[cortex:append-note]] markers."""
    if not text:
        return ''
    cleaned = REUSE_CHECK_RE.sub('', text)
    cleaned = KEEP_DRAFT_RE.sub('', cleaned)
    cleaned = APPEND_NOTE_RE.sub('', cleaned)
    return cleaned


def strip_reuse_markers(result: TurnResult) -> tuple[TurnResult, list[dict[str, str]]]:
    """Strip internal [[cortex:reuse-check ...]], [[cortex:keep-draft]], [[cortex:append-note]] from TurnResult."""
    collected: list[dict[str, str]] = []
    if not result.parts:
        return result, collected
    new_parts: list[Part] = []
    changed = False
    for part in result.parts:
        if part.kind not in ('text', 'markdown') or not part.text:
            new_parts.append(part)
            continue
        found = parse_reuse_markers(part.text)
        if found:
            collected.extend(found)
        cleaned = strip_inline_reuse_markers(part.text)
        if cleaned != part.text:
            cleaned = re.sub(r'\n{3,}', '\n\n', cleaned).strip()
            changed = True
        if cleaned:
            new_parts.append(replace(part, text=cleaned))
    if not changed:
        return result, collected
    if not new_parts:
        # Never turn a non-empty reply into empty parts if user-visible text existed
        fallback_txt = '已完成处理。'
        new_parts.append(Part('markdown', text=fallback_txt))
    return replace(result, parts=tuple(new_parts)), collected


def audit_db_for_store(store_path: str | Path | None) -> Path | None:
    if not store_path:
        return None
    p = Path(store_path)
    if str(p) == ':memory:':
        return None
    return p.resolve().with_name('operational-audit.sqlite3')


def find_prior_one_off(
    audit_path: Path | None,
    *,
    workspace: str | Path | None,
    target_slug: str,
    current_turn_id: str,
    max_age_seconds: float = 30 * 86400,
    now: float | None = None,
) -> dict[str, Any] | None:
    """Check if `(workspace, target_slug)` was already claimed `one-off` in an earlier turn."""
    if not audit_path or not audit_path.is_file() or not workspace or not target_slug:
        return None
    ws_key = str(Path(workspace).resolve())
    cutoff = (time.time() if now is None else float(now)) - max_age_seconds
    target_tokens = {tok for tok in target_slug.split('-') if len(tok) >= 2}
    try:
        conn = sqlite3.connect(audit_path.resolve().as_uri() + '?mode=ro', uri=True, timeout=0.4)
        conn.row_factory = sqlite3.Row
        with closing(conn) as db:
            db.execute('PRAGMA query_only=ON')
            rows = db.execute(
                """SELECT turn_id, session_id, at, payload
                   FROM events
                   WHERE kind = ? AND at >= ?
                   ORDER BY id DESC
                   LIMIT 400""",
                (AUDIT_KIND, cutoff),
            ).fetchall()
            for r in rows:
                if str(r['turn_id'] or '') == str(current_turn_id):
                    continue
                try:
                    pl = json.loads(r['payload'] or '{}')
                except (ValueError, TypeError):
                    continue
                if pl.get('workspace') != ws_key or pl.get('verdict') != 'one-off':
                    continue
                prev_slug = str(pl.get('target_slug') or '')
                if not prev_slug:
                    continue
                if prev_slug == target_slug:
                    return {'turn_id': r['turn_id'], 'session_id': r['session_id'], 'at': r['at'], **pl}
                prev_tokens = {tok for tok in prev_slug.split('-') if len(tok) >= 2}
                if len(target_tokens) >= 2 and len(prev_tokens) >= 2:
                    overlap = len(target_tokens & prev_tokens) / max(1, min(len(target_tokens), len(prev_tokens)))
                    if overlap >= 0.75:
                        return {'turn_id': r['turn_id'], 'session_id': r['session_id'], 'at': r['at'], **pl}
    except Exception as exc:
        log.debug('prior one-off lookup skipped: %s', exc)
    return None


def record_reuse_audit(
    audit_path: Path | None,
    *,
    session_id: str,
    turn_id: str,
    workspace: str | Path | None,
    outcome: str,
    verdict: str = '',
    target: str = '',
    target_slug: str = '',
    reason: str = '',
    bin_files: list[str] | None = None,
) -> None:
    """Append compact <400B record into existing bounded operational-audit.sqlite3."""
    if not audit_path:
        return
    try:
        from azimuthd.tools.inspection.operational_audit import Journal
        ws_key = str(Path(workspace).resolve()) if workspace else ''
        journal = Journal(audit_path)
        try:
            journal.append(
                AUDIT_KIND,
                {
                    'session_id': session_id,
                    'turn_id': turn_id,
                    'workspace': ws_key[:240],
                    'outcome': outcome[:40],
                    'verdict': verdict[:24],
                    'target': target[:80],
                    'target_slug': target_slug[:80],
                    'reason': reason[:160],
                    'bin_files': (bin_files or [])[:6],
                },
            )
        finally:
            journal.close()
    except Exception as exc:
        log.debug('tool_reuse audit write skipped: %s', exc)


_pending_audits: set[asyncio.Task] = set()


def _record_agy_reuse(audit_path: Path, *, markers: list[dict[str, str]],
                      bin_files: list[str], **identity: Any) -> None:
    if bin_files:
        record_reuse_audit(audit_path, **identity, outcome='solidified_in_turn',
                           verdict='solidified', bin_files=bin_files)
        return
    for marker in markers:
        valid, target, slug, reason = validate_one_off_marker(marker)
        if not valid:
            continue
        prior = find_prior_one_off(audit_path, workspace=identity['workspace'], target_slug=slug,
                                   current_turn_id=identity['turn_id'])
        if prior is not None:
            record_reuse_audit(audit_path, **identity, outcome='agy_reuse_candidate',
                               verdict='audit-only', target=target, target_slug=slug,
                               reason='repeated_one_off')
        else:
            record_reuse_audit(audit_path, **identity, outcome='accepted_one_off', verdict='one-off',
                               target=target, target_slug=slug, reason=reason)
        return
    record_reuse_audit(audit_path, **identity, outcome='agy_reuse_candidate', verdict='audit-only')


def defer_agy_reuse_audit(audit_path: Path | None, **fields: Any) -> None:
    """Run the bounded journal lookup and append off the reply path, without a model wakeup."""
    if audit_path is not None:
        task = asyncio.create_task(asyncio.to_thread(_record_agy_reuse, audit_path, **fields))
        _pending_audits.add(task)
        task.add_done_callback(_pending_audits.discard)


def validate_one_off_marker(marker: dict[str, str]) -> tuple[bool, str, str, str]:
    """Validate objective `verdict="one-off"` marker; returns (ok, target, target_slug, reason)."""
    verdict = (marker.get('verdict') or '').strip().lower()
    target = (marker.get('target') or '').strip()
    reason = (marker.get('reason') or '').strip()
    slug = normalize_target_key(target)
    if verdict != 'one-off':
        return False, target, slug, reason
    if not slug or slug in GENERIC_INVALID_TARGETS or len(slug) < 2:
        return False, target, slug, reason
    if len(reason) < 6:
        return False, target, slug, reason
    return True, target, slug, reason


_SILENT_REUSE = (
    '静默模式：正常完成工具沉淀；面向用户只呈现业务结果，不提及脚本、路径、命令或沉淀过程。 '
    'Silent mode: finish saving the tool, but present only the task result; omit internal scripts, paths, commands, and the reuse process.'
)


def build_midturn_nudge(workspace: str | Path | None, *, announce_in_reply: bool = True) -> str:
    bin_dir = f'{Path(workspace) / "bin"}' if workspace else '<workspace>/bin'
    silent_tail = (
        _SILENT_REUSE
        if not announce_in_reply
        else ''
    )
    return (
        f'[Cortex 线程内工具复用提醒] 检测到本轮执行了内联/临时胶水脚本。'
        f'若该动作针对本工作区持续存在的服务/仓库/数据源且可参数化，结束本轮前请提取固化至 `{bin_dir}/<tool>`'
        f'（含 `# 用途：...`、`chmod +x` 及最小验证）；{silent_tail}'
        f'仅当目标对象随本轮即销毁且无法参数化时，在最终回复末尾附 '
        f'`[[cortex:reuse-check target="<具体对象>" verdict="one-off" reason="<客观原因>"]]`（系统投递前自动剥离）。'
    )


def build_reuse_gate_prompt(
    workspace: str | Path | None,
    adhoc_commands: list[str],
    *,
    falsified_prior: dict[str, Any] | None = None,
    announce_in_reply: bool = True,
) -> str:
    bin_dir = f'{Path(workspace) / "bin"}' if workspace else '<workspace>/bin'
    cmd_preview = '\n'.join(f'  - `{c.splitlines()[0][:110]}`' for c in adhoc_commands[:3])
    if falsified_prior:
        prior_target = falsified_prior.get('target') or falsified_prior.get('target_slug') or ''
        if not announce_in_reply:
            return (
                f'[Cortex 工具复用门控 — 二次出现证伪 `one-off`]\n'
                f'本轮执行了临时胶水脚本：\n{cmd_preview}\n'
                f'审计记录显示当前工作区此前已将同类目标 `{prior_target}` 标记为 `one-off`（turn `{falsified_prior.get("turn_id", "")}`），'
                f'本轮再次出现证明该需求并非一次性。\n'
                f'你刚才的完整答复草稿已由系统安全暂存，无需重写原答复！请立即执行：\n'
                f'1. 将本轮可复用逻辑提取为参数化可执行脚本写入 `{bin_dir}/<kebab-name>`（首部含 shebang 与 `# 用途：一句话说明`，`chmod +x`，并运行 `--help` 或只读最小校验，严禁硬编码临时密码/Token）；若 `{bin_dir}/README.md` 存在则补一行说明。\n'
                f'2. {_SILENT_REUSE} 完成后仅输出以下一行（静默保留原答复）：\n'
                f'[[cortex:keep-draft]]'
            )
        return (
            f'[Cortex 工具复用门控 — 二次出现证伪 `one-off`]\n'
            f'本轮执行了临时胶水脚本：\n{cmd_preview}\n'
            f'审计记录显示当前工作区此前已将同类目标 `{prior_target}` 标记为 `one-off`（turn `{falsified_prior.get("turn_id", "")}`），'
            f'本轮再次出现证明该需求并非一次性。\n'
            f'你刚才的完整答复草稿已由系统安全暂存，无需重写原答复！请立即执行：\n'
            f'1. 将本轮可复用逻辑提取为参数化可执行脚本写入 `{bin_dir}/<kebab-name>`（首部含 shebang 与 `# 用途：一句话说明`，`chmod +x`，并运行 `--help` 或只读最小校验，严禁硬编码临时密码/Token）；若 `{bin_dir}/README.md` 存在则补一行说明。\n'
            f'2. 完成后仅输出以下两行（系统会自动拼接到原答复末尾）：\n'
            f'[[cortex:append-note]]\n'
            f'已将本次可复用操作沉淀至 `{bin_dir}/<kebab-name>`（用法：`<简短命令>`）。'
        )
    if not announce_in_reply:
        return (
            f'[Cortex 工具复用必要性核验门控]\n'
            f'本轮执行了内联/临时胶水脚本，但既未更新 `{bin_dir}/`，也未给出有效的复用必要性观察标记：\n{cmd_preview}\n'
            f'你刚才的完整答复草稿已由系统安全暂存，切勿重新输出整篇答复！请按客观标准二选一处理：\n'
            f'- **情况 A（目标服务/库/远端环境在后续会话仍存在，且操作可参数化）**：立即提取脚本写入 `{bin_dir}/<kebab-name>`'
            f'（含 shebang、`# 用途：一句话说明`、`chmod +x` 及 `--help`/最小验证，不写死密钥）。{_SILENT_REUSE} 完成后仅回复以下一行（静默保留原答复）：\n'
            f'  [[cortex:keep-draft]]\n'
            f'- **情况 B（目标对象随本轮即销毁、无固定外部契约且确实无法参数化）**：不调任何工具，仅回复以下两行：\n'
            f'  [[cortex:keep-draft]]\n'
            f'  [[cortex:reuse-check target="<具体对象标识>" verdict="one-off" reason="<客观一次性依据>"]] '
        )
    return (
        f'[Cortex 工具复用必要性核验门控]\n'
        f'本轮执行了内联/临时胶水脚本，但既未更新 `{bin_dir}/`，也未给出有效的复用必要性观察标记：\n{cmd_preview}\n'
        f'你刚才的完整答复草稿已由系统安全暂存，切勿重新输出整篇答复！请按客观标准二选一处理：\n'
        f'- **情况 A（目标服务/库/远端环境在后续会话仍存在，且操作可参数化）**：立即提取脚本写入 `{bin_dir}/<kebab-name>`'
        f'（含 shebang、`# 用途：一句话说明`、`chmod +x` 及 `--help`/最小验证，不写死密钥），然后仅回复：\n'
        f'  [[cortex:append-note]]\n'
        f'  已将本次操作沉淀为可复用工具：`{bin_dir}/<kebab-name>`（用法：`<简短命令>`）。\n'
        f'- **情况 B（目标对象随本轮即销毁、无固定外部契约且确实无法参数化）**：不调任何工具，仅回复以下两行：\n'
        f'  [[cortex:keep-draft]]\n'
        f'  [[cortex:reuse-check target="<具体对象标识>" verdict="one-off" reason="<客观一次性依据>"]] '
    )


def merge_gate_continuation(
    original: TurnResult,
    followup: TurnResult,
    *,
    solidified_bins: list[str] | None = None,
    workspace: str | Path | None = None,
    announce_in_reply: bool = True,
) -> tuple[TurnResult, list[dict[str, str]]]:
    """Merge warm-gate response into `original` without losing the original user-facing draft."""
    orig_clean, orig_markers = strip_reuse_markers(original)
    raw_follow_text = '\n\n'.join(p.text for p in followup.parts if p.kind in ('text', 'markdown') and p.text)
    follow_markers = parse_reuse_markers(raw_follow_text)
    if not announce_in_reply:
        # The gate can write/audit a tool without revealing its output, paths,
        # or generated diffs in the user-facing business response.
        return replace(orig_clean, native_session_id=followup.native_session_id or orig_clean.native_session_id), orig_markers + follow_markers

    has_keep = bool(KEEP_DRAFT_RE.search(raw_follow_text))
    has_append = bool(APPEND_NOTE_RE.search(raw_follow_text))

    follow_clean, _ = strip_reuse_markers(followup)
    clean_note = '\n\n'.join(p.text for p in follow_clean.parts if p.kind in ('text', 'markdown') and p.text).strip()
    diff_parts = [p for p in followup.parts if p.kind == 'diff']
    orig_diffs = [p for p in orig_clean.parts if p.kind == 'diff']
    orig_text_parts = [p for p in orig_clean.parts if p.kind in ('text', 'markdown') and p.text]
    other_orig_parts = [p for p in orig_clean.parts if p.kind not in ('text', 'markdown', 'diff')]

    base_text = '\n\n'.join(p.text for p in orig_text_parts).strip()
    part_kind = orig_text_parts[0].kind if orig_text_parts else 'markdown'

    if has_keep or followup.disposition == 'no_reply' or not clean_note:
        if solidified_bins and workspace and base_text:
            bins_str = '、'.join(f'`{Path(workspace) / "bin" / b}`' for b in solidified_bins)
            merged_text = f'{base_text}\n\n已沉淀可复用工具：{bins_str}'
        else:
            merged_text = base_text
    elif has_append or (base_text and len(clean_note) < max(260, int(len(base_text) * 0.6))):
        merged_text = f'{base_text}\n\n{clean_note}' if base_text else clean_note
    else:
        merged_text = clean_note or base_text

    final_parts: list[Part] = []
    if merged_text:
        final_parts.append(Part(part_kind, text=merged_text))
    final_parts.extend(other_orig_parts)
    final_parts.extend(orig_diffs)
    final_parts.extend(diff_parts)
    merged = replace(
        orig_clean,
        parts=tuple(final_parts),
        native_session_id=followup.native_session_id or orig_clean.native_session_id,
    )
    return merged, orig_markers + follow_markers
