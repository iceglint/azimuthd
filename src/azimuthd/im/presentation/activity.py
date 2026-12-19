"""Shared, transient projection of activity snapshots to display-safe views."""

from __future__ import annotations

from dataclasses import dataclass
import re
import time
from typing import Any

from azimuthd.im.presentation.disclosure import Disclosure, resolve_disclosure


_SENSITIVE_SESSION_RE = re.compile(
    r'\b(?:qq:\d+(?::[^\s`"\'）),;]+)?|slack:[A-Z0-9:._-]+'
    r'|(?:(?:session|turn|task|run|job|lease|call|delivery|item)_id\s*[:=：]\s*)?'
    r'(?:c2c|sched|session|sess|turn|run|job|task|lease|call|delivery|item)[-_][0-9a-z_-]{4,}'
    r'|[0-9a-f]{8}(?:-[0-9a-f]{4}){3}-[0-9a-f]{12}|[0-9a-f]{24,})\b'
    r'|(?<![A-Za-z0-9_])(?-i:(?=[A-Z0-9]{9,}\b)(?=[A-Z0-9]*\d)[UTCGDWAB][A-Z0-9]{8,})',
    re.I | re.ASCII,
)
_SENSITIVE_PATH_RE = re.compile(
    r'''(?:https?://|file://|asset://)(?:\[(?:已脱敏|后台子任务)\]|[A-Za-z0-9._~:/?#\[\]@!$&*+=%-])+'''
    r'''|\[::1\](?::\d{1,5})?(?:/[A-Za-z0-9._~:/?#\[\]@!$&*+=%-]*)?'''
    r'''|(?<![\w.])(?:localhost|127(?:\.\d{1,3}){3}|0\.0\.0\.0|10(?:\.\d{1,3}){3}|192\.168(?:\.\d{1,3}){2}|172\.(?:1[6-9]|2\d|3[01])(?:\.\d{1,3}){2})(?::\d{1,5})?(?:/[A-Za-z0-9._~:/?#\[\]@!$&*+=%-]*)?(?![\w.])'''
    r'''|(?<![\w.])(?:[A-Za-z0-9-]+\.)+[A-Za-z]{2,}:\d{2,5}(?:/[A-Za-z0-9._~:/?#\[\]@!$&*+=%-]*)?(?![\w.])'''
    r'''|(?P<quote>["'])(?:[A-Za-z]:[\\/]|\\\\|[.~]{1,2}/|/)[^"'\n]+(?P=quote)'''
    r'''|(?<![\w/])(?:[A-Za-z]:[\\/]|\\\\|[.~]{1,2}/|/)[A-Za-z0-9._~+@%=-][A-Za-z0-9._~:/+@%=-]*'''
    r'''|(?<![\w/])(?![0-9]+/[0-9]+(?:\s|[，。）；]|$))(?:[A-Za-z0-9_.-]+/)+[A-Za-z0-9_.-]+''',
    re.ASCII,
)
_SENSITIVE_TOKEN_RE = re.compile(
    r'''(?:sk-[A-Za-z0-9_-]{12,}|(?:gh[pousr]_|github_pat_|xox[baprs]-|xapp-)[A-Za-z0-9_-]+'''
    r'''|(?:AKIA|ASIA)[0-9A-Z]{16}|AIza[0-9A-Za-z_-]{35}'''
    r'''|Bearer\s+[A-Za-z0-9._~+/-]+=*|eyJ[\w-]+\.[\w-]+\.[\w-]+'''
    r'''|(?:X-(?:Azimuth|Cortex)-[\w-]+|[\w-]*(?:token|password|passwd|pwd|secret|credential|signature|api[_-]?key|access[_-]?key|private[_-]?key|secret[_-]?key|client[_-]?key|signing[_-]?key|session[_-]?key|auth[_-]?key)[\w-]*|\b(?:key|sig|auth))["']?\s*[:=：]\s*(?:"[^"]*"|'[^']*'|[^\s,，；;。、）)]+))''',
    re.I | re.ASCII,
)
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
_SQL_RE = re.compile(
    r'\b(?:select\b.*\bfrom|select\s+(?:[\d*]|count\s*\()|with\s+\w+\s+as\s*\('
    r'|(?:delete\s+from|insert\s+(?:or\s+\w+\s+)?into|drop\s+(?:table|index|view|trigger)|alter\s+table)\b'
    r'|update\b.*\bset|pragma\s+[\w.]+)', re.I | re.ASCII)
_SQL_START_RE = re.compile(
    r'^\s*(?:with\s+\w+\s+as\s*\('
    r'|select\s+(?:distinct\s+|all\s+)?(?:\*|count\s*\(|[\w.*`"\[\]]+\s*,|[\w.*`"\[\]]+\s+from\b)'
    r'|(?:insert\s+(?:or\s+\w+\s+)?into|delete\s+from|update\s+[\w.`"\[\]]+\s+set'
    r'|create\s+(?:temp(?:orary)?\s+)?(?:unique\s+)?(?:table|index|view|trigger)'
    r'|alter\s+table|drop\s+(?:table|index|view|trigger)|pragma\s+[\w.]+)\b)',
    re.I | re.ASCII,
)
_SQL_IDENTIFIER = (
    r'(?:[A-Za-z_][A-Za-z0-9_$]*|"(?:[^"]|"")*"'
    r'|`(?:[^`]|``)*`|\[[^\]]+\])'
)
_SQL_UPDATE_HEAD_RE = re.compile(
    rf'^\s*update\s+(?:or\s+(?:abort|fail|ignore|replace|rollback)\s+)?'
    rf'{_SQL_IDENTIFIER}(?:\s*\.\s*{_SQL_IDENTIFIER})?\s*$',
    re.I | re.ASCII,
)
_SQL_SET_ASSIGNMENT_RE = re.compile(
    rf'^\s*set\s+(?:{_SQL_IDENTIFIER}|\(\s*{_SQL_IDENTIFIER}'
    rf'(?:\s*,\s*{_SQL_IDENTIFIER})*\s*\))\s*=',
    re.I | re.ASCII,
)
_SQL_SELECT_HEAD_RE = re.compile(r'^\s*select\s+[\w.*`"\[\](\s,]+$', re.I | re.ASCII)
_SQL_CLAUSE_START_RE = re.compile(
    r'^\s*(?:from|(?:left|right|inner|outer|cross|natural)?\s*join|on|where|and|or|'
    r'group\s+by|order\s+by|having|limit|offset|union(?:\s+all)?|intersect|except|'
    r'values|set|returning|into)\b',
    re.I | re.ASCII,
)
_SQL_STANDALONE_CLAUSE_RE = re.compile(
    r'^\s*(?:where\s+[\w.`"\[\]]+\s*(?:=|!=|<>|<=|>=|<|>|\b(?:in|not\s+in|is|like|glob|between)\b)'
    r'|from\s+[\w.`"\[\]]+\s+(?:where|join|left|inner|group\s+by|order\s+by|limit)\b)',
    re.I | re.ASCII,
)
_INVOCATION_RE = re.compile(
    r'\b(?:(?:sudo|curl|wget|git|rg|grep|egrep|fgrep|sed|awk|xargs|cat|cd|ls|pwd|'
    r'pytest|npm|npx|pnpm|yarn|pip|pip3|uv|poetry|cargo|rustc|docker|podman|kubectl|helm|'
    r'systemctl|journalctl|supervisorctl|python[23]?|bash|sh|zsh|chmod|chown|chgrp|'
    r'rm|mv|cp|mkdir|rmdir|mktemp|gzip|gunzip|ssh|scp|sftp|rsync|jq|yq|'
    r'pkill|killall|lsof|netstat|nslookup|bwrap|ffmpeg|ffprobe|sqlite3|psql|mysql|redis-cli|'
    r'ro-sql|azimuthctl)\s+(?:[-\w./~"`\x27$])'
    r'|(?:find|head|tail|sort|uniq|wc|cut|tr|tee|diff|patch|tar|zip|unzip|touch|ln|kill|ps|ss|nc|env|make|cmake|go|node)\s+'
    r'(?:-[A-Za-z0-9-]|[~./"`\x27$]|[A-Za-z0-9_.-]+/))',
    re.I | re.ASCII)


def _strip_bullet(raw: str) -> str:
    line = re.sub(r'`+[^`]+?`+', '[已脱敏]', raw.strip()).replace('`', '')
    return re.sub(r'^(?:[-+*>]\s+)+', '', line)


def sanitize_progress_text(text: Any, *, job_log: bool = False, sensitive=()) -> str:
    """Retain readable progress, never replay shell blocks or runtime diagnostics."""
    lines: list[str] = []
    block_end = ''
    stack = False
    in_sql = False
    raw_lines = _ANSI_ESCAPE_RE.sub('', str(text or '')).splitlines()
    for idx, raw in enumerate(raw_lines):
        if block_end:
            if raw.strip() == block_end or (
                block_end[0] in '`~' and raw.strip().lstrip('> ').startswith(block_end)
            ):
                block_end = ''
            continue
        if fence := _FENCE_RE.match(raw):
            block_end = fence['fence']
            in_sql = False
            continue
        if heredoc := _HEREDOC_RE.search(raw):
            block_end = heredoc['end']
            in_sql = False
            continue
        # Opaque inline code is not a natural-language progress statement.
        line = re.sub(r'`+[^`]+?`+', '[已脱敏]', raw.strip())
        line = line.replace('`', '')
        probe = re.sub(r'^(?:[-+*>]\s+)+', '', line)
        if 'Traceback (most recent call last)' in probe:
            stack = True
            in_sql = False
        if stack:
            if re.match(r'^[\w.]+(?:Error|Exception):', probe):
                stack = False
            continue
        if not line:
            in_sql = False
            if lines and lines[-1] and not job_log:
                lines.append('')
            continue
        if in_sql:
            if (_SQL_CLAUSE_START_RE.match(probe) or _SQL_RE.search(probe)
                    or probe.startswith('(') or probe.rstrip().endswith((',', ';', '('))):
                if probe.rstrip().endswith(';'):
                    in_sql = False
                continue
            in_sql = False
        next_probe = next((_strip_bullet(nxt) for nxt in raw_lines[idx + 1:] if nxt.strip()), '')
        starts_multiline_select = bool(
            _SQL_SELECT_HEAD_RE.match(probe)
            and re.match(r'^from\s+[\w.`"\[\]]', next_probe, re.I | re.ASCII)
        )
        starts_multiline_update = bool(
            _SQL_UPDATE_HEAD_RE.match(probe)
            and _SQL_SET_ASSIGNMENT_RE.match(next_probe)
        )
        if (_SQL_START_RE.match(probe) or starts_multiline_select or starts_multiline_update
                or _SQL_RE.search(probe) or _SQL_STANDALONE_CLAUSE_RE.match(probe)):
            if not probe.rstrip().endswith(';'):
                in_sql = True
            continue
        if _TECHNICAL_LINE_RE.search(probe) or _INVOCATION_RE.search(probe):
            continue
        if job_log and (_SENSITIVE_PATH_RE.search(line) or _SENSITIVE_TOOL_RE.search(line)):
            continue
        line = _SENSITIVE_TOKEN_RE.sub('[已脱敏]', line)
        line = _SENSITIVE_SESSION_RE.sub('[后台子任务]', line)
        line = _SLACK_TS_RE.sub('[后台子任务]', line)
        line = _SENSITIVE_PATH_RE.sub('[内部路径]', line)
        for value in sensitive:
            if isinstance(value, str) and len(value) >= 4:
                line = line.replace(value, '[后台子任务]')
        lines.append(_SENSITIVE_TOOL_RE.sub('[内部工具]', line))
    return '\n'.join(lines).strip()


_TOOL_ACTIONS = {
    'read': '读取资料', 'search': '查找资料', 'fetch': '获取资料',
    'edit': '更新内容', 'execute': '执行任务', 'delegate': '协同处理',
    'generate': '生成内容', 'delete': '清理内容', 'move': '整理内容',
}
_TOOL_PHASES = {
    'pending': '准备', 'started': '正在', 'running': '正在',
    'completed': '已完成', 'failed': '未能完成', 'interrupted': '已中断',
}


def summarize_tool(tool):
    """Never carry unstructured tool names, parameters, results or titles."""
    return {
        'action': _TOOL_ACTIONS.get(str(tool.get('operation')), '后台处理'),
        'phase': phase if (phase := str(tool.get('phase'))) in _TOOL_PHASES else 'running',
    }


@dataclass(frozen=True)
class ToolView:
    phase: str
    title: str
    command: str | None = None


@dataclass(frozen=True)
class ProgressView:
    mode: Disclosure
    stage: str = ''
    commentary: str = ''
    tools: tuple[ToolView, ...] = ()
    stage_key: str = ''


def _raw_tool(tool) -> ToolView:
    command = tool.get('command')
    title = str(tool.get('title') or tool.get('tool_name') or '')
    return ToolView(str(tool.get('phase') or ''), title,
                    command if tool.get('operation') == 'execute' and isinstance(command, str) else None)


class ActivityProjection:
    """Turn snapshots -> human-readable view; no platform transports or task grants.

    Changes of stage are visible without replaying repeated tool updates. During
    quiet periods a heartbeat says work continues, never pastes old commentary.
    Only trusted room configuration selects mode; the turn carries event data.
    """

    def __init__(self, *, heartbeat_seconds: float = 120):
        self.heartbeat_seconds = heartbeat_seconds
        self._last_summary = {}

    @staticmethod
    def mode(audience: str, requested: str | None = None, *,
             private_default: Disclosure | None = None) -> Disclosure:
        return resolve_disclosure(audience, requested, private_default=private_default)

    def forget(self, key):
        self._last_summary.pop(key, None)

    def retain(self, keys):
        for key in self._last_summary.keys() - keys:
            self.forget(key)

    def acknowledge(self, key, view: ProgressView, *, now: float | None = None):
        if view.stage_key:
            self._last_summary[key] = view.stage_key, time.monotonic() if now is None else now

    def project(self, key, turn, *, mode: Disclosure, now: float | None = None,
                recent_tools: int = 6) -> ProgressView | None:
        if mode == 'off':
            self.forget(key)
            return None
        tools = turn.get('tools') or ()
        commentary = turn.get('commentary') or {}
        text = str(commentary.get('text') or '') if not commentary.get('final') else ''
        if mode == 'raw_live':
            self.forget(key)
            active = [tool for tool in tools if tool.get('phase') in {'pending', 'started', 'running'}]
            recent = [tool for tool in tools if tool.get('phase') not in {'pending', 'started', 'running'}]
            return ProgressView(mode, commentary=text,
                                tools=tuple(_raw_tool(tool) for tool in
                                            [*(recent[-recent_tools:] if recent_tools > 0 else []), *active]))
        if not tools and not text:
            return None
        latest = next((tool for tool in reversed(tools)
                       if tool.get('phase') in {'pending', 'started', 'running'}), None)
        latest = latest or (tools[-1] if tools else None)
        if latest:
            fact = summarize_tool(latest)
            stage = _TOOL_PHASES[fact['phase']] + fact['action']
        else:
            stage = '正在处理请求'
        # Raw data fields may be useful as redaction hints, never as display
        # text. Semantic paragraphs (as opposed to tool output) retain prose.
        sensitive = (turn.get('session_id'), turn.get('turn_id'),
                     *(tool.get('call_id') for tool in tools))
        text = sanitize_progress_text(text, sensitive=sensitive)[:500]
        now = time.monotonic() if now is None else now
        previous = self._last_summary.get(key)
        if previous and previous[0] == stage:
            if now < previous[1] + self.heartbeat_seconds:
                return None
            stage_line = f'仍在推进：{stage}'
            text = ''
        else:
            stage_line = f'{stage}。'
        return ProgressView(mode, stage=stage_line, commentary=text, stage_key=stage)
