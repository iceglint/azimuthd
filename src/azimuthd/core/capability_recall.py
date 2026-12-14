"""Two-layer capability discovery and cross-session experience recall.

Layer 1 (0ms, mtime-cached in memory, 0 disk writes):
  - Compact index of shared tools under the configured tools directory
  - Dynamic Workspace Capability Card (<workspace>/bin/*, .ssh/config Host aliases, docs/*.md)

Layer 2 (read-only coarse recall + conditional direct deepseek-chat JSON filter, 0 disk writes):
  - Triggered only when a user message introduces substantive new entities/topics
  - Searches shared docs, tool READMEs, workspace docs, and trace.sqlite3 (assistant + owner turns)
  - Filters noisy lexical candidates via 2.5s direct HTTP JSON call (graceful deterministic fallback)
"""
from __future__ import annotations

from .migration import legacy_record_platform
from azimuthd.tools.environment import env_value
from azimuthd.core import paths

from collections import OrderedDict
from contextlib import closing
import json
import logging
import os
from pathlib import Path
import re
import sqlite3
import time
from typing import Any
import urllib.error
import urllib.request

log = logging.getLogger(__name__)

DEFAULT_TOOLS_ROOT = paths.service_tools()
DEFAULT_DOCS_ROOT = paths.resolve_shared_docs_dir()
DEFAULT_DEEPSEEK_ENV = paths.resolve_deepseek_api_key_file()
DEEPSEEK_CHAT_URL = 'https://api.deepseek.com/chat/completions'
LOCAL_RETRIEVAL_DIR = str(paths.service_tools() / 'local-retrieval')

CONTINUATION_UTTERANCES = frozenset({
    '推进', '继续', '开始', '执行', '好', '好的', '可以', '行', '没问题', '收到', '确认',
    '同意', '按这个来', '就这样', '先这样', '展开', '重发', '重试',
    'ok', 'okay', 'yes', 'go', 'lgtm', 'continue', 'proceed',
})

RECALL_STOPWORDS = frozenset({
    'https', 'http', 'slack', 'cortex', 'agent', 'agents', 'admin', 'home',
    'user', 'users', 'main', 'thread', 'true', 'false', 'null', 'none',
    'readme', 'markdown', 'json', 'python', 'python3', 'bash',
    '可以落地', '帮我看下', '看一下', '看下这个', '为什么', '怎么样', '是什么', '需要什么',
    '怎么', '如何', '这个', '那个', '现在', '目前', '一下', '一个', '一些', '我们', '你们',
    '如果', '因为', '所以', '但是', '然后', '已经', '需要', '可以', '是不是', '有没有',
    '问题', '情况', '处理', '看下', '看看', '帮我', '请问', '觉得', '应该', '支持', '使用',
})

SALIENT_CJK_BIGRAMS = frozenset({
    '飞书', '滴滴', '高德', '语音', '音色', '知乎', '小红书', '动态', '同步', '部署',
    '存储', '归档', '容器', '镜像', '端口', '代理', '隧道', '显卡', '训练', '权限',
    '群聊', '撤回', '渲染', '截图', '巡检', '保活', '日报', '用量', '配额', '模型',
    '轻量', '按量', '订阅', '节点', '分流', '路由',
})

_SHARED_TOOLS_CACHE: dict[str, tuple[Any, str]] = {}
_WORKSPACE_CARD_CACHE: OrderedDict[str, tuple[Any, str]] = OrderedDict()
_DOC_CORPUS_CACHE: dict[str, tuple[Any, list[dict[str, Any]]]] = {}
_API_KEY_CACHE: dict[str, tuple[int, str]] = {}
_MAX_WS_CACHE = 128


def _normalize_retired_python_paths(text: str) -> str:
    value = text or ''
    for prefix in filter(None, env_value('AZIMUTH_RETIRED_ENV_PREFIXES', '').split(os.pathsep)):
        value = re.sub(re.escape(prefix.rstrip('/') + '/bin/python') + r'(?:3(?:\.\d+)?)?(?![\w.])',
                       lambda _: paths.resolve_python_executable(), value)
    return value



def reset_caches() -> None:

    """Clear in-memory caches (for deterministic tests)."""
    _SHARED_TOOLS_CACHE.clear()
    _WORKSPACE_CARD_CACHE.clear()
    _DOC_CORPUS_CACHE.clear()
    _API_KEY_CACHE.clear()


def _strip_trace_envelope(text: str, platform: str) -> str:
    # Only history has a Surface envelope. Decode with the record's adapter,
    # not every installed adapter, and keep this out of plain-text formatting.
    from .platform_registry import activate
    adapter = activate(platform)
    legacy_text = adapter.up('history_text', text) if adapter and adapter.up else None
    s = text if legacy_text is None else legacy_text
    return re.sub(r'^\[cortex-input:[^\]]+\][^\n]*\n?', '', s.strip()).strip()


def _compact_line(text: str, limit: int = 92) -> str:
    cleaned = re.sub(r'\[([^\]]+)\]\([^)]+\)', r'\1', text or '')
    cleaned = ' '.join(cleaned.replace('`', '').split()).strip()
    if len(cleaned) <= limit:
        return cleaned
    return cleaned[: max(0, limit - 1)] + '…'


def _extract_readme_summary(readme_path: Path) -> tuple[str, str]:
    try:
        raw = readme_path.read_text(encoding='utf-8', errors='replace')[:3000]
    except OSError:
        return readme_path.parent.name, ''
    title = ''
    desc = ''
    in_fence = False
    for line in raw.splitlines():
        s = line.strip()
        if s.startswith('```'):
            in_fence = not in_fence
            continue
        if in_fence or not s:
            continue
        if s.startswith('#'):
            if not title:
                title = s.lstrip('#').strip()
            continue
        if s.startswith(('|', '---', '> [!', '<!--')):
            continue
        cand = s.lstrip('-*0123456789.) ').strip()
        if len(cand) >= 6:
            desc = cand
            break
    first_sentence = re.split(r'[。！？；\n]|(?<=[a-z0-9])\.\s+', desc, maxsplit=1)[0].strip() if desc else ''
    return _compact_line(title, 44), _compact_line(first_sentence or desc, 76)


def shared_tools_index(tools_root: str | Path = DEFAULT_TOOLS_ROOT, *, controller_id=None) -> str:
    """Build mtime-cached 1-line capability summary of the configured tools directory."""
    root = Path(tools_root)
    if not root.is_dir():
        return ''
    try:
        readmes = sorted(p for p in root.glob('*/README.md')
                         if not p.parent.name.startswith(('.', '_')) and p.is_file())
    except OSError:
        return ''
    from azimuthd.core.plugin_registry import call
    catalog = call(None, 'host_tool_registry')
    try:
        plugins = catalog.read_index(root) if catalog is not None else []
        policy = catalog.read_policy() if plugins else {}
    except (OSError, ValueError, TypeError, KeyError):
        return ''
    registered = {p['name'] for p in plugins}
    managed = bool(plugins)
    if managed:
        plugins = (catalog.effective_plugins(plugins, controller_id=controller_id, tier='private', policy=policy)
                   if controller_id else [p for p in plugins if p['access'] != 'scoped'])
        rows = ['共享插件（使用 `cortex-<name> --help` 获取参数）：']
        rows.extend(f"- `{cmd['bin']}` — {cmd['summary']}" for _, cmd in catalog.commands(plugins))
        if integration_command := paths.setting('CORTEX_INTEGRATION_COMMAND'):
            rows.append(f'- `{integration_command}` — 集中集成与热部署交接')
        readme_dirs = set(call(None, 'additional_host_tool_readmes', default=()))
        for path in readmes:
            if path.parent.name in readme_dirs - registered:
                title, desc = _extract_readme_summary(path)
                rows.append(f'- {title or path.parent.name} — {desc}')
        return '\n'.join(rows)
    key = str(root.resolve())
    try:
        sig = tuple((str(p), p.stat().st_mtime_ns, p.stat().st_size) for p in readmes)
    except OSError:
        return ''
    if not readmes:
        return ''
    cached = _SHARED_TOOLS_CACHE.get(key)
    if cached and cached[0] == sig:
        return cached[1]

    lines = [f'共享工具能力索引（详情与调用契约见 `{root}/<工具名>/README.md`）：']
    for rp in readmes:
        name = rp.parent.name
        title, desc = _extract_readme_summary(rp)
        if title and title.casefold() != name.casefold() and desc:
            summary = f'{title} — {desc}'
        else:
            summary = desc or title or '共享工具入口'
        lines.append(f'- `{name}`：{_compact_line(summary, 86)}')
    rendered = '\n'.join(lines)
    _SHARED_TOOLS_CACHE[key] = (sig, rendered)
    return rendered


def _extract_script_purpose(script_path: Path) -> str:
    try:
        head = script_path.read_text(encoding='utf-8', errors='replace')[:1600]
    except OSError:
        return ''
    lines = head.splitlines()[:25]
    # 1. Explicit `# 用途：...` / `# Purpose: ...` / `# Summary: ...`
    for ln in lines:
        m = re.match(r'^\s*#\s*(?:用途|功能|说明|Purpose|Summary|Usage)\s*[:：]\s*(.+)$', ln, re.IGNORECASE)
        if m:
            return _compact_line(m.group(1), 78)
    # 2. Python triple-quoted module docstring
    doc_m = re.search(r'(?:^|\n)\s*(?:"""|\'\'\')\s*([^\n"\']+)', head[:800])
    if doc_m:
        cand = doc_m.group(1).strip()
        if cand:
            return _compact_line(cand, 78)
    # 3. First non-shebang comment line
    for ln in lines:
        s = ln.strip()
        if not s or s.startswith('#!') or s.startswith('# -*-') or s.startswith('# shellcheck'):
            continue
        if s.startswith('#'):
            cand = s.lstrip('#').strip()
            if len(cand) >= 4 and not cand.startswith('---'):
                return _compact_line(cand, 78)
        elif not s.startswith(('set -', 'from __future__', 'import ')):
            break
    return ''


def _parse_ssh_hosts(ssh_cfg_path: Path) -> list[str]:
    try:
        raw = ssh_cfg_path.read_text(encoding='utf-8', errors='replace')[:16000]
    except OSError:
        return []
    by_alias: OrderedDict[str, str] = OrderedDict()
    current_aliases: list[str] = []
    hostname = ''
    port = ''

    def _flush() -> None:
        nonlocal current_aliases, hostname, port
        for alias in current_aliases:
            if not alias or '*' in alias or '?' in alias or alias in ('localhost', '127.0.0.1', 'github.com'):
                continue
            detail = f'{alias}({hostname}{":" + port if port and port != "22" else ""})' if hostname else alias
            prev = by_alias.get(alias)
            if prev is None or ('(' not in prev and '(' in detail):
                by_alias[alias] = detail
        current_aliases = []
        hostname = ''
        port = ''

    for line in raw.splitlines():
        s = line.split('#', 1)[0].strip()
        if not s:
            continue
        parts = s.split(None, 1)
        if len(parts) < 2:
            continue
        kw, val = parts[0].lower(), parts[1].strip()
        if kw == 'host':
            _flush()
            current_aliases = val.split()
        elif kw == 'hostname' and current_aliases:
            hostname = val
        elif kw == 'port' and current_aliases:
            port = val
    _flush()
    return list(by_alias.values())[:10]


def workspace_capability_card(workspace: str | Path | None, *, include_ssh: bool = True) -> str:
    """Build dynamic mtime-cached capability card for <workspace> (bin/*, optional .ssh/config, docs/*)."""
    if not workspace:
        return ''
    ws = Path(workspace)
    if not ws.is_dir():
        return ''
    ws_key = f"{ws.resolve()}|ssh={int(bool(include_ssh))}"
    bin_dir = ws / 'bin'
    ssh_cfg = ws / '.ssh/config'
    docs_dir = ws / 'docs'

    sig_parts: list[Any] = []
    bin_files: list[Path] = []
    if bin_dir.is_dir():
        try:
            for entry in sorted(bin_dir.iterdir()):
                if entry.name.startswith('.') or entry.name.lower() == 'readme.md':
                    continue
                if entry.is_file():
                    st = entry.stat()
                    is_exec = bool(st.st_mode & 0o111) or entry.suffix in ('.sh', '.py')
                    if is_exec:
                        bin_files.append(entry)
                        sig_parts.append(('bin', entry.name, st.st_mtime_ns, st.st_size))
            bin_readme = bin_dir / 'README.md'
            if bin_readme.is_file():
                rst = bin_readme.stat()
                sig_parts.append(('bin_readme', rst.st_mtime_ns, rst.st_size))
        except OSError:
            pass

    if include_ssh and ssh_cfg.is_file():
        try:
            sst = ssh_cfg.stat()
            sig_parts.append(('ssh', sst.st_mtime_ns, sst.st_size))
        except OSError:
            pass

    doc_files: list[Path] = []
    if docs_dir.is_dir():
        try:
            for dp in sorted(docs_dir.glob('*.md')):
                if dp.name.lower() in ('readme.md', 'agents.md'):
                    continue
                dst = dp.stat()
                doc_files.append(dp)
                sig_parts.append(('doc', dp.name, dst.st_mtime_ns, dst.st_size))
        except OSError:
            pass

    if not sig_parts:
        return ''
    sig = tuple(sig_parts)
    cached = _WORKSPACE_CARD_CACHE.get(ws_key)
    if cached and cached[0] == sig:
        _WORKSPACE_CARD_CACHE.move_to_end(ws_key)
        return cached[1]

    ws_prefix = ws.name.casefold()
    sections: list[str] = [
        f'当前工作区已沉淀能力卡片（`{ws}`）：',
        '优先复用 .cortex/plugins/ 和 bin/；可参数化且会重复作用于持久对象的本地操作，默认沉淀到 bin/。',
        'Reuse .cortex/plugins/ and bin/ first; extract repeatable, parameterizable local operations on lasting targets into bin/.',
    ]
    if bin_files:
        bin_files_ordered = sorted(
            bin_files,
            key=lambda p: (0 if p.name.casefold().startswith(ws_prefix) else 1, p.name),
        )
        bin_readme = bin_dir / 'README.md'
        readme_hint = f'（说明见 `{bin_readme}`）' if bin_readme.is_file() else ''
        sections.append(f'- 工作区可复用脚本 `{bin_dir}/`{readme_hint}：')
        max_bins = 24
        for bf in bin_files_ordered[:max_bins]:
            purpose = _extract_script_purpose(bf)
            suffix = f' — {purpose}' if purpose else ''
            sections.append(f'  * `{bf}`{suffix}')
        if len(bin_files_ordered) > max_bins:
            more_target = f'`{bin_readme}`' if bin_readme.is_file() else f'`{bin_dir}/`'
            sections.append(f'  * （更多脚本见 {more_target}）')
    if include_ssh and ssh_cfg.is_file():
        hosts = _parse_ssh_hosts(ssh_cfg)
        if hosts:
            sections.append(f'- 工作区 SSH 主机别名（`ssh -F {ssh_cfg} <Host>`）：' + '、'.join(f'`{h}`' for h in hosts))
    if doc_files:
        doc_files_ordered = sorted(
            doc_files,
            key=lambda p: (
                0 if p.name.casefold() == 'live-card.md' else (1 if p.name.casefold().startswith(ws_prefix) else 2),
                p.name,
            ),
        )
        doc_labels: list[str] = []
        max_docs = 16
        for dp in doc_files_ordered[:max_docs]:
            title, _ = _extract_readme_summary(dp)
            doc_labels.append(f'`{dp.name}`({title})' if title else f'`{dp.name}`')
        if len(doc_files_ordered) > max_docs:
            doc_readme = docs_dir / 'README.md'
            more_doc = f'`{doc_readme}`' if doc_readme.is_file() else f'`{docs_dir}/`'
            doc_labels.append(f'更多文档见 {more_doc}')
        sections.append(f'- 工作区项目专题文档（`{docs_dir}/`）：' + '、'.join(doc_labels))

    rendered = '\n'.join(sections) if len(sections) > 1 else ''
    _WORKSPACE_CARD_CACHE[ws_key] = (sig, rendered)
    _WORKSPACE_CARD_CACHE.move_to_end(ws_key)
    while len(_WORKSPACE_CARD_CACHE) > _MAX_WS_CACHE:
        _WORKSPACE_CARD_CACHE.popitem(last=False)
    return rendered


def extract_recall_terms(texts: list[str], max_terms: int = 6) -> list[str]:
    """Extract ASCII identifiers + CJK phrases + salient 2-char domain nouns."""
    joined = '\n'.join(texts or ()).strip()
    if not joined:
        return []
    candidates: list[str] = []
    seen: set[str] = set()

    def _add(tok: str) -> None:
        key = tok.casefold()
        if key in RECALL_STOPWORDS or key in seen:
            return
        seen.add(key)
        candidates.append(tok)

    for m in re.finditer(r'[A-Za-z][A-Za-z0-9_.-]{2,39}', joined):
        tok = m.group(0).strip('._-')
        if len(tok) >= 3:
            _add(tok)

    for bg in sorted((b for b in SALIENT_CJK_BIGRAMS if b in joined), key=lambda b: (joined.find(b), b)):
        _add(bg)

    for m in re.finditer(r'[\u4e00-\u9fff]{2,32}', joined):
        seg = m.group(0)
        if len(seg) <= 6:
            if len(seg) >= 3 or seg in SALIENT_CJK_BIGRAMS:
                _add(seg)
        else:
            # Split long CJK clause on common particles/verbs to recover domain nouns
            parts = re.split(r'[的了在把给向从到和与及或去用让被是怎么为什么能不能可以需要一下关于进行查看查询发送检查配置问题]+', seg)
            for part in parts:
                if 2 <= len(part) <= 6 and (len(part) >= 3 or part in SALIENT_CJK_BIGRAMS):
                    _add(part)

    return candidates[:max_terms]


def should_trigger_experience_recall(
    user_texts: list[str],
    seen_terms: set[str] | None = None,
) -> tuple[bool, list[str]]:
    """Return (should_run, new_terms) with 0ms fast-skip on short commands/acks/repeats."""
    joined = ' '.join((t or '').strip() for t in user_texts if (t or '').strip()).strip()
    if not joined:
        return False, []
    if joined.startswith(('!m ', '!h ', '!new', '!compact', '!status', '!goal', '!stop', '！stop', '!interrupt', '！interrupt')):
        return False, []
    norm = re.sub(r'[。！!？?，,、\s]+', '', joined).casefold()
    if norm in CONTINUATION_UTTERANCES:
        return False, []
    terms = extract_recall_terms(user_texts, max_terms=6)
    if not terms:
        return False, []
    prior = {t.casefold() for t in (seen_terms or set())}
    new_terms = [t for t in terms if t.casefold() not in prior]
    if not new_terms:
        return False, []
    return True, new_terms


def _load_markdown_corpus(
    docs_root: Path | None,
    tools_root: Path | None,
    workspace: str | Path | None,
) -> list[dict[str, Any]]:
    dirs: list[tuple[str, Path, str]] = []
    if docs_root is not None and docs_root.is_dir():
        dirs.append(('shared_doc', docs_root, '*.md'))
    if tools_root is not None and tools_root.is_dir():
        dirs.append(('shared_tool', tools_root, '*/README.md'))
    if workspace:
        ws_docs = Path(workspace) / 'docs'
        if ws_docs.is_dir():
            dirs.append(('workspace_doc', ws_docs, '*.md'))
        ws_bin_readme = Path(workspace) / 'bin/README.md'
        if ws_bin_readme.is_file():
            dirs.append(('workspace_bin', Path(workspace) / 'bin', 'README.md'))

    files_meta: list[tuple[str, Path, int, int]] = []
    for kind, base, pattern in dirs:
        try:
            for p in sorted(base.glob(pattern)):
                if not p.is_file():
                    continue
                if kind in ('shared_doc', 'workspace_doc') and p.name.lower() == 'readme.md':
                    continue
                st = p.stat()
                files_meta.append((kind, p, st.st_mtime_ns, st.st_size))
        except OSError:
            continue

    cache_key = '|'.join(f'{k}:{p}' for k, p, _, _ in files_meta)
    sig = tuple((str(p), mt, sz) for _, p, mt, sz in files_meta)
    cached = _DOC_CORPUS_CACHE.get(cache_key)
    if cached and cached[0] == sig:
        return cached[1]

    chunks: list[dict[str, Any]] = []
    for kind, p, _, _ in files_meta:
        try:
            raw = p.read_text(encoding='utf-8', errors='replace')[:24000]
        except OSError:
            continue
        title, summary = _extract_readme_summary(p)
        label = p.parent.name if p.name == 'README.md' else p.stem
        # Split by ## headings so matching is section-accurate
        sections = re.split(r'(?m)^##\s+', raw)
        for idx, sec in enumerate(sections[:16]):
            sec_strip = sec.strip()
            if not sec_strip:
                continue
            first_ln, _, rest = sec_strip.partition('\n')
            sec_title = title if idx == 0 else _compact_line(first_ln, 48)
            body = sec_strip if idx == 0 else rest.strip()
            snippet = _compact_line(body or summary or sec_title, 150)
            chunks.append({
                'kind': kind,
                'label': f'{label} / {sec_title}' if sec_title and sec_title != label else label,
                'pointer': str(p),
                'search_header': f'{label} {title} {sec_title}'.casefold(),
                'search_body': f'{sec_strip[:1800]}'.casefold(),
                'snippet': snippet,
            })

    if len(_DOC_CORPUS_CACHE) > 32:
        _DOC_CORPUS_CACHE.clear()
    _DOC_CORPUS_CACHE[cache_key] = (sig, chunks)
    return chunks


def _ro_connect(path: Path, timeout: float = 0.35) -> sqlite3.Connection:
    conn = sqlite3.connect(path.resolve().as_uri() + '?mode=ro', uri=True, timeout=timeout)
    conn.row_factory = sqlite3.Row
    conn.execute('PRAGMA query_only=ON')
    return conn


def _load_projector():
    import sys
    if LOCAL_RETRIEVAL_DIR not in sys.path:
        sys.path.insert(0, LOCAL_RETRIEVAL_DIR)
    import cli_projector
    return cli_projector


def coarse_experience_candidates(
    terms: list[str],
    *,
    workspace: str | Path | None = None,
    docs_root: Path | None = DEFAULT_DOCS_ROOT,
    tools_root: Path | None = DEFAULT_TOOLS_ROOT,
    trace_db: Path | None = None,
    excluded_conversations: set[str] | None = None,
    channels: dict[str, str] | None = None,
    max_candidates: int = 10,
) -> list[dict[str, Any]]:
    """Collect Top-N coarse candidates across Markdown knowledge/tools and trace.sqlite3."""
    if not terms:
        return []
    low_terms = [t.casefold() for t in terms if len(t) >= 2]
    if not low_terms:
        return []

    scored: list[dict[str, Any]] = []
    seen_pointers: set[str] = set()

    # 1. Markdown docs & tool READMEs
    for ch in _load_markdown_corpus(docs_root, tools_root, workspace):
        score = 0
        matched = 0
        for lt in low_terms:
            in_hdr = lt in ch['search_header']
            in_body = lt in ch['search_body']
            if in_hdr or in_body:
                matched += 1
                score += (5 if in_hdr else 2) + (1 if len(lt) >= 4 else 0)
        if score <= 0:
            continue
        if ch['kind'] == 'workspace_doc':
            score += 2
        elif ch['kind'] == 'workspace_bin':
            score += 3
        dedup_key = f"{ch['pointer']}::{ch['label']}"
        if dedup_key in seen_pointers:
            continue
        seen_pointers.add(dedup_key)
        scored.append({
            'kind': ch['kind'],
            'source_label': ch['label'],
            'pointer': ch['pointer'],
            'snippet': ch['snippet'],
            'score': score,
            'matched_terms': matched,
        })

    scored.sort(key=lambda x: (x['score'], x['matched_terms']), reverse=True)
    doc_hits: list[dict[str, Any]] = []
    per_file_counts: dict[str, int] = {}
    for item in scored:
        ptr = item['pointer']
        if per_file_counts.get(ptr, 0) >= 2:
            continue
        per_file_counts[ptr] = per_file_counts.get(ptr, 0) + 1
        doc_hits.append(item)
        if len(doc_hits) >= 6:
            break

    # 2. Historical trace.sqlite3 (trigram FTS requires >= 3 chars per FTS token)
    trace_hits: list[dict[str, Any]] = []
    fts_terms = [t for t in terms if len(t) >= 3]
    if trace_db is not None and trace_db.is_file() and fts_terms:
        fts_expr = ' OR '.join('"' + t.replace('"', '""') + '"' for t in fts_terms[:4])
        excl = set(excluded_conversations or set())
        ch_map = channels or {}
        try:
            with closing(_ro_connect(trace_db, timeout=0.35)) as db:
                projector = _load_projector()
                policy = projector.ProjectionPolicy()
                rows = db.execute(
                    """SELECT e.entry_id, e.ts, e.role, e.is_owner,
                              e.byte_offset, e.byte_len, e.item_index,
                              e.full_offset, e.full_len, e.step_index, e.line_no,
                              f.path, f.engine, f.profile, f.channel_id, f.platform, f.conversation_id
                       FROM trace_entries e
                       JOIN indexed_files f ON f.file_id = e.file_id
                       WHERE ((e.role = 'assistant' AND e.entry_type = 'final') OR (e.role = 'user' AND e.is_owner = 1))
                         AND f.session_kind != 'offline_classifier'
                         AND e.entry_id IN (SELECT rowid FROM trace_fts WHERE trace_fts MATCH ?)
                       ORDER BY e.ts DESC, e.entry_id DESC
                       LIMIT 20""",
                    (fts_expr,),
                ).fetchall()
                for r in rows:
                    cid = str(r['conversation_id'] or '')
                    if not cid or cid in excl:
                        continue
                    try:
                        ev = projector.event_at(r, policy)
                    except (OSError, ValueError):
                        continue
                    raw_txt = _normalize_retired_python_paths((ev or {}).get('clean_text') or '')
                    if not raw_txt or raw_txt.startswith(('[CROSS-SESSION-CONTINUITY]', '[SERVER-INFRASTRUCTURE-CONTEXT]')):
                        continue
                    low_txt = raw_txt.casefold()
                    t_matched = sum(1 for lt in low_terms if lt in low_txt)
                    if t_matched == 0:
                        continue
                    excl.add(cid)
                    plat = legacy_record_platform(r)
                    chan = str(r['channel_id'] or r['profile'] or '')
                    ch_name = ch_map.get(chan, '')
                    from .platform_registry import behavior
                    ch_lbl = behavior(plat, 'format_channel', plat, chan, {chan: ch_name}, default=chan)
                    role_lbl = '历史结论' if r['role'] == 'assistant' else 'Owner历史说明'
                    ts_lbl = str(r['ts'] or '')[:16].replace('T', ' ')
                    trace_hits.append({
                        'kind': 'trace',
                        'source_label': f'{role_lbl} | {ts_lbl} | {ch_lbl}',
                        'pointer': f'历史会话 {cid}',
                        'snippet': _compact_line(_strip_trace_envelope(raw_txt, plat), 150),
                        'score': 2 * t_matched + (2 if r['role'] == 'assistant' else 1),
                        'matched_terms': t_matched,
                    })
                    if len(trace_hits) >= 5:
                        break
        except Exception as exc:
            log.debug('coarse trace recall skipped: %s', exc)

    combined = doc_hits + trace_hits
    combined.sort(key=lambda x: (x['score'], x['matched_terms']), reverse=True)
    result: list[dict[str, Any]] = []
    for idx, item in enumerate(combined[:max_candidates], start=1):
        result.append({'id': f'c{idx}', **item})
    return result


def _load_deepseek_api_key(env_file: Path = DEFAULT_DEEPSEEK_ENV) -> str:
    env_override = os.environ.get('DEEPSEEK_API_KEY', '').strip()
    if env_override:
        return env_override
    if not env_file.is_file():
        return ''
    key_path = str(env_file)
    try:
        from .configuration import credentials

        st = env_file.stat()
        cached = _API_KEY_CACHE.get(key_path)
        if cached and cached[0] == st.st_mtime_ns:
            return cached[1]
        val = str(credentials(env_file).get('DEEPSEEK_API_KEY') or '').strip()
        _API_KEY_CACHE[key_path] = (st.st_mtime_ns, val)
        return val
    except (OSError, ValueError):
        return ''


def _default_deepseek_post(url: str, api_key: str, payload: dict[str, Any], timeout: float) -> dict[str, Any]:
    opener = urllib.request.build_opener(urllib.request.ProxyHandler({}))
    req = urllib.request.Request(
        url,
        data=json.dumps(payload, ensure_ascii=False).encode('utf-8'),
        headers={
            'Authorization': f'Bearer {api_key}',
            'Content-Type': 'application/json',
        },
        method='POST',
    )
    with opener.open(req, timeout=timeout) as resp:
        return json.loads(resp.read().decode('utf-8'))


def rerank_experience_candidates(
    user_query: str,
    candidates: list[dict[str, Any]],
    *,
    api_key_file: Path = DEFAULT_DEEPSEEK_ENV,
    timeout: float = 2.5,
    max_selected: int = 3,
    llm_enabled: bool = False,
    http_post=None,
) -> list[dict[str, Any]]:
    """Filter coarse candidates locally unless the deployment enables LLM reranking."""
    if not candidates:
        return []

    def _deterministic_fallback() -> list[dict[str, Any]]:
        strong = [c for c in candidates if c.get('score', 0) >= 4]
        return [
            {**c, 'takeaway': c['snippet']}
            for c in (strong or candidates[:1])[: min(2, max_selected)]
        ]

    if not llm_enabled:
        return _deterministic_fallback()

    api_key = _load_deepseek_api_key(api_key_file)
    if not api_key and http_post is None:
        return _deterministic_fallback()

    compact_cands = [
        {
            'id': c['id'],
            'kind': c['kind'],
            'source': c['source_label'],
            'pointer': c['pointer'],
            'snippet': c['snippet'],
        }
        for c in candidates[:10]
    ]
    sys_msg = (
        '你是本机 Controller 跨会话工具与经验召回精排器。'
        '给定用户当前消息和候选列表（共享工具、项目文档、历史结论），只保留真正能帮当前任务直接复用已有工具/服务入口、'
        '已知配置/账号/端口/SSH主机、或已验证经验/排障结论的条目（最多3条）；与当前问题无关或仅字面撞词的噪声一律剔除（可返回空数组）。'
        '严格返回 JSON：{"selected":[{"id":"候选id","takeaway":"<=60字的一句话可复用要点"}]}'
    )
    user_msg = json.dumps({'query': _compact_line(user_query, 320), 'candidates': compact_cands}, ensure_ascii=False)
    payload = {
        'model': 'deepseek-chat',
        'temperature': 0,
        'max_tokens': 240,
        'response_format': {'type': 'json_object'},
        'messages': [
            {'role': 'system', 'content': sys_msg},
            {'role': 'user', 'content': user_msg},
        ],
    }
    poster = http_post or _default_deepseek_post
    try:
        resp_json = poster(DEEPSEEK_CHAT_URL, api_key, payload, timeout)
        content = resp_json['choices'][0]['message']['content']
        parsed = json.loads(content)
        by_id = {c['id']: c for c in candidates}
        by_pointer: OrderedDict[str, dict[str, Any]] = OrderedDict()
        for entry in (parsed.get('selected') or ())[: max_selected + 2]:
            if not isinstance(entry, dict):
                continue
            cid = str(entry.get('id') or '').strip()
            if cid not in by_id:
                continue
            base = dict(by_id[cid])
            takeaway = _compact_line(str(entry.get('takeaway') or base['snippet']), 96)
            base['takeaway'] = takeaway or base['snippet']
            ptr = base['pointer']
            if ptr in by_pointer:
                existing = by_pointer[ptr]
                if base['takeaway'] not in existing['takeaway']:
                    existing['takeaway'] = _compact_line(f"{existing['takeaway']}；{base['takeaway']}", 128)
            elif len(by_pointer) < max_selected:
                by_pointer[ptr] = base
            by_id.pop(cid, None)
        return list(by_pointer.values())
    except Exception as exc:
        log.debug('deepseek experience rerank fallback: %s', exc)
        return _deterministic_fallback()
