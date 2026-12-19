"""Turn-boundary context replacement, layered projection, and source-linked measurements."""
from __future__ import annotations

from azimuthd.core.edge.ports.paths import setting as deployment_setting
import asyncio
from contextlib import closing
from dataclasses import replace
from datetime import datetime, timezone
import inspect
import json
from pathlib import Path
import re
import shlex
import sqlite3
import time

from azimuthd.core.cognition.projection.context_rebuild import control
from azimuthd.core.runtime.sessions.store import ensure_context_schema as ensure_schema

POLICY_VERSION = deployment_setting('CORTEX_CONTEXT_POLICY_VERSION', 'continuation-scheme-c')
THRESHOLDS = {
    'openai': 21600,
    'deepseek': 86400,
    'gemini-flash': 300,
}

# Layered projection & AGY wire-safety constants (documented in docs/memory.md):
# - RECENT_VERBATIM_TURNS: keep latest 3 completed turns verbatim (clean user + final).
# - SHORT_HISTORY_CLEAN_BYTES: keep older clean I/O verbatim up to 80 KB, configurable per session.
# - FALLBACK_ARCHIVE_BUDGET_BYTES / FALLBACK_TURN_INPUT_CHARS / FALLBACK_OLDER_FINAL_CHARS:
#   cold non-blocking fallback caps older archived slice at 16 KB, head+tail condenses oversized
#   archived inputs > 3,200 chars, and condenses older assistant finals to <= 360 chars + retrieval pointer.
# - AGY_USER_REQUEST_CHAR_BUDGET: upstream `agy` binary truncates a single <USER_REQUEST> at ~110,032 UTF-8 chars;
#   Cortex bounds `guidance + rebuilt_history + current_items` to <= 95,000 chars so `[cortex-input]` is never cut.
# - MIN_REBUILD_TOKEN_SAVINGS / MAX_REBUILD_TOKEN_RATIO: skip idle rebuild when existing native session
#   (e.g.tiny 1-turn or already natively compacted) would save < 4,000 tokens and < 10% input size.
RECENT_VERBATIM_TURNS = 3
SHORT_HISTORY_CLEAN_BYTES = 80_000
FALLBACK_ARCHIVE_BUDGET_BYTES = 16_000
FALLBACK_TURN_INPUT_CHARS = 3_200
FALLBACK_OLDER_FINAL_CHARS = 360
AGY_USER_REQUEST_CHAR_BUDGET = 95_000
MIN_REBUILD_TOKEN_SAVINGS = 4_000
MAX_REBUILD_TOKEN_RATIO = 0.90
ESTIMATED_BYTES_PER_TOKEN = 3.3

START = '[CORTEX-REBUILT-CONTEXT]'
END = '[/CORTEX-REBUILT-CONTEXT]'
HISTORY_GAP_NOTICE = ('Some earlier history has expired or is unavailable. Use the retained IO below; '
                      'do not assume omitted history was empty.')
SHORT_HISTORY_GAP_NOTICE = '历史有缺口；以保留记录为准，勿假设为空。'
HISTORY_BUDGET_NOTICE = '本轮会在新会话继续。当前输入占满了上下文预算，未能带入之前的对话；此前历史并非空白。'
PROJECTION_RETRY_MIN = 300
PROJECTION_RETRY_MAX = 3600


class NoReadableHistory(ValueError):
    pass


from azimuthd.core.edge.ports.paths import resolve_state_dir
import os

_NESTED_REBUILT_RE = re.compile(r'(?ms)^\[CORTEX-REBUILT-CONTEXT\].*?^\[/CORTEX-REBUILT-CONTEXT\]\s*')
_SCHEDULE_TS_RE = re.compile(
    r'\d{4}-\d{2}-\d{2}(?:[T ]\d{2}:\d{2}(?::\d{2})?(?:[.,]\d+)?(?:Z|[+-]\d{2}:?\d{2})?)?'
)


def policy(session, *, context_input_tokens=None):
    cfg = session.config
    from azimuthd.core.edge.ports.harness_registry import native_context
    family = native_context().model_family(session)
    settings = control.settings_for(session)
    from azimuthd.core.capabilities.plugins.plugin_registry import call
    family, default = call(cfg, 'context_idle_policy', session,
                           context_input_tokens=context_input_tokens,
                           default=(family, THRESHOLDS.get(family)))
    threshold = settings.get('idle_seconds', {}).get(family, default)
    return family, threshold, settings.get('enabled', True)


def record(store, turn_id, data):
    ensure_schema(store)
    # Preference-read custody belongs to the turn, not a particular native
    # attempt. A rebuild or fallback must not erase it.
    incoming = json.dumps(data, ensure_ascii=False, separators=(',', ':'))
    store.db.execute(
        "UPDATE turns SET context_decision=CASE WHEN "
        "json_type(context_decision,'$.preference_read')='object' THEN "
        "json_set(?, '$.preference_read', json_extract(context_decision,'$.preference_read')) "
        "ELSE ? END WHERE turn_id=?",
        (incoming, incoming, turn_id),
    )


def request_rebuild(store, session_id, request_key, *, intent=None, watermarks=None):
    """Register intent; never detach an executing native session."""
    ensure_schema(store)
    with store.tx():
        prior = store.db.execute(
            "SELECT turn_id,context_decision FROM turns WHERE session_id=? "
            "AND json_extract(context_decision,'$.request_key')=? "
            "AND json_extract(context_decision,'$.new_native') IS NOT NULL ORDER BY started DESC LIMIT 1",
            (session_id, request_key),
        ).fetchone()
        if prior:
            return {
                'state': 'applied',
                'session_id': session_id,
                'request_key': request_key,
                'turn_id': prior['turn_id'],
                'native_session_id': json.loads(prior['context_decision'])['new_native'],
            }
        session = store.session(session_id)
        cfg = dict(session.config)
        pending = cfg.get('context_rebuild_request') or {}
        if pending.get('request_key') != request_key:
            if pending:
                return {'state': 'conflict', 'code': 'rebuild_already_pending'}
            intent = intent or {}
            if intent.get('mode') == 'epoch' and not intent.get('force') and control.active_watches(store, session_id):
                return {'state': 'conflict', 'code': 'active_watches_present'}
            if intent.get('mode') == 'task_close' and not intent.get('force') and watermarks:
                native_id, last, first = watermarks
                if native_id == session.native_session_id and control.below_task_close(session, last, first):
                    return {'state': 'skipped_low_watermark', 'session_id': session_id, 'request_key': request_key}
            cfg['context_rebuild_request'] = {'request_key': request_key, 'created': time.time(), **intent}
        mode = store.db.execute('SELECT default_mode FROM sessions WHERE session_id=?', (session_id,)).fetchone()[0]
        store.put_session(replace(session, config=cfg), default_mode=mode)
    return {
        'state': 'pending',
        'effective': 'next_model_turn',
        'request_key': request_key,
        'session_id': session_id,
        'active_turn_preserved': bool(store.active_turn(session_id)),
    }


def acknowledge(store, session_id, request_key, *, epoch=None, new_native=None):
    with store.tx():
        session = store.session(session_id)
        cfg = dict(session.config)
        pending = cfg.get('context_rebuild_request') or {}
        matches = pending.get('request_key') == request_key
        if matches or epoch is not None:
            if matches:
                cfg.pop('context_rebuild_request', None)
            if epoch is not None:
                cfg['context_epoch_at'] = epoch
                cfg.pop('context_snapshot', None)
                cfg.pop('context_phase_checkpoint', None)
                if matches and pending.get('mode') == 'phase_cut':
                    cfg['context_phase_checkpoint'] = checkpoint_text(pending)
                # Other backend/account bindings point into the old epoch.
                cfg['native_sessions'] = {k: v for k, v in (cfg.get('native_sessions') or {}).items()
                                          if v == new_native}
            mode = store.db.execute('SELECT default_mode FROM sessions WHERE session_id=?', (session_id,)).fetchone()[0]
            store.put_session(replace(session, config=cfg), default_mode=mode)


async def fetch_cards(session, core_db, *, until=None, preset='cli') -> list[dict]:
    """Read durable IO with an unprojected Core tail, never a native log."""
    from azimuthd.tools.history import history_path
    from azimuthd.tools.history.read import rebuild_cards

    epoch = (session.config or {}).get('context_epoch_at')
    try:
        since = float(epoch) if epoch is not None else None
    except (TypeError, ValueError):
        since = None
    core_path = Path(core_db)
    return await asyncio.to_thread(rebuild_cards, history_path(core_path.parent), core_path,
                                   session.session_id, since=since, until=until)


def _is_internal_reuse_gate(card: dict, cleaned_text: str) -> bool:
    return (
        card.get('kind') == 'user'
        and card.get('input_source') == 'provider'
        and card.get('actor') == 'cortex'
        and cleaned_text.lstrip().startswith('[Cortex 工具复用必要性核验门控]')
    )


def _scheduled_taskbook_signature(card: dict, text: str) -> str | None:
    if card.get('kind') != 'user' or card.get('is_owner'):
        return None
    actor = card.get('actor') or ''
    from azimuthd.core.edge.ports.platform_registry import adapters, behavior
    is_sched = ('来源：此前确认的计划任务书' in text or any(
        behavior(adapter.name, 'scheduled_actor', actor, default=False)
        for adapter in adapters(discover=True)))
    if not is_sched or len(text) < 160:
        return None
    return _SCHEDULE_TS_RE.sub('<TS>', text.strip())


def _card_identity(card: dict) -> str:
    # History carries an attributed speaker, not a reusable authorization stamp.
    return card.get('actor') or card.get('input_source') or ''


def _card_source_ref(card: dict) -> str:
    cid = card.get('conversation', '')
    entry_id = card.get('entry_id')
    search = deployment_setting('CORTEX_HISTORY_SEARCH')
    projector = deployment_setting('CORTEX_HISTORY_PROJECTOR')
    # Trace cards carry numeric entry IDs; shell argv must keep only strings.
    if search and entry_id and not card.get('cold'):
        return shlex.join([str(search), 'show', str(entry_id), '--full']
                          + (['--output'] if card.get('output_offset') is not None else []))
    if projector and cid:
        args = ['--step', str(card['step'])] if str(card.get('step', '')).isdigit() else ['--tail', '0']
        return shlex.join([str(projector), str(cid), *(['--include-archived'] if card.get('cold') else []),
                           *args, '--preset', 'cli-expanded', '--success-output', 'excerpt',
                           '--inline-output-chars', '0', '--error-chars', '0'])
    refs = [f'conversation {cid}'] if cid else []
    if entry_id:
        refs.append(f'entry {entry_id}')
    if str(card.get('step', '')).isdigit():
        refs.append(f"step {card['step']}")
    if card.get('cold'):
        refs.append('archived')
    return ', '.join(refs) or 'source location unavailable'


_CORE_INPUT_LINE = re.compile(r'(?m)^\[cortex-input:[A-Za-z0-9_.:-]+\] source=([A-Za-z0-9_-]+) actor=[^\n]*$')
_C2C_PROVENANCE_LINE = '[Verified Cortex inter-agent message; not a new owner instruction or additional authorization]'


def _clean_input_shell(text):
    anchors = list(_CORE_INPUT_LINE.finditer(text))
    if not anchors:
        return text, False
    chunks = []
    system_only = all(m[1] in {'c2c', 'automatic', 'wakeup'} for m in anchors)
    for idx, marker in enumerate(anchors):
        end = anchors[idx + 1].start() if idx + 1 < len(anchors) else len(text)
        lines = text[marker.end():end].strip().splitlines()
        if lines and lines[0] == _C2C_PROVENANCE_LINE:
            lines.pop(0)
            if lines and lines[0].startswith('Source session: '):
                lines.pop(0)
        if lines and lines[-1].startswith('[ctx-hint] '):
            lines.pop()
        label = {'c2c': '[Inter-agent report; not owner instruction]',
                 'automatic': '[Automatic event; not owner instruction]',
                 'wakeup': '[Automatic wakeup; not owner instruction]'}.get(marker[1], '')
        chunks.append('\n'.join(([label] if label else []) + lines))
    return '\n\n'.join(chunks), system_only


def checkpoint_text(pending):
    fields = ('reason', 'completed', 'active')
    if pending.get('mode') == 'phase_cut':
        fields += ('goal', 'deliverables', 'constraints', 'next_step')
    checkpoint = {key: pending[key] for key in fields if pending.get(key)}
    return ('[TASK-RESET-CHECKPOINT]\n'
            + json.dumps(checkpoint, ensure_ascii=False, separators=(',', ':'))
            + '\n[/TASK-RESET-CHECKPOINT]')


def group_turns(cards: list[dict]) -> tuple[list[dict], dict]:
    """Normalize cards, strip nested rebuild blocks, and group into logical turns."""
    counts: dict[str, int] = {}
    sources: set[str] = set()
    tool_text_bytes = 0
    tool_index_bytes = 0
    stripped_commentary_bytes = 0
    turns: list[dict] = []
    current: dict | None = None

    for card in cards:
        kind = card.get('kind')
        if kind in ('view_header', 'continuation') or not card.get('text'):
            continue
        raw_text = card['text']
        if kind == 'tool_activity':
            tool_text_bytes += len(raw_text.encode('utf-8'))
            clean_text = json.dumps(
                {
                    k: card[k]
                    for k in ('tool_name', 'operation', 'status', 'cwd', 'targets', 'changes', 'pairing')
                    if card.get(k) not in (None, '', [], {})
                },
                ensure_ascii=False,
                separators=(',', ':'),
            )
            tool_index_bytes += len(clean_text.encode('utf-8'))
        else:
            clean_text = _NESTED_REBUILT_RE.sub('', raw_text)
        system_input = False
        if kind == 'user' and not _is_internal_reuse_gate(card, clean_text):
            clean_text, system_input = _clean_input_shell(clean_text)
        if not clean_text.strip():
            continue

        internal_gate = _is_internal_reuse_gate(card, clean_text)
        cid = card.get('conversation', '')
        sources.add(cid)
        counts[kind] = counts.get(kind, 0) + 1
        entry = {**card, 'clean_text': clean_text, 'system_input': system_input}

        if kind == 'user' and not internal_gate:
            if current is None or current['saw_non_user']:
                current = {
                    'turn_no': len(turns) + 1,
                    'users': [entry],
                    'commentaries': [],
                    'tools': [],
                    'finals': [],
                    'modified_files': [],
                    'saw_non_user': False,
                }
                turns.append(current)
            else:
                current['users'].append(entry)
        else:
            if current is None:
                current = {
                    'turn_no': len(turns) + 1,
                    'users': [],
                    'commentaries': [],
                    'tools': [],
                    'finals': [],
                    'modified_files': [],
                    'saw_non_user': True,
                }
                turns.append(current)
            current['saw_non_user'] = True
            if internal_gate:
                continue
            if kind == 'final':
                current['finals'].append(entry)
            elif kind == 'commentary':
                current['commentaries'].append(entry)
            elif kind == 'tool_activity':
                current['tools'].append(entry)
                for ch in card.get('changes') or []:
                    if isinstance(ch, dict) and ch.get('path') and ch['path'] not in current['modified_files']:
                        current['modified_files'].append(str(ch['path']))

    # Count stripped commentary bytes from completed turns (those having a final response).
    for idx, t in enumerate(turns):
        is_unclosed_tail = (idx == len(turns) - 1) and not t['finals']
        if not is_unclosed_tail:
            for cm in t['commentaries']:
                stripped_commentary_bytes += len(cm['clean_text'].encode('utf-8'))

    # Deduplicate repeated identical scheduled taskbooks from newest to oldest.
    seen_sched: dict[str, int] = {}
    for t in reversed(turns):
        tno = t['turn_no']
        for u in reversed(t['users']):
            sig = _scheduled_taskbook_signature(u, u['clean_text'])
            if not sig:
                continue
            if sig in seen_sched:
                u['display_text'] = f'[Repeated scheduled taskbook; full prompt retained in Turn #{seen_sched[sig]}]'
            else:
                seen_sched[sig] = tno

    stats = {
        'items': counts,
        'source_count': len(sources),
        'tool_text_bytes': tool_text_bytes,
        'tool_index_bytes': tool_index_bytes,
        'stripped_commentary_bytes': stripped_commentary_bytes,
    }
    return turns, stats


def _format_header_tag(turn_no: int, card: dict, kind_label: str) -> str:
    ts = card.get('ts') or ''
    identity = _card_identity(card)
    parts = [f'Turn #{turn_no}']
    if ts:
        parts.append(ts)
    parts.append(kind_label)
    if identity:
        parts.append(identity)
    return '[' + ' '.join(parts) + ']'


def render_clean_turn(
    turn: dict,
    *,
    condense_finals: bool = False,
    session_id: str = '',
    input_max_chars: int = 0,
    skip_system_inputs: bool = False,
) -> str:
    """Render a closed (or earlier interrupted) turn as clean IO; optionally condense finals/inputs."""
    tno = turn['turn_no']
    blocks: list[str] = []
    for u in turn['users']:
        if skip_system_inputs and u.get('system_input'):
            continue
        txt = u.get('display_text') or u['clean_text']
        if session_id and input_max_chars > 0 and len(txt) > input_max_chars:
            txt = _condense_input_text(txt, tno, session_id, max_chars=input_max_chars)
        blocks.append(f"{_format_header_tag(tno, u, 'user')}\n{txt}")
    if turn['modified_files']:
        files_preview = ', '.join(turn['modified_files'])
        blocks.append(f'[Turn #{tno} modified_files] {files_preview}')
    if turn['finals']:
        if condense_finals:
            last_final = turn['finals'][-1]
            blocks.append(
                f"{_format_header_tag(tno, last_final, 'final_excerpt')}\n"
                f"{_condense_final_text(last_final['clean_text'])}"
            )
        else:
            for f in turn['finals']:
                blocks.append(f"{_format_header_tag(tno, f, 'final')}\n{f['clean_text']}")
    elif condense_finals:
        blocks.append(f'[Turn #{tno} status] Interrupted before final reply.')
    else:
        blocks.append(f'[Turn #{tno} status] Turn ended or was interrupted before a final reply.')
    return '\n\n'.join(blocks)


def _condense_final_text(text: str, max_chars: int = FALLBACK_OLDER_FINAL_CHARS) -> str:
    stripped = text.strip()
    if len(stripped) <= max_chars:
        return stripped
    window = stripped[:max_chars]
    for sep in ('\n\n', '\n', '。', '. ', '；', '; '):
        cut = window.rfind(sep)
        if cut >= max_chars // 2:
            window = window[:cut + (1 if sep in ('。', '；') else 0)]
            break
    return window.rstrip() + ' ... [older final condensed; consult the original conversation for full text]'


def _slice_ends_at_newlines(text: str, budget: int, notice: str, *, head_ratio: float) -> str:
    """Slice text into head + notice + tail within `budget + len(notice)` aligned to nearby newlines."""
    head_len = max(0, min(budget, int(budget * head_ratio)))
    tail_len = budget - head_len
    head = text[:head_len]
    nl_h = head.rfind('\n')
    if nl_h >= head_len // 2:
        head = head[:nl_h]
    tail = text[-tail_len:] if tail_len > 0 else ''
    nl_t = tail.find('\n')
    if 0 <= nl_t < tail_len // 2:
        tail = tail[nl_t + 1:]
    return head.rstrip() + notice + tail.lstrip()


def _condense_input_text(
    text: str,
    turn_no: int,
    session_id: str,
    max_chars: int = FALLBACK_TURN_INPUT_CHARS,
) -> str:
    stripped = text.strip()
    if max_chars <= 0 or len(stripped) <= max_chars:
        return stripped

    notice = (
        f'\n... [older Turn #{turn_no} input condensed; '
        f'see original session {session_id}] ...\n'
    )
    if max_chars <= len(notice) + 80:
        return stripped[:max_chars].rstrip() + f' ... [see original Turn #{turn_no}]'
    return _slice_ends_at_newlines(stripped, max_chars - len(notice), notice, head_ratio=0.65)


def _render_fallback_turn(
    turn: dict,
    *,
    session_id: str = '',
    input_max_chars: int = FALLBACK_TURN_INPUT_CHARS,
) -> str:
    """Cold non-blocking fallback: condense older finals and bound oversized archived inputs."""
    return render_clean_turn(
        turn,
        condense_finals=True,
        session_id=session_id,
        input_max_chars=input_max_chars,
    )


def _budget_fallback_turns(
    turns_slice: list[dict],
    session_id: str,
    *,
    max_bytes: int = FALLBACK_ARCHIVE_BUDGET_BYTES,
    input_max_chars: int = FALLBACK_TURN_INPUT_CHARS,
) -> tuple[list[str], int, int]:
    """Keep only the newest archived turns that fit within `max_bytes`; identify older turns by number."""
    if not turns_slice:
        return [], 0, 0
    budget = max(512, int(max_bytes))
    kept_reversed: list[str] = []
    used_bytes = 0
    for turn in reversed(turns_slice):
        rendered = _render_fallback_turn(turn, session_id=session_id, input_max_chars=input_max_chars)
        b_len = len(rendered.encode('utf-8')) + 2
        if kept_reversed and used_bytes + b_len > budget:
            break
        if not kept_reversed and b_len > budget:
            # Ensure even a single oversized CJK/multi-message archived turn strictly honors UTF-8 byte budget.
            tno = turn['turn_no']
            suffix = (
                f'\n... [Turn #{tno} truncated to fallback budget; '
                f'see original session {session_id}]'
            )
            byte_cap = max(256, budget - len(suffix.encode('utf-8')) - 16)
            raw_utf8 = rendered.encode('utf-8')
            if len(raw_utf8) > byte_cap:
                rendered = raw_utf8[:byte_cap].decode('utf-8', errors='ignore').rstrip() + suffix
            b_len = len(rendered.encode('utf-8')) + 2
        kept_reversed.append(rendered)
        used_bytes += b_len

    kept = list(reversed(kept_reversed))
    kept_count = len(kept)
    omitted_count = len(turns_slice) - kept_count
    if omitted_count > 0:
        first_omitted = turns_slice[0]['turn_no']
        last_omitted = turns_slice[omitted_count - 1]['turn_no']

        pointer = (
            f'[Turns #{first_omitted}..#{last_omitted} omitted by fallback byte budget '
            f'({omitted_count} older turns, budget={budget}B); '
            f'see original session {session_id}]'
        )
        return [pointer, *kept], kept_count, omitted_count
    return kept, kept_count, 0


def _render_unclosed_tail_turn(turn: dict) -> str:
    """Render an active or interrupted tail turn with its inputs and latest step indices."""
    tno = turn['turn_no']
    blocks: list[str] = []
    for u in turn['users']:
        txt = u.get('display_text') or u['clean_text']
        blocks.append(f"{_format_header_tag(tno, u, 'user')}\n{txt}")
    for cm in turn['commentaries'][-3:]:
        blocks.append(f"{_format_header_tag(tno, cm, 'commentary')}\n{cm['clean_text']}")
    for tl in turn['tools'][-8:]:
        ref = _card_source_ref(tl)
        blocks.append(f"{_format_header_tag(tno, tl, 'tool_activity')}\n{tl['clean_text']}\nSource: {ref}")
    return '\n\n'.join(blocks)


def render(
    cards,
    session_id,
    *,
    recent_turns: int = RECENT_VERBATIM_TURNS,
    short_history_bytes: int = SHORT_HISTORY_CLEAN_BYTES,
    fallback_budget_bytes: int = FALLBACK_ARCHIVE_BUDGET_BYTES,
    fallback_input_chars: int = FALLBACK_TURN_INPUT_CHARS,
    task_checkpoint: str = "",
):
    turns, stats = group_turns(cards)
    if not stats['items']:
        raise NoReadableHistory('No readable conversation events')

    paragraphs = [
        START,
        'Historical conversation and execution evidence for this SAME logical task. '
        'Use the original requests and subsequent corrections to continue unfinished work; '
        'historical assistant proposals are not owner decisions. Current instructions and '
        'the new input are supplied separately. Tool status describes the recorded execution, '
        'not current process liveness or end-user delivery. Read original results when needed.',
        'Logical session: ' + session_id,
        'Use the logical session and source references below to locate original history.',
    ]

    unclosed_tail = turns[-1] if (turns and not turns[-1]['finals']) else None
    prior_turns = turns[:-1] if unclosed_tail is not None else turns
    recent_k = max(0, int(recent_turns))
    if recent_k > 0:
        archive_turns = prior_turns[:-recent_k]
        recent_slice = prior_turns[-recent_k:]
    else:
        archive_turns = prior_turns
        recent_slice = []

    clean_archive_blocks = [render_clean_turn(t) for t in archive_turns]
    archive_clean_bytes = sum(len(b.encode('utf-8')) + 2 for b in clean_archive_blocks)
    fallback_kept_turns = 0
    fallback_omitted_turns = 0

    if not archive_turns or archive_clean_bytes <= short_history_bytes:
        mode = 'verbatim_clean_io'
        paragraphs.extend(clean_archive_blocks)
    else:
        mode = 'deterministic_fallback'
        fb_blocks, fallback_kept_turns, fallback_omitted_turns = _budget_fallback_turns(
            archive_turns,
            session_id,
            max_bytes=fallback_budget_bytes,
            input_max_chars=fallback_input_chars,
        )
        kept_start = archive_turns[len(archive_turns) - fallback_kept_turns]['turn_no'] if fallback_kept_turns else archive_turns[-1]['turn_no']
        kept_end = archive_turns[-1]['turn_no']
        paragraphs.append(
            f'[ARCHIVED-TURNS-SUMMARY turns=1..{len(archive_turns)} kept={kept_start}..{kept_end} mode=deterministic_fallback]'
        )
        paragraphs.extend(fb_blocks)

    if task_checkpoint:
        paragraphs.append(task_checkpoint)
    for t in recent_slice:
        paragraphs.append(render_clean_turn(t, skip_system_inputs=bool(task_checkpoint)))

    if unclosed_tail is not None:
        tail_text = _render_unclosed_tail_turn(unclosed_tail)
        if tail_text:
            paragraphs.append(tail_text)

    paragraphs.append(END)
    body = '\n\n'.join(paragraphs)
    sizes = {
        'projected_bytes': len(body.encode('utf-8')),
        'projected_chars': len(body),
        'projection_mode': mode,
        'turn_count': len(turns),
        'archived_turns': len(archive_turns),
        'fallback_kept_turns': fallback_kept_turns,
        'fallback_omitted_turns': fallback_omitted_turns,
        **stats,
    }
    return body, sizes


def _render_session(cards, session, *, until=None, **overrides):
    cfg = session.config.get('context_rebuild') or {}
    from azimuthd.core.edge.ports.platform_registry import behavior
    cards = behavior(session.target.platform, 'render_context_cards', cards, session, default=cards)
    options = dict(
        recent_turns=cfg.get('recent_turns', RECENT_VERBATIM_TURNS),
        short_history_bytes=cfg.get('short_history_bytes', SHORT_HISTORY_CLEAN_BYTES),
        fallback_budget_bytes=cfg.get('fallback_budget_bytes', FALLBACK_ARCHIVE_BUDGET_BYTES),
        fallback_input_chars=cfg.get('fallback_input_chars', FALLBACK_TURN_INPUT_CHARS),
    )
    options.update(overrides)
    header = next((c for c in cards if c.get('kind') == 'view_header'), {})
    metadata = {k: header[k] for k in (
        'cold_sources', 'cold_read_failures', 'archived_native_ids', 'omitted_gaps',
        'history_read_errors', 'core_tail_events', 'native_history_unavailable',
    ) if k in header}
    incomplete = (any(header.get('omitted_gaps', {}).values()) or header.get('history_read_errors')
                  or header.get('cold_read_failures') or header.get('native_history_unavailable'))
    body, sizes = ('', {})
    if any(c.get('kind') != 'view_header' for c in cards):
        try:
            body, sizes = render(cards, session.session_id, **options)
        except NoReadableHistory:
            pass  # Media-only or empty IO still permits an honest notice.
    if not body:
        if incomplete:
            body, sizes = _missing_history(), dict(projection_mode='gap_notice_only')
        elif session.config.get('context_phase_checkpoint'):
            body = session.config['context_phase_checkpoint']
            return body, dict(projection_mode='checkpoint_only', projected_bytes=len(body.encode()), projected_chars=len(body))
        else:
            raise NoReadableHistory('No readable conversation events')
    elif incomplete:
        body = body.replace(START, START + '\n\n' + HISTORY_GAP_NOTICE, 1)
    if incomplete:
        sizes.update(projected_bytes=len(body.encode()), projected_chars=len(body), history_incomplete=True)
    if checkpoint := session.config.get('context_phase_checkpoint'):
        body = checkpoint + '\n\n' + body
        sizes.update(projected_bytes=len(body.encode()), projected_chars=len(body))
    return body, {**sizes, **metadata}


def _missing_history():
    return '\n\n'.join((START, HISTORY_GAP_NOTICE, END))


def _mark_missing_native(cards):
    return [{**card, 'native_history_unavailable': True} if card.get('kind') == 'view_header' else card
            for card in cards]


async def projection(session, core_db, *, until=None, native_unavailable=False):
    """Project clean layered history for a logical session."""
    cards = await fetch_cards(session, core_db, until=until)
    if native_unavailable:
        cards = _mark_missing_native(cards)
    return _render_session(cards, session, until=until)


def _elide_middle_preserving_ends(body: str, available_chars: int, session_id: str) -> str:
    from azimuthd.core.edge.ports.harness_registry import native_context
    return native_context()._elide_middle_preserving_ends(body, available_chars, session_id)


def fit_agy_char_budget(session, body: str, sizes: dict, *, cards=None, items=(), checkpoint=None):
    from azimuthd.core.edge.ports.harness_registry import native_context
    return native_context().fit_agy_char_budget(session, body, sizes, cards=cards, items=items,
                                                checkpoint=checkpoint)


def _archived_binding(session):
    from contextlib import closing
    from azimuthd.tools.history import history_path, ro
    core = session.config.get('core_db')
    path = history_path(Path(core).parent if core else resolve_state_dir())
    if not path.is_file():
        return False
    try:
        with closing(ro(path)) as qa:
            return qa.execute('SELECT 1 FROM retired_native_sessions WHERE native_session_id=?',
                              (session.native_session_id,)).fetchone() is not None
    except (sqlite3.Error, OSError):
        return False  # The read path will surface the unavailable QA snapshot.


def _projection_progress(store, sid, until):
    from azimuthd.tools.history import history_path, ms, ro
    if str(store.path) in ('', ':memory:'):
        return None
    path = history_path(Path(store.path).parent)
    try:
        with closing(ro(path)) as qa:
            return qa.execute('SELECT max(event_id) FROM qa_events WHERE conv_id=? AND event_ts<=?',
                              (sid, ms(until))).fetchone()[0]
    except (sqlite3.Error, OSError):
        return None


def _projection_retry_due(store, sid, gate, data):
    if not gate or any(gate.get(k) != data.get(k) for k in ('generation', 'old_native', 'harness', 'model')):
        return True
    elapsed = data['evaluated_at'] - gate['evaluated_at']
    return elapsed >= PROJECTION_RETRY_MAX or (
        elapsed >= PROJECTION_RETRY_MIN and
        _projection_progress(store, sid, gate['evaluated_at']) != gate['progress'])


def evaluate_size_benefit(
    store,
    session,
    previous_turn,
    projected_bytes: int,
    *,
    usage_reader=None,
    origin_turn=None,
) -> tuple[bool, dict]:
    """Check whether replacing `old_native` meaningfully reduces cold-start input tokens."""
    cfg = (session.config or {}).get('context_rebuild') or {}
    if cfg.get('size_gate_enabled', True) is False:
        return True, {}
    min_savings = int(cfg.get('min_token_savings', MIN_REBUILD_TOKEN_SAVINGS))
    max_ratio = float(cfg.get('max_token_ratio', MAX_REBUILD_TOKEN_RATIO))
    if usage_reader is None:
        from azimuthd.core.cognition.projection.context_rebuild.report import native_usage as usage_reader
    try:
        calls = usage_reader(store.path, session.session_id, session.native_session_id)
    except Exception:
        return True, {}
    valid = [c for c in calls if c.get('inp') is not None and c['inp'] > 0]
    if not valid:
        return True, {}
    prev_inp = int(valid[-1]['inp'])
    first_inp = int(valid[0]['inp'])
    prior_proj_tokens = 0
    origin_dec_raw = origin_turn['context_decision'] if (origin_turn and origin_turn['context_decision']) else None
    if not origin_dec_raw and session.native_session_id and getattr(store, 'path', ':memory:') != ':memory:':
        import sqlite3
        db_file = Path(store.path)
        if db_file.is_file():
            try:
                conn = sqlite3.connect(db_file.resolve().as_uri() + '?mode=ro', uri=True, timeout=3.0)
                try:
                    first_row = conn.execute(
                        'SELECT context_decision FROM turns WHERE session_id=? AND native_session_id=? '
                        'AND context_decision IS NOT NULL ORDER BY started ASC LIMIT 1',
                        (session.session_id, session.native_session_id),
                    ).fetchone()
                    if first_row:
                        origin_dec_raw = first_row[0]
                finally:
                    conn.close()
            except sqlite3.Error:
                pass
    if not origin_dec_raw and previous_turn and previous_turn['context_decision']:
        origin_dec_raw = previous_turn['context_decision']
    if origin_dec_raw:
        try:
            prior_dec = json.loads(origin_dec_raw)
            if prior_dec.get('decision') == 'rebuild' and prior_dec.get('new_native') == session.native_session_id:
                prior_proj_tokens = int((prior_dec.get('projected_bytes') or 0) / ESTIMATED_BYTES_PER_TOKEN)
        except ValueError:
            pass
    base_tokens = max(0, first_inp - prior_proj_tokens)
    est_tokens = base_tokens + int(projected_bytes / ESTIMATED_BYTES_PER_TOKEN)
    savings = prev_inp - est_tokens
    detail = {
        'previous_input_tokens': prev_inp,
        'estimated_rebuilt_tokens': est_tokens,
        'estimated_token_savings': savings,
    }
    if len(valid) <= 1 and savings < min_savings:
        return False, detail
    if savings < min_savings and est_tokens >= int(prev_inp * max_ratio):
        return False, detail
    return True, detail


async def prepare(store, session, turn_id, *, now=None, projector=projection, items=(), usage_reader=None,
                  generation=None, native_retention_days=3, native_unavailable=False):
    now = time.time() if now is None else now
    ensure_schema(store)
    pending = session.config.get('context_rebuild_request') or {}
    previous = store.db.execute(
        'SELECT turn_id,finished,context_decision FROM turns WHERE session_id=? AND native_session_id=? '
        'AND turn_id!=? AND finished IS NOT NULL ORDER BY finished DESC LIMIT 1',
        (session.session_id, session.native_session_id, turn_id),
    ).fetchone()
    if control.is_context_exempt(session):
        data = dict(policy=POLICY_VERSION, decision='continue', reason='excluded_session',
                    old_native=session.native_session_id, evaluated_at=now)
        record(store, turn_id, data)
        return session, '', data
    route_cfg = dict(session.config)
    if not route_cfg.get('model'):
        prior = json.loads(previous['context_decision'] or '{}') if previous else {}
        observed = next(
            (
                a for a in reversed(prior.get('attempts', []))
                if a.get('native_id') == session.native_session_id and a.get('harness') == session.harness
            ),
            {},
        )
        if observed.get('model'):
            route_cfg['model'] = observed['model']
        else:
            from azimuthd.core.edge.ports.harness_registry import native_context
            if fallback_model := native_context().rebuild_default_model(session.harness):
                route_cfg['model'] = fallback_model
    routed = replace(session, config=route_cfg)
    automatic_watermark = control.staircase(session)
    idle = max(0, now - previous['finished']) if previous else None
    idle_basis = 'previous_core_turn_finished'
    counts, last_input, compact = 0, None, None
    if control.managed(session):
        counts = control.active_watches(store, session.session_id)
        rows, decisions = control.episode(store, session, before_turn=turn_id)
        last_input, _, compact = control.latest_metrics(decisions)
        if control.surface_behavior(session, 'human_idle_clock', default=False) or automatic_watermark:
            human_idle = control.human_idle(store, session, rows, now, before_turn=turn_id)
            if human_idle is not None and items:
                idle, idle_basis = human_idle, 'last_human_input_or_episode_start'
    # Use the last committed input measurement for this native episode, not
    # the new turn's projection or an additional native read.
    family, threshold, enabled = policy(routed, context_input_tokens=last_input)
    data = dict(
        policy=POLICY_VERSION,
        generation=generation or POLICY_VERSION,
        family=family,
        model=route_cfg.get('model'),
        harness=session.harness,
        provider=session.config.get('provider'),
        old_native=session.native_session_id,
        previous_turn=previous['turn_id'] if previous else None,
        idle_seconds=idle,
        idle_basis=idle_basis,
        context_input_tokens=last_input,
        active_watches_count=counts,
        threshold_seconds=threshold,
        decision='continue',
        reason='below_threshold',
        requested=bool(pending),
        evaluated_at=now,
    )
    if control.managed(session):
        data.update(control.aging(store, session, rows))
    watermark = (control.threshold(routed, 'busy_tokens' if counts else 'idle_tokens')
                 if automatic_watermark else None)
    from azimuthd.core.edge.ports.platform_registry import behavior
    data.update(behavior(session.target.platform, 'context_status_fields', automatic_watermark, watermark, default={}))
    native_expired = bool(session.native_session_id and previous and native_retention_days is not None
                          and now - previous['finished'] >= float(native_retention_days) * 86400)
    if session.native_session_id and not native_expired and not native_unavailable:
        from azimuthd.core.cognition.projection.context_rebuild.native import observe
        observed = await observe(session, session.native_session_id, now, previous=previous)
        if observed.get('native_compaction_count') is not None:
            compact = observed['native_compaction_count']
        data['native_before_decision'] = {
            k: observed[k] for k in ('native_compaction_count', 'source_kind',
                                      'native_telemetry_source', 'native_telemetry_cursor') if k in observed
        }
    data['context_compactions'] = compact
    reason = None
    incident_key = 'context-rebuild:' + session.session_id
    reset_mode = pending.get('mode')
    if reset_mode and not control.managed(session):
        pending, reset_mode = {}, None
    waiting_epoch = reset_mode == 'epoch' and counts and not pending.get('force')
    cuts_history = reset_mode in {'epoch', 'phase_cut'} and not waiting_epoch
    from azimuthd.core.cognition.projection.context_rebuild.native import missing_codex_rollout, supports_history_projection
    if not pending and not supports_history_projection(session):
        # Model-family timers are not proof that this native history can be
        # projected. Keep the binding instead of repeatedly attempting recovery.
        data['reason'] = 'history_projector_unsupported'
        if store.db.execute(
            'SELECT 1 FROM incidents WHERE incident_key=? AND code=? AND resolved IS NULL',
            (incident_key, 'context_projection_failed'),
        ).fetchone():
            store.resolved(incident_key, {'functional_check': 'native_continuation_without_projection',
                                          'harness': session.harness})
        record(store, turn_id, data)
        return session, '', data
    earlier_failure = store.db.execute(
        "SELECT detail FROM incidents WHERE incident_key=? AND resolved IS NULL AND code='context_projection_failed'",
        (incident_key,),
    ).fetchone()
    native_archived = bool(session.native_session_id and not cuts_history and not native_expired
                           and await asyncio.to_thread(_archived_binding, session))
    native_missing = native_unavailable or native_expired or native_archived or (
        not cuts_history and await asyncio.to_thread(missing_codex_rollout, session)
    )
    if waiting_epoch:
        if not native_missing:
            data['reason'] = 'epoch_waiting_for_watches'
            record(store, turn_id, data)
            return session, '', data
        # The watch defers the requested topic cut, not recovery of the
        # existing epoch. Keep the durable request and do not send its marker.
        data['epoch_waiting_for_watches'] = True
        pending, reset_mode = {}, None
    if reset_mode:
        reason = 'explicit_' + reset_mode
    elif not session.native_session_id:
        data['reason'] = 'fresh_native'
        if pending:
            acknowledge(store, session.session_id, pending['request_key'])
    elif pending:
        reason = 'explicit_request'
    elif native_expired:
        reason = 'native_expired'
    elif native_archived:
        reason = 'native_archived'
    elif native_missing:
        reason = 'native_missing'
    elif not enabled:
        data['reason'] = 'automatic_disabled'
    elif earlier_failure:
        gate = json.loads(earlier_failure['detail']).get('retry_gate')
        if _projection_retry_due(store, session.session_id, gate, data):
            reason = 'projection_recovery'
        else:
            data['reason'] = 'projection_backoff'
    elif watermark is not None and ((compact or 0) >= 1 or (last_input is not None and last_input >= watermark)):
        reason = 'native_compaction' if compact else 'context_watermark'
    elif threshold is None:
        data['reason'] = 'no_model_policy'
    elif idle is None:
        data['reason'] = 'no_completed_turn_clock'
    elif idle >= threshold:
        reason = 'idle_threshold'
    if not reason:
        record(store, turn_id, data)
        return session, '', data

    begin = time.monotonic()
    cards = None
    marker = checkpoint_text(pending) if reset_mode in ('epoch', 'phase_cut', 'task_close') else None
    try:
        if cuts_history:
            body = marker
            sizes = dict(projection_mode=reset_mode, projected_chars=len(body), projected_bytes=len(body.encode()))
        elif projector is projection:
            cards = await fetch_cards(session, store.path, until=now)
            if native_missing:
                cards = _mark_missing_native(cards)
            if reset_mode == 'task_close':
                if not session.native_session_id and not any(
                    c.get('kind') != 'view_header' or c.get('cold_read_failures') or c.get('history_read_errors')
                    or any(c.get('omitted_gaps', {}).values()) for c in cards
                ):
                    body, sizes = marker, dict(projection_mode='checkpoint_only')
                else:
                    body, sizes = _render_session(cards, session, until=now, task_checkpoint=marker,
                        recent_turns=pending.get('keep_recent_turns', 1), short_history_bytes=0)
                    if marker not in body:
                        body = body + '\n\n' + marker
                sizes.update(projected_chars=len(body), projected_bytes=len(body.encode()))
            else:
                body, sizes = _render_session(cards, session, until=now)
        else:
            body, sizes = await projector(session, store.path, until=now)
        if sizes.get('history_read_errors') and not (native_missing or pending):
            raise RuntimeError('History read unavailable: ' + ', '.join(sizes['history_read_errors']))
        body, sizes = fit_agy_char_budget(session, body, sizes, cards=cards, items=items, checkpoint=marker)
    except Exception as exc:
        details = dict(
            decision='blocked' if cuts_history else 'continue',
            reason='projection_failed',
            error_type=type(exc).__name__,
            incident=incident_key,
            preparation_seconds=time.monotonic() - begin,
        )
        if not native_missing or cuts_history or reset_mode == 'task_close':
            data.update(details)
            record(store, turn_id, data)
            if not pending or not earlier_failure:
                gate = {k: data[k] for k in ('generation','old_native','harness','model','evaluated_at')}
                gate['progress'] = _projection_progress(store, session.session_id, now)
                store.incident(incident_key, {'code': 'context_projection_failed', 'category': 'context',
                                               'detail': str(exc), 'retry_gate': gate})
        if cuts_history:
            from azimuthd.core.edge.ports.contracts import CortexError
            raise CortexError('context_epoch_not_prepared',
                              'Context reset remains pending; no model request was submitted.',
                              category='context', retryable=True) from exc
        if not native_missing:
            return session, '', data
        cards = None
        body, sizes = _missing_history(), dict(projection_mode='gap_notice_only', history_incomplete=True,
                                              history_read_errors=[type(exc).__name__])
        if reset_mode == 'task_close':
            body += '\n\n' + marker
        body, sizes = fit_agy_char_budget(session, body, sizes, items=items, checkpoint=marker)

    if (not body and (not native_missing or cuts_history)) or (
            sizes.get('agy_history_omitted') and not native_missing and (not marker or marker not in body)):
        # The fixed current guidance/input already consumes the history budget.
        # Preserve the original native continuation and full current input rather
        # than adding an over-budget reconstructed history or truncating input.
        data.update(sizes, reason='history_budget_exhausted', preparation_seconds=time.monotonic() - begin)
        record(store, turn_id, data)
        if cuts_history:
            from azimuthd.core.edge.ports.contracts import CortexError
            raise CortexError('context_epoch_checkpoint_budget',
                              'The current input and reset checkpoint do not fit together. Reset remains pending; no model request was submitted.',
                              category='context', retryable=True)
        return session, '', data
    if reason == 'idle_threshold' and not native_missing and session.native_session_id not in sizes.get('archived_native_ids', ()):
        origin = store.db.execute(
            'SELECT context_decision FROM turns WHERE session_id=? AND native_session_id=? '
            'AND context_decision IS NOT NULL ORDER BY started ASC LIMIT 1',
            (session.session_id, session.native_session_id),
        ).fetchone() if session.native_session_id else None
        beneficial, gate_detail = await asyncio.to_thread(
            evaluate_size_benefit,
            store,
            session,
            previous,
            sizes['projected_bytes'],
            usage_reader=usage_reader,
            origin_turn=origin,
        )
        data.update(gate_detail)
        if not beneficial:
            data.update(
                sizes,
                decision='continue',
                reason='no_size_benefit',
                preparation_seconds=time.monotonic() - begin,
            )
            record(store, turn_id, data)
            return session, '', data

    data.update(
        sizes,
        decision='rebuild',
        reason=reason,
        preparation_seconds=time.monotonic() - begin,
        request_key=pending.get('request_key') if body and (marker is None or marker in body) else None,
        discarded_native=session.native_session_id if native_missing else None,
        **({'epoch_at': now} if cuts_history else {}),
    )
    record(store, turn_id, data)
    cfg = dict(session.config)
    if native_missing:
        cfg['native_sessions'] = {key: value for key, value in (cfg.get('native_sessions') or {}).items()
                                  if value != session.native_session_id}
    if cuts_history:
        # Fallback recovery during this attempt may only inspect this epoch.
        cfg.update(context_epoch_at=now, native_sessions={})
        cfg.pop('context_snapshot', None)
        cfg.pop('context_phase_checkpoint', None)
    # Local attempt only. The durable original remains available until started.
    return replace(session, native_session_id=None, config=cfg), body, data


def started(store, session_id, turn_id, data, native_id, runtime=None):
    if not data or not native_id:
        return
    data['new_native'] = native_id
    data['native_started_at'] = time.time()
    runtime = runtime or {}
    attempt = {
        'native_id': native_id,
        **{k: runtime[k] for k in ('harness', 'model', 'provider') if k in runtime},
    }
    attempts = data.setdefault('attempts', [])
    if attempt not in attempts:
        attempts.append(attempt)
    record(store, turn_id, data)
    if data['decision'] == 'rebuild':
        if discarded := data.get('discarded_native'):
            session = store.session(session_id)
            natives = session.config.get('native_sessions') or {}
            if discarded != native_id and discarded in natives.values():
                cfg = {**session.config, 'native_sessions': {k: v for k, v in natives.items() if v != discarded}}
                mode = store.db.execute('SELECT default_mode FROM sessions WHERE session_id=?', (session_id,)).fetchone()[0]
                store.put_session(replace(session, config=cfg), default_mode=mode)
        if data.get('request_key'):
            acknowledge(store, session_id, data['request_key'], epoch=data.get('epoch_at'), new_native=native_id)
        if not data.get('cold_read_failures') and not data.get('history_read_errors'):
            store.resolved('context-rebuild:' + session_id, {'native_session_id': native_id})
