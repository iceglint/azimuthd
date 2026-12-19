"""Best-effort native telemetry for Core turns; never changes rebuild policy."""
import asyncio
import json
from contextlib import closing, contextmanager
import glob
import re
import subprocess
from pathlib import Path
import sqlite3
import logging
import sys

from azimuthd.core.edge.ports import paths
from azimuthd.harnesses.agy.agy_accounts import valid_account_id

log = logging.getLogger(__name__)
from azimuthd.core.cognition.projection.context_rebuild.native import EMPTY


def supports_history_projection(session):
    """Native histories understood by the shipped retrieval projector."""
    return session.harness in ('codex', 'agy', 'dsh')


def prior_cursor(previous, native_id, engine, root):
    if not previous:
        return None
    data = previous if isinstance(previous, dict) else json.loads(previous['context_decision'] or '{}')
    source = data.get('native_telemetry_source') or {}
    return (data.get('native_telemetry_cursor')
            if source == {'native_id': native_id, 'engine': engine, 'home': str(root)} else None)


def native_home(session):
    from azimuthd.harnesses.common.common import environment
    cfg = session.config
    if session.harness == 'agy':
        # The selected adapter's HOME includes the actual account mirror.
        return paths.resolve_agy_cli_dir({**cfg, 'environment': environment(session)})
    if session.harness == 'dsh':
        return paths.resolve_dsh_home(cfg)
    return paths.resolve_codex_home(cfg)


def missing_codex_rollout(session):
    """Check the configured local Codex home, never a different worker's home."""
    from pathlib import Path
    import re

    native_id = session.native_session_id
    if session.harness != 'codex' or not re.fullmatch(r'[0-9a-fA-F-]{36}', native_id or ''):
        return False
    home = native_home(session)
    if not (home / 'sessions').is_dir() and not any(home.glob('state_*.sqlite')):
        return False
    retrieval = str(paths.service_tools() / 'local-retrieval')
    if Path(retrieval).is_dir() and retrieval not in sys.path:
        sys.path.insert(0, retrieval)
    try:
        from native_compaction import find_native
        find_native('codex', home, native_id)
    except FileNotFoundError:
        return True
    except ImportError:
        # A standalone install need not ship the site's telemetry tools.
        # If Codex has a state DB, defer to thread/resume rather than assume
        # an absent standard-layout file is the only possible rollout.
        return not any(home.glob('state_*.sqlite')) and native_path('codex', native_id, session.config) is None
    except (OSError, ValueError, OverflowError):
        # Leave an indeterminate local lookup to the actual thread/resume guard.
        return False
    return False


def _read(engine, root, native_id, since, cursor, opening):
    retrieval = str(paths.service_tools() / 'local-retrieval')
    if retrieval not in sys.path:
        sys.path.insert(0, retrieval)
    from native_compaction import find_native, read_native
    path, agy_db = find_native(engine, root, native_id)
    metrics, state = read_native(path, engine, since=since, cursor=cursor, agy_db=agy_db, opening=opening)
    metrics['turn_peak_input_tokens'] = metrics.pop('peak_input_tokens')
    metrics['turn_last_input_tokens'] = metrics.pop('last_input_tokens')
    return {**metrics, 'native_telemetry_cursor': state,
            'native_telemetry_source': {'native_id': native_id, 'engine': engine, 'home': str(root)}}


async def observe(session, native_id, since, *, previous=None, opening=None):
    if not native_id or session.harness not in ('codex', 'agy', 'dsh'):
        return dict(EMPTY)
    try:
        home = native_home(session)
        opened = prior_cursor(opening, native_id, session.harness, home)
        cursor = opened if opened is not None else prior_cursor(previous, native_id, session.harness, home)
        # Do not let archived files, a busy SQLite database, or a large cold
        # snapshot delay ordinary Turn delivery indefinitely.
        return await asyncio.wait_for(asyncio.to_thread(
            _read, session.harness, home, native_id, since, cursor, opened is not None), timeout=1)
    except Exception as exc:
        log.debug('native compaction observation unavailable engine=%s error=%s',
                  session.harness, type(exc).__name__)
        return dict(EMPTY)


def _elide_middle_preserving_ends(body: str, available_chars: int, session_id: str) -> str:
    """Last-resort middle elision inside rebuilt_history so tail `[cortex-input]` never truncates."""
    from azimuthd.core.cognition.projection.context_rebuild import START, END, HISTORY_GAP_NOTICE, _slice_ends_at_newlines
    if len(body) <= available_chars:
        return body
    notice = (
        f'\n\n[... historical middle elided to stay within AGY <USER_REQUEST> character budget; '
        f'see the original session {session_id} for full turns ...]\n\n'
    )
    prefix = START + '\n'
    if HISTORY_GAP_NOTICE in body:
        prefix += '\n' + HISTORY_GAP_NOTICE + '\n\n'
    suffix = '\n\n' + END
    min_chars = len(prefix) + len(notice) + len(suffix)
    if available_chars < min_chars:
        return ''
    inner = body.strip()
    if inner.startswith(START):
        inner = inner[len(START):].lstrip('\n')
    inner = inner.removeprefix(HISTORY_GAP_NOTICE).lstrip('\n')
    if inner.endswith(END):
        inner = inner[:-len(END)].rstrip('\n')
    # Allocate 45% to head (header + earliest owner intent) and 55% to newest context.
    middle = _slice_ends_at_newlines(inner, available_chars - min_chars, notice, head_ratio=0.45)
    return prefix + middle + suffix


def fit_agy_char_budget(
    session,
    body: str,
    sizes: dict,
    *,
    cards: list[dict] | None = None,
    items=(),
    checkpoint: str | None = None,
) -> tuple[str, dict]:
    """Guarantee AGY `<USER_REQUEST>` (`guidance + history + current_items`) stays under wire truncation."""
    from azimuthd.core.cognition.projection.context_rebuild import AGY_USER_REQUEST_CHAR_BUDGET, START, END, HISTORY_GAP_NOTICE, SHORT_HISTORY_GAP_NOTICE, _render_session
    if session.harness != 'agy':
        return body, sizes
    cfg = session.config or {}
    settings = cfg.get('context_rebuild') or {}
    budget = int(settings.get('agy_char_budget', AGY_USER_REQUEST_CHAR_BUDGET))
    from azimuthd.harnesses.common.common import item_text, resolve_agy_guidance

    task_mcp = bool((cfg.get('native_http_context') or {}).get('database'))
    guidance = resolve_agy_guidance(session, system_prompt_applied=True, task_mcp=task_mcp)
    items_chars = sum(
        len(item_text(it, native_audio=True, image_uris=not task_mcp, image_tools=task_mcp)) + 2
        for it in (items or ())
    )
    fixed_chars = len(guidance) + items_chars + 32
    available_chars = max(0, budget - fixed_chars)
    if len(body) <= available_chars:
        return body, {**sizes, 'agy_budget_applied': False, 'agy_available_chars': available_chars}

    # Step 1: progressively shrink recent verbatim window before touching individual turn text.
    prior_checkpoint = cfg.get('context_phase_checkpoint')
    checkpoints = tuple(dict.fromkeys(c for c in (checkpoint, prior_checkpoint) if c and c in body))
    if cards is not None and not checkpoints:
        for k in (2, 1, 0):
            cand_body, cand_sizes = _render_session(
                cards,
                session,
                recent_turns=k,
                short_history_bytes=0,
            )
            body, sizes = cand_body, cand_sizes
            if len(body) <= available_chars:
                return body, {
                    **sizes,
                    'agy_budget_applied': True,
                    'agy_recent_turns_kept': k,
                    'agy_available_chars': available_chars,
                }

    # Only typed checkpoint inputs are atomic, not marker-looking text from
    # history. A phase/epoch checkpoint must fit verbatim or not be applied.
    cut = sizes.get('projection_mode') in ('epoch', 'phase_cut')
    def join(*parts):
        return '\n\n'.join(filter(None, parts))

    remaining = body
    kept = ''
    if not cut:
        for block in checkpoints:
            remaining = remaining.replace(block, '', 1)
            candidate = join(kept, block)
            if len(candidate) <= available_chars:
                kept = candidate
    remaining = remaining.strip()
    budget_left = available_chars - (len(kept) + 2 if kept else 0)
    fitted_history = (_elide_middle_preserving_ends(remaining, budget_left, session.session_id)
                      if remaining and budget_left > 0 and not cut else '')
    history_omitted = bool(remaining and not fitted_history and not cut)
    incomplete = bool(sizes.get('history_incomplete') or (remaining and not fitted_history and not cut))
    if incomplete and HISTORY_GAP_NOTICE not in fitted_history and not cut:
        # A checkpoint or a large current input must not crowd out the fact
        # that this is only partial history. Prefer a notice on the wire.
        short_block = '\n'.join((START, SHORT_HISTORY_GAP_NOTICE, END))
        fitted_history = next((text for text in (short_block, SHORT_HISTORY_GAP_NOTICE)
                               if len(text) <= budget_left), '')
    fitted = join(fitted_history, kept)
    updated_sizes = {
        **sizes,
        'projected_bytes': len(fitted.encode('utf-8')),
        'projected_chars': len(fitted),
        'agy_budget_applied': True,
        'agy_middle_elided': True,
        'agy_available_chars': available_chars,
        'history_notice_out_of_band': incomplete and not fitted_history and not cut,
        'agy_history_omitted': history_omitted,
    }
    return fitted, updated_sizes


def archived_binding(session, default_index):
    """Recognize a known evicted native before automatic cache policy gates."""
    cfg = session.config.get('context_rebuild') or {}
    db = Path(cfg.get('cloud_archive_index') or default_index)
    if not db.is_file():
        return False
    nid = session.native_session_id
    try:
        with closing(sqlite3.connect(db.resolve().as_uri()+'?mode=ro', uri=True, timeout=0)) as conn:
            rows = conn.execute(
                "SELECT e.orig_path,p.project_slug FROM cloud_entries e JOIN cloud_packages p USING(package_id) "
                "WHERE p.domain='harness_session' AND instr(e.orig_path,?)>0", (nid,),
            ).fetchall()
    except sqlite3.Error:
        return False
    for original, slug in rows:
        path = Path(original)
        matched = (
            (session.harness == 'codex' and slug.startswith('harness-codex-') and path.name.endswith(f'-{nid}.jsonl'))
            or (session.harness == 'agy' and slug.startswith('harness-agy-brain') and (
                path.name == nid or path.parts[-5:] == (
                    'brain', nid, '.system_generated', 'logs', 'transcript.jsonl',
                )
            ))
            or (session.harness == 'dsh' and path.name.endswith('.jsonl.zstd') and path.parent.name == nid)
        )
        if matched and not path.exists():
            return True
    return False


def quota_exempt(session):
    """Use the effective attempt route, not the channel default or pinned choice."""
    from azimuthd.harnesses.common.custom_provider import definition

    cfg = session.config
    if session.harness == 'codex':
        from azimuthd.harnesses.common.custom_provider import codex_route_provider

        provider = codex_route_provider(cfg)
    elif session.harness == 'dsh':
        from azimuthd.harnesses.dsh.dsh_provider import route_provider

        provider = route_provider(cfg)
    else:
        provider = cfg.get('provider')
    namespace, separator, _ = str(cfg.get('model') or '').partition('/')
    names = dict.fromkeys((provider, namespace if separator else None))
    return any((definition(name, cfg) or {}).get('context_quota_exempt') is True
               for name in names if name)


def native_path(harness, native, cfg):
    if not native or native in {".", ".."} or Path(native).name != native:
        return None
    pattern = glob.escape(native)
    if harness == "codex":
        home = paths.resolve_codex_home(cfg)
        for folder, layout in (("sessions", "*/*/*/"), ("archived_sessions", "")):
            files = sorted((home / folder).glob(f"{layout}rollout-*-{pattern}.jsonl"), reverse=True)
            if files:
                return files[0]
    elif harness == "agy":
        trace = paths.resolve_agy_cli_dir(cfg) / "brain" / native / ".system_generated/logs/transcript.jsonl"
        if trace.is_file():
            return trace
    elif harness == "dsh":
        traces = (paths.resolve_dsh_home(cfg) / "sessions").glob(f"*/{pattern}/session*.jsonl.zstd")
        return max(traces, key=lambda path: path.stat().st_mtime_ns, default=None)
    return None


@contextmanager
def native_lines(path, harness):
    if harness != "dsh":
        with path.open("rb") as lines:
            yield lines
        return
    with subprocess.Popen(["zstd", "-dc", "--", str(path)], stdout=subprocess.PIPE,
                          stderr=subprocess.DEVNULL) as proc:
        try:
            yield proc.stdout
        except BaseException:
            proc.kill()
            raise
        if proc.wait() != 0:
            raise ValueError("failed to decode DSH native history")


def native_watermark(path, harness):
    last = peak = model = None
    events = replacements = window = 0
    markers = {
        "codex": (b'"token_count"', b'"compacted"', b'"context_compacted"', b'"turn_context"',
                  b'"token_usage_record"', b'"session_meta"'),
        "agy": (b'"PLANNER_RESPONSE"', b'"CHECKPOINT"'),
        "dsh": (b'"assistant/message"', b'"request/header"', b'"context/compacted"',
                b'"session/compacted"', b'"compaction"'),
    }[harness]
    with native_lines(path, harness) as lines:
        for line in lines:
            if not line.endswith(b"\n") or not any(marker in line for marker in markers):
                continue
            try:
                row = json.loads(line)
            except ValueError:
                continue
            kind = row.get("type")
            tokens = None
            if harness == "codex":
                p = row.get("payload") or {}
                if kind in {"session_meta", "turn_context", "compacted"}:
                    index = p.get("window_number", row.get("window_number"))
                    if type(index) is int:
                        window = max(window, index)
                if kind == "event_msg" and p.get("type") == "token_count":
                    tokens = (((p.get("info") or {}).get("last_token_usage")) or {}).get("input_tokens")
                elif kind == "token_usage_record":
                    tokens = (p.get("usage") or {}).get("input_tokens")
                elif kind == "turn_context":
                    model = p.get("model") or model
                elif kind == "compacted":
                    replacements += 1
                    tokens = ((p.get("latest_token_usage_record") or {}).get("usage") or {}).get("input_tokens")
                elif kind == "event_msg" and p.get("type") == "context_compacted":
                    events += 1
            elif harness == "agy":
                if kind == "PLANNER_RESPONSE" and type(row.get("input_tokens")) is int:
                    tokens = row["input_tokens"] + (row.get("cache_read_tokens") or 0)
                    model = row.get("model") or model
                elif kind == "CHECKPOINT":
                    events += 1
            else:
                data = row.get("data") or {}
                usage = data.get("usage") or {}
                if kind == "assistant/message" and type(usage.get("inputTokens")) is int:
                    tokens = usage["inputTokens"] + usage.get("cacheReadTokens", 0) + usage.get("cacheWriteTokens", 0)
                elif kind == "request/header":
                    model = ((data.get("header") or {}).get("config") or {}).get("model") or model
                elif kind in {"context/compacted", "session/compacted", "compaction"}:
                    events += 1
            if type(tokens) is int and tokens >= 0:
                last = tokens
                peak = tokens if peak is None else max(peak, tokens)
    # Codex records both the persisted replacement and the corresponding event.
    return last, peak, max(events, replacements, window), model


def model_family(session):
    cfg = session.config
    model = str(cfg.get('model') or '').lower()
    provider = str(cfg.get('provider') or '').lower()
    if 'deepseek' in model:
        family = 'deepseek'
    elif re.search(r'gemini-\d+(?:\.\d+)*-flash(?:-|$)', model):
        family = 'gemini-flash'
    elif model.startswith(('gpt-', 'o1', 'o3', 'o4')) and (
        provider == 'openai' or (session.harness == 'codex' and not provider)
    ):
        family = 'openai'
    else:
        family = None
    return family


def rebuild_default_model(harness):
    return 'deepseek-flash' if harness == 'dsh' else None


def early_watermark_hint(session):
    return session.harness == 'codex'
