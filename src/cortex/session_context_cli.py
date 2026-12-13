"""Read-only context watermarks for host-managed private work sessions."""
from __future__ import annotations

import argparse
from contextlib import closing, contextmanager
import glob
import json
import os
from pathlib import Path
import sqlite3
import subprocess
import sys
from urllib.parse import urlencode

from . import paths
from .wakeups import row_to_wakeup_dict
from .watch_view import one_line

THRESHOLD = 200_000


def require_private_cli():
    if os.environ.get("CORTEX_PUBLIC_SESSION") == "1":
        raise ValueError("This tool is available only in private workspaces")


def require_session_read(sid):
    # The task API owns cross-session visibility policy. Private PATH and
    # SQLite's read-only mode grant no authority to inspect another session.
    from .cli import _single_task_api_request, resolve_task_token

    unavailable = "Private work session unavailable"
    token = resolve_task_token(os.environ.get("CORTEX_TASK_TOKEN", ""))
    if not token:
        raise ValueError("An active Cortex task lease is required to check session visibility")
    base = os.environ.get("CORTEX_API_BASE_URL", "http://127.0.0.1:18184")
    try:
        code, reply = _single_task_api_request(
            base, token, "GET", "/cortex/v1/wakeups?" + urlencode({"session_id": sid, "limit": 1}),
            timeout=5,
        )
    except (OSError, RuntimeError, ValueError) as exc:
        raise ValueError("Could not verify session visibility; no snapshot read") from exc
    if code != 200 or reply.get("session_id") != sid:
        raise ValueError(unavailable)


def core_reader():
    db = sqlite3.connect(paths.resolve_core_db().resolve().as_uri() + "?mode=ro", uri=True, timeout=3)
    db.row_factory = sqlite3.Row
    return closing(db)


def command_json(argv, *, timeout=15):
    result = subprocess.run(argv, capture_output=True, text=True, timeout=timeout)
    if result.returncode:
        raise RuntimeError(one_line(result.stderr or result.stdout or f"exit {result.returncode}", 240))
    value = json.loads(result.stdout)
    if not isinstance(value, dict):
        raise ValueError("expected a JSON object")
    return value


def booking_command(*arguments):
    from cortex.plugin_registry import call
    command = call(None, 'booking_command_prefix')
    if not command:
        raise RuntimeError('booking plugin is not configured')
    return [*command, *arguments]


def booking_snapshot(sid):
    try:
        rows = command_json(booking_command("ls", "--json"))["bookings"]
        if not isinstance(rows, list):
            raise ValueError("invalid booking list")
        return [
            {k: row[k] for k in ("booking_id", "state", "pool", "owner_generation", "wakeup_request_key")}
            for row in rows if row.get("session_id") == sid
            and row.get("state") in {"active", "overrun_pending_review", "queued"}
        ], "ok"
    except (OSError, ValueError, KeyError, RuntimeError, subprocess.SubprocessError):
        return [], "unavailable"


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


def inspect_session(sid):
    require_private_cli()
    require_session_read(sid)
    with core_reader() as db:
        db.execute("BEGIN")  # one coherent read snapshot for Core metadata
        row = db.execute("SELECT data FROM sessions WHERE session_id=?", (sid,)).fetchone()
        session = json.loads(row["data"]) if row else {}
        cfg = session.get("config") or {}
        if not row or cfg.get("public") or cfg.get("semi_public"):
            raise ValueError("Private work session unavailable")
        turns = db.execute("SELECT count(*) FROM turns WHERE session_id=?", (sid,)).fetchone()[0]
        buffered = db.execute("SELECT count(*),min(created) FROM inbox WHERE session_id=? AND state='buffered'",
                              (sid,)).fetchone()
        watches = [row_to_wakeup_dict(w) for w in db.execute(
            "SELECT * FROM wakeups WHERE session_id=? AND state='armed' ORDER BY due_at, created_at", (sid,))]
    harness, native = session.get("harness"), session.get("native_session_id")
    last = peak = compactions = model = None
    try:
        if trace := native_path(harness, native, cfg):
            last, peak, compactions, model = native_watermark(trace, harness)
    except (OSError, ValueError, TypeError):
        pass  # missing native evidence is unknown, never a synthetic zero
    model = model or cfg.get("model") or ((cfg.get("harnesses") or {}).get(harness) or {}).get("model")
    bookings, booking_state = booking_snapshot(sid)
    return {
        "session_id": sid, "target": session.get('target'), "harness": harness, "model": model, "native_session_id": native,
        "input_tokens": last, "peak_input_tokens": peak, "threshold_tokens": THRESHOLD,
        "watermark": "UNKNOWN" if last is None else "HIGH_WATERMARK" if last >= THRESHOLD else "OK",
        "core_turns": turns, "native_compactions": compactions,
        "buffered_c2c_count": buffered[0], "oldest_buffered_at": buffered[1],
        "watches": watches, "bookings": bookings, "bookings_status": booking_state,
    }


def format_context(record):
    def metric(key):
        value = record[key]
        return f"{value:,}" if value is not None else "unknown"

    def listing(items, key, label):
        names = ", ".join(one_line(item[key], 64) for item in items[:5])
        return f"{label}: {len(items)}" + (f" ({names}{', …' if len(items) > 5 else ''})" if names else "")

    return "\n".join((
        f"session_id: {record['session_id']}",
        f"buffered_c2c_count: {record.get('buffered_c2c_count', 0)}",
        f"harness: {record['harness'] or '-'} | model: {record['model'] or '-'}",
        f"native_session_id: {record['native_session_id'] or '-'}",
        f"input_tokens: {metric('input_tokens')} last / {metric('peak_input_tokens')} peak | "
        f"{record['watermark']} (>= {THRESHOLD:,})",
        f"core_turns: {record['core_turns']} | native_compactions: {metric('native_compactions')}",
        listing(record["watches"], "request_key", "active_watches"),
        listing(record["bookings"], "booking_id", "active/queued_bookings")
        if record["bookings_status"] == "ok" else "active/queued_bookings: unavailable",
    ))


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    check = parser.add_subparsers(dest="command", required=True).add_parser("check")
    check.add_argument("session_id", nargs="?", default=os.environ.get("CORTEX_SESSION_ID"))
    check.add_argument("--json", action="store_true")
    args = parser.parse_args(argv)
    if not args.session_id:
        parser.error("provide a session ID or use an active Cortex session")
    try:
        record = inspect_session(args.session_id)
    except (ValueError, OSError, sqlite3.Error) as exc:
        print(f"cortex-ctx: {exc}", file=sys.stderr)
        return 1
    print(json.dumps(record, ensure_ascii=False, indent=2) if args.json else format_context(record))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
