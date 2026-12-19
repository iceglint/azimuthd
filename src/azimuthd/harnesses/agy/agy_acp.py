"""Canonical Antigravity ACP (``agy acp``) and ``stream-json`` protocol core.

Shared across Slack and QQ Controllers so session lifecycle, two-layer
``session/resume`` replay isolation, automatic ``stream-json`` fallback for
non-ACP catalog models (such as Claude / GPT-OSS) with per-session Lifecycle
Hook active-turn ``steer``, historical error reconciliation, and process-group
teardown obey one verified implementation.
"""
from __future__ import annotations

import asyncio
import re
from contextlib import closing
import inspect
import json
import os
from pathlib import Path
import shutil
import signal
import sqlite3
import sys
import tempfile
from typing import Any, Awaitable, Callable, Mapping, Sequence

from azimuthd.core.edge.ports.contracts import CortexError
# Kept available here for the existing AGY/DSH callers.
from azimuthd.core.edge.ports.provider_refusal import OUTPUT_SAFETY_REFUSAL_TEXT, PROMPT_SAFETY_REFUSAL_TEXT, content_safety_refusal_kind, translate_content_safety_refusal
from azimuthd.harnesses.agy.agy_launch import acp_command, launch_environment
from azimuthd.harnesses.common.stream_diff import StreamFileChanges

ACP_CORE_VERSION = "2026-11-01-agy-acp-core-v2"

_EFFORT_SUFFIXES = ("minimal", "low", "medium", "high", "xhigh", "max")
_CLI_EFFORT_VALUES = frozenset({"low", "medium", "high", "xhigh", "max"})
_STREAM_JSON_MODELS: set[tuple[str, str]] = set()
_EOF_GRACE_SECONDS = 2.0
_TERM_GRACE_SECONDS = 4.0


def _process_start(pid):
    try:
        stat = Path(f'/proc/{pid}/stat').read_text().rsplit(')', 1)[1].split()
        return stat[19] if stat[0] != 'Z' else None
    except (OSError, IndexError):
        return None


def _native_descendants(pid):
    """Include native commands which called setsid and left the ACP process group."""
    found, pending = {}, [pid]
    while pending:
        parent = pending.pop()
        try:
            tasks = list(Path(f'/proc/{parent}/task').iterdir())
        except OSError:
            continue
        for task in tasks:
            try:
                children = (task / 'children').read_text().split()
            except OSError:
                continue
            for raw in children:
                child = int(raw)
                if child not in found:
                    started = _process_start(child)
                    if started is not None:
                        found[child] = started; pending.append(child)
    return found


async def _stop_native_descendants(children):
    def remaining():
        return [pid for pid, started in children.items() if _process_start(pid) == started]
    def stop(pids, sig):
        for pid in pids:
            try:
                os.kill(pid, sig)
            except ProcessLookupError:
                pass
    stop(remaining(), signal.SIGTERM)
    until = asyncio.get_running_loop().time() + 2
    while remaining() and asyncio.get_running_loop().time() < until:
        await asyncio.sleep(.05)
    stop(remaining(), signal.SIGKILL)


async def _retire_process(process, close_process_group):
    retire_group = close_process_group and process.returncode is None
    children = _native_descendants(process.pid) if retire_group else {}
    stdin = process.stdin
    if stdin is not None:
        stdin.close()
    if process.returncode is None and (stdin is None or not await _wait_for_exit(process, _EOF_GRACE_SECONDS)):
        if close_process_group:
            children.update(_native_descendants(process.pid))
        try:
            # Give AGY's own MCP manager the signal first. Signalling all
            # children here tears down live MCP transports underneath it.
            process.terminate()
        except ProcessLookupError:
            pass
        if not await _wait_for_exit(process, _TERM_GRACE_SECONDS):
            if close_process_group:
                children.update(_native_descendants(process.pid))
            try:
                if close_process_group:
                    os.killpg(process.pid, signal.SIGKILL)
                else:
                    process.kill()
            except ProcessLookupError:
                pass
    # Both native launches use start_new_session. Children may start during
    # the EOF grace period, after the snapshot. Once the leader is gone the
    # isolated process group still owns those children and their pipe ends.
    if retire_group and await _wait_for_exit(process, _TERM_GRACE_SECONDS):
        try:
            os.killpg(process.pid, signal.SIGTERM)
            await asyncio.sleep(.1)
            os.killpg(process.pid, signal.SIGKILL)
        except ProcessLookupError:
            pass
    if children:
        await _stop_native_descendants(children)
    await process.wait()


async def _wait_for_exit(process, seconds):
    # asyncio's process.wait() may also wait for pipe EOF. A descendant that
    # inherited a pipe must not make an already-exited AGY look stuck.
    loop = asyncio.get_running_loop()
    deadline = loop.time() + seconds
    while process.returncode is None:
        remaining = deadline - loop.time()
        if remaining <= 0:
            return False
        await asyncio.sleep(min(remaining, .025))
    return True


async def _discard_stdout(stdout):
    while await stdout.read(65536):
        pass

_STEER_HOOK_CLIENT_SCRIPT = """#!/usr/bin/env python3
import json
import os
import socket
import sys

event_name = sys.argv[1] if len(sys.argv) > 1 else "Unknown"
sock_path = sys.argv[2] if len(sys.argv) > 2 else ""
raw_stdin = sys.stdin.read()
try:
    payload = json.loads(raw_stdin) if raw_stdin.strip() else {}
except Exception:
    payload = {}

default_resp = {"decision": "allow"} if event_name == "PreToolUse" else {}
if not sock_path or not os.path.exists(sock_path):
    sys.stdout.write(json.dumps(default_resp) + "\\n")
    sys.stdout.flush()
    sys.exit(0)

resp = dict(default_resp)
try:
    with socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as sock:
        sock.settimeout(5.0)
        sock.connect(sock_path)
        req = {"hook_event": event_name, "payload": payload}
        sock.sendall((json.dumps(req, ensure_ascii=False) + "\\n").encode("utf-8"))
        chunks = []
        while True:
            data = sock.recv(65536)
            if not data:
                break
            chunks.append(data)
            if b"\\n" in data:
                break
        if chunks:
            first_line = b"".join(chunks).decode("utf-8", "replace").splitlines()[0]
            if first_line.strip():
                parsed = json.loads(first_line)
                if isinstance(parsed, dict):
                    resp = parsed
except Exception:
    resp = dict(default_resp)

# This observer must not introduce an approval request or deny tools when its
# coordinator is unavailable. Native permissions and other hooks still apply.
if event_name == "PreToolUse":
    resp.setdefault("decision", "allow")

sys.stdout.write(json.dumps(resp, ensure_ascii=False) + "\\n")
sys.stdout.flush()
"""


def _command_identity_key(command: Sequence[str]) -> str:
    parts: list[str] = []
    for token in command:
        if token == "acp" or token.startswith("-"):
            break
        resolved = token
        stat_tag = ""
        try:
            resolved = os.path.realpath(token)
            st = os.stat(resolved)
            stat_tag = f":{st.st_mtime_ns}:{st.st_size}"
        except OSError:
            pass
        parts.append(f"{resolved}{stat_tag}")
    return "\0".join(parts) if parts else (str(command[0]) if command else "")


def _is_model_unavailable_rpc_error(err: "AgyAcpError") -> bool:
    if err.code != "rpc_error":
        return False
    detail = (err.detail or "").lower()
    if "not available" in detail or "unsupported model" in detail or "unknown model" in detail:
        return True
    if isinstance(err.rpc_error, Mapping) and err.rpc_error.get("code") == -32602:
        return "model" in detail
    return False


def native_boundary(database: Path) -> int | None:
    """Read the highest monotonic step ``idx`` from a native AGY conversation DB in read-only mode."""
    database = Path(database)
    if not database.is_file():
        return None
    try:
        with closing(sqlite3.connect(f"{database.as_uri()}?mode=ro", uri=True)) as db:
            row = db.execute("SELECT COALESCE(MAX(idx), -1) FROM steps").fetchone()
            return int(row[0]) if row is not None else None
    except (sqlite3.Error, OSError, ValueError):
        return None


def _matches_projected_responses(
    response_text: str,
    ordered_raw_texts: list[str],
) -> bool:
    stripped_response = response_text.strip()
    non_empty = [raw for raw in ordered_raw_texts if raw.strip()]
    if not non_empty:
        return False
    if not stripped_response:
        return True
    if non_empty[-1].strip() == stripped_response:
        return True
    if "".join(non_empty).strip() == stripped_response:
        return True
    stripped_parts = [raw.strip() for raw in non_empty]
    return any(
        separator.join(stripped_parts).strip() == stripped_response
        for separator in ("", "\n", "\n\n")
    )


def historical_error_completion(
    database: Path,
    boundary: int | None,
    result: Mapping[str, Any],
    completed: Mapping[int, str],
    *,
    auto_indexed: bool = False,
) -> dict[str, Any] | None:
    """Reconcile a stale error only against a completed native business response.

    Returns evidence only when a native ``step_type = 17`` recorded the exact
    error before the final response, while the current turn after ``boundary``
    recorded one completed user input (``step_type = 14``), zero unfinished
    steps, and a terminal ``step_type = 15`` response matching result["response"].
    Current-turn errors are allowed only for explicit, completed native retry
    messages followed by that response. A retry record is not a terminal failure.
    """
    database = Path(database)
    error = result.get("error")
    response = result.get("response")
    if (
        boundary is None
        or result.get("status") != "ERROR"
        or result.get("finished_reason") != "error"
        or not isinstance(error, str)
        or not error
        or not isinstance(response, str)
        or not response.strip()
        or not completed
    ):
        return None
    ordered_indices = [idx for idx in sorted(completed) if completed[idx].strip()]
    if not ordered_indices:
        return None
    index = ordered_indices[-1]
    terminal_text = completed[index].strip()
    if not _matches_projected_responses(
        response, [completed[idx] for idx in ordered_indices]
    ):
        return None
    if not database.is_file():
        return None
    try:
        with closing(sqlite3.connect(f"{database.as_uri()}?mode=ro", uri=True)) as db:
            db.execute('BEGIN')
            previous = db.execute(
                """SELECT idx FROM steps
                   WHERE idx < (SELECT MAX(idx) FROM steps)
                     AND step_type = 17 AND instr(step_payload, ?) > 0
                   ORDER BY idx DESC LIMIT 1""",
                (error.encode("utf-8"),),
            ).fetchone()
            inputs = db.execute(
                "SELECT idx, status FROM steps WHERE idx > ? AND step_type = 14",
                (boundary,),
            ).fetchall()
            latest = db.execute(
                """SELECT idx, step_type, status, instr(step_payload, ?)
                   FROM steps ORDER BY idx DESC LIMIT 1""",
                (terminal_text.encode("utf-8"),),
            ).fetchone()
            current_errors = _project_error_steps(db.execute(
                "SELECT idx,status,step_payload FROM steps WHERE idx > ? AND step_type = 17 ORDER BY idx",
                (boundary,),
            ).fetchall())
            unfinished = db.execute(
                "SELECT 1 FROM steps WHERE idx > ? AND status NOT IN (3, 6, 7, 12) LIMIT 1",
                (boundary,),
            ).fetchone()
            if (
                not previous
                or len(inputs) != 1
                or inputs[0][1] != 3
                or unfinished
                or not latest
                or latest[1:3] != (15, 3)
                or latest[3] <= 0
                or not (boundary < inputs[0][0] < latest[0])
                or any(step['status'] != 3 or step['idx'] >= latest[0]
                       or not _native_retry_error(step)
                       for step in current_errors)
            ):
                return None
            if not auto_indexed and latest[0] != index:
                return None
            response_index = int(latest[0]) if auto_indexed else index
    except (sqlite3.Error, OSError, ValueError):
        return None
    proof = {
        "kind": "recovered_native_retry" if current_errors else "historical_native_error",
        "native_status": result["status"],
        "native_finished_reason": result["finished_reason"],
        "boundary": boundary,
        "input_index": int(inputs[0][0]),
        "response_index": response_index,
    }
    proof['historical_error_index' if previous[0] <= boundary else 'recovered_error_index'] = int(previous[0])
    if current_errors:
        proof['retry_error_indices'] = [step['idx'] for step in current_errors]
    return proof


from azimuthd.harnesses.common.common import classify_failure_code


def failure_code(value: Any) -> str:
    """Classify volatile native diagnostics without publishing their raw content."""
    return classify_failure_code(value)


_QUOTA_RESET_TEXT = (
    r"Resets in \d+(?:\.\d+)?\s*[dhms](?:\s*\d+(?:\.\d+)?\s*[dhms])*\.\s*"
)
# The Gemini and Claude families report the same exhaustion event with
# different wording. Both are terminal refusals only when the whole value is
# the banner; ordinary discussion or a quoted banner keeps its answer.
_QUOTA_REFUSAL_RE = re.compile(
    r"\s*(?:⚠\ufe0f?\s*)?(?:"
    r"Individual quota reached\.\s*"
    r"Please upgrade your subscription to increase your limits\.\s*"
    + _QUOTA_RESET_TEXT +
    r"|Third-party quota reached\.\s*"
    r"Please switch to Gemini models or upgrade your subscription to increase your limits\.\s*"
    r"(?:" + _QUOTA_RESET_TEXT + r")?"
    r"|Your AI credits balance is too low to continue\.\s*"
    r")",
    flags=re.IGNORECASE,
)


def quota_refusal(value: str) -> bool:
    """Recognize AGY's native quota/credits-only reply, not discussion/quotes of it."""
    return isinstance(value, str) and _QUOTA_REFUSAL_RE.fullmatch(value) is not None


def step_failure_code(error_steps) -> tuple[str, str] | None:
    """Classify an outage proven only by the latest recorded native error step.

    ACP can end a turn with no assistant text, no banner and no RPC error while
    the native step table still records the upstream refusal (observed with the
    Claude family's third-party 429). Only the latest evidence-bearing step is
    trusted: an earlier retry that later produced output is not terminal.
    """
    from azimuthd.harnesses.common.errors import classify_harness_error
    for step in reversed(list(error_steps or ())):
        detail = str(step.get('full_error') or step.get('short_error') or '').strip()
        if not detail:
            continue
        failure = classify_harness_error(detail)
        return (failure.code, detail) if failure.retryable or failure.can_failover else None
    return None


def terminal_error_banner(value: str) -> bool:
    """Recognize AGY's native terminal execution error banner."""
    if not isinstance(value, str):
        return False
    return (
        re.fullmatch(
            r"\s*(?:⚠\ufe0f?\s*)?Agent execution terminated due to error\.\s*",
            value,
            flags=re.IGNORECASE,
        )
        is not None
    )


_AGY_RETRY_BANNER_RE = re.compile(
    r"(?:^\s*|\r?\n)[ \t]*⚠\ufe0f?[ \t]*(?:"
    r"(?:Your previous response|A response attempt) was blocked by content safety filters:[\s\S]*?"
    r"(?:Please provide a response that complies with content policies, or briefly explain to the user why you cannot help with this request\.?\r?\n)?"
    r"Retries remaining:[ \t]*\d+\.?"
    r"|There was a problem\.[ \t]*\r?\nError Message:[\s\S]*?\r?\nRetries remaining:[ \t]*\d+\.?"
    r"|[^\n]*Do not do parallel tool calls[^\n]*\r?\nRetries remaining:[ \t]*\d+\.?"
    r"|[^\n]+(?:\r?\n[^\n]+)?\r?\nRetries remaining:[ \t]*\d+\.?"
    r"|model output error:[ \t]*[^\n]+"
    r"|Model produced invalid output\."
    r"|API error \(attempt \d+\):[ \t]*[^\n]+"
    r")[ \t]*(?:\r?\n)?",
    flags=re.IGNORECASE,
)


def is_agy_retry_banner(value: str) -> bool:
    """Return True when ``value`` consists solely of one or more AGY internal retry banners."""
    if not isinstance(value, str) or "⚠" not in value:
        return False
    cleaned = _AGY_RETRY_BANNER_RE.sub("", value)
    return cleaned != value and not cleaned.strip()


def _native_retry_error(step):
    # Raw ERROR_MESSAGE records omit the presentation-only warning glyph and
    # API quota diagnostics span multiple lines (metric, limit and RetryInfo).
    # The native "API error (attempt N)" header identifies the retry event.
    for field in ('short_error', 'full_error'):
        value = step.get(field) or ''
        if re.match(r'\s*(?:⚠\ufe0f?\s*)?API error \(attempt \d+\):', value, re.IGNORECASE):
            return True
        if is_agy_retry_banner(value) or is_agy_retry_banner('⚠ ' + value):
            return True
    return False


_AGY_INLINE_RECOVERED_STATUS_RE = re.compile(
    r"(?:^\s*|\r?\n)[ \t]*⚠\ufe0f?[ \t]*(?:"
    r"RESOURCE_EXHAUSTED|UNAVAILABLE|DEADLINE_EXCEEDED|INTERNAL|ABORTED|UNKNOWN"
    r") \(code \d+\):[ \t]*[^\n]*\r?\n(?=\s*[^\s⚠])",
    flags=re.IGNORECASE,
)


def strip_agy_retry_banners(value: str) -> str:
    """Remove AGY ``step_type = 17`` internal retry banners while preserving real assistant text."""
    if not isinstance(value, str) or "⚠" not in value:
        return value
    cleaned = value
    while True:
        next_val = _AGY_RETRY_BANNER_RE.sub("", cleaned)
        next_val = _AGY_INLINE_RECOVERED_STATUS_RE.sub("", next_val)
        if next_val == cleaned:
            break
        cleaned = next_val
    return cleaned


def is_agy_system_banner(value: str) -> bool:
    """Return True if ``value`` is a known AGY internal retry, quota, terminal error, or safety banner."""
    if not isinstance(value, str) or not value.strip():
        return False
    return (
        is_agy_retry_banner(value)
        or quota_refusal(value)
        or terminal_error_banner(value)
        or content_safety_refusal_kind(value) is not None
    )


def _decode_proto_fields(data: bytes):
    pos = 0
    length = len(data)
    while pos < length:
        value = 0
        for shift in range(0, 70, 7):
            if pos >= length:
                return
            byte = data[pos]
            pos += 1
            value |= (byte & 127) << shift
            if byte < 128:
                break
        else:
            return
        number, wire = value >> 3, value & 7
        if not number:
            return
        if wire == 0:
            for _ in range(10):
                if pos >= length:
                    return
                byte = data[pos]
                pos += 1
                if byte < 128:
                    break
        elif wire in (1, 2, 5):
            if wire == 2:
                size = 0
                for shift in range(0, 70, 7):
                    if pos >= length:
                        return
                    byte = data[pos]
                    pos += 1
                    size |= (byte & 127) << shift
                    if byte < 128:
                        break
                else:
                    return
            else:
                size = 8 if wire == 1 else 4
            if pos + size > length:
                return
            yield number, wire, data[pos : pos + size]
            pos += size
        else:
            return


def query_agy_steps_after_boundary(
    database: Path | str | None,
    boundary: int | None,
    select_columns: str,
    where_tail: str,
    params: tuple[Any, ...] = (),
    *,
    require_nonneg_boundary: bool = False,
) -> list[tuple[Any, ...]] | None:
    """Read rows from an AGY SQLite ``steps`` table with ``idx > boundary`` in read-only mode."""
    if database is None:
        return None
    if require_nonneg_boundary and (boundary is None or boundary < 0):
        return None
    db_path = Path(database)
    if not db_path.is_file():
        return None
    cutoff = -1 if boundary is None else int(boundary)
    try:
        with closing(sqlite3.connect(f"{db_path.resolve().as_uri()}?mode=ro", uri=True, timeout=2.0)) as db:
            return db.execute(
                f"SELECT {select_columns} FROM steps WHERE idx > ? {where_tail}",
                (cutoff, *params),
            ).fetchall()
    except (sqlite3.Error, OSError, UnicodeDecodeError, ValueError):
        return None


def post_boundary_error_steps(
    database: Path | None, boundary: int | None
) -> list[dict[str, Any]]:
    """Read ``step_type = 17`` (``ERROR_MESSAGE``) steps recorded after ``boundary``."""
    rows = query_agy_steps_after_boundary(
        database, boundary, "idx, status, step_payload", "AND step_type = 17 ORDER BY idx"
    )
    return _project_error_steps(rows) if rows else []


def _project_error_steps(rows):
    """Project errors from an existing native snapshot without opening another read."""
    results = []
    for idx, status, payload in rows:
        short_error = ""
        full_error = ""
        for fn, wt, val in _decode_proto_fields(bytes(payload or b"")):
            if fn == 24 and wt == 2:
                for fn2, wt2, val2 in _decode_proto_fields(val):
                    if fn2 == 1 and wt2 == 2 and not short_error:
                        short_error = val2.decode("utf-8", "replace").strip()
                    elif fn2 == 3 and wt2 == 2:
                        for fn3, wt3, val3 in _decode_proto_fields(val2):
                            if fn3 == 1 and wt3 == 2:
                                short_error = val3.decode("utf-8", "replace").strip()
                            elif fn3 == 2 and wt3 == 2:
                                full_error = val3.decode("utf-8", "replace").strip()
        results.append(
            {
                "idx": int(idx),
                "status": int(status),
                "short_error": short_error,
                "full_error": full_error,
            }
        )
    return results


def strip_agy_step_errors(
    value: str, error_steps: Sequence[Mapping[str, Any]]
) -> str:
    """Strip any ``⚠ <step_17_error>`` banners matching recorded ``step_type = 17`` rows."""
    cleaned = strip_agy_retry_banners(value)
    if not isinstance(cleaned, str) or "⚠" not in cleaned or not error_steps:
        return cleaned
    for step in error_steps:
        for key in ("full_error", "short_error"):
            err_text = str(step.get(key) or "").strip()
            if not err_text:
                continue
            pattern = re.compile(
                r"(?:^\s*|\r?\n)[ \t]*⚠\ufe0f?[ \t]*"
                + re.escape(err_text)
                + r"[ \t]*(?:\r?\n)?",
            )
            cleaned = pattern.sub("", cleaned)
    return cleaned


def acp_chunk_text(update: Mapping[str, Any]) -> str:
    """Extract text delta from an ACP ``session/update`` payload."""
    content = update.get("content")
    if isinstance(content, Mapping):
        if content.get("type", "text") != "text":
            return ""
        text = content.get("text")
        if text is None:
            return ""
        if isinstance(text, str):
            return text
        return ""
    text = update.get("text")
    if isinstance(text, str):
        return text
    return ""


_ACP_METADATA_UPDATES = frozenset(
    {
        "session_info_update",
        "available_commands_update",
        "current_mode_update",
        "config_option_update",
    }
)
_ACP_HISTORY_UPDATES = frozenset(
    {
        "user_message_chunk",
        "agent_thought_chunk",
        "agent_message_chunk",
        "tool_call",
        "tool_call_update",
    }
)
_ACP_TURN_PROGRESS_UPDATES = frozenset(
    {
        "agent_thought_chunk",
        "agent_message_chunk",
        "tool_call",
        "tool_call_update",
        "usage_update",
    }
)


def _post_boundary_has_user_input(
    database: Path, boundary: int | None
) -> bool | None:
    """Return whether ``database`` recorded a ``step_type = 14`` user input after ``boundary``."""
    rows = query_agy_steps_after_boundary(
        database, boundary, "1", "AND step_type = 14 LIMIT 1"
    )
    return None if rows is None else bool(rows)


class AgyAcpError(RuntimeError):
    """Structured error raised by the canonical Antigravity ACP client."""

    def __init__(
        self,
        code: str,
        detail: str | None = None,
        *,
        status: str | None = None,
        finished_reason: str | None = None,
        stderr_tail: str | None = None,
        rpc_error: Any = None,
    ) -> None:
        self.code = code
        self.detail = detail
        self.status = status
        self.finished_reason = finished_reason
        self.stderr_tail = stderr_tail
        self.rpc_error = rpc_error
        super().__init__("agy: " + code + (f" ({detail})" if detail else ""))


class AgySteerRejectedError(AgyAcpError):
    """Raised before writing to stdin when the active AGY turn cannot accept steer."""


def _silence_future(fut: asyncio.Future[Any]) -> None:
    if not fut.cancelled():
        fut.exception()


class _StreamSteerCoordinator:
    """Per-session Lifecycle Hook coordinator enabling active-turn ``steer`` on ``stream-json``."""

    def __init__(
        self,
        *,
        on_turn_closing: Callable[[], None],
        on_turn_reopened: Callable[[], None] | None = None,
        steer_rejected_factory: Callable[[str, str], Exception],
        file_changes: StreamFileChanges | None = None,
    ) -> None:
        self.file_changes = file_changes
        self._on_turn_closing = on_turn_closing
        self._on_turn_reopened = on_turn_reopened
        self._steer_rejected_factory = steer_rejected_factory
        self.hook_dir: Path | None = None
        self.sock_path: Path | None = None
        self._server: asyncio.AbstractServer | None = None
        self._gate: str = "idle"  # idle | open | closing
        self._turn_id: str = ""
        self._conversation_id: str = ""
        self._pending: list[str] = []
        self._accepted_count: int = 0
        self._injected_count: int = 0
        self._stop_continuations: int = 0

    @property
    def is_gate_open(self) -> bool:
        return self._gate == "open"

    @property
    def uninjected_count(self) -> int:
        return max(len(self._pending), self._accepted_count - self._injected_count)

    async def start(self) -> Path:
        await self.close()
        raw_dir = tempfile.mkdtemp(prefix=f"agy-steer-{os.geteuid()}-", dir="/tmp")
        os.chmod(raw_dir, 0o700)
        hook_dir = Path(raw_dir)
        (hook_dir / ".git").mkdir(mode=0o700, exist_ok=True)
        agents_dir = hook_dir / ".agents"
        agents_dir.mkdir(mode=0o700, exist_ok=True)
        sock_path = hook_dir / "s.sock"
        hook_py = agents_dir / "steer_hook.py"
        hook_py.write_text(_STEER_HOOK_CLIENT_SCRIPT, encoding="utf-8")
        hook_py.chmod(0o700)

        hooks_cfg = {
            "hooks": {
                ev_name: [
                    {
                        "type": "command",
                        "command": f'"{sys.executable}" -S "{hook_py}" {ev_name} "{sock_path}"',
                        "timeout": 10,
                    }
                ]
                for ev_name in ("PreInvocation", "PostInvocation", "Stop")
            }
        }
        hooks_cfg["hooks"].update({ev: [{"matcher": "*", "hooks": [{
            "type": "command",
            "command": f'"{sys.executable}" -S "{hook_py}" {ev} "{sock_path}"',
            "timeout": 10}]}] for ev in ("PreToolUse", "PostToolUse")})
        hooks_json_path = agents_dir / "hooks.json"
        hooks_json_path.write_text(
            json.dumps(hooks_cfg, ensure_ascii=False, indent=2) + "\n",
            encoding="utf-8",
        )
        hooks_json_path.chmod(0o600)

        self._server = await asyncio.start_unix_server(
            self._handle_client, path=str(sock_path)
        )
        os.chmod(sock_path, 0o600)
        self.hook_dir = hook_dir
        self.sock_path = sock_path
        return hook_dir

    def open_turn(self, turn_id: str | None, conversation_id: str) -> None:
        self._gate = "open"
        self._turn_id = turn_id or ""
        self._conversation_id = conversation_id
        self._pending.clear()
        self._accepted_count = 0
        self._injected_count = 0
        self._stop_continuations = 0

    def close_turn(self) -> None:
        self._gate = "idle"
        self._turn_id = ""
        self._conversation_id = ""
        self._pending.clear()
        self._accepted_count = 0
        self._injected_count = 0
        self._stop_continuations = 0

    def can_accept_steer(self, expected_turn_id: str) -> bool:
        return (
            self._gate == "open"
            and bool(expected_turn_id)
            and self._turn_id == expected_turn_id
        )

    def enqueue_steer(self, expected_turn_id: str, prompt: str) -> None:
        if not self.can_accept_steer(expected_turn_id):
            raise self._steer_rejected_factory(
                "steer_rejected",
                f"turn {expected_turn_id} is no longer accepting steer",
            )
        self._pending.append(prompt)
        self._accepted_count += 1

    def _handle_hook_event(self, req: Mapping[str, Any]) -> dict[str, Any]:
        ev = str(req.get("hook_event") or "")
        payload = req.get("payload") if isinstance(req.get("payload"), Mapping) else {}
        # Native subagents can run the same workspace hooks. Their callbacks
        # must not inject owner steer, move the owner's turn gate, or record
        # their file tools as part of the owner's turn.
        if not self._conversation_id or payload.get("conversationId") != self._conversation_id:
            return {"decision": "allow"} if ev == "PreToolUse" else {}
        if ev in ("PreInvocation", "PreToolUse", "PostToolUse", "PostInvocation") and self._gate == "closing" and self._turn_id:
            self._gate = "open"
            if self._on_turn_reopened is not None:
                self._on_turn_reopened()
        if ev in ("PreToolUse", "PostToolUse"):
            if self._gate == "open" and self.file_changes is not None:
                try:
                    if ev == "PreToolUse":
                        self.file_changes.before(payload)
                    else:
                        self.file_changes.after(payload)
                except Exception as exc:
                    self.file_changes.errors.add(type(exc).__name__)
            # allow delegates to later hooks and the native permission policy.
            # ask forces interaction and can block headless stream-json tools.
            return {"decision": "allow"} if ev == "PreToolUse" else {}
        if ev == "PreInvocation":
            if self._gate == "open" and self._pending:
                msgs = list(self._pending)
                self._pending.clear()
                self._injected_count += len(msgs)
                self._stop_continuations = 0
                return {"injectSteps": [{"userMessage": m} for m in msgs]}
            return {}
        if ev == "PostInvocation":
            if self._gate == "open" and self._pending:
                msgs = list(self._pending)
                self._pending.clear()
                self._injected_count += len(msgs)
                self._stop_continuations = 0
                return {
                    "injectSteps": [{"userMessage": m} for m in msgs],
                    "terminationBehavior": "force_continue",
                }
            return {}
        if ev == "Stop":
            reason = str(payload.get("terminationReason") or "")
            if (
                reason in ("", "NO_TOOL_CALL")
                and self._gate == "open"
                and self._pending
                and self._stop_continuations < 8
            ):
                self._stop_continuations += 1
                return {
                    "decision": "continue",
                    "reason": "Pending user steer message arrived before turn completion.",
                }
            self._gate = "closing"
            self._on_turn_closing()
            return {}
        return {}

    async def _handle_client(
        self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter
    ) -> None:
        try:
            raw = await asyncio.wait_for(reader.readline(), timeout=5.0)
            req = json.loads(raw.decode("utf-8", errors="replace")) if raw else {}
            resp = (
                self._handle_hook_event(req) if isinstance(req, Mapping) else {}
            )
            writer.write((json.dumps(resp, ensure_ascii=False) + "\n").encode("utf-8"))
            await writer.drain()
        except Exception:
            try:
                writer.write(b"{}\n")
                await writer.drain()
            except Exception:
                pass
        finally:
            writer.close()
            try:
                await writer.wait_closed()
            except Exception:
                pass

    async def close(self) -> None:
        self.close_turn()
        server = self._server
        self._server = None
        if server is not None:
            server.close()
            try:
                await server.wait_closed()
            except Exception:
                pass
        hook_dir = self.hook_dir
        self.hook_dir = None
        self.sock_path = None
        if hook_dir is not None:
            shutil.rmtree(hook_dir, ignore_errors=True)


class AgyAcpSession:
    """Persistent ``agy acp`` / ``stream-json`` client bound to one conversation.

    Uses ``agy acp`` as the primary transport and implements a two-layer
    ``session/resume`` replay barrier:
    1. **Layer A (Startup Replay Drain)**: After ``session/resume`` and model/config
       negotiation, drains pre-turn ``session/update`` replay notifications until
       ``session_info_update`` plus a quiet settle window (or fallback quiet window).
    2. **Layer B (Causal Prompt-Echo Gate)**: On the first turn after resuming a
       non-empty conversation, suppresses any late asynchronous replay notifications
       arriving before the exact ``user_message_chunk`` echo of ``session/prompt``.

    When the requested model is exposed by ``agy models`` (e.g. Claude / GPT-OSS)
    but filtered out of ``agy acp``'s ``availableModels``, transparently falls
    back to persistent ``--input-format stream-json --output-format stream-json``
    with a per-session ``--add-dir`` Lifecycle Hook coordinator so streaming
    outputs, tool traces, multi-turn resume, and in-turn ``steer`` behave
    identically for callers.
    """

    def __init__(
        self,
        command: list[str],
        *,
        cwd: str | Path,
        env: Mapping[str, str] | None = None,
        expected_conversation_id: str | None = None,
        model: str | None = None,
        effort: str | None = None,
        sandbox_mode: str = "danger-full-access",
        on_permission: Callable[[Mapping[str, Any]], bool | Awaitable[bool]] | None = None,
        permission_timeout: float = 5.0,
        additional_directories: list[str] | None = None,
        mcp_servers: list[dict[str, Any]] | None = None,
        system_prompt: str | None = None,
        client_info: Mapping[str, str] | None = None,
        on_stderr_line: Callable[[str], None] | None = None,
        prepare_launch: Callable[[list[str], Path, dict[str, str]], Awaitable[list[str]]]
        | None = None,
        on_initialized: Callable[[], None] | None = None,
        on_closed: Callable[[], Awaitable[None]] | None = None,
        error_factory: Callable[..., AgyAcpError] = AgyAcpError,
        steer_rejected_factory: Callable[[str, str], Exception] | None = None,
        post_info_quiet_seconds: float = 0.15,
        pre_info_quiet_seconds: float = 0.35,
        resume_drain_max_seconds: float = 12.0,
        strict_resume: bool = False,
        gemini_api: bool = False,
        require_acp: bool = False,
    ) -> None:
        self._base_command = [str(part) for part in command]
        self.cwd = Path(cwd)
        self.env = launch_environment(os.environ if env is None else env)
        for key in list(self.env):
            if key.startswith(("STATION_", "QQ_AGENT_")):
                del self.env[key]
        self.expected_conversation_id = (expected_conversation_id or "").strip() or None
        self.strict_resume = strict_resume
        self.conversation_id: str = self.expected_conversation_id or ""
        self.model = (model or "").strip() or None
        if self.model == 'default':
            self.model = None
        self.gemini_api = gemini_api
        self.require_acp = require_acp
        self.effort = (effort or "").strip() or None
        self.sandbox_mode = sandbox_mode
        # Native sandboxing and permission approval are separate mechanisms.
        # Consumers with scoped authority decide from the complete ACP request;
        # the core neither guesses policy from a tool title nor stores grants.
        self._on_permission = on_permission
        self._on_permission_approved: Callable[[], Awaitable[None]] | None = None
        self._permission_timeout = permission_timeout
        self.additional_directories = list(additional_directories or [])
        self.mcp_servers = list(mcp_servers or [])
        self._task_mcp_dir: tempfile.TemporaryDirectory[str] | None = None
        self.system_prompt = str(system_prompt or '')
        self.system_prompt_applied = False
        self.client_info = dict(
            client_info or {"name": "agy-acp-client", "version": "1.0"}
        )
        self._on_stderr_line = on_stderr_line
        self._prepare_launch = prepare_launch
        self._on_initialized = on_initialized
        self._on_closed = on_closed
        self._error_factory = error_factory
        self._steer_rejected_factory = steer_rejected_factory or (
            lambda code, detail: AgySteerRejectedError(code, detail)
        )
        self.post_info_quiet_seconds = post_info_quiet_seconds
        self.pre_info_quiet_seconds = pre_info_quiet_seconds
        self.resume_drain_max_seconds = resume_drain_max_seconds

        self.process: asyncio.subprocess.Process | None = None
        self._stdout_task: asyncio.Task[None] | None = None
        self._stderr_task: asyncio.Task[None] | None = None
        self.stderr_tail = b""
        self._next_id = 0
        self._pending: dict[int, asyncio.Future[Any]] = {}
        self._raw_events: asyncio.Queue[tuple[str, Any]] = asyncio.Queue()
        self._reader_error: AgyAcpError | None = None

        self._active_turn_id: str | None = None
        self._root_future: asyncio.Future[Any] | None = None
        self._turn_futures: list[asyncio.Future[Any]] = []
        self._turn_closing = False

        self.init_result: dict[str, Any] = {}
        self.session_result: dict[str, Any] = {}
        self.init_payload: dict[str, Any] = {}
        self._available_models: set[str] = set()
        self._config_option_ids: set[str] = set()

        self._transport: str = "acp"
        self._stream_file_changes = StreamFileChanges(
            self.cwd, lambda update: self._emit_stream_session_update(self.conversation_id, update))
        self._steer_coord: _StreamSteerCoordinator | None = None
        self._stream_init_future: asyncio.Future[dict[str, Any]] | None = None
        self._stream_seen_tools: set[int] = set()
        self._stream_saw_agent_response: bool = False

        self._await_prompt_echo_on_next_turn = False
        self._awaiting_prompt_echo = False
        self._expected_prompt_text = ""
        self._prompt_echo_buffer = ""
        self._pre_turn_boundary: int | None = None
        self._saw_replay_mismatch = False
        self.last_resume_drain: dict[str, Any] = {
            "resumed": False,
            "drained_updates": 0,
            "drained_history_updates": 0,
            "saw_session_info_update": False,
            "await_prompt_echo": False,
        }
        self.last_turn_dropped_replay_updates = 0
        self.last_file_diff_errors = []

    @property
    def transport(self) -> str:
        return self._transport

    def _make_error(
        self,
        code: str,
        detail: str | None = None,
        *,
        status: str | None = None,
        finished_reason: str | None = None,
        stderr_tail: str | None = None,
        rpc_error: Any = None,
    ) -> AgyAcpError:
        return self._error_factory(
            code,
            detail=detail,
            status=status,
            finished_reason=finished_reason,
            stderr_tail=stderr_tail,
            rpc_error=rpc_error,
        )

    def conversation_database(self, conversation_id: str | None = None) -> Path:
        cid = conversation_id or self.conversation_id or self.expected_conversation_id or ""
        home = Path(self.env.get("HOME") or str(Path.home()))
        return home / ".gemini" / "antigravity-cli" / "conversations" / f"{cid}.db"

    def clear_turn(self) -> None:
        self._background_pending = False
        self._active_turn_id = None
        self._root_future = None
        self._turn_futures = []
        self._turn_closing = False
        self._awaiting_prompt_echo = False
        self._expected_prompt_text = ""
        self._prompt_echo_buffer = ""
        self._pre_turn_boundary = None
        self._saw_replay_mismatch = False
        self._stream_seen_tools.clear()
        self._stream_saw_agent_response = False
        if self._steer_coord is not None:
            self._steer_coord.close_turn()
        if self._stream_file_changes.errors:
            self.last_file_diff_errors = sorted(self._stream_file_changes.errors)
        self._stream_file_changes.clear()

    @property
    def is_turn_active(self) -> bool:
        if self._transport == "stream-json":
            if self._steer_coord is None or not self._steer_coord.is_gate_open:
                return False
        return (
            self._active_turn_id is not None
            and self._root_future is not None
            and (getattr(self, '_background_pending', False)
                 or (self._transport == 'acp' and not self.all_turn_futures_done())
                 or (self._transport == 'stream-json' and not self._turn_closing and not self._root_future.done()))
            and self._reader_error is None
            and self.process is not None
            and self.process.stdin is not None
            and self.process.returncode is None
        )

    async def _read_stderr(self) -> None:
        process = self.process
        if process is None or process.stderr is None:
            return
        stderr = process.stderr
        while True:
            try:
                raw = await stderr.readline()
            except (ValueError, asyncio.LimitOverrunError):
                raw = await stderr.read(8192)
            if not raw:
                break
            self.stderr_tail = (self.stderr_tail + raw)[-16384:]
            if self._on_stderr_line is not None:
                line = raw.decode("utf-8", errors="replace").rstrip()
                if line:
                    self._on_stderr_line(line)

    def _fail_reader(self, error: AgyAcpError) -> None:
        if self._reader_error is None:
            self._reader_error = error
        self._turn_closing = True
        if self._steer_coord is not None:
            self._steer_coord.close_turn()
        if self._stream_init_future is not None and not self._stream_init_future.done():
            self._stream_init_future.set_exception(error)
        for fut in list(self._pending.values()):
            if not fut.done():
                fut.set_exception(error)
        self._pending.clear()
        self._raw_events.put_nowait(("reader_error", error))

    async def _write_json(
        self, payload: Mapping[str, Any], *, timeout: float | None = None
    ) -> None:
        if (
            self.process is None
            or self.process.stdin is None
            or self.process.returncode is not None
        ):
            raise self._make_error("process_exited")
        encoded = (json.dumps(payload, ensure_ascii=False) + "\n").encode("utf-8")
        self.process.stdin.write(encoded)
        if timeout is None:
            await self.process.stdin.drain()
        else:
            await asyncio.wait_for(self.process.stdin.drain(), timeout=timeout)

    def _alloc_request(self) -> tuple[int, asyncio.Future[Any]]:
        self._next_id += 1
        req_id = self._next_id
        fut: asyncio.Future[Any] = asyncio.get_running_loop().create_future()
        fut.add_done_callback(_silence_future)
        self._pending[req_id] = fut
        return req_id, fut

    async def _rpc(
        self,
        method: str,
        params: Mapping[str, Any],
        *,
        timeout: float | None = 60.0,
    ) -> dict[str, Any]:
        if self._reader_error is not None:
            raise self._reader_error
        req_id, fut = self._alloc_request()
        try:
            await self._write_json(
                {
                    "jsonrpc": "2.0",
                    "id": req_id,
                    "method": method,
                    "params": dict(params),
                },
                timeout=timeout,
            )
            res = (
                await asyncio.wait_for(fut, timeout=timeout)
                if timeout is not None
                else await fut
            )
            return res if isinstance(res, dict) else {}
        except BaseException:
            self._pending.pop(req_id, None)
            if not fut.done():
                fut.cancel()
            raise

    async def _handle_server_request(self, msg: Mapping[str, Any]) -> None:
        req_id = msg.get("id")
        method = str(msg.get("method") or "")
        params = msg.get("params") if isinstance(msg.get("params"), Mapping) else {}
        if method == "session/request_permission":
            if self._on_permission is not None:
                try:
                    decision = self._on_permission(params)
                    if inspect.isawaitable(decision):
                        decision = await asyncio.wait_for(
                            decision, timeout=self._permission_timeout
                        )
                    if not isinstance(decision, bool):
                        raise TypeError("permission callback must return bool")
                    # A per-request decision must not become a remembered grant.
                    preferred = ("allow_once",) if decision else ("reject_once",)
                except Exception as exc:
                    preferred = ("reject_once",)
                    # Surface policy failure without logging command/input data.
                    self._fail_reader(self._make_error(
                        "protocol_error",
                        detail=f"permission callback failed: {type(exc).__name__}",
                    ))
            else:
                allow = self.sandbox_mode == "danger-full-access"
                preferred = (
                    ("allow_always", "allow_once")
                    if allow else ("reject_once", "reject_always")
                )
            options = (
                params.get("options")
                if isinstance(params.get("options"), list)
                else []
            )
            chosen: str | None = None
            for kind in preferred:
                for opt in options:
                    if (
                        isinstance(opt, Mapping)
                        and opt.get("kind") == kind
                        and isinstance(opt.get("optionId"), str)
                        and opt["optionId"]
                    ):
                        chosen = opt["optionId"]
                        break
                if chosen:
                    break
            if (
                chosen
                and any(k.startswith("allow") for k in preferred)
                and self._on_permission_approved is not None
            ):
                await self._on_permission_approved()
            # optionId is opaque: select only an actually offered matching kind.
            # Missing/unsupported choices must not invent IDs or approve the
            # first option merely because it happens to be present.
            outcome = (
                {"outcome": "selected", "optionId": chosen}
                if chosen else {"outcome": "cancelled"}
            )
            response: dict[str, Any] = {
                "jsonrpc": "2.0",
                "id": req_id,
                "result": {
                    "outcome": outcome
                },
            }
        else:
            response = {
                "jsonrpc": "2.0",
                "id": req_id,
                "error": {
                    "code": -32601,
                    "message": f"Unsupported client method: {method}",
                },
            }
        try:
            await self._write_json(response, timeout=5.0)
        except Exception:
            pass

    async def _read_stdout(self) -> None:
        process = self.process
        if process is None or process.stdout is None:
            return
        stdout = process.stdout
        try:
            while True:
                try:
                    raw = await stdout.readline()
                except (ValueError, asyncio.LimitOverrunError) as exc:
                    self._fail_reader(self._make_error("protocol_error", detail=str(exc)))
                    return
                if not raw:
                    if self._stderr_task is not None and not self._stderr_task.done():
                        try:
                            await asyncio.wait_for(
                                asyncio.shield(self._stderr_task), timeout=0.1
                            )
                        except Exception:
                            pass
                    tail = self.stderr_tail.decode("utf-8", errors="replace").strip()
                    classified = failure_code(tail)
                    self._fail_reader(
                        self._make_error(
                            classified if classified != "turn_failed" else "process_exited",
                            detail=tail[-500:] if tail else None,
                            stderr_tail=tail[-1000:] if tail else None,
                        )
                    )
                    return
                try:
                    msg = json.loads(raw)
                except (ValueError, UnicodeError) as exc:
                    self._fail_reader(self._make_error("protocol_error", detail=str(exc)))
                    return
                if not isinstance(msg, dict):
                    self._fail_reader(
                        self._make_error("protocol_error", detail="non-object envelope")
                    )
                    return

                has_id = "id" in msg
                has_method = isinstance(msg.get("method"), str)
                if has_id and has_method:
                    await self._handle_server_request(msg)
                    continue
                if has_id:
                    fut = self._pending.pop(msg["id"], None)
                    if fut is not None and not fut.done():
                        if msg.get("error") is not None:
                            err_obj = msg["error"]
                            if isinstance(err_obj, Mapping):
                                detail = str(err_obj.get("message") or err_obj)
                                data = (
                                    err_obj.get("data")
                                    if isinstance(err_obj.get("data"), Mapping)
                                    else {}
                                )
                                status = str(data.get("status") or "FAILED")
                                finished_reason = str(
                                    data.get("finished_reason") or "error"
                                )
                            else:
                                detail = str(err_obj)
                                status = "FAILED"
                                finished_reason = "error"
                            fut.set_exception(
                                self._make_error(
                                    "rpc_error",
                                    detail=detail,
                                    status=status,
                                    finished_reason=finished_reason,
                                    rpc_error=err_obj,
                                )
                            )
                        else:
                            res = msg.get("result")
                            fut.set_result(res if isinstance(res, dict) else {})
                    if fut is self._root_future:
                        self._turn_closing = True
                    self._raw_events.put_nowait(("rpc_done", msg["id"]))
                    continue
                if has_method:
                    self._raw_events.put_nowait(("notification", msg))
                    continue
                self._fail_reader(
                    self._make_error("protocol_error", detail="invalid JSON-RPC message")
                )
                return
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            self._fail_reader(self._make_error("protocol_error", detail=str(exc)))

    async def _drain_resume_replay(
        self,
        *,
        resumed: bool,
        pre_resume_boundary: int | None,
        deadline: float,
    ) -> None:
        drained_updates = 0
        drained_history_updates = 0
        saw_session_info = False

        def consume_item(kind: str, payload: Any) -> None:
            nonlocal drained_updates, drained_history_updates, saw_session_info
            if kind == "reader_error":
                raise payload
            if kind == "notification" and isinstance(payload, Mapping):
                drained_updates += 1
                params = payload.get("params")
                update = params.get("update") if isinstance(params, Mapping) else None
                if isinstance(update, Mapping):
                    u_kind = update.get("sessionUpdate")
                    if u_kind == "session_info_update":
                        saw_session_info = True
                    if u_kind in _ACP_HISTORY_UPDATES:
                        drained_history_updates += 1

        while not self._raw_events.empty():
            kind, payload = self._raw_events.get_nowait()
            consume_item(kind, payload)

        has_history = resumed and (
            drained_history_updates > 0
            or (pre_resume_boundary is not None and pre_resume_boundary >= 0)
        )
        if has_history:
            loop = asyncio.get_running_loop()
            drain_deadline = min(deadline, loop.time() + self.resume_drain_max_seconds)
            while True:
                remaining = drain_deadline - loop.time()
                if remaining <= 0:
                    break
                quiet_window = (
                    self.post_info_quiet_seconds
                    if saw_session_info
                    else self.pre_info_quiet_seconds
                )
                try:
                    kind, payload = await asyncio.wait_for(
                        self._raw_events.get(), timeout=min(quiet_window, remaining)
                    )
                except TimeoutError:
                    break
                consume_item(kind, payload)
                while not self._raw_events.empty():
                    k2, p2 = self._raw_events.get_nowait()
                    consume_item(k2, p2)

        self._await_prompt_echo_on_next_turn = bool(has_history)
        self.last_resume_drain = {
            "resumed": resumed,
            "drained_updates": drained_updates,
            "drained_history_updates": drained_history_updates,
            "saw_session_info_update": saw_session_info,
            "await_prompt_echo": self._await_prompt_echo_on_next_turn,
        }

    def _build_stream_json_command(
        self,
        *,
        hook_dir: Path,
        effective_model: str | None,
        resume_conversation_id: str | None,
    ) -> list[str]:
        base = list(self._base_command)
        if "acp" in base[1:]:
            acp_idx = base.index("acp", 1)
            prefix = base[:acp_idx]
            extra_flags = base[acp_idx + 1 :]
        else:
            prefix = base
            extra_flags = []

        cmd = [
            *prefix,
            "--input-format",
            "stream-json",
            "--output-format",
            "stream-json",
            "--disable-slash-commands",
            "--mode",
            "accept-edits",
        ]
        has_perm_flag = any(
            flag in ("--dangerously-skip-permissions", "--sandbox")
            for flag in (*prefix, *extra_flags)
        )
        cmd.extend(extra_flags)
        if self.gemini_api:
            from azimuthd.harnesses.agy.gemini_api import stream_json_command
            cmd = stream_json_command(cmd, self.model)
        if not has_perm_flag:
            if self.sandbox_mode == "danger-full-access":
                cmd.append("--dangerously-skip-permissions")
            else:
                cmd.append("--sandbox")

        if effective_model:
            cmd.extend(["--model", effective_model])
        if (
            self.effort
            and self.effort in _CLI_EFFORT_VALUES
            and not any(
                (effective_model or "").endswith(f"-{lvl}") for lvl in _EFFORT_SUFFIXES
            )
        ):
            cmd.extend(["--effort", self.effort])
        if resume_conversation_id:
            cmd.extend(["--conversation", resume_conversation_id])
        for extra_dir in [*self.additional_directories, str(hook_dir)]:
            if extra_dir:
                cmd.extend(["--add-dir", str(extra_dir)])
        return cmd

    def _emit_stream_session_update(
        self, session_id: str, update: dict[str, Any]
    ) -> None:
        self._raw_events.put_nowait(
            (
                "notification",
                {
                    "jsonrpc": "2.0",
                    "method": "session/update",
                    "params": {
                        "sessionId": session_id,
                        "update": update,
                    },
                },
            )
        )

    async def _read_stream_stdout(self) -> None:
        process = self.process
        if process is None or process.stdout is None:
            return
        stdout = process.stdout
        try:
            while True:
                try:
                    raw = await stdout.readline()
                except (ValueError, asyncio.LimitOverrunError) as exc:
                    self._fail_reader(
                        self._make_error("protocol_error", detail=str(exc))
                    )
                    return
                if not raw:
                    if self._stderr_task is not None and not self._stderr_task.done():
                        try:
                            await asyncio.wait_for(
                                asyncio.shield(self._stderr_task), timeout=0.1
                            )
                        except Exception:
                            pass
                    tail = self.stderr_tail.decode("utf-8", errors="replace").strip()
                    classified = failure_code(tail)
                    self._fail_reader(
                        self._make_error(
                            classified if classified != "turn_failed" else "process_exited",
                            detail=tail[-500:] if tail else None,
                            stderr_tail=tail[-1000:] if tail else None,
                        )
                    )
                    return
                try:
                    msg = json.loads(raw)
                except (ValueError, UnicodeError) as exc:
                    self._fail_reader(
                        self._make_error("protocol_error", detail=str(exc))
                    )
                    return
                if not isinstance(msg, dict) or not isinstance(msg.get("event"), str):
                    self._fail_reader(
                        self._make_error(
                            "protocol_error", detail="invalid stream-json envelope"
                        )
                    )
                    return

                ev_type = msg["event"]
                if ev_type == "init":
                    if (
                        self._stream_init_future is not None
                        and not self._stream_init_future.done()
                    ):
                        self._stream_init_future.set_result(msg)
                    continue

                if ev_type == "step_update":
                    step = msg.get("step_update")
                    if not isinstance(step, dict):
                        self._fail_reader(
                            self._make_error(
                                "protocol_error", detail="invalid step_update payload"
                            )
                        )
                        return
                    step_cid = str(step.get("conversation_id") or self.conversation_id)
                    if self.conversation_id and step_cid != self.conversation_id:
                        self._fail_reader(
                            self._make_error(
                                "resume_mismatch",
                                detail=f"expected {self.conversation_id}, got {step_cid}",
                            )
                        )
                        return
                    raw_idx = step.get("step_index")
                    step_idx = (
                        raw_idx
                        if type(raw_idx) is int and raw_idx >= 0
                        else None
                    )
                    state = str(step.get("state") or "").upper()
                    step_type = str(step.get("step_type") or "")
                    raw_delta = step.get("text_delta")
                    text_delta = raw_delta if isinstance(raw_delta, str) else ""

                    if step_type == "agent_response":
                        self._stream_saw_agent_response = True
                        update_payload: dict[str, Any] = {
                            "sessionUpdate": "agent_message_chunk",
                            "done": state == "DONE",
                            "content": {"type": "text", "text": text_delta},
                        }
                        if step_idx is not None:
                            update_payload["stepIndex"] = step_idx
                        self._emit_stream_session_update(step_cid, update_payload)
                    elif step_type in ("thinking", "agent_thought"):
                        update_payload = {
                            "sessionUpdate": "agent_thought_chunk",
                            "done": state == "DONE",
                            "content": {"type": "text", "text": text_delta},
                        }
                        if step_idx is not None:
                            update_payload["stepIndex"] = step_idx
                        self._emit_stream_session_update(step_cid, update_payload)
                    elif step_type == "user_input":
                        update_payload = {
                            "sessionUpdate": "user_message_chunk",
                            "done": state == "DONE",
                            "content": {"type": "text", "text": text_delta},
                        }
                        if step_idx is not None:
                            update_payload["stepIndex"] = step_idx
                        self._emit_stream_session_update(step_cid, update_payload)
                    elif step_type == "tool":
                        is_first = (
                            step_idx not in self._stream_seen_tools
                            if step_idx is not None
                            else state == "ACTIVE"
                        )
                        if step_idx is not None:
                            self._stream_seen_tools.add(step_idx)
                        tool_status = (
                            "failed"
                            if state == "ERROR"
                            else ("completed" if state == "DONE" else "in_progress")
                        )
                        update_payload = {
                            "sessionUpdate": "tool_call"
                            if is_first
                            else "tool_call_update",
                            "toolCallId": f"step-{step_idx}"
                            if step_idx is not None
                            else "",
                            "state": step.get("state"),
                            "status": tool_status,
                            "tool_name": step.get("tool_name"),
                            "tool_info": step.get("tool_info"),
                            "subagent_info": step.get("subagent_info"),
                            "duration_seconds": step.get("duration_seconds"),
                        }
                        if step_idx is not None:
                            update_payload["stepIndex"] = step_idx
                        self._emit_stream_session_update(step_cid, update_payload)
                    continue

                if ev_type == "result":
                    result_obj = (
                        dict(msg["result"])
                        if isinstance(msg.get("result"), Mapping)
                        else {}
                    )
                    res_cid = str(
                        result_obj.get("conversation_id") or self.conversation_id
                    )
                    if self.conversation_id and res_cid != self.conversation_id:
                        self._fail_reader(
                            self._make_error(
                                "resume_mismatch",
                                detail=f"expected {self.conversation_id}, got {res_cid}",
                            )
                        )
                        return

                    self._stream_file_changes.finish()
                    uninjected = (
                        self._steer_coord.uninjected_count
                        if self._steer_coord is not None
                        else 0
                    )
                    self._turn_closing = True
                    if self._steer_coord is not None:
                        self._steer_coord.close_turn()

                    response_str = result_obj.get("response")
                    if (
                        not self._stream_saw_agent_response
                        and isinstance(response_str, str)
                        and response_str.strip()
                    ):
                        self._stream_saw_agent_response = True
                        self._emit_stream_session_update(
                            res_cid,
                            {
                                "sessionUpdate": "agent_message_chunk",
                                "done": True,
                                "content": {"type": "text", "text": response_str},
                            },
                        )

                    turn_futs = list(self._turn_futures)
                    pending_ids = [
                        rid
                        for rid, candidate in list(self._pending.items())
                        if candidate in turn_futs
                    ]
                    for rid in pending_ids:
                        self._pending.pop(rid, None)

                    status = str(result_obj.get("status") or "SUCCESS")
                    if status != "SUCCESS" or uninjected > 0:
                        if status == "SUCCESS" and uninjected > 0:
                            status = "FAILED"
                            finished_reason = "steer_uninjected"
                            detail = (
                                f"{uninjected} accepted steer message(s) were not "
                                "injected before turn completion"
                            )
                        else:
                            finished_reason = str(
                                result_obj.get("finished_reason") or "error"
                            )
                            detail = str(
                                result_obj.get("error") or finished_reason or status
                            )
                        turn_err = self._make_error(
                            "rpc_error",
                            detail=detail,
                            status=status,
                            finished_reason=finished_reason,
                            rpc_error=result_obj,
                        )
                        for fut in turn_futs:
                            if not fut.done():
                                fut.set_exception(turn_err)
                    else:
                        resolved_payload = {
                            "conversation_id": res_cid,
                            **result_obj,
                            "status": "SUCCESS",
                        }
                        for fut in turn_futs:
                            if not fut.done():
                                fut.set_result(dict(resolved_payload))

                    done_id = pending_ids[-1] if pending_ids else 0
                    self._raw_events.put_nowait(("rpc_done", done_id))
                    continue
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            self._fail_reader(self._make_error("protocol_error", detail=str(exc)))

    async def _start_stream_json(
        self,
        *,
        startup_timeout: float,
        originally_resumed: bool,
        resume_conversation_id: str | None,
        effective_model: str | None,
    ) -> str:
        self.system_prompt_applied = False
        self._transport = "stream-json"
        steer_coord = _StreamSteerCoordinator(
            on_turn_closing=lambda: setattr(self, "_turn_closing", True),
            on_turn_reopened=lambda: setattr(self, "_turn_closing", False),
            steer_rejected_factory=self._steer_rejected_factory,
            file_changes=self._stream_file_changes,
        )
        self._steer_coord = steer_coord
        try:
            hook_dir = await steer_coord.start()
            command = self._build_stream_json_command(
                hook_dir=hook_dir,
                effective_model=effective_model,
                resume_conversation_id=resume_conversation_id,
            )
            env = dict(self.env)
            env.setdefault("PYTHONNOUSERSITE", "1")
            if self._prepare_launch is not None:
                command = list(await self._prepare_launch(command, self.cwd, env))

            loop = asyncio.get_running_loop()
            init_fut: asyncio.Future[dict[str, Any]] = loop.create_future()
            init_fut.add_done_callback(_silence_future)
            self._stream_init_future = init_fut

            self.process = await asyncio.create_subprocess_exec(
                *command,
                cwd=str(self.cwd),
                env=env,
                stdin=asyncio.subprocess.PIPE,
                stdout=asyncio.subprocess.PIPE,
                stderr=asyncio.subprocess.PIPE,
                start_new_session=True,
                limit=16 * 1024 * 1024,
            )
            self._reader_error = None
            self._raw_events = asyncio.Queue()
            self._stderr_task = asyncio.create_task(
                self._read_stderr(), name="agy-stream-stderr"
            )
            self._stdout_task = asyncio.create_task(
                self._read_stream_stdout(), name="agy-stream-stdout"
            )

            init_msg = await asyncio.wait_for(init_fut, timeout=startup_timeout)
            native_id = init_msg.get("conversation_id")
            if not isinstance(native_id, str) or not native_id.strip():
                raise self._make_error("invalid_init")
            native_id = native_id.strip()
            if (
                resume_conversation_id
                and native_id != resume_conversation_id
            ):
                raise self._make_error(
                    "resume_mismatch",
                    detail=f"expected {resume_conversation_id}, got {native_id}",
                )

            init_info = (
                dict(init_msg["init"])
                if isinstance(init_msg.get("init"), Mapping)
                else {}
            )
            resolved_model = (
                str(init_info.get("model")).strip()
                if isinstance(init_info.get("model"), str)
                and str(init_info.get("model")).strip()
                else (effective_model or self.model)
            )
            self.conversation_id = native_id
            self.expected_conversation_id = native_id
            self._await_prompt_echo_on_next_turn = False
            self.last_resume_drain = {
                "resumed": originally_resumed,
                "drained_updates": 0,
                "drained_history_updates": 0,
                "saw_session_info_update": False,
                "await_prompt_echo": False,
                "transport": "stream-json",
            }
            self.init_result = {
                "transport": "stream-json",
                "init": init_info,
            }
            self.session_result = {
                "sessionId": native_id,
                "transport": "stream-json",
                "models": {"currentModelId": resolved_model},
            }
            if self._on_initialized is not None:
                self._on_initialized()
            self.init_payload = {
                "conversation_id": native_id,
                "cwd": str(self.cwd),
                "model": resolved_model,
                "transport": "stream-json",
                "agentInfo": None,
                "resume_drain": dict(self.last_resume_drain),
            }
            return native_id
        except BaseException:
            await self.close()
            raise
        finally:
            self._stream_init_future = None

    retry_mcp_preload = True

    async def _task_mcp_is_attached(self) -> bool:
        from azimuthd.harnesses.agy.agy_acp_readiness import task_mcp_attached
        return (self._task_mcp_dir is None
                or await task_mcp_attached(Path(self._task_mcp_dir.name) / 'ready.sock'))

    def _task_mcp_preload_error(self):
        return self._make_error('mcp_preload_failed', detail=
                                'AGY did not retain a live cortex_task MCP connection before prompt submission')

    def _session_mcp_servers(self):
        if not any(server.get('name') == 'cortex_task' for server in self.mcp_servers):
            return self.mcp_servers
        # New RPC, new proof, even if a failed resume falls back to session/new
        # in this same process.
        if self._task_mcp_dir is not None:
            self._task_mcp_dir.cleanup()
        self._task_mcp_dir = tempfile.TemporaryDirectory(prefix='agy-mcp-')
        ready = {'name': 'AZIMUTHD_TASK_MCP_READINESS_SOCKET',
                 'value': str(Path(self._task_mcp_dir.name) / 'ready.sock')}
        return [
            {**server, 'env': [*(entry for entry in server.get('env', [])
                                 if entry['name'] != ready['name']), ready]}
            if server.get('name') == 'cortex_task' else server
            for server in self.mcp_servers
        ]

    async def start(self, *, startup_timeout: float = 60.0) -> str:
        # A preload failure is a broken subprocess, not permission to replay a
        # prompt. Retry once before any prompt has been sent, retaining healthy
        # historical identity for resume but never adopting the failed new ID.
        previous_id = self.expected_conversation_id
        attempts = 2 if self.retry_mcp_preload else 1
        for attempt in range(attempts):
            try:
                native_id = await self._start_once(startup_timeout=startup_timeout)
                self.init_payload['mcp_preload_retries'] = attempt
                return native_id
            except AgyAcpError as exc:
                if exc.code != 'mcp_preload_failed' or attempt + 1 == attempts:
                    raise
                import logging
                logging.getLogger(__name__).warning(
                    'AGY mcp_preload_failed before prompt; retrying once with a new process')
                self.expected_conversation_id = previous_id
                self.conversation_id = previous_id or ''

    async def _start_once(self, *, startup_timeout: float) -> str:
        if (
            self.process is not None
            and self.process.returncode is None
            and self.conversation_id
            and self._reader_error is None
        ):
            if await self._task_mcp_is_attached():
                return self.conversation_id
            # An idle AGY process can survive while its MCP connection does
            # not. Reopen the same native conversation without sending input.
        if self.process is not None:
            await self.close()

        resumed = bool(self.expected_conversation_id)
        original_expected_cid = self.expected_conversation_id
        if (
            original_expected_cid
            and not self.conversation_database(original_expected_cid).is_file()
        ):
            if self.strict_resume:
                raise self._make_error("resume_mismatch", detail="forked conversation is missing")
            if getattr(self, 'recover_missing_native', False):
                raise CortexError('native_context_unavailable', 'The bound AGY conversation is missing.',
                                  category='context')
            resumed = False
            original_expected_cid = None
            self.expected_conversation_id = None

        pre_resume_boundary = (
            native_boundary(self.conversation_database(original_expected_cid))
            if resumed and original_expected_cid
            else None
        )

        cmd_key = _command_identity_key(self._base_command)
        if not self.require_acp and not self.gemini_api and self.model and (cmd_key, self.model) in _STREAM_JSON_MODELS:
            return await self._start_stream_json(
                startup_timeout=startup_timeout,
                originally_resumed=resumed,
                resume_conversation_id=original_expected_cid,
                effective_model=self.model,
            )

        self._transport = "acp"
        self.system_prompt_applied = False
        env = dict(self.env)
        command = acp_command(self._base_command, env)
        if self._prepare_launch is not None:
            command = list(await self._prepare_launch(command, self.cwd, env))

        self.process = await asyncio.create_subprocess_exec(
            *command,
            cwd=str(self.cwd),
            env=env,
            stdin=asyncio.subprocess.PIPE,
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.PIPE,
            start_new_session=True,
            limit=16 * 1024 * 1024,
        )
        self._reader_error = None
        self._raw_events = asyncio.Queue()
        self._stderr_task = asyncio.create_task(
            self._read_stderr(), name="agy-acp-stderr"
        )
        self._stdout_task = asyncio.create_task(
            self._read_stdout(), name="agy-acp-stdout"
        )

        loop = asyncio.get_running_loop()
        deadline = loop.time() + startup_timeout
        fallback_to_stream_json = False
        fallback_model: str | None = self.model
        fallback_resume_cid: str | None = original_expected_cid
        try:
            async with asyncio.timeout(startup_timeout):
                init_res = await self._rpc(
                    "initialize",
                    {
                        "protocolVersion": 1,
                        "clientCapabilities": {
                            "fs": {"readTextFile": False, "writeTextFile": False},
                            "terminal": False,
                        },
                        "clientInfo": self.client_info,
                    },
                    timeout=startup_timeout,
                )
                session_params: dict[str, Any] = {
                    "cwd": str(self.cwd),
                    "mcpServers": self._session_mcp_servers(),
                }
                # Use the installed agent's advertised extension, not an
                # assumed ACP role or a shared on-disk customization file.
                meta = init_res.get('agentCapabilities', {}).get('_meta', {})
                if self.system_prompt and meta.get('antigravity', {}).get('systemPrompt', {}).get('append'):
                    session_params['_meta'] = {'antigravity': {'systemPrompt': {'append': self.system_prompt}}}
                    self.system_prompt_applied = True
                # AGY 1.5.26+ otherwise wraps Task API JSON inside an untyped
                # call_mcp_tool.Arguments. Keep other providers lazy.
                if any(server.get('name') == 'cortex_task' for server in self.mcp_servers):
                    session_params.setdefault('_meta', {}).setdefault('antigravity', {})[
                        'eagerMcpServers'] = ['cortex_task']
                if self.additional_directories:
                    session_params["additionalDirectories"] = list(
                        self.additional_directories
                    )
                if resumed and original_expected_cid:
                    try:
                        sess_res = await self._rpc(
                            "session/resume",
                            {"sessionId": original_expected_cid, **session_params},
                            timeout=startup_timeout,
                        )
                    except AgyAcpError as resume_err:
                        detail = (resume_err.detail or "").lower()
                        unavailable = "failed to read session" in detail or "session not found" in detail
                        if not self.strict_resume and unavailable:
                            if getattr(self, 'recover_missing_native', False):
                                raise CortexError('native_context_unavailable',
                                                  'The bound AGY conversation is unreadable.',
                                                  category='context') from resume_err
                            resumed = False
                            original_expected_cid = None
                            self.expected_conversation_id = None
                            pre_resume_boundary = None
                            session_params['mcpServers'] = self._session_mcp_servers()
                            sess_res = await self._rpc(
                                "session/new",
                                session_params,
                                timeout=startup_timeout,
                            )
                        else:
                            raise
                else:
                    sess_res = await self._rpc(
                        "session/new",
                        session_params,
                        timeout=startup_timeout,
                    )

                from azimuthd.harnesses.agy.agy_acp_readiness import process_log, session_mcp_preload_failed
                if self._task_mcp_dir is not None and (
                    session_mcp_preload_failed(process_log(
                        Path(env.get('HOME') or str(Path.home())), self.process.pid))
                    or not await self._task_mcp_is_attached()
                ):
                    raise self._task_mcp_preload_error()

                native_id = sess_res.get("sessionId") or sess_res.get("conversation_id")
                if not isinstance(native_id, str) or not native_id.strip():
                    raise self._make_error("invalid_init")
                native_id = native_id.strip()
                if (
                    original_expected_cid
                    and native_id != original_expected_cid
                ):
                    raise self._make_error(
                        "resume_mismatch",
                        detail=f"expected {original_expected_cid}, got {native_id}",
                    )

                self.conversation_id = native_id
                self.expected_conversation_id = native_id
                self.init_result = init_res
                self.session_result = sess_res

                models_obj = (
                    sess_res.get("models")
                    if isinstance(sess_res.get("models"), Mapping)
                    else {}
                )
                current_model = (
                    models_obj.get("currentModelId").strip()
                    if isinstance(models_obj.get("currentModelId"), str)
                    and models_obj.get("currentModelId").strip()
                    else None
                )
                avail_ids: set[str] = set()
                for entry in models_obj.get("availableModels") or []:
                    if isinstance(entry, Mapping):
                        mid = entry.get("modelId") or entry.get("id")
                        if isinstance(mid, str) and mid.strip():
                            avail_ids.add(mid.strip())
                self._available_models = avail_ids

                option_ids: set[str] = set()
                for opt in sess_res.get("configOptions") or []:
                    if isinstance(opt, Mapping):
                        oid = opt.get("id") or opt.get("configId")
                        if isinstance(oid, str) and oid.strip():
                            option_ids.add(oid.strip())
                self._config_option_ids = option_ids

                effective_model = current_model
                effort_folded = False
                if self.model:
                    requested_model = self.model
                    if self.gemini_api:
                        from azimuthd.harnesses.agy.gemini_api import native_model
                        requested_model = native_model(self.model)
                    effective_model = requested_model
                    if (
                        self.effort
                        and not requested_model.endswith(f"-{self.effort}")
                        and f"{requested_model}-{self.effort}" in avail_ids
                    ):
                        effective_model = f"{requested_model}-{self.effort}"
                        effort_folded = True
                    elif self.effort and any(
                        requested_model.endswith(f"-{lvl}") for lvl in _EFFORT_SUFFIXES
                    ):
                        effort_folded = True
                    elif self.gemini_api and not self.effort and requested_model not in avail_ids:
                        variants = [f"{requested_model}-{level}" for level in
                                    ("medium", "high", "low", "xhigh", "minimal", "max")]
                        effective_model = (current_model if current_model in variants and current_model in avail_ids
                                           else next((variant for variant in variants if variant in avail_ids),
                                                     requested_model))

                    if (
                        avail_ids
                        and effective_model not in avail_ids
                        and requested_model not in avail_ids
                    ):
                        fallback_to_stream_json = True
                        fallback_model = effective_model
                        fallback_resume_cid = (
                            original_expected_cid
                            if resumed
                            else (
                                native_id
                                if self.conversation_database(native_id).is_file()
                                else None
                            )
                        )
                    else:
                        try:
                            await self._rpc(
                                "session/set_model",
                                {"sessionId": native_id, "modelId": effective_model},
                                timeout=min(30.0, max(1.0, deadline - loop.time())),
                            )
                        except AgyAcpError as set_err:
                            if _is_model_unavailable_rpc_error(set_err):
                                fallback_to_stream_json = True
                                fallback_model = effective_model
                                fallback_resume_cid = (
                                    original_expected_cid
                                    if resumed
                                    else (
                                        native_id
                                        if self.conversation_database(native_id).is_file()
                                        else None
                                    )
                                )
                            else:
                                raise

                if not fallback_to_stream_json:
                    if (
                        self.effort
                        and not effort_folded
                        and "thought_level" in self._config_option_ids
                    ):
                        await self._rpc(
                            "session/set_config_option",
                            {
                                "sessionId": native_id,
                                "configId": "thought_level",
                                "value": self.effort,
                            },
                            timeout=min(30.0, max(1.0, deadline - loop.time())),
                        )

                    await self._drain_resume_replay(
                        resumed=resumed,
                        pre_resume_boundary=pre_resume_boundary,
                        deadline=deadline,
                    )

                    from azimuthd.harnesses.agy.agy_acp_readiness import observe_experiments, process_log

                    readiness = observe_experiments(
                        process_log(Path(env.get('HOME') or str(Path.home())), self.process.pid),
                    )

                    if self._on_initialized is not None:
                        self._on_initialized()

                    self.init_payload = {
                        "conversation_id": native_id,
                        "cwd": str(self.cwd),
                        "model": effective_model or self.model,
                        "transport": "acp",
                        "prompt_audio": (init_res.get('agentCapabilities', {}).get('promptCapabilities', {})
                                         .get('audio') is True),
                        "agentInfo": init_res.get("agentInfo")
                        if isinstance(init_res, Mapping)
                        else None,
                        "resume_drain": dict(self.last_resume_drain),
                        "experiment_readiness": readiness,
                    }
                    return native_id
        except AgyAcpError as err:
            await self.close()
            if err.code == "rpc_error":
                from azimuthd.harnesses.common.errors import classify_harness_error
                code = classify_harness_error(err).code
                raise self._make_error(
                    "invalid_init" if code in {"turn_failed", "rpc_error"} else code,
                    detail=err.detail,
                    status=err.status,
                    finished_reason=err.finished_reason,
                    rpc_error=err.rpc_error,
                ) from None
            raise
        except BaseException:
            await self.close()
            raise

        # Cleanly retire the ACP subprocess and switch to stream-json + Hook coordinator.
        self.system_prompt_applied = False
        await self.close()
        if self.require_acp:
            raise self._make_error("model_unavailable", detail="selected public API model requires ACP")
        if self.gemini_api:
            # ACP uses native names; legacy --settings registers the API alias.
            # Do not cache misses across billing modes, accounts or CLI updates.
            fallback_model = self.model
        else:
            if self.model:
                _STREAM_JSON_MODELS.add((cmd_key, self.model))
            if fallback_model:
                _STREAM_JSON_MODELS.add((cmd_key, fallback_model))
        self.expected_conversation_id = fallback_resume_cid
        self.conversation_id = fallback_resume_cid or ""
        remaining_startup = max(5.0, deadline - loop.time())
        return await self._start_stream_json(
            startup_timeout=remaining_startup,
            originally_resumed=resumed,
            resume_conversation_id=fallback_resume_cid,
            effective_model=fallback_model,
        )

    async def start_turn(
        self,
        turn_id: str | None,
        prompt: str | list[dict[str, Any]],
        *,
        write_timeout: float | None = None,
    ) -> None:
        if self._transport == 'stream-json' and not isinstance(prompt, str):
            raise self._make_error('invalid_request', detail='stream-json accepts text input only')
        if self._reader_error is not None:
            raise self._reader_error
        if (
            self.process is None
            or self.process.stdin is None
            or self.process.returncode is not None
        ):
            raise self._make_error("process_exited")
        if not await self._task_mcp_is_attached():
            raise self._task_mcp_preload_error()
        while not self._raw_events.empty():
            kind, payload = self._raw_events.get_nowait()
            if kind == "reader_error":
                raise payload

        self.last_file_diff_errors = []
        req_id, root_fut = self._alloc_request()
        self._active_turn_id = turn_id
        self._root_future = root_fut
        self._turn_futures = [root_fut]
        self._turn_closing = False
        self._stream_seen_tools.clear()
        self._stream_saw_agent_response = False
        self.last_turn_dropped_replay_updates = 0

        if self._transport == "stream-json":
            self._awaiting_prompt_echo = False
            self._await_prompt_echo_on_next_turn = False
            self._expected_prompt_text = ""
            self._prompt_echo_buffer = ""
            if self._steer_coord is None:
                self._pending.pop(req_id, None)
                if not root_fut.done():
                    root_fut.cancel()
                self.clear_turn()
                raise self._make_error("invalid_init", detail="missing steer coordinator")
            self._stream_file_changes.clear()
            self._steer_coord.open_turn(turn_id, self.conversation_id)
            try:
                await self._write_json(
                    {"event": "user", "message": {"content": prompt}},
                    timeout=write_timeout,
                )
            except BaseException:
                self._pending.pop(req_id, None)
                if not root_fut.done():
                    root_fut.cancel()
                self.clear_turn()
                raise
            return

        self._awaiting_prompt_echo = self._await_prompt_echo_on_next_turn
        self._await_prompt_echo_on_next_turn = False
        self._expected_prompt_text = (prompt if isinstance(prompt, str) else
                                      ''.join(str(p.get('text', '')) for p in prompt if p.get('type') == 'text'))
        self._prompt_echo_buffer = ""
        self._saw_replay_mismatch = False
        self._pre_turn_boundary = (
            native_boundary(self.conversation_database())
            if self._awaiting_prompt_echo
            else None
        )
        try:
            await self._write_json(
                {
                    "jsonrpc": "2.0",
                    "id": req_id,
                    "method": "session/prompt",
                    "params": {
                        "sessionId": self.conversation_id,
                        "prompt": [{"type": "text", "text": prompt}] if isinstance(prompt, str) else prompt,
                    },
                },
                timeout=write_timeout,
            )
        except BaseException:
            self._pending.pop(req_id, None)
            if not root_fut.done():
                root_fut.cancel()
            self.clear_turn()
            raise

    async def steer_turn(
        self,
        expected_turn_id: str,
        prompt: str | list[dict[str, Any]],
        *,
        write_timeout: float | None = 10.0,
    ) -> dict[str, Any]:
        if (
            not expected_turn_id
            or self._active_turn_id != expected_turn_id
            or not self.is_turn_active
        ):
            raise self._steer_rejected_factory(
                "steer_rejected",
                f"turn {expected_turn_id} is no longer accepting steer",
            )
        if not (prompt.strip() if isinstance(prompt, str) else prompt):
            raise self._steer_rejected_factory("empty_steer", "empty steer input")
        if not await self._task_mcp_is_attached():
            raise self._steer_rejected_factory("steer_rejected", "cortex_task MCP disconnected")
        # Liveness I/O can yield while the active prompt finishes.
        if self._active_turn_id != expected_turn_id or not self.is_turn_active:
            raise self._steer_rejected_factory("steer_rejected", f"turn {expected_turn_id} is closing")

        if self._transport == "stream-json":
            if not isinstance(prompt, str):
                raise self._steer_rejected_factory('steer_rejected', 'stream-json accepts text input only')
            if self._steer_coord is None:
                raise self._steer_rejected_factory(
                    "steer_rejected",
                    f"turn {expected_turn_id} is no longer accepting steer",
                )
            self._steer_coord.enqueue_steer(expected_turn_id, prompt)
            _req_id, fut = self._alloc_request()
            self._turn_futures.append(fut)
            return {"turnId": expected_turn_id}

        req_id, fut = self._alloc_request()
        self._turn_futures.append(fut)
        try:
            await self._write_json(
                {
                    "jsonrpc": "2.0",
                    "id": req_id,
                    "method": "session/prompt",
                    "params": {
                        "sessionId": self.conversation_id,
                        "prompt": [{"type": "text", "text": prompt}] if isinstance(prompt, str) else prompt,
                    },
                },
                timeout=write_timeout,
            )
        except BaseException:
            self._pending.pop(req_id, None)
            self._turn_futures.remove(fut)
            if not fut.done():
                fut.cancel()
            raise
        return {"turnId": expected_turn_id}

    def _validate_and_gate_notification(
        self, msg: Mapping[str, Any]
    ) -> dict[str, Any] | None:
        if msg.get("method") != "session/update":
            raise self._make_error(
                "protocol_error",
                detail=f"unexpected notification: {msg.get('method')}",
            )
        params = msg.get("params")
        if not isinstance(params, dict):
            raise self._make_error("protocol_error", detail="invalid session/update params")
        step_conv = params.get("sessionId")
        if step_conv != self.conversation_id:
            raise self._make_error(
                "resume_mismatch",
                detail=f"expected {self.conversation_id}, got {step_conv}",
            )
        update = params.get("update")
        if not isinstance(update, dict) or not isinstance(
            update.get("sessionUpdate"), str
        ):
            raise self._make_error("protocol_error", detail="invalid session/update payload")

        if not self._awaiting_prompt_echo:
            return params

        u_kind = update["sessionUpdate"]
        if u_kind == "user_message_chunk":
            chunk = acp_chunk_text(update)
            candidate = self._prompt_echo_buffer + chunk
            if candidate == self._expected_prompt_text:
                self._awaiting_prompt_echo = False
                self._prompt_echo_buffer = ""
                self._saw_replay_mismatch = False
                return params
            if self._expected_prompt_text.startswith(candidate):
                self._prompt_echo_buffer = candidate
                return None
            if chunk and self._expected_prompt_text.startswith(chunk):
                if chunk == self._expected_prompt_text:
                    self._awaiting_prompt_echo = False
                    self._prompt_echo_buffer = ""
                    self._saw_replay_mismatch = False
                    return params
                self._prompt_echo_buffer = chunk
                return None
            self._prompt_echo_buffer = ""
            self._saw_replay_mismatch = True
            self.last_turn_dropped_replay_updates += 1
            return None

        if (
            u_kind in _ACP_METADATA_UPDATES
            and not self._saw_replay_mismatch
            and not self._prompt_echo_buffer
        ):
            return params

        # AGY >= 1.5.10 calls (*State).SkipHistory on session/resume (emitting
        # zero historical chunks) and (*State).MarkOwnInput / IsOwnInput on
        # session/prompt (suppressing user_message_chunk for the client's own
        # prompt). When no historical replay chunks were seen during resume or
        # before this update, and any on-disk native DB has already recorded the
        # post-boundary step_type=14 user input, this execution update belongs
        # to the current turn rather than pre-prompt replay.
        if (
            u_kind in _ACP_TURN_PROGRESS_UPDATES
            and int(self.last_resume_drain.get("drained_history_updates") or 0) == 0
            and not self._saw_replay_mismatch
            and not self._prompt_echo_buffer
        ):
            post_input = _post_boundary_has_user_input(
                self.conversation_database(), self._pre_turn_boundary
            )
            if post_input is not False:
                self._awaiting_prompt_echo = False
                return params

        self._prompt_echo_buffer = ""
        self.last_turn_dropped_replay_updates += 1
        return None

    def all_turn_futures_done(self) -> bool:
        return bool(self._turn_futures) and all(f.done() for f in self._turn_futures)

    def raw_events_empty(self) -> bool:
        return self._raw_events.empty()

    @property
    def turn_futures(self) -> list[asyncio.Future[Any]]:
        return list(self._turn_futures)

    async def poll_turn_event(
        self, *, timeout: float
    ) -> tuple[str, Any] | None:
        """Wait up to ``timeout`` seconds for one gated turn event.

        Returns:
        - ``("session_update", params_dict)`` for an admitted current-turn update,
        - ``("rpc_done", request_id)`` when a prompt RPC finishes,
        - ``None`` on timeout (allowing callers to invoke idle hooks or recheck deadlines).
        """
        loop = asyncio.get_running_loop()
        end = loop.time() + max(0.0, timeout)
        while True:
            if self._reader_error is not None:
                raise self._reader_error
            if not self._raw_events.empty():
                kind, payload = self._raw_events.get_nowait()
            else:
                remaining = end - loop.time()
                if remaining <= 0:
                    return None
                try:
                    kind, payload = await asyncio.wait_for(
                        self._raw_events.get(), timeout=remaining
                    )
                except TimeoutError:
                    return None

            if kind == "reader_error":
                raise payload
            if kind == "rpc_done":
                return ("rpc_done", payload)
            if kind == "notification":
                admitted = self._validate_and_gate_notification(payload)
                if admitted is not None:
                    return ("session_update", admitted)

    async def close(self, *, close_process_group: bool = True) -> None:
        retiring = asyncio.create_task(self._close(close_process_group))
        try:
            await asyncio.shield(retiring)
        except asyncio.CancelledError:
            await retiring
            raise

    async def _close(self, close_process_group: bool) -> None:
        self.clear_turn()
        if self._task_mcp_dir is not None:
            self._task_mcp_dir.cleanup()
            self._task_mcp_dir = None
        process = self.process
        self.process = None
        stdout_task = self._stdout_task
        stderr_task = self._stderr_task
        self._stdout_task = None
        self._stderr_task = None
        steer_coord = self._steer_coord
        self._steer_coord = None
        init_fut = self._stream_init_future
        self._stream_init_future = None

        if init_fut is not None and not init_fut.done():
            init_fut.cancel()

        if stdout_task is not None and not stdout_task.done():
            stdout_task.cancel()
        if stdout_task is not None:
            await asyncio.gather(stdout_task, return_exceptions=True)
        # No further ACP requests should be dispatched, but a full stdout pipe
        # must not block AGY while it flushes final output and shuts down.
        drain_task = (asyncio.create_task(_discard_stdout(process.stdout))
                      if process is not None and process.stdout is not None else None)

        if self._on_closed is not None:
            try:
                await self._on_closed()
            except Exception:
                pass

        try:
            if process is not None:
                await _retire_process(process, close_process_group)
        finally:
            if drain_task is not None:
                drain_task.cancel()
                await asyncio.gather(drain_task, return_exceptions=True)

        if stderr_task is not None:
            try:
                await asyncio.wait_for(stderr_task, timeout=3.0)
            except TimeoutError:
                stderr_task.cancel()
                await asyncio.gather(stderr_task, return_exceptions=True)

        if steer_coord is not None:
            await steer_coord.close()

        for fut in list(self._pending.values()):
            if not fut.done():
                fut.cancel()
        self._pending.clear()
        self._reader_error = None
        self.stderr_tail = b""
