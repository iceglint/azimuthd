"""Readiness observations for a single AGY ACP subprocess."""
import asyncio
from pathlib import Path


_AICODE_ROUTE = b'UseAICodeMendel routing switch changed: false -> true'
_AICODE_READY = b'serving AICode FetchConfig flags after'
_FETCH_FAILED = b'AICode request for fetch_config failed'
_CCPA_FALLBACK = b'falling back to CCPA'


def process_log(home: Path, pid: int) -> Path | None:
    return max((home / '.gemini/antigravity-cli/log').glob(f'acp-server-*-{pid}.log'), default=None)


def _read_log_bytes(log: Path | None) -> bytes | None:
    if log is None:
        return None
    try:
        return log.read_bytes()
    except OSError:
        return None


def session_mcp_preload_failed(log: Path | None) -> bool:
    """Current process, latest session RPC only; global optional MCP is separate.

    AGY 1.5.17 logs this synchronously before returning a successful sessionId,
    including when stderr is empty. Old tool-definition files prove nothing.
    """
    snapshot = _read_log_bytes(log)
    if snapshot is None:
        return False
    for line in reversed(snapshot.splitlines()):
        if b'Failed to preload the session\'s MCP servers' in line:
            return True
        if b'ACP Request received: session/new' in line or b'ACP Request received: session/resume' in line:
            return False
    return False


async def task_mcp_attached(socket_path: Path) -> bool:
    """A fresh reply from the task MCP that listed tools on this ACP connection."""
    writer = None
    try:
        async with asyncio.timeout(1.0):
            reader, writer = await asyncio.open_unix_connection(socket_path)
            return await reader.read(1) == b'1'
    except (OSError, TimeoutError):
        return False
    finally:
        if writer is not None:
            writer.close()


def observe_experiments(log: Path | None) -> str:
    """Classify one snapshot after ACP setup; a routing change isn't a pending fetch."""
    snapshot = _read_log_bytes(log)
    if snapshot is None:
        return 'log_unavailable'
    # The AICode fetch settles inline before session/new or session/resume returns.
    # Route-only logs do not establish a fetch outcome; report only what we saw.
    for line in reversed(snapshot.splitlines()):
        if _AICODE_READY in line:
            return 'aicode_ready'
        if _FETCH_FAILED in line and _CCPA_FALLBACK in line:
            return 'ccpa_fallback'
    return 'routed_without_inline_fetch' if _AICODE_ROUTE in snapshot else 'not_routed'
