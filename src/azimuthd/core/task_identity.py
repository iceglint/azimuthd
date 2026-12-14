"""Read the current task identity without loading runtime dependencies."""
from azimuthd.tools.environment import env_value
from azimuthd.core import paths
import os
from pathlib import Path
import time

CORE_DB_DEFAULT = paths.resolve_core_db()


def resolve_task_token(token: str = "", *, session_id: str | None = None, db: Path | None = None) -> str:
    """Explicit token first; otherwise the active lease of this session's running turn.

    Long native sessions (AGY) outlive turns, so the per-turn token is only in the
    prompt; after context truncation agents were re-reading transcript_full.jsonl
    to find it. CORTEX_SESSION_ID is stable in the native environment, and the
    lease row identifies the current turn without freezing a token into the process.
    """
    if token:
        return token
    sid = session_id if session_id is not None else env_value("AZIMUTH_SESSION_ID", "")
    path = db or Path(env_value("AZIMUTH_CORE_DB") or CORE_DB_DEFAULT)
    if not sid or not path.is_file():
        return ""
    import sqlite3
    try:
        conn = sqlite3.connect(path.as_uri() + "?mode=ro", uri=True, timeout=3.0)
        try:
            row = conn.execute(
                "SELECT l.token FROM leases l JOIN turns t ON t.turn_id=l.task_id AND t.session_id=l.session_id "
                "WHERE l.session_id=? AND l.active=1 AND l.expires>? AND t.state='running' ORDER BY l.rowid DESC LIMIT 1",
                (sid, time.time()),
            ).fetchone()
        finally:
            conn.close()
    except sqlite3.Error:
        return ""
    return str(row[0]) if row and row[0] else ""
