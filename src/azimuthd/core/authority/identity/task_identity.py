"""Task credentials belong to the current turn, never to the containing session."""
import os
from pathlib import Path

from azimuthd.core.edge.ports import paths

CORE_DB_DEFAULT = paths.resolve_core_db()


def resolve_task_token(token: str = "", *, session_id: str | None = None, db: Path | None = None) -> str:
    """A session address (including a reused native process) is not a credential."""
    return token or os.environ.get('AZIMUTH_TASK_TOKEN', '')
