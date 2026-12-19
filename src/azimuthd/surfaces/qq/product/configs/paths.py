from __future__ import annotations

from azimuthd.tools.process.environment import env_value
from pathlib import Path
from typing import Any


def expand_user_path(value: str | Path) -> Path:
    """Expand a user-relative path only at the centralized path boundary."""

    return Path(value).expanduser()


def absolute_path(value: Any, field: str) -> Path:
    path = expand_user_path(str(value or ""))
    if not path.is_absolute():
        raise ValueError(f"{field} must be an absolute path")
    return path.resolve()


def executable_path(value: Any, field: str) -> Path:
    """Keep a public executable symlink intact while requiring an absolute path."""
    path = expand_user_path(str(value or ""))
    if not path.is_absolute():
        raise ValueError(f"{field} must be an absolute path")
    return path


def strict_descendant(path: Path, parent: Path) -> bool:
    return path != parent and parent in path.parents


def paths_overlap(left: Path, right: Path) -> bool:
    return left == right or left in right.parents or right in left.parents
