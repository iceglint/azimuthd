"""A backend's native deletion unit, including any unavoidable cascade."""
from collections.abc import Callable
from dataclasses import dataclass
from pathlib import Path


@dataclass(frozen=True)
class Item:
    native: str
    updated: float
    paths: tuple[Path, ...]
    remove: Callable[[], bool]
    children: tuple[str, ...] = ()
    blocked: str = ''
