from __future__ import annotations

from contextlib import contextmanager
import fcntl
import json
import os
from pathlib import Path
import tempfile
import threading
from typing import Any, Callable, Iterator


def safe_identifier(value: str, field: str) -> str:
    identifier = value.strip()
    allowed = "abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789-_"
    if not identifier or any(character not in allowed for character in identifier):
        raise ValueError(f"{field} must use letters, digits, '-' or '_'")
    return identifier


from azimuthd.core.authority.grants.files import atomic_write_json, atomic_write_text as atomic_text


def atomic_json(path: Path, value: dict[str, Any]) -> None:
    atomic_write_json(path, value, sort_keys=True)


class InterprocessLock:
    def __init__(self, path: Path) -> None:
        self.path = path
        self.path.parent.mkdir(parents=True, exist_ok=True)
        self._thread_lock = threading.Lock()

    @contextmanager
    def hold(self) -> Iterator[None]:
        with self._thread_lock:
            with self.path.open("a+", encoding="utf-8") as handle:
                fcntl.flock(handle.fileno(), fcntl.LOCK_EX)
                try:
                    yield
                finally:
                    fcntl.flock(handle.fileno(), fcntl.LOCK_UN)


class ExactCandidateStore:
    """Immutable candidate records with shared confirmation/publication transitions."""

    def __init__(self, root: Path) -> None:
        self.root = root
        self.root.mkdir(parents=True, exist_ok=True)

    def path(self, candidate_id: str) -> Path:
        return self.root / f"{safe_identifier(candidate_id, 'candidate_id')}.json"

    def save(self, candidate_id: str, record: dict[str, Any]) -> dict[str, Any]:
        identifier = safe_identifier(candidate_id, "candidate_id")
        exact = {"candidate_id": identifier, **record}
        path = self.path(identifier)
        if path.exists():
            prior = json.loads(path.read_text(encoding="utf-8"))
            if prior != exact:
                raise ValueError("candidate_id already identifies different content")
            return prior
        atomic_json(path, exact)
        return exact

    def get(self, candidate_id: str) -> dict[str, Any] | None:
        path = self.path(candidate_id)
        return json.loads(path.read_text(encoding="utf-8")) if path.exists() else None

    def confirm(
        self,
        candidate_id: str,
        confirmation: dict[str, Any],
        *,
        validate: Callable[[dict[str, Any]], None] | None = None,
    ) -> dict[str, Any]:
        record = self.get(candidate_id)
        if record is None:
            raise ValueError("unknown candidate")
        if record.get("status") == "published":
            raise ValueError("candidate is already published")
        if validate is not None:
            validate(record)
        if record.get("status") != "confirmed":
            record["status"] = "confirmed"
            record["confirmation"] = confirmation
            atomic_json(self.path(candidate_id), record)
        return record

    def mark_published(self, candidate_id: str, result: dict[str, Any]) -> None:
        record = self.get(candidate_id)
        if record is None:
            raise ValueError("unknown candidate")
        record["status"] = "published"
        record["publication_result"] = result
        atomic_json(self.path(candidate_id), record)


class PublicationJournalStore:
    """Shared immutable request and pending/confirmed receipt storage."""

    def __init__(self, root: Path) -> None:
        self.root = root
        self.root.mkdir(parents=True, exist_ok=True)

    def path(self, publication_id: str) -> Path:
        return self.root / f"{safe_identifier(publication_id, 'publication_id')}.json"

    def get(self, publication_id: str) -> dict[str, Any] | None:
        path = self.path(publication_id)
        return json.loads(path.read_text(encoding="utf-8")) if path.exists() else None

    def save(self, publication_id: str, journal: dict[str, Any]) -> Path:
        path = self.path(publication_id)
        atomic_json(path, journal)
        return path

    def pending(self) -> Iterator[tuple[Path, dict[str, Any]]]:
        for path in sorted(self.root.glob("*.json")):
            journal = json.loads(path.read_text(encoding="utf-8"))
            if journal.get("state") == "pending":
                yield path, journal
