"""Per-job serialized state; each state pointer references an already durable report."""

from contextlib import contextmanager
import fcntl
import json
from pathlib import Path
import re
from azimuthd.core.authority.grants.files import atomic_write_text


class AtomicReportAndCursor:
    def __init__(self, root):
        self.root = Path(root)

    def path(self, job_id, run_id=None):
        for key in (job_id,) if run_id is None else (job_id, run_id):
            if not re.fullmatch(r"[A-Za-z0-9_-]+", key):
                raise ValueError("invalid state key")
        base = self.root / job_id
        return (
            base / "state.json"
            if run_id is None
            else base / "reports" / (run_id + ".json")
        )

    @contextmanager
    def lock(self, job_id):
        path = self.path(job_id).with_suffix(".lock")
        path.parent.mkdir(parents=True, exist_ok=True)
        with path.open("a") as lock:
            fcntl.flock(lock, fcntl.LOCK_EX)
            yield

    def read(self, job_id):
        path = self.path(job_id)
        return json.loads(path.read_text()) if path.exists() else {}

    def save(self, job_id, state):
        atomic_write_text(self.path(job_id), json.dumps(state, indent=2), mode=0o600)

    def report(self, job_id, report):
        path = self.path(job_id, report["run_id"])
        atomic_write_text(path, json.dumps(report, indent=2), mode=0o600)
        atomic_write_text(path.with_suffix(".md"), report["digest"] + "\n", mode=0o600)

    def rollback(self, job_id, run_id=None):
        with self.lock(job_id):
            state = self.read(job_id)
            if state.get("pending") or state.get("notice"):
                raise ValueError("settle the pending run first")
            head = state.get("head")
            target = run_id or head
            while head:
                before = json.loads(self.path(job_id, head).read_text())[
                    "snapshot_before"
                ]
                if head == target:
                    break
                head = before["head"]
            else:
                raise ValueError("run is not on the committed cursor history")
            state.update(before)
            self.save(job_id, state)
            return state
