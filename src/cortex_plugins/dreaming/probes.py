"""Read-only, cursor-based probes. Source locations come from the job configuration."""

from contextlib import closing
from dataclasses import dataclass
import json
from pathlib import Path
import os
import sqlite3
import subprocess
import time
from typing import Protocol

from .schema import PRESETS


@dataclass
class Delta:
    has_changes: bool
    cursor: dict
    items: list


class DeltaProbe(Protocol):
    def inspect(self, job, cursor: dict) -> Delta: ...


def readonly(path):
    db = sqlite3.connect(Path(path).resolve().as_uri() + "?mode=ro", uri=True)
    db.row_factory = sqlite3.Row
    return closing(db)


class GitDeltaProbe:
    def inspect(self, job, cursor):
        def git(*args):
            return subprocess.check_output(["git", "-C", job.path, *args]).decode(
                errors="surrogateescape"
            )

        if job.template in PRESETS:
            if not job.path.exists():
                return Delta(False, cursor, [])
            check = subprocess.run(["git", "-C", job.path, "rev-parse", "--verify", "HEAD"],
                                   capture_output=True, text=True, env={**os.environ, 'LC_ALL': 'C'})
            if check.returncode and ("not a git repository" in check.stderr
                                     or "Needed a single revision" in check.stderr):
                return Delta(False, cursor, [])
            check.check_returncode()
            head = check.stdout.strip()
        else:
            head = git("rev-parse", "--verify", "HEAD").strip()
        old = cursor.get("commit")
        if old == head:
            return Delta(False, cursor, [])
        paths = (
            git("diff", "--no-renames", "--name-only", "--relative", "-z", old, head, "--", ".")
            if old
            else git("ls-tree", "-r", "-z", "--name-only", head, "--", ".")
        ).split("\0")
        now = time.time()
        items = []
        for path in filter(None, paths):
            try:
                age = now - (job.path / path).lstat().st_mtime
            except FileNotFoundError:
                age = None
            items.append({"path": path, "age_seconds": age})
        return Delta(bool(items), {"commit": head}, items)


class SessionDeltaProbe:
    def inspect(self, job, cursor):
        query = ("SELECT t.rowid, t.session_id, t.turn_id, t.state, t.finished FROM turns t ")
        if job.template in PRESETS:
            if not job.path.exists():
                return Delta(False, cursor, [])
            query += ("JOIN sessions s USING (session_id) WHERE t.state='completed' "
                      "AND NOT coalesce(json_extract(s.data,'$.config.public'),0) "
                      "AND NOT coalesce(json_extract(s.data,'$.config.semi_public'),0) "
                      "AND NOT coalesce(json_extract(s.data,'$.config.ephemeral'),0) "
                      "AND NOT coalesce(json_extract(s.data,'$.config.observation'),0) ")
        else:
            query += "WHERE t.state!='presenting' "
        query += "AND t.finished IS NOT NULL AND (t.finished,t.rowid)>(?,?)"
        args = [cursor.get("finished", -1), cursor.get("rowid", 0)]
        if job.session_id:
            query += " AND t.session_id=?"
            args.append(job.session_id)
        with readonly(job.path) as db:
            items = [
                dict(r) for r in db.execute(query + " ORDER BY t.finished,t.rowid", args)
            ]
        return Delta(
            bool(items),
            {k: items[-1][k] for k in ("finished", "rowid")} if items else cursor,
            items,
        )


class BufferDeltaProbe:
    def inspect(self, job, cursor):
        with readonly(job.path) as db:
            rows = [
                dict(r)
                for r in db.execute(
                    f'SELECT rowid AS _cursor, * FROM "{job.table or "preference_materials"}" WHERE status=? AND rowid>? ORDER BY rowid',
                    ("pending", cursor.get("rowid", 0)),
                )
            ]
        return Delta(
            bool(rows), {"rowid": rows[-1]["_cursor"]} if rows else cursor, rows
        )


class GroupHistoryDeltaProbe:
    def inspect(self, job, cursor):
        if job.template in PRESETS and not job.path.exists():
            return Delta(False, cursor, [])
        if job.path.suffix != ".jsonl":
            with readonly(job.path) as db:
                items = [
                    dict(r)
                    for r in db.execute(
                        f'SELECT rowid AS _cursor, * FROM "{job.table or "messages"}" WHERE rowid>? ORDER BY rowid',
                        (cursor.get("rowid", 0),),
                    )
                ]
            return Delta(
                bool(items), {"rowid": items[-1]["_cursor"]} if items else cursor, items
            )
        with job.path.open("rb") as f:
            st = os.fstat(f.fileno())
            offset = cursor.get("offset", 0)
            if cursor.get("inode") == st.st_ino and offset <= st.st_size:
                f.seek(offset)
            items = []
            end = f.tell()
            for line in f:
                if not line.endswith(b"\n"):
                    break  # partial append; revisit after the producer finishes
                if line.strip():
                    items.append(json.loads(line))
                end = f.tell()
        return Delta(bool(items), {"inode": st.st_ino, "offset": end}, items)


PROBES = {
    "git": GitDeltaProbe(),
    "session": SessionDeltaProbe(),
    "buffer": BufferDeltaProbe(),
    "group_history": GroupHistoryDeltaProbe(),
}
