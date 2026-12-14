"""Retire native files only inside known managed storage and after QA custody."""
from contextlib import closing
import fcntl
from pathlib import Path
import sqlite3
import time

from .. import trace_sources
from . import now_ms, ro, writer
from .importers import ExternalIOImporter
from .project import STREAMS, LIVE, final_preserved, turn_preserved


def candidates(state_dir):
    # A configured external import root is never a retention root.
    patterns = dict(codex='codex-home/**/sessions/**/rollout-*.jsonl',
                    agy='agy-home/**/brain/**/transcript.jsonl',
                    dsh='dsh-home/**/sessions/**/session*.jsonl.zstd')
    for kind, pattern in patterns.items():
        importer = ExternalIOImporter(kind)
        for path in state_dir.glob(pattern):
            if path.is_symlink() or not path.is_file() or path.resolve() != path:
                continue
            if kind == 'dsh' and not list(trace_sources.dsh_latest([path])):
                continue
            yield kind, path, importer


def retire(core_path, qa_path, state_dir, lock_path, *, days=30, now=None, batch=100):
    now = time.time() if now is None else now
    cutoff = now - days * 86400
    state_dir = Path(state_dir).resolve()
    if not qa_path.is_file():
        return 0
    count = 0
    with closing(ro(core_path)) as core, closing(ro(qa_path)) as qa:
        for kind,path,importer in candidates(state_dir):
            try:
                if path.stat().st_mtime >= cutoff:
                    continue
                native = importer.metadata(path).native_id
                if not native:
                    continue
                owners = qa.execute('SELECT conv_id FROM managed_native_sessions WHERE native_session_id=?',
                                    (native,)).fetchone()
                if not owners:
                    continue
                sid = owners[0]
                with lock_path(state_dir,kind,native).open('ab') as lock:
                    try:
                        fcntl.flock(lock,fcntl.LOCK_EX | fcntl.LOCK_NB)
                    except BlockingIOError:
                        continue
                    if not _settled(core,qa,sid,native,cutoff,now):
                        continue
                    # A retained native audio file is business evidence, not
                    # a tool trace. Only remove these exact transcript files.
                    # Commit the intent while holding the runtime's own lock.
                    # If unlink fails, a future attempt may retry; rebuilding
                    # from the already confirmed IO remains lossless.
                    with writer(qa_path) as out:
                        out.execute('INSERT OR REPLACE INTO retired_native_sessions VALUES(?,?)',
                                    (native,now_ms()))
                    path.unlink()
                    count += 1
                    if count >= batch:
                        return count
            except FileNotFoundError:
                continue
        # A managed profile holds many conversations in one SQLite file, so
        # retiring the whole file would discard unrelated active sessions.
        profile = state_dir/'opencode-profile'
        database = profile/'data'/'opencode'/'opencode.db'
        marker = profile/'.azimuthd-opencode-profile'
        if (database.is_file() and database.resolve() == database
                and marker.is_file() and not marker.is_symlink()):
            count += _retire_opencode(core,qa,database,state_dir,lock_path,cutoff,now,batch-count)
    return count


def _retire_opencode(core,qa,database,state_dir,lock_path,cutoff,now,batch):
    with closing(sqlite3.connect(database.resolve().as_uri()+'?mode=rw',uri=True,timeout=.1)) as db:
        db.execute('PRAGMA foreign_keys=ON')
        columns = {r[1] for r in db.execute('PRAGMA table_info(session_part)')}
        if not {'session_id','type','time_updated'} <= columns:
            return 0
        ids = db.execute("""SELECT DISTINCT session_id FROM session_part
            WHERE type IN ('tool','reasoning') AND time_updated<?""",(round(cutoff*1000),)).fetchall()
        count = 0
        for (native,) in ids:
            owner = qa.execute('SELECT conv_id FROM managed_native_sessions WHERE native_session_id=?',
                               (native,)).fetchone()
            if not owner:
                continue
            with lock_path(state_dir,'opencode',native).open('ab') as lock:
                try:
                    fcntl.flock(lock,fcntl.LOCK_EX | fcntl.LOCK_NB)
                except BlockingIOError:
                    continue
                if not _settled(core,qa,owner[0],native,cutoff,now):
                    continue
                with db:
                    changed = db.execute("""DELETE FROM session_part WHERE session_id=?
                        AND type IN ('tool','reasoning') AND time_updated<?""",
                        (native,round(cutoff*1000))).rowcount
                if changed:
                    count += 1
                    if count >= batch:
                        break
        return count


def _settled(core, qa, sid, native, cutoff, now):
    if core.execute("SELECT 1 FROM native_leases WHERE native_session_id=? "
                    "AND owner_kind='surface_attach' AND expires>?",(native,now)).fetchone():
        return False
    # Match all history streams for the owning session. A late delivery or
    # active turn prevents retirement even when the file itself is old.
    for stream,(table,key,ts,sid_col) in STREAMS.items():
        watermark = qa.execute('SELECT cursor_ts,cursor_id FROM projection_cursors WHERE stream_name=?',
                               (stream,)).fetchone()
        for source_id,stamp,state in core.execute(
            f'SELECT {key},{ts},state FROM {table} WHERE {sid_col}=?',(sid,)):
            if stamp >= cutoff or state in LIVE[stream] or not watermark or (stamp,source_id)>tuple(watermark):
                return False
            if not qa.execute("SELECT 1 FROM projection_confirmed WHERE stream_name=? AND source_id=? AND source_ts=?",
                              (stream,source_id,stamp)).fetchone():
                return False
    for turn in core.execute("SELECT * FROM turns WHERE session_id=? AND state='completed'",(sid,)):
        if not turn_preserved(qa,turn):
            return False
    for (key,) in core.execute("""SELECT request_key FROM deliveries WHERE source_session=? AND state='delivered'
                               AND request_key GLOB 'turn:*' AND parts!='[]'""",(sid,)):
        if not final_preserved(qa,sid,key[5:]):
            return False
    return bool(qa.execute("SELECT 1 FROM qa_events WHERE conv_id=? AND kind IN ('user','final') LIMIT 1",
                           (sid,)).fetchone())
