"""Codex native files and SQLite projections; no ownership inference from paths."""
from collections import defaultdict
from contextlib import closing, contextmanager
from functools import partial
import json
import os
from pathlib import Path
import re
import shutil
import sqlite3
import stat
import subprocess

from .native_item import Item


_ID = re.compile(r'[0-9a-f]{8}(?:-[0-9a-f]{4}){3}-[0-9a-f]{12}')
_ROLLOUT = re.compile(rf'rollout-\d{{4}}-\d\d-\d\dT\d\d-\d\d-\d\d-({_ID.pattern})\.jsonl')
_ROLLOUT_DIRS = ('sessions', 'archived_sessions')
_STATE = 'state_5.sqlite'
_HISTORY = 'thread_history_1.sqlite'
_LOGS = 'logs_2.sqlite'
_SIDECARS = ('-wal', '-shm', '-journal')
_HISTORY_TABLES = ('thread_items', 'thread_turns', 'thread_realtime_items', 'thread_history_projection_state')


def scan(home: Path, cutoff: float):
    """List physical deletion sets, leaving Core/QA/usage decisions to the caller."""
    index = _index(home)
    rows, paths, _, _ = index
    for native in sorted(rows.keys() | paths.keys()):
        members, files, updated, blocked = _candidate(home, native, index)
        yield Item(native, updated, tuple(p for p, _ in files),
                   partial(_remove, home, native, (members, files, updated, blocked), cutoff),
                   members[1:], blocked)


def _remove(home, native, expected, cutoff):
    try:
        members, files, updated, blocked = _candidate(home, native, _index(home))
        if blocked or updated >= cutoff or (members, files, updated, blocked) != expected:
            return False
        # Force is strictly UUID-only and native deletion takes the writer
        # locks, checks fork references, and removes dependent SQLite rows.
        env = dict(os.environ, CODEX_HOME=str(home), CODEX_SQLITE_HOME=str(home))
        result = subprocess.run(
            ['codex', 'delete', '--force', native, '-c', f'sqlite_home={json.dumps(str(home))}',
             '-c', f'log_dir={json.dumps(str(home))}'],
            cwd=home, env=env, stdin=subprocess.DEVNULL, capture_output=True, timeout=45, check=False,
        )
        if result.returncode or any(p.exists() or p.is_symlink() for p, _ in files):
            return False
        rows, _, children, _ = _index(home, rollouts=False)
        if any(m in rows or m in children for m in members):
            return False
        projected_ids = set(members) | {_ROLLOUT.fullmatch(p.name)[1] for p, _ in files}
        return not (_has_rows(home / _HISTORY, _HISTORY_TABLES, projected_ids)
                    or _has_rows(home / _LOGS, ('logs',), set(members)))
    except (OSError, ValueError, sqlite3.Error, subprocess.SubprocessError):
        return False


def _candidate(home, native, index):
    rows, paths, children, unsafe = index
    pending, members, seen, files, updated, blocked = [native], [], set(), [], 0., ''
    while pending:
        m = pending.pop()
        if m in seen:
            blocked = 'unknown_spawn_graph'
            continue
        seen.add(m)
        members.append(m)
        pending.extend(sorted(children.get(m, ()), reverse=True))
        local = paths.get(m, ())
        files.extend(local)
        if local:
            updated = max(updated, *(stamp[0] / 1e9 for _, stamp in local))
        if m in unsafe:
            blocked = 'unverified_rollout'
        if m in rows:
            path, stamp = rows[m]
            updated = max(updated, stamp)
            if path:
                p = Path(path)
                if not _scoped_rollout(home, p) or (p.exists() and not any(f == p for f, _ in local)):
                    blocked = 'unverified_rollout'
    if native not in rows and native not in paths:
        blocked = 'missing_native'
    return tuple(members), tuple(files), updated, blocked


def _index(home, *, rollouts=True):
    if home.resolve() != home or not home.is_dir():
        raise ValueError('unscoped Codex home')
    rows, paths, children, unsafe = {}, defaultdict(list), defaultdict(list), set()
    physical = {}
    with _read(home / _STATE) as db:
        if db is not None:
            db.execute('BEGIN')
            columns = {r[1] for r in db.execute('PRAGMA table_info(threads)')}
            updated = 'COALESCE(updated_at_ms / 1000.0, updated_at)' if 'updated_at_ms' in columns else 'updated_at'
            for native, path, stamp in db.execute(f'SELECT id,rollout_path,{updated} FROM threads'):
                if _valid_id(native):
                    rows[native] = (path, float(stamp))
            for parent, child in db.execute('SELECT parent_thread_id,child_thread_id FROM thread_spawn_edges'):
                if not _valid_id(child) and _valid_id(parent):
                    unsafe.add(parent)
                elif _valid_id(parent) and _valid_id(child):
                    children[parent].append(child)
    if not rollouts:
        return rows, paths, children, unsafe
    for dirname in _ROLLOUT_DIRS:
        directory = home / dirname
        if directory.is_symlink():
            raise ValueError('unscoped Codex sessions directory')
        if not directory.exists():
            continue
        for parent, dirs, names in os.walk(directory, onerror=_walk_error):
            if any((Path(parent) / d).is_symlink() for d in dirs):
                raise ValueError('unscoped Codex sessions directory')
            for name in sorted(names):
                if (match := _ROLLOUT.fullmatch(name)) is None:
                    continue
                path = Path(parent) / name
                file_id = match[1]
                try:
                    stamp = _file(path)
                    with path.open('rb') as stream:
                        wire = json.loads(stream.readline())
                    native = wire['payload']['id']
                    if wire['type'] != 'session_meta' or not _valid_id(native):
                        raise ValueError('unknown rollout metadata')
                    if _file(path) != stamp:
                        raise ValueError('rollout changed')
                except (KeyError, TypeError, ValueError, OSError):
                    unsafe.add(file_id)
                    continue
                paths[native].append((path, stamp))
                if file_id in physical and physical[file_id] != native:
                    unsafe.update((native, physical[file_id]))
                physical[file_id] = native
    for file_id, native in physical.items():
        if file_id != native and (file_id in rows or file_id in paths):
            unsafe.update((file_id, native))
    # An unreadable file cannot be deleted by its guessed ID or by a state row.
    for native, (rollout_path, _) in rows.items():
        if rollout_path and _scoped_rollout(home, Path(rollout_path)):
            file_id = _ROLLOUT.fullmatch(Path(rollout_path).name)[1]
            if file_id in unsafe:
                unsafe.add(native)
    for entries in paths.values():
        entries.sort()
    return rows, paths, children, unsafe


def _walk_error(exc):
    raise exc


def _valid_id(value):
    return isinstance(value, str) and _ID.fullmatch(value) is not None


def _scoped_rollout(home, path):
    return (_ROLLOUT.fullmatch(path.name) is not None and path.resolve() == path
            and any(path.is_relative_to(home / name) for name in _ROLLOUT_DIRS))


def _file(path):
    s = path.lstat()
    if not stat.S_ISREG(s.st_mode):
        raise ValueError('unsafe Codex native file')
    return s.st_mtime_ns, s.st_ctime_ns, s.st_dev, s.st_ino, s.st_size


def _siblings(path):
    return tuple(path.with_name(path.name + suffix) for suffix in _SIDECARS)


@contextmanager
def _read(path):
    if not path.exists() and not path.is_symlink():
        yield None
        return
    files = (path, *_siblings(path))
    before = tuple(_file(p) if p.exists() or p.is_symlink() else None for p in files)
    if before[3] or bool(before[1]) != bool(before[2]):
        raise ValueError('Codex database busy')
    mode = 'mode=ro' if before[1] else 'mode=ro&immutable=1'
    with closing(sqlite3.connect(path.as_uri() + '?' + mode, uri=True, timeout=.1)) as db:
        yield db
        if not before[1] and before != tuple(_file(p) if p.exists() or p.is_symlink() else None for p in files):
            raise ValueError('Codex database changed')


def _tables(db, known):
    return tuple(name for name in known if db.execute(
        "SELECT 1 FROM sqlite_schema WHERE name=? AND type='table'", (name,)
    ).fetchone())


def _has_rows(path, tables, ids):
    with _read(path) as db:
        return db is not None and any(
            db.execute(f'SELECT 1 FROM {name} WHERE thread_id=? LIMIT 1', (native,)).fetchone()
            for name in _tables(db, tables) for native in ids
        )


def maintain(home: Path, cutoff: float, retired: set[str], busy):
    """Compact shared projections in place, retaining all unrelated rows.

    Exact retired IDs may have orphan rows left by a previous partial deletion.
    Don't infer ownership from a missing rollout; check the retired ledger and
    exclude all threads still represented by a rollout, state row or spawn edge.
    """
    counts = dict(rows_removed=0, bytes_freed=0, busy=0, deferred=0)
    orphaned = set()
    try:
        rows, paths, children, unsafe = _index(home)
        orphaned = (retired - rows.keys() - paths.keys() - children.keys() - unsafe
                    - {_ROLLOUT.fullmatch(p.name)[1] for entries in paths.values() for p, _ in entries}
                    - {child for edges in children.values() for child in edges})
    except (OSError, ValueError, sqlite3.Error):
        counts['deferred'] += 1
        return counts

    for filename, known in ((_HISTORY, _HISTORY_TABLES), (_LOGS, ('logs',))):
        path = home / filename
        try:
            _maintain_db(path, known, orphaned, busy, counts)
        except (OSError, ValueError, sqlite3.Error):
            counts['deferred'] += 1
    return counts


def _maintain_db(path, known, orphaned, busy, counts):
    if not path.exists() and not path.is_symlink():
        return
    sidecars = _siblings(path)
    present = tuple(p for p in (path, *sidecars) if p.exists() or p.is_symlink())
    for p in present:
        _file(p)
    before = sum(p.stat().st_blocks * 512 for p in present)
    if any(busy(p) for p in (path, *sidecars)):
        counts['busy'] += 1
        return
    with closing(sqlite3.connect(path.as_uri() + '?mode=rw', uri=True, timeout=.1)) as db:
        db.execute('PRAGMA foreign_keys=ON')
        db.execute('PRAGMA locking_mode=EXCLUSIVE')
        with db:
            db.execute('BEGIN EXCLUSIVE')
            changes = db.total_changes
            for name in _tables(db, known):
                db.executemany(f'DELETE FROM {name} WHERE thread_id=?', ((i,) for i in orphaned))
            removed = db.total_changes - changes
        counts['rows_removed'] += removed
        pages = db.execute('PRAGMA freelist_count').fetchone()[0]
        # In-place VACUUM uses SQLite's lock protocol (no inode swap for
        # concurrent clients). SQLite can require twice the current DB size.
        if pages and shutil.disk_usage(path.parent).free >= 2 * path.stat().st_size:
            db.execute('VACUUM')
        elif pages:
            counts['deferred'] += 1
        if db.execute('PRAGMA journal_mode').fetchone()[0] == 'wal':
            db.execute('PRAGMA wal_checkpoint(TRUNCATE)')
    after = sum(p.stat().st_blocks * 512 for p in (path, *sidecars) if p.exists())
    counts['bytes_freed'] += max(0, before - after)
