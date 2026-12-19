"""Physical AGY retention. Ownership and accounting are checked by retention."""
from collections import defaultdict
from contextlib import closing
from datetime import datetime, timezone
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
from .onboard_sources.agy import connection
from azimuthd.tools.process.sqlite_maintenance import incremental_vacuum


UUID = r'[0-9a-f]{8}(?:-[0-9a-f]{4}){3}-[0-9a-f]{12}'
_ID = re.compile(UUID)
_DB = re.compile(rf'({UUID})\.db(?:-wal|-shm|-journal)?')
_PREVIEW = re.compile(rf'^\s*(?:(?:[│ ]*[├└]─)\s+)?({UUID})\s+', re.M)
_SUFFIXES = ('', '-wal', '-shm', '-journal')


def scan(home: Path, cutoff: float):
    """Enumerate one item per native tree; never infer a parent from its name."""
    catalog = _catalog(home)
    parents, _, ids = catalog
    children = _children(parents)
    for native in sorted(ids):
        if parents.get(native):
            continue
        try:
            members, indexed, snapshot, paths, updated, blocked = _candidate(home, native, catalog, children)
        except (OSError, ValueError):
            continue
        if not paths and not indexed:
            continue
        yield Item(native, updated, paths,
                   partial(_remove, home, native, members, indexed, snapshot, cutoff),
                   members[1:], blocked)


def _remove(home, native, members, indexed, snapshot, cutoff):
    try:
        current = _candidate(home, native, _catalog(home))
        if current[:3] != (members, indexed, snapshot) or current[4] >= cutoff or current[5]:
            return False
        if indexed:
            args = ['agy', 'conversations', 'clean']
            env = dict(os.environ, HOME=str(home.parent.parent))
            db_ids = tuple(m for m in reversed(members) if (home / 'conversations' / f'{m}.db').is_file())
            if db_ids:
                preview = _command([*args, '--dry-run', *db_ids], env)
                # The official CLI has its own view of the subtree. Never let
                # a prefix, hidden child, or active skip widen the deletion.
                visible = set(_PREVIEW.findall(preview.stdout))
                if preview.returncode or not set(db_ids) <= visible <= set(members):
                    return False
                current = _candidate(home, native, _catalog(home))
                if current[:3] != (members, indexed, snapshot) or current[4] >= cutoff or current[5]:
                    return False
                from .retention import busy_check
                if any(map(busy_check(), current[3])):
                    return False
                if _command([*args, '--yes', *db_ids], env).returncode:
                    return False
        if any(p.exists() or p.is_symlink() for m in members for p in _db_paths(home, m)):
            return False
        if indexed and not _remove_index_residue(home, members, cutoff):
            return False
        # AGY owns DB/index removal and its process locks. It does not own
        # Cortex's cleanup of brain artifacts. Recheck the whole brain tree
        # before each unlink; a failed run leaves a rediscoverable brain item.
        for m in reversed(members):
            brain = home / 'brain' / m
            before = tuple(entry for entry in snapshot if entry[0].is_relative_to(brain))
            if not before:
                continue
            if _snapshot(brain, recursive=True) != before:
                return False
            shutil.rmtree(brain)
        return True
    except (OSError, ValueError, sqlite3.Error, subprocess.SubprocessError):
        return False


def _command(args, env):
    return subprocess.run(args, env=env, stdin=subprocess.DEVNULL, capture_output=True,
                          text=True, errors='replace', timeout=30, check=False)


def _catalog(home):
    if home.name != 'antigravity-cli' or home.parent.name != '.gemini' or home.resolve() != home:
        raise ValueError('unscoped AGY home')
    parents, summaries, ids = {}, {}, set()
    path = home / 'conversation_summaries.db'
    if _snapshot(path):
        with connection(path) as db:
            db.execute('BEGIN')
            parents, summaries = _read_catalog(db)
    for dirname, pattern in (('conversations', _DB), ('brain', _ID)):
        directory = home / dirname
        if _snapshot(directory, recursive=False, directory=True):
            ids.update(match[1] if dirname == 'conversations' else match[0]
                       for p in directory.iterdir() if (match := pattern.fullmatch(p.name)))
    ids.update(summaries)
    ids.update(parents)
    return parents, summaries, ids


def _read_catalog(db):
    parents, summaries = {}, {}
    for native, parent, depth, stamp in db.execute("""
        SELECT conversation_id,parent_conversation_id,nesting_depth,last_modified_time
        FROM conversation_summaries"""):
        _edge(parents, native, parent)
        if not _ID.fullmatch(native or ''):
            continue
        try:
            at = datetime.fromisoformat(stamp)
            if at.tzinfo is None:
                at = at.replace(tzinfo=timezone.utc)
            summaries[native] = (at.timestamp(), bool(depth))
        except (ValueError, TypeError):
            summaries[native] = (float('inf'), bool(depth))
    # Older AGY versions keep the parent on the summary row only.
    if db.execute("SELECT 1 FROM sqlite_schema WHERE name='conversation_parents'").fetchone():
        for native, parent in db.execute('SELECT conversation_id,parent_id FROM conversation_parents'):
            _edge(parents, native, parent)
    return parents, summaries


def _remove_index_residue(home, members, cutoff):
    """The native CLI cannot select a conversation whose DB is already gone."""
    path = home / 'conversation_summaries.db'
    if not _snapshot(path):
        return True
    for suffix in _SUFFIXES[1:]:
        _snapshot(path.with_name(path.name + suffix))
    # Inspect old residue first so normal native CLI success needs no second
    # write transaction. Check again under SQLite's writer lock before edits.
    tables = ('conversation_parents', 'conversation_summaries', 'conversations_fts')
    with connection(path) as db:
        db.execute('BEGIN')
        present = tuple(t for t in tables if db.execute(
            "SELECT 1 FROM sqlite_schema WHERE name=? AND type='table'", (t,)
        ).fetchone())
        if not any(db.execute(f'SELECT 1 FROM {t} WHERE conversation_id=? LIMIT 1', (m,)).fetchone()
                   for t in present for m in members):
            return True
    with closing(sqlite3.connect(path.as_uri() + '?mode=rw', uri=True, timeout=.1)) as db, db:
        db.execute('BEGIN IMMEDIATE')
        parents, summaries = _read_catalog(db)
        if (any((child in members) != (parent in members) for child, parent in parents.items())
                or any(summaries.get(m, (0., False))[0] >= cutoff for m in members)
                or any(p.exists() or p.is_symlink() for m in members for p in _db_paths(home, m))):
            return False
        for t in present:
            db.executemany(f'DELETE FROM {t} WHERE conversation_id=?', ((m,) for m in members))
    return True


def _edge(parents, native, parent):
    if not _ID.fullmatch(native or '') or not parent:
        return
    if not _ID.fullmatch(parent) or native == parent or parents.get(native, parent) != parent:
        raise ValueError('unknown AGY parent graph')
    parents[native] = parent


def _children(parents):
    out = defaultdict(list)
    for child, parent in parents.items():
        out[parent].append(child)
    return out


def _candidate(home, native, catalog, children=None):
    parents, summaries, ids = catalog
    children = _children(parents) if children is None else children
    if native not in ids or native in parents:
        raise ValueError('AGY root changed')
    members, pending = [], [native]
    while pending:
        m = pending.pop()
        members.append(m)
        pending.extend(sorted(children.get(m, ()), reverse=True))
    paths, snapshot, updated, blocked, indexed = [], [], 0., '', False
    for m in members:
        stamp, nested = summaries.get(m, (0., False))
        updated = max(updated, stamp)
        if nested and m not in parents:
            blocked = 'unknown_parent'
        indexed |= m in summaries or m in parents
        for path in (*_db_paths(home, m), home / 'brain' / m):
            brain = path.parent.name == 'brain'
            try:
                entries = _snapshot(path, recursive=brain)
            except ValueError:
                # A canonical name with an unexpected object is visible to the
                # native CLI too. Do not drop it from a deletable manifest.
                blocked = 'unsafe_native_path'
                continue
            if not entries:
                continue
            paths.append(path)
            # Even the CLI's own --dry-run creates an empty WAL and updates
            # SHM. Check their open handles, not volatile reader bookkeeping.
            if not (path.name.endswith('.db-shm') or
                    (path.name.endswith('.db-wal') and entries[0][-1] == 0)):
                snapshot.extend(entries)
                updated = max(updated, *(entry[1] / 1e9 for entry in entries))
            if brain and any(p.parent == path and p.suffix.lower() == '.md' for p, *_ in entries):
                blocked = 'unarchived_brain_artifact'
            indexed |= not brain
    return tuple(members), indexed, tuple(snapshot), tuple(paths), updated, blocked


def _db_paths(home, native):
    return tuple(home / 'conversations' / f'{native}.db{s}' for s in _SUFFIXES)


def _snapshot(path, *, recursive=False, directory=False):
    try:
        info = path.lstat()
    except FileNotFoundError:
        return ()
    is_dir = stat.S_ISDIR(info.st_mode)
    if is_dir != (recursive or directory) or not (is_dir or stat.S_ISREG(info.st_mode)):
        raise ValueError('unsafe AGY object')
    out = [(path, info.st_mtime_ns, info.st_ctime_ns, info.st_dev, info.st_ino, info.st_size)]
    if recursive:
        for child in sorted(path.iterdir()):
            out.extend(_snapshot(child, recursive=stat.S_ISDIR(child.lstat().st_mode)))
    return tuple(out)


def maintain(home: Path, cutoff: float, retired: set[str], busy):
    """Finish orphan cleanup without opening or editing any live conversation."""
    result = dict(fts_rows=0, parent_rows=0, reclaimed_bytes=0)
    path = home / 'conversation_summaries.db'
    files = tuple(path.with_name(path.name + suffix) for suffix in _SUFFIXES)
    if home.resolve() != home or not _snapshot(path) or any(busy(p) for p in files):
        return result
    if any(_snapshot(p) for p in files[3:]):
        return result
    before = sum(p.stat().st_blocks * 512 for p in files if _snapshot(p))
    with closing(sqlite3.connect(path.as_uri() + '?mode=rw', uri=True, timeout=.1)) as db:
        db.execute('BEGIN IMMEDIATE')
        parents, summaries = _read_catalog(db)
        # A retired marker precedes native deletion; it is not proof that
        # the native process managed to remove its files or summary.
        candidates = {m for m in retired if _ID.fullmatch(m) and m not in summaries
                      and not any(p.exists() or p.is_symlink() for p in _db_paths(home, m))}
        # Preserve links from living children, including their ancestor chain.
        protected = set(parents) - candidates
        while protected:
            ancestor = parents.get(protected.pop())
            if ancestor in candidates:
                candidates.remove(ancestor)
                protected.add(ancestor)
        tables = {row[0] for row in db.execute("SELECT name FROM sqlite_schema WHERE type='table'")}
        if candidates:
            ids = json.dumps(sorted(candidates))
            for table, field in (('conversation_parents','parent_rows'), ('conversations_fts','fts_rows')):
                if table in tables:
                    result[field] = db.execute(
                        f'DELETE FROM {table} WHERE conversation_id IN (SELECT value FROM json_each(?))',
                        (ids,)).rowcount
        db.commit()
        if db.execute('PRAGMA auto_vacuum').fetchone()[0] == 2:
            incremental_vacuum(db)
        if db.execute('PRAGMA journal_mode').fetchone()[0] == 'wal':
            result['checkpoint_busy'] = db.execute('PRAGMA wal_checkpoint(TRUNCATE)').fetchone()[0]
    after = sum(p.stat().st_blocks * 512 for p in files if p.exists())
    result['reclaimed_bytes'] = max(0, before-after)
    return result
