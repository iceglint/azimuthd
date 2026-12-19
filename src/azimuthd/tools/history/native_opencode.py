"""OpenCode v2.5 session-by-session retirement in a shared profile database."""
from contextlib import closing
import json
from pathlib import Path
import re
import shutil
import sqlite3
import stat
import tempfile

from .native_item import Item

_TOOL_NAME = r'tool_[a-f0-9]{12}[0-9A-Za-z]+(?:\.[0-9A-Za-z_-]+)?'
_TICKET_DIR = '.azimuthd-native-tool-outputs'

_CONTENT = {'session_v2': ('metadata', 'revert', 'summary_diffs'),
            'session_message': ('data',), 'session_part': ('data',),
            'session_inbox': ('payload',), 'event': ('data',),
            'instruction_entry': ('value',), 'instruction_blob': ('value',),
            'instruction_state': ('initial_values', 'current_values'),
            'job': ('output', 'recovery'), 'artifact': ('manifest', 'entry', 'receipt'),
            'automation': ('state', 'action', 'last_output'), 'kv': ('value',),
            'space': ('value',), 'blob': ('data',), 'codemode_repl_blob': ('data',)}
# All are private session projections with CASCADE in the v2 schema. A
# new cascade target needs its custody understood before retiring the parent.
_SESSION_PROJECTIONS = {'session_message', 'session_part', 'session_inbox', 'blob_ref',
                        'codemode_repl_blob_ref', 'codemode_repl_session',
                        'instruction_entry', 'instruction_state'}
_BLOB_PAIRS = (('blob_ref', 'blob'), ('codemode_repl_blob_ref', 'codemode_repl_blob'))


def _stat(path):
    s = path.lstat()
    if not stat.S_ISREG(s.st_mode) or path.resolve() != path:
        raise ValueError('unsafe OpenCode path')
    return s.st_dev, s.st_ino, s.st_size, s.st_mtime_ns, s.st_ctime_ns


def _paths(database):
    return tuple(database.with_name(database.name + suffix) for suffix in ('', '-wal', '-shm', '-journal'))


def _database(home):
    home = home.absolute()
    if not home.is_dir() or home.resolve() != home:
        return None
    db = home / 'data/opencode/opencode.db'
    try:
        _stat(home / '.azimuthd-opencode-profile')
        _stat(db)
        for p in _paths(db)[1:]:
            if p.exists() or p.is_symlink():
                _stat(p)
    except (OSError, ValueError):
        return None
    return db


def _connect(path, mode):
    conn = sqlite3.connect(path.as_uri() + f'?mode={mode}', uri=True, timeout=.1)
    conn.execute('PRAGMA foreign_keys=ON')
    return conn


def _columns(db):
    return dict((table, set(columns.split(','))) for table, columns in db.execute("""
        SELECT m.name,group_concat(p.name) FROM sqlite_schema m,pragma_table_info(m.name) p
        WHERE m.type='table' GROUP BY m.name
    """))


def _schema_ok(db):
    if db.execute("SELECT 1 FROM sqlite_schema WHERE type='trigger' LIMIT 1").fetchone():
        return False
    # v2 projections cascade; validate the footprint rather than silently
    # allowing a later schema to cascade through business/unknown tables.
    deleted = _SESSION_PROJECTIONS | {'session_v2', 'event', 'event_sequence', 'job',
                                      *(store for _, store in _BLOB_PAIRS)}
    refs = db.execute("""
        SELECT m.name,lower(f."table"),f."from",f."to",f.on_delete
        FROM sqlite_schema m,pragma_foreign_key_list(m.name) f WHERE m.type='table'
    """)
    for table, target, source, dest, action in refs:
        if target not in deleted:
            continue
        known = (target == 'session_v2' and table in _SESSION_PROJECTIONS
                 and source == 'session_id' and dest == 'id')
        known |= (target == 'session_message' and table in {'session_part', 'blob_ref'}
                  and source == 'message_id' and dest == 'id')
        known |= (target == 'event_sequence' and table == 'event'
                  and source == dest == 'aggregate_id')
        known |= ((table, target) in _BLOB_PAIRS and source == dest == 'hash')
        if not known or action != 'CASCADE':
            return False
    return True


def _version(db, native):
    row = db.execute("""
        SELECT time_created,time_updated,time_busy,time_idle,parent_id,fork_session_id
        FROM session_v2 WHERE id=?
    """, (native,)).fetchone()
    if row is None:
        return None
    versions = [db.execute(f"""
        SELECT count(*),max(max(time_created,time_updated)) FROM {table} WHERE session_id=?
    """, (native,)).fetchone() for table in ('session_message', 'session_part')]
    stamp = max(row[0], row[1], *(v[1] or 0 for v in versions))
    return stamp / 1000, row, versions


def _blocked(db, columns, native, version):
    _, (_, _, busy, idle, _, _), _ = version
    if busy is not None and (idle is None or busy > idle):
        return 'native_session_busy'
    if db.execute("SELECT 1 FROM session_v2 WHERE parent_id=? OR fork_session_id=? LIMIT 1",
                  (native, native)).fetchone():
        return 'retained_child_or_fork'
    for table in ('session_part', 'blob_ref'):
        if 'message_id' in columns.get(table, ()) and db.execute(f"""
                SELECT 1 FROM {table} r LEFT JOIN session_message m ON m.id=r.message_id
                WHERE (m.session_id=? OR r.session_id=?) AND r.session_id IS NOT m.session_id
                LIMIT 1""", (native, native)).fetchone():
            return 'cross_session_message'
    if 'session_inbox' in columns and db.execute(
            'SELECT 1 FROM session_inbox WHERE session_id=? LIMIT 1', (native,)).fetchone():
        return 'native_inbox_pending'
    for table in ('artifact', 'automation', 'blob_v2'):
        if 'session_id' in columns.get(table, ()) and db.execute(
                f'SELECT 1 FROM {table} WHERE session_id=? LIMIT 1', (native,)).fetchone():
            return 'native_business_asset'
    if 'job' in columns and db.execute("""
        SELECT 1 FROM job WHERE child_session_id=? OR
        (session_id=? AND status NOT IN ('completed','error','cancelled')) LIMIT 1
    """, (native, native)).fetchone():
        return 'native_job_reference'
    return ''


def _outputs(db, database, native, cutoff, columns):
    root = database.parent / 'tool-output'
    if not root.is_dir() or root.resolve() != root:
        return {}
    result = {}
    # A quoted path in arbitrary text is not proof of file ownership.
    for (value,) in db.execute("""
            SELECT json_extract(data,'$.state.metadata.outputPath') FROM session_part
            WHERE session_id=? AND json_valid(data)
            AND coalesce(json_extract(data,'$.type'),'tool')='tool'""", (native,)):
        if not isinstance(value, str):
            continue
        path = Path(value)
        if path.parent == root and re.fullmatch(_TOOL_NAME, path.name) and path.exists():
            before = _stat(path)
            if before[3] < cutoff * 1e9:
                result[path] = before
    return result


def _referenced(db, columns, path):
    # Compare the generated basename, not the profile location: a moved
    # profile or a relative path must not hide a retained reference.
    for table, fields in _CONTENT.items():
        checks = [f'instr({f},?)>0' for f in fields if f in columns.get(table, ())]
        if checks and db.execute(
                f"SELECT 1 FROM {table} WHERE {' OR '.join(checks)} LIMIT 1",
                (path.name,) * len(checks)).fetchone():
            return True
    return False


def _delete_projection(db, columns, native):
    blobs = []
    for refs, store in _BLOB_PAIRS:
        if refs in columns and store in columns:
            blobs.append((refs, store, db.execute(
                f'SELECT DISTINCT hash FROM {refs} WHERE session_id=?', (native,)).fetchall()))
            db.execute(f'DELETE FROM {refs} WHERE session_id=?', (native,))
    if 'event' in columns:
        db.execute('DELETE FROM event WHERE aggregate_id=?', (native,))
    if 'event_sequence' in columns:
        db.execute('DELETE FROM event_sequence WHERE aggregate_id=?', (native,))
    if 'job' in columns:
        db.execute('DELETE FROM job WHERE session_id=?', (native,))
    # Explicit deletion also handles known v2 projections from test/older
    # schemas where the pull-forward migration did not declare a cascade.
    for table in _SESSION_PROJECTIONS - {'session_message'}:
        if table in columns:
            db.execute(f'DELETE FROM {table} WHERE session_id=?', (native,))
    db.execute('DELETE FROM session_message WHERE session_id=?', (native,))
    for refs, store, hashes in blobs:
        db.executemany(f'DELETE FROM {store} WHERE hash=? AND NOT EXISTS '
                       f'(SELECT 1 FROM {refs} WHERE hash={store}.hash)', hashes)
    db.execute('DELETE FROM session_v2 WHERE id=?', (native,))


def _save_outputs(database, native, outputs):
    if not native or Path(native).name != native or native in {'.', '..'}:
        raise ValueError('invalid OpenCode session ID')
    root = database.parent / _TICKET_DIR
    root.mkdir(exist_ok=True)
    if root.resolve() != root or not root.is_dir():
        raise ValueError('unsafe OpenCode output ticket directory')
    with tempfile.NamedTemporaryFile(dir=root, delete=False, mode='w') as stream:
        tmp = Path(stream.name)
        try:
            json.dump({p.name: pre for p, pre in outputs.items()}, stream)
            stream.flush()
            tmp.replace(root / (native + '.json'))
        finally:
            tmp.unlink(missing_ok=True)


def _clean_outputs(db, database, native, columns, busy):
    ticket = database.parent / _TICKET_DIR / (native + '.json')
    if not ticket.is_file():
        return 0
    _stat(ticket)
    # Called in a write transaction, after committing the row deletion.
    if db.execute('SELECT 1 FROM session_v2 WHERE id=?', (native,)).fetchone():
        return 0
    pending = False
    removed = 0
    for name, pre in json.loads(ticket.read_text()).items():
        if not re.fullmatch(_TOOL_NAME, name):
            continue
        path = database.parent / 'tool-output' / name
        if not path.exists() or _stat(path) != tuple(pre):
            continue
        if busy(path):
            pending = True
        elif _referenced(db, columns, path):
            pending = True
        else:
            path.unlink()
            removed += 1
    if not pending:
        ticket.unlink()
    return removed


def _remove(home, database, device_inode, native, cutoff, version, outputs):
    try:
        if _database(home) != database or _stat(database)[:2] != device_inode:
            return False
        with closing(_connect(database, 'rw')) as db:
            db.execute('BEGIN IMMEDIATE')
            columns = _columns(db)
            if (not _schema_ok(db) or _version(db, native) != version
                    or _blocked(db, columns, native, version)
                    or _outputs(db, database, native, cutoff, columns) != outputs):
                return False
            if outputs:
                _save_outputs(database, native, outputs)
            _delete_projection(db, columns, native)
            db.commit()
            # If interrupted, maintain() retries from durable provenance;
            # filesystem deletion must never precede the SQLite commit.
            if outputs:
                try:
                    db.execute('BEGIN IMMEDIATE')
                    # The caller has checked each of these paths immediately
                    # before invoking remove() under its native runtime lock.
                    _clean_outputs(db, database, native, columns, lambda p: False)
                except (OSError, sqlite3.Error, ValueError):
                    pass
            return True
    except (OSError, sqlite3.Error, ValueError):
        return False


def scan(home: Path, cutoff: float):
    database = _database(home)
    if database is None:
        return
    try:
        inode = _stat(database)[:2]
        candidates = []
        with closing(_connect(database, 'ro')) as db:
            db.execute('BEGIN')
            columns = _columns(db)
            schema_ok = _schema_ok(db)
            for (native,) in db.execute('SELECT id FROM session_v2 ORDER BY id'):
                version = _version(db, native)
                updated = version[0]
                blocked = _blocked(db, columns, native, version) if schema_ok else 'unrecognized_schema'
                try:
                    outputs = _outputs(db, database, native, cutoff, columns) if updated < cutoff and not blocked else {}
                except (OSError, ValueError):
                    outputs = {}
                    blocked = 'unsafe_tool_output'
                candidates.append(Item(
                    native, updated, tuple(outputs),
                    lambda n=native, v=version, o=outputs, b=blocked:
                        not b and v[0] < cutoff and _remove(home, database, inode, n, cutoff, v, o),
                    blocked=blocked))
        # No read transaction may span the caller's deletion/commit.
        yield from candidates
    except (OSError, sqlite3.Error, ValueError):
        return


def maintain(home: Path, cutoff: float, retired: set[str], busy):
    """Return physically reclaimed bytes after checkpointing the compacted DB."""
    database = _database(home)
    result = {'vacuum_bytes': 0, 'tool_outputs': 0}
    if database is None or not retired or any(busy(p) for p in _paths(database)):
        return result
    try:
        files = _paths(database)
        before = sum(p.stat().st_blocks * 512 for p in files if p.exists())
        with closing(_connect(database, 'rw')) as db:
            tickets = database.parent / _TICKET_DIR
            if tickets.is_dir() and tickets.resolve() == tickets:
                columns = _columns(db)
                db.execute('BEGIN IMMEDIATE')
                for ticket in tickets.glob('*.json'):
                    if ticket.stem in retired:
                        result['tool_outputs'] += _clean_outputs(db, database, ticket.stem, columns, busy)
                db.commit()
            free_pages = db.execute('PRAGMA freelist_count').fetchone()[0]
            if not free_pages or shutil.disk_usage(database.parent).free < 2 * before:
                return result
            # TRUNCATE is transactional: the WAL is never unlinked by us.
            if db.execute('PRAGMA wal_checkpoint(TRUNCATE)').fetchone()[0]:
                return result
            db.execute('VACUUM')
            db.execute('PRAGMA wal_checkpoint(TRUNCATE)')
        after = sum(p.stat().st_blocks * 512 for p in files if p.exists())
        result['vacuum_bytes'] = max(0, before - after)
    except (OSError, sqlite3.Error, ValueError):
        pass
    return result
