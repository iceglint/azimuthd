"""Local native cache retirement; the default CLI operation is a read-only census."""
from collections import Counter
from contextlib import closing, ExitStack
import fcntl
import logging
import math
import os
from pathlib import Path
import sqlite3
import time

from . import ro, writer, now_ms
from .native_custody import Custody, _settled

log = logging.getLogger(__name__)
DAYS = 3


def homes(state_dir, extra=()):
    """Never promote arbitrary trace import paths to retention roots."""
    seen = set()
    for kind, home in (*local_homes(state_dir), *extra):
        try:
            valid = (kind, home) not in seen and home.is_dir() and home.resolve() == home
        except PermissionError:
            log.warning('Inaccessible native home: %s', home)
            continue
        if valid:
            seen.add((kind, home))
            yield kind, home


def local_homes(base):
    yield 'codex', base / 'codex-home'
    yield 'agy', base / 'agy-home/.gemini/antigravity-cli'
    yield 'opencode', base / 'opencode-profile'
    for pat in ('agy-accounts/*', 'agy-accounts/*/home', 'agy-home/*'):
        for account in base.glob(pat):
            yield 'agy', account / '.gemini/antigravity-cli'
    for root in (base / 'dsh-home', *base.glob('dsh-home/*'), *base.glob('codex-home/*')):
        if (root / 'sessions').is_dir() or (root / 'storages').is_dir():
            yield ('codex' if root.parent.name == 'codex-home' else 'dsh'), root
    for profile in base.glob('public/*'):
        if profile.is_dir() and not profile.is_symlink():
            yield from local_homes(profile)


def open_paths():
    """Take a procfs snapshot of handles and working directories, including our own."""
    paths = set()
    for proc in Path('/proc').glob('[0-9]*'):
        try:
            entries = [proc / 'cwd', *list((proc / 'fd').iterdir())]
        except (FileNotFoundError, PermissionError, ProcessLookupError):
            continue
        for fd in entries:
            try:
                path = os.readlink(fd)
            except (FileNotFoundError, PermissionError, ProcessLookupError):
                continue
            if path.startswith('/'):
                paths.add(path)
    return paths


def busy_check():
    # Mark ancestors once, instead of walking every process per candidate file.
    busy = set()
    for path in open_paths():
        p = Path(path)
        busy.add(p)
        busy.update(p.parents)
    return busy.__contains__


def _reason(custody, usage, kind, home, item, busy):
    if not item.native or not math.isfinite(item.updated):
        return 'invalid'
    # A crash after AGY removed the DB/index may leave the already-authorized
    # brain directories without their former tree relationship. A committed
    # retirement predates deletion and is only reusable for that residue.
    residue = set()
    if kind == 'agy' and all(p.parent == home / 'brain' for p in item.paths):
        for native in (item.native, *item.children):
            row = custody.qa.execute(
                'SELECT retired_at FROM retired_native_sessions WHERE native_session_id=?', (native,)).fetchone()
            if row and row[0] >= item.updated * 1000:
                residue.add(native)
    for native in (item.native, *item.children):
        reason = custody.reason(kind, native)
        if reason and not (kind == 'agy' and (native != item.native or native in residue) and reason == 'unmanaged'):
            return reason
    if item.updated >= custody.cutoff:
        return 'recent_file'
    if item.blocked:
        return item.blocked
    if any(busy(p) for p in item.paths):
        return 'open'
    if usage is not None:
        for native in (item.native, *item.children):
            if native in residue:
                continue
            if reason := usage.reason(kind, native, home, paths=item.paths):
                return reason
    return ''


def _apply(state, qa_path, lock_path, custody, usage, kind, home, item, dry_run):
    ids = sorted({item.native, *item.children})
    with ExitStack() as stack:
        for native in ids:
            if dry_run and not (state / 'native-locks').exists():
                continue
            path = lock_path(state, kind, native)
            if dry_run and not path.exists():
                continue
            handle = stack.enter_context(path.open('rb' if dry_run else 'ab'))
            try:
                fcntl.flock(handle, fcntl.LOCK_EX | fcntl.LOCK_NB)
            except BlockingIOError:
                return 'locked'
        if dry_run:
            return 'eligible'
        # Re-read live leases, active turns, custody and metering under the
        # same native locks as the writer. Never unlink before committing.
        reason = _reason(custody, usage, kind, home, item, busy_check())
        if reason:
            return reason
        with writer(qa_path) as out:
            out.executemany('INSERT OR IGNORE INTO retired_native_sessions VALUES(?,?)',
                            [(native, now_ms()) for native in ids])
        return 'removed' if item.remove() else 'deferred'

def sweep(core_path, qa_path, state_dir, lock_path, *, days=DAYS, now=None, batch=None,
          dry_run=True, extra=(), usage=None, stopped=None):
    """Summarize per home; limit destructive work, not verification or discovery."""
    from . import native_agy, native_codex, native_dsh, native_opencode
    engines = dict(agy=native_agy, codex=native_codex, dsh=native_dsh, opencode=native_opencode)
    state = Path(state_dir).resolve()
    now = time.time() if now is None else now
    if not math.isfinite(days) or days <= 0 or not math.isfinite(now):
        raise ValueError('invalid native retention window')
    report = dict(dry_run=dry_run, days=days, removed=0, homes=[])
    if not Path(qa_path).is_file():
        return dict(report, blocked='qa_missing')
    with closing(ro(core_path)) as core, closing(ro(qa_path)) as qa:
        cutoff = now - days * 86400
        custody = Custody(core, qa, cutoff, now)
        busy = busy_check()
        for kind, home in homes(state, extra):
            if stopped and stopped():
                break
            engine = engines[kind]
            counts = Counter()
            stats = dict(kind=kind, home=str(home), counts=counts)
            report['homes'].append(stats)
            try:
                for item in engine.scan(home, cutoff):
                    if stopped and stopped():
                        return report
                    try:
                        reason = _reason(custody, usage, kind, home, item, busy)
                        if not reason:
                            reason = _apply(state, qa_path, lock_path, custody, usage, kind, home, item, dry_run)
                    except (OSError, ValueError, sqlite3.Error) as exc:
                        reason = type(exc).__name__
                        log.warning('Native retirement deferred: %s %s: %s', kind, item.native, exc)
                    counts[reason] += 1
                    if reason == 'removed':
                        report['removed'] += 1
                        if batch and report['removed'] >= batch:
                            break
                if not dry_run and hasattr(engine, 'maintain'):
                    retired = {row[0] for row in qa.execute('SELECT native_session_id FROM retired_native_sessions')}
                    stats['maintenance'] = engine.maintain(home, cutoff, retired, busy_check())
            except (OSError, ValueError, sqlite3.Error) as exc:
                stats['deferred'] = type(exc).__name__
                log.warning('Native home deferred: %s: %s', home, exc)
            if batch and report['removed'] >= batch:
                break
    return report


def retire(core_path, qa_path, state_dir, lock_path, *, days=DAYS, now=None, batch=100,
           policy=None, preview=False, stopped=None):
    with ExitStack() as stack:
        options = stack.enter_context(policy()) if policy else {}
        result = sweep(core_path, qa_path, state_dir, lock_path, days=days, now=now, batch=batch,
                       dry_run=preview, stopped=stopped, **options)
    if preview:
        return result
    totals = Counter()
    for entry in result['homes']:
        totals.update(entry['counts'])
    log.info('Native retirement: %s', dict(totals))
    return result['removed']
