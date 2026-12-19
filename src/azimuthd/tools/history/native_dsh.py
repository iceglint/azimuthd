"""DSH on-disk session retirement. Eligibility is decided by the caller, not the home."""
from collections import Counter
from contextlib import contextmanager
import fcntl
import json
import os
from pathlib import Path
import re
import stat
import subprocess
import tempfile

from .native_item import Item

_LOG = re.compile(r'session(?:\.v[1-9][0-9]*)?\.jsonl(?:\.zstd)?')
_HASH = re.compile(rb'sha256:([a-f0-9]{64})')
_ANY_HASH = re.compile(rb'([a-f0-9]{64})')
_TOKEN = re.compile(r'[a-f0-9]{64}')
_TICKET_DIR = 'azimuthd_retired_attachments'


def _dir(path):
    return path.is_dir() and path.resolve() == path


def _file(path):
    s = path.lstat()
    if not stat.S_ISREG(s.st_mode) or path.resolve() != path:
        raise ValueError('unsafe DSH file')
    return s.st_dev, s.st_ino, s.st_size, s.st_mtime_ns, s.st_ctime_ns


def _dirs(root):
    if root.exists() or root.is_symlink():
        if not _dir(root):
            raise ValueError('unsafe DSH directory')
        for path in sorted(root.iterdir()):
            if path.is_symlink():
                raise ValueError('ambiguous DSH directory')
            if path.is_dir():
                yield path


def _sessions(home):
    return [path for project in _dirs(home / 'sessions') for path in _dirs(project)]


def _snapshot(session):
    if not _dir(session):
        raise ValueError('unsafe session directory')
    return {path: _file(path) for path in sorted(session.iterdir())}


@contextmanager
def _stream(path):
    if path.suffix != '.zstd':
        with path.open('rb') as stream:
            yield stream, None
    else:
        with subprocess.Popen(['zstd', '-qdc', '--', str(path)], stdout=subprocess.PIPE,
                              stderr=subprocess.DEVNULL) as proc:
            try:
                yield proc.stdout, proc
            finally:
                if proc.poll() is None:
                    proc.terminate()


def _header(path):
    with _stream(path) as (stream, _):
        return json.loads(stream.readline(65536))


def _references(paths, pattern=_HASH):
    """Stream both current and historical generations; truncated decode isn't a proof."""
    hashes = set()
    for path in paths:
        with _stream(path) as (stream, proc):
            carry = b''
            while chunk := stream.read(65536):
                buf = carry + chunk
                hashes.update(m.group(1).decode() for m in pattern.finditer(buf))
                carry = buf[-70:]
            if proc is not None and proc.wait() != 0:
                raise ValueError('incomplete DSH zstd stream')
    return hashes


def _cache_paths(home, native):
    root = home / 'storages/session_projcache/sessions'
    for stem in (native, f'session-{native}'):
        yield root / f'{stem}.json'
        yield root / f'.{stem}.tmp'


def _dsh_host_live(home):
    # A blank session can hold an upload receipt in memory before it has
    # a log or flock. Check recognized DSH hosts as well as open paths.
    for proc in Path('/proc').glob('[0-9]*'):
        try:
            if proc.stat().st_uid != os.getuid():
                continue
            argv = (proc / 'cmdline').read_bytes().split(b'\0')
            if not any(b'/@deepseek-ai/dsh/' in arg or Path(os.fsdecode(arg)).name in
                       {'dsh', 'dsh-acp', 'dsh-desktop'} for arg in argv[:2]):
                continue
            env = {}
            for entry in (proc / 'environ').read_bytes().split(b'\0'):
                key, _, value = entry.partition(b'=')
                if key in {b'DSH_HOME', b'HOME'} and value:
                    env[key] = Path(os.fsdecode(value))
            root = env.get(b'DSH_HOME', env.get(b'HOME', Path.home()) / '.dsh')
            if not root.is_absolute():
                root = (proc / 'cwd').resolve(strict=True) / root
            if root.resolve() == home:
                return True
        except (FileNotFoundError, ProcessLookupError):
            continue
        except (OSError, ValueError):
            # An unreadable potential host cannot prove quiescence.
            return True
    return False


def _ticket(home, native, hashes):
    if not hashes:
        return
    root = home / 'storages' / _TICKET_DIR
    storage = root.parent
    storage.mkdir(exist_ok=True)
    if not _dir(storage):
        raise ValueError('unsafe DSH storage directory')
    root.mkdir(exist_ok=True)
    if not _dir(root):
        raise ValueError('unsafe DSH retirement ticket directory')
    path = root / f'{native}.json'
    if path.exists() or path.is_symlink():
        _file(path)
        hashes |= set(json.loads(path.read_text()))
    with tempfile.NamedTemporaryFile(dir=root, delete=False, mode='w') as stream:
        tmp = Path(stream.name)
        try:
            json.dump(sorted(hashes), stream)
            stream.flush()
            os.fsync(stream.fileno())
            tmp.replace(path)
        finally:
            tmp.unlink(missing_ok=True)


def _remove(home, session, files, cache):
    lock = session / 'session.lock'
    # v4+ POSIX write leases use this inode. Do not create a missing lock just
    # to delete a pre-lock legacy session: the outer path check covers readers.
    try:
        fd = os.open(lock, os.O_RDONLY | os.O_NOFOLLOW) if lock in files else None
        try:
            if fd is not None:
                fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
                s = os.fstat(fd)
                if (s.st_dev, s.st_ino) != files[lock][:2]:
                    return False
            if _snapshot(session) != files:
                return False
            for path, pre in cache.items():
                if _file(path) != pre:
                    return False
            # Keep deletion provenance independent of the log, including if
            # an attachment is busy now or a process stops mid-retirement.
            logs = {path for path in files if _LOG.fullmatch(path.name)}
            _ticket(home, session.name, _references(logs))
            if _snapshot(session) != files:
                return False
            for path, pre in cache.items():
                if _file(path) == pre:
                    path.unlink()
            for path in files:
                if path != lock:
                    path.unlink()
            lock.unlink(missing_ok=True)
            session.rmdir()
            return True
        finally:
            if fd is not None:
                os.close(fd)
    except (OSError, ValueError):
        return False


def scan(home: Path, cutoff: float):
    home = home.absolute()
    try:
        sessions = _sessions(home)
    except (OSError, ValueError):
        return
    multiplicity = Counter(path.name for path in sessions)
    for path in sessions:
        try:
            files = _snapshot(path)
            logs = [p for p in files if _LOG.fullmatch(p.name)]
            if not logs:
                continue
            cache = {p: _file(p) for p in _cache_paths(home, path.name)
                     if p.exists() or p.is_symlink()}
            updated = max(s[3] for s in files.values()) / 1e9
            blocked = ''
            if len(files) != len(logs) + int(path / 'session.lock' in files):
                blocked = 'unrecognized_session_files'
            elif multiplicity[path.name] != 1:
                blocked = 'duplicate_native_session'
            elif updated < cutoff:
                for log in logs:
                    h = _header(log)
                    if not isinstance(h, dict) or h.get('type') != 'session' or h.get('id') != path.name:
                        blocked = 'unverified_session_header'
                        break
            # DSH fork/seed logs materialize their inherited events; no other
            # ID is deleted as a side effect of deleting this directory.
            yield Item(path.name, updated, (path, *cache),
                       lambda p=path, f=files, c=cache, b=blocked, u=updated:
                           not b and u < cutoff and _remove(home, p, f, c),
                       blocked=blocked)
        except (OSError, ValueError):
            yield Item(path.name, 0, (path,), lambda: False, blocked='unverified_session_files')


def _collect_attachments(home, logs, cutoff, retired, busy):
    root = home / 'storages' / _TICKET_DIR
    if not _dir(root) or busy(home) or _dsh_host_live(home):
        return 0
    tickets = {}
    for p in sorted(root.glob('*.json')):
        if p.stem in retired and p.stem not in logs:
            proof = _file(p)
            hashes = json.loads(p.read_text())
            if isinstance(hashes, list) and all(isinstance(h, str) and _TOKEN.fullmatch(h) for h in hashes):
                tickets[p] = proof, set(hashes)
    if not tickets:
        return 0

    # Only candidates previously referenced by a retired session. All
    # retained logs, including direct CLI and older generations, are roots.
    read = {p: pre for _, files in logs.values() for p, pre in files.items()
            if _LOG.fullmatch(p.name)}
    storage = home / 'storages'
    if not _dir(storage):
        return 0
    for p in storage.glob('*.json'):
        read[p] = _file(p)
    cache = storage / 'session_projcache/sessions'
    if cache.exists() or cache.is_symlink():
        if not _dir(cache):
            return 0
        for p in cache.glob('*.json'):
            read[p] = _file(p)
    retained = _references(read, _ANY_HASH)
    if (busy(home) or _dsh_host_live(home) or set(_sessions(home)) != {p for p, _ in logs.values()}
            or any(_snapshot(p) != files for p, files in logs.values())
            or any(_file(p) != pre for p, pre in read.items())):
        return 0

    candidates = set().union(*(hashes for _, hashes in tickets.values())) - retained
    pending = set()
    removed = 0
    for sha in sorted(candidates):
        # Request-images use a transformation hash. User-file aliases and
        # their canonical file-objects are not part of this image CAS.
        p = home / f'attachments/v1/objects/{sha[:2]}/{sha}'
        if not p.exists() and not p.is_symlink():
            continue
        before = _file(p)
        if before[3] >= cutoff * 1e9 or busy(p) or _file(p) != before:
            pending.add(sha)
            continue
        p.unlink()
        removed += 1
    for ticket, (pre, hashes) in tickets.items():
        if not hashes & pending and _file(ticket) == pre:
            ticket.unlink()
    return removed


def maintain(home: Path, cutoff: float, retired: set[str], busy):
    """Revisit aux files after a successful/logically committed retirement."""
    home = home.absolute()
    counts = dict(projcache=0, attachments=0)
    try:
        sessions = _sessions(home)
        current = {p.name for p in sessions}
        for native in retired - current:
            if not native or Path(native).name != native or native in ('.', '..'):
                continue
            for p in _cache_paths(home, native):
                if p.exists() and not p.is_symlink():
                    pre = _file(p)
                    if pre[3] < cutoff * 1e9 and not busy(p) and _file(p) == pre:
                        p.unlink()
                        counts['projcache'] += 1
        # Duplicate IDs or unfamiliar persisted layout invalidate the census.
        if len(current) == len(sessions) and _dir(home / 'storages' / _TICKET_DIR):
            logs = {p.name: (p, _snapshot(p)) for p in sessions}
            if all(any(_LOG.fullmatch(p.name) for p in files)
                   and all(p.name == 'session.lock' or _LOG.fullmatch(p.name) for p in files)
                   for _, files in logs.values()):
                counts['attachments'] = _collect_attachments(home, logs, cutoff, retired, busy)
    except (OSError, ValueError, TypeError):
        pass
    return counts
