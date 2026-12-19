"""Configuration access checks performed with the receiver's OS identity."""
from contextlib import contextmanager,closing
import fcntl
import json
import os
from pathlib import Path
import pwd
import sqlite3
import stat

VERSION = '2026-10-06-config-guard-v1'


class ConfigGuardError(PermissionError):
    def __init__(self, error, **details):
        self.result = {'ok': False, 'error': error, **details}
        super().__init__(error)


def require_service_user(directory):
    directory = Path(directory)
    expected = directory.stat().st_uid
    if os.geteuid() != expected:
        raise ConfigGuardError('service_user_required', expected_uid=expected,
                               expected_user=pwd.getpwuid(expected).pw_name,
                               actual_uid=os.geteuid())
    return expected


def check_file(path, expected_uid):
    path = Path(path)
    metadata = path.lstat()
    if not stat.S_ISREG(metadata.st_mode):
        raise ConfigGuardError('regular_config_file_required', path=str(path))
    if metadata.st_uid != expected_uid:
        raise ConfigGuardError('config_owner_mismatch', path=str(path),
                               expected_uid=expected_uid, actual_uid=metadata.st_uid)
    if not metadata.st_mode & stat.S_IRUSR or metadata.st_mode & 0o022:
        raise ConfigGuardError('unsafe_config_permissions', path=str(path),
                               mode=oct(stat.S_IMODE(metadata.st_mode)))
    return metadata


@contextmanager
def config_lock(path):
    """Reject a wrong identity before even creating a lock file."""
    path = Path(path)
    uid = require_service_user(path.parent)
    lock_path = path.with_suffix('.lock')
    if lock_path.exists() or lock_path.is_symlink():
        check_file(lock_path, uid)
    from azimuthd.tools.process.document_lock import document_lock
    with document_lock(path, lock_style='suffix'):
        check_file(lock_path, uid)
        yield


def ensure_guarded_file(path, expected_uid):
    """Create a 0600 regular file if missing (race-safe) and verify owner/mode."""
    path = Path(path)
    if not path.exists():
        try:
            os.close(os.open(path, os.O_CREAT | os.O_EXCL | os.O_WRONLY, 0o600))
        except FileExistsError:
            pass
    check_file(path, expected_uid)
    return path


def open_guarded_sqlite(path, expected_uid, *, timeout=10):
    """Create (race-safely with 0600), ownership-verify, and open a WAL SQLite journal."""
    path = ensure_guarded_file(path, expected_uid)
    db = sqlite3.connect(path, timeout=timeout)
    db.row_factory = sqlite3.Row
    db.execute('pragma journal_mode=WAL')
    return db
