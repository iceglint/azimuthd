"""Shared update admission gate, independent of registries and installers."""
import fcntl
import json
from pathlib import Path


def admission_path(db):
    return Path(str(Path(db).resolve()) + '.update.lock')


def restart_marker(db):
    return admission_path(db).with_suffix('.restart.json')


def process_birth(pid):
    try:
        suffix = Path(f'/proc/{int(pid)}/stat').read_text().rsplit(')', 1)[1].split()
        return suffix[19] if suffix[0] not in ('Z', 'X') else None
    except (OSError, ValueError, IndexError, TypeError):
        return None


def admission_paused(db):
    """Called inside claim's write transaction; no lock creation on normal traffic."""
    if db in ('', ':memory:'):
        return False
    try:
        with admission_path(db).open('rb') as handle:
            fcntl.flock(handle, fcntl.LOCK_SH | fcntl.LOCK_NB)
    except BlockingIOError:
        return True
    except FileNotFoundError:
        return False
    try:
        # Survives a systemd unit stopping the updater before the service has
        # stopped. A PID reused for another process cannot keep the gate closed.
        marker = json.loads(restart_marker(db).read_text())
        return any(process_birth(pid) == birth for pid, birth in marker.items() if birth)
    except (FileNotFoundError, ValueError, AttributeError):
        return False
