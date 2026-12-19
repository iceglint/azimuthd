"""Select an optional external runtime. Never import native code into a generation."""
from functools import lru_cache
import os
from pathlib import Path
import shutil
import subprocess
import sys
import warnings


def runtime_path(command: str) -> str | None:
    """Use the host launcher environment, never the sandbox's child environment."""
    mode = os.environ.get('AZIMUTH_RT_BACKEND', 'auto')
    if mode == 'python':
        return None
    if mode not in ('auto', 'rust'):
        raise ValueError('AZIMUTH_RT_BACKEND must be auto, rust or python')
    try:
        path = runtime_file()
        if path is None and mode == 'auto':
            return None
        if path is None:
            raise RuntimeError('azimuth-rt not found on Linux; set AZIMUTH_RT_PATH')
        stat = path.stat()
        if command not in _commands(str(path), stat.st_dev, stat.st_ino, stat.st_ctime_ns):
            raise RuntimeError(f'{path} does not support {command}')
        return str(path)
    except (OSError, RuntimeError, subprocess.SubprocessError) as exc:
        if mode == 'rust':
            raise RuntimeError(f'cannot launch Rust {command}: {exc}') from exc
        warnings.warn(f'using Python {command}: {exc}', RuntimeWarning, stacklevel=2)
        return None


def runtime_file() -> Path | None:
    """Resolve the host installation without launching a probe (also for /proc)."""
    if not sys.platform.startswith('linux'):
        return None
    explicit = os.environ.get('AZIMUTH_RT_PATH')
    if explicit:
        path = Path(explicit)
        if not path.is_absolute():
            raise RuntimeError('AZIMUTH_RT_PATH must be absolute')
        return path.resolve(strict=True)
    # A harness may start inside a writable workspace. Never search relative to it.
    search = os.pathsep.join(p for p in os.get_exec_path() if os.path.isabs(p))
    path = shutil.which('azimuth-rt', path=search)
    return Path(path).resolve(strict=True) if path else None


@lru_cache(maxsize=8)
def _commands(path, device, inode, changed):
    # The file identity invalidates the probe on upgrade, even at a stable name.
    probe = subprocess.run([path, 'self-check'], stdin=subprocess.DEVNULL,
                           stdout=subprocess.PIPE, stderr=subprocess.DEVNULL,
                           timeout=3, check=True)
    fields = probe.stdout.split()
    if fields[:2] != [b'azimuth-rt', b'2']:
        raise RuntimeError(f'incompatible azimuth-rt protocol at {path}')
    return frozenset(os.fsdecode(item) for item in fields[2:])
