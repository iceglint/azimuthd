"""Small native bootstrap operations. Never copy a complete credential HOME."""
from contextlib import contextmanager
import fcntl
import json
import os
from pathlib import Path

from azimuthd.core.authority.grants.files import atomic_write_json


@contextmanager
def _locked(path):
    path.parent.mkdir(parents=True, exist_ok=True, mode=0o700)
    fd = os.open(path, os.O_CREAT | os.O_RDWR | os.O_NOFOLLOW, 0o600)
    try:
        fcntl.flock(fd, fcntl.LOCK_EX)
        yield
    finally:
        os.close(fd)


def initialize_mcp(path):
    """Create/repair a blank first-run object, preserving nonblank user config."""
    path = Path(path)
    with _locked(path.with_name('.mcp-init.lock')):
        if path.is_symlink():
            raise ValueError('native MCP config cannot be a symlink')
        if path.exists():
            value = path.read_text(encoding='utf-8')
            if value.strip():
                parsed = json.loads(value)
                if not isinstance(parsed, dict) or not isinstance(parsed.get('mcpServers', {}), dict):
                    raise ValueError('invalid native MCP config')
                return
        atomic_write_json(path, {'mcpServers': {}}, mode=0o600, preserve_mode=False)


def initialize_agy_settings(path, *, default=None):
    """Seed blank public AGY settings without changing existing JSON objects."""
    path = Path(path).absolute()
    require_private_native_paths(path.parent)
    with _locked(path.with_name('.agy-settings-init.lock')):
        if path.is_symlink():
            raise ValueError('native AGY settings cannot be a symlink')
        if path.exists():
            value = path.read_text(encoding='utf-8')
            if value.strip():
                if not isinstance(json.loads(value), dict):
                    raise ValueError('native AGY settings must be a JSON object')
                return
        settings = {'enableTerminalSandbox': True} if default is None else default
        if not isinstance(settings, dict):
            raise ValueError('default AGY settings must be a JSON object')
        atomic_write_json(path, settings, mode=0o600, preserve_mode=False)


def link_credential(profile, home, relative):
    source, target = Path(profile) / relative, Path(home) / relative
    if not source.is_file() or target.exists() or target.is_symlink():
        return
    if source.resolve() != source:
        raise ValueError('credential source must stay inside its profile')
    target.parent.mkdir(parents=True, exist_ok=True, mode=0o700)
    with _locked(target.with_name('.credential-init.lock')):
        if not (target.exists() or target.is_symlink()):
            target.symlink_to(source)


def codex_credentials(profile, home):
    """The same document and the same upstream refresh-commit lock."""
    profile = Path(profile)
    if not (profile / 'auth.json').is_file():
        return
    if (Path(home) / 'auth.json').is_file() and (Path(home) / 'auth.json').resolve() != profile / 'auth.json':
        return  # Existing independent login is never overwritten.
    with _locked(profile / 'auth.lock'):
        link_credential(profile, home, 'auth.json')
        link_credential(profile, home, 'auth.lock')


def require_private_native_paths(home, *relative_paths):
    """State stores cannot be symlinked into another group's native home."""
    root = Path(home)
    for relative in ('', *relative_paths):
        path = root / relative
        if path.resolve() != path:
            raise ValueError('native history path traverses a symlink')
