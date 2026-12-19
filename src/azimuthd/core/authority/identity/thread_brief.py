"""Snapshot a scoped thread brief without crossing either workspace boundary."""
from contextlib import contextmanager
import os
from pathlib import Path
import stat


def _thread_brief(raw, source_workspace, target_workspace):
    if not isinstance(raw, str) or not raw.strip() or any(c in raw for c in '\r\n\0'):
        raise ValueError('invalid_brief_path')
    try:
        source_root = Path(source_workspace).resolve(strict=True)
        target_root = Path(target_workspace).resolve(strict=True)
        path = source_root / raw
        if '..' in path.parts or not path.is_relative_to(source_root):
            raise ValueError('brief_path_outside_workspace')
        path = path.resolve(strict=True)
        if not path.is_relative_to(source_root) or not path.is_relative_to(target_root):
            raise ValueError('brief_path_outside_workspace')
        if not path.is_file() or not os.access(path, os.R_OK):
            raise ValueError('invalid_brief_path')
        return str(path)
    except (OSError, RuntimeError) as exc:
        raise ValueError('invalid_brief_path') from exc


BRIEF_MAX_BYTES = 1024 * 1024


@contextmanager
def _open_brief_at(root, path):
    root, path = Path(root), Path(path)
    if (not root.is_absolute() or not path.is_relative_to(root) or path == root
            or '..' in path.parts or '..' in root.parts):
        raise ValueError('brief_path_unavailable')
    dirs = os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW
    fd = os.open('/', dirs)
    try:
        # Start at / so replacing an ancestor of a saved workspace cannot
        # redirect this open. Each lookup is relative to a pinned directory.
        for name in (*root.parts[1:], *path.relative_to(root).parts[:-1]):
            child = os.open(name, dirs, dir_fd=fd)
            os.close(fd)
            fd = child
        brief = os.open(path.name, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK, dir_fd=fd)
        with os.fdopen(brief, 'rb') as stream:
            info = os.fstat(stream.fileno())
            if not stat.S_ISREG(info.st_mode):
                raise ValueError('brief_path_unavailable')
            yield stream, (info.st_dev, info.st_ino)
    finally:
        os.close(fd)


def capture_thread_brief(path, source_root, target_root):
    try:
        with _open_brief_at(source_root, path) as (stream, identity), _open_brief_at(target_root, path) as (_, other):
            if identity != other:
                raise ValueError('brief_path_unavailable')
            content = stream.read(BRIEF_MAX_BYTES + 1)
            if len(content) > BRIEF_MAX_BYTES:
                raise ValueError('brief_too_large')
            if b'\0' in content:
                raise ValueError('brief_not_utf8_text')
            return content.decode('utf-8')
    except UnicodeDecodeError as exc:
        raise ValueError('brief_not_utf8_text') from exc
    except OSError as exc:
        raise ValueError('brief_path_unavailable') from exc
