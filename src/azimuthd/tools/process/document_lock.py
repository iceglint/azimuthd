"""Cooperative inode-pinned lock for regular local documents."""
from contextlib import contextmanager
import fcntl
import os
from pathlib import Path
import stat


class DocumentUnavailableError(ValueError):
    pass


def _check_regular(metadata, *, check_owner=True):
    if not stat.S_ISREG(metadata.st_mode):
        raise DocumentUnavailableError('regular_document_file_required')
    if check_owner and metadata.st_uid != os.geteuid():
        raise DocumentUnavailableError('document_owner_mismatch')


@contextmanager
def document_lock(path, *, lock_style='append', check_owner=True):
    """Keep each document's historical lock name and inode across generations."""
    path = Path(path)
    if lock_style not in {'append', 'suffix'}:
        raise ValueError('invalid document lock style')
    lock_path = Path(str(path) + '.lock') if lock_style == 'append' else path.with_suffix('.lock')
    lock_path.parent.mkdir(parents=True, exist_ok=True)
    fd = os.open(lock_path, os.O_RDWR | os.O_CREAT | os.O_NOFOLLOW | os.O_NONBLOCK, 0o600)
    try:
        _check_regular(os.fstat(fd), check_owner=check_owner)
        fcntl.flock(fd, fcntl.LOCK_EX)
        metadata = lock_path.lstat()
        _check_regular(metadata, check_owner=check_owner)
        if (metadata.st_dev, metadata.st_ino) != (os.fstat(fd).st_dev, os.fstat(fd).st_ino):
            raise DocumentUnavailableError('document_lock_replaced')
        yield
    finally:
        os.close(fd)
