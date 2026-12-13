"""Atomic documents, cooperative CAS writers and independent consumer receipts."""
from __future__ import annotations

from contextlib import contextmanager
from copy import deepcopy
from dataclasses import asdict, dataclass
import fcntl
import hashlib
import json
import os
from pathlib import Path
import stat
import time
from typing import Callable, Generic, Literal, TypeVar

from .files import atomic_write_bytes, atomic_write_json

T = TypeVar('T')
LockStyle = Literal['append', 'suffix']
ReceiptStatus = Literal['applied', 'mixed', 'failed', 'unknown']


class DocumentUnavailableError(ValueError):
    pass


class DocumentConflictError(ValueError):
    pass


class _FrozenDict(dict):
    def _immutable(self, *args, **kwargs):
        raise TypeError('document snapshot is immutable')

    __setitem__ = __delitem__ = clear = pop = popitem = setdefault = update = __ior__ = _immutable

    def __deepcopy__(self, memo):
        return {deepcopy(key, memo): deepcopy(value, memo) for key, value in self.items()}


class _FrozenList(list):
    def _immutable(self, *args, **kwargs):
        raise TypeError('document snapshot is immutable')

    __setitem__ = __delitem__ = append = clear = extend = insert = pop = remove = reverse = sort = __iadd__ = __imul__ = _immutable

    def __deepcopy__(self, memo):
        return [deepcopy(value, memo) for value in self]


def _freeze(value):
    if isinstance(value, dict):
        return _FrozenDict({key: _freeze(item) for key, item in value.items()})
    if isinstance(value, list):
        return _FrozenList(_freeze(item) for item in value)
    if isinstance(value, tuple):
        return tuple(_freeze(item) for item in value)
    return deepcopy(value)


def _signature(metadata):
    return metadata.st_ino, metadata.st_mtime_ns, metadata.st_ctime_ns, metadata.st_size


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


@dataclass(frozen=True)
class DocumentSnapshot(Generic[T]):
    value: T
    version: int | None
    digest: str
    signature: tuple[int, int, int, int]
    loaded_at: float


@dataclass(frozen=True)
class DocumentReceipt:
    document: str
    instance_id: str
    code_generation: str
    boundary: str
    applied_version: int | None
    applied_digest: str | None
    last_attempt_at: float
    last_error: str | None = None
    status: ReceiptStatus = 'applied'


class HotDocument(Generic[T]):
    def __init__(self, path: Path | str, *, parse: Callable[[bytes], T],
                 version_of: Callable[[T], int | None] | None = None,
                 monotonic_version: bool = False, lock_style: LockStyle = 'append',
                 file_mode: int = 0o600, document_name: str = '', check_owner: bool = True) -> None:
        self.path = Path(path).absolute()
        self.parse, self.version_of = parse, version_of
        self.monotonic_version, self.lock_style = monotonic_version, lock_style
        self.file_mode, self.document_name, self.check_owner = file_mode, document_name, check_owner
        self._good: DocumentSnapshot[T] | None = None

    def locked(self):
        return document_lock(self.path, lock_style=self.lock_style, check_owner=self.check_owner)

    def _candidate(self, raw, signature):
        value = self.parse(raw)
        version = self.version_of(value) if self.version_of else None
        if self.monotonic_version and self._good is not None:
            prior = self._good
            if version is None or prior.version is None or version < prior.version:
                raise DocumentConflictError('document_version_regressed')
            if version == prior.version and value != prior.value:
                raise DocumentConflictError('document_version_reused')
        return DocumentSnapshot(_freeze(value), version, hashlib.sha256(raw).hexdigest(), signature, time.time())

    def _load(self, *, last_signature=None, bypass_cache=False):
        try:
            metadata = self.path.lstat()
            _check_regular(metadata, check_owner=self.check_owner)
            signature = _signature(metadata)
            if not bypass_cache and signature == last_signature:
                return None, False, None
            if not bypass_cache and self._good is not None and signature == self._good.signature:
                return self._good, True, None
            fd = os.open(self.path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
            with os.fdopen(fd, 'rb') as stream:
                metadata = os.fstat(stream.fileno())
                _check_regular(metadata, check_owner=self.check_owner)
                raw = stream.read()
                after = os.fstat(stream.fileno())
                if _signature(metadata) != _signature(after) or len(raw) != after.st_size:
                    raise DocumentUnavailableError('document_changed_during_read')
                candidate = self._candidate(raw, _signature(after))
            self._good = candidate
            return candidate, True, None
        except (OSError, ValueError, TypeError) as exc:
            return None, False, f'{type(exc).__name__}: {exc}'

    def load_candidate(self, *, last_signature=None):
        return self._load(last_signature=last_signature)

    def read_state(self, *, bypass_cache=False):
        candidate, current, error = self._load(bypass_cache=bypass_cache)
        return candidate or self._good, current, error

    def publish(self, mutate, *, expected_version=None, expected_digest=None, dry_run=False):
        with self.locked():
            prior, current, error = self.read_state(bypass_cache=True)
            if not current and (prior is not None or self.path.exists() or self.path.is_symlink()):
                raise DocumentUnavailableError(error or 'document_unavailable')
            if expected_version is not None and expected_version != (prior.version if prior else 0):
                raise DocumentConflictError('document_version_conflict')
            if expected_digest is not None and expected_digest != (prior.digest if prior else None):
                raise DocumentConflictError('document_digest_conflict')
            raw = mutate(prior)
            candidate = self._candidate(raw, prior.signature if prior else (0, 0, 0, 0))
            if dry_run:
                return candidate
            atomic_write_bytes(self.path, raw, mode=self.file_mode, preserve_mode=False)
            candidate = self._candidate(raw, _signature(self.path.stat()))
            self._good = candidate
            return candidate


def _receipt_payload(receipt):
    # Errors are codes only. Arbitrary parser/network exceptions can contain secrets.
    import re
    payload = asdict(receipt)
    for key in ('document', 'instance_id', 'code_generation', 'boundary'):
        if not isinstance(payload[key], str) or not payload[key] or len(payload[key]) > 512:
            raise ValueError('invalid receipt identity')
    if receipt.status not in {'applied', 'mixed', 'failed', 'unknown'}:
        raise ValueError('invalid receipt status')
    if receipt.last_error is not None:
        payload['last_error'] = receipt.last_error if re.fullmatch(r'[a-zA-Z0-9_.-]{1,100}', receipt.last_error) else 'document_apply_failed'
    return payload


def write_receipt(path: Path | str, receipt: DocumentReceipt) -> bool:
    try:
        atomic_write_json(path, _receipt_payload(receipt), mode=0o600, preserve_mode=False)
        return True
    except Exception:
        return False


def read_receipts(directory: Path | str, *, document: str | None = None) -> list[DocumentReceipt]:
    receipts = []
    try:
        paths = sorted(Path(directory).glob('*.json'))
        for path in paths:
            try:
                fd = os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
                with os.fdopen(fd) as stream:
                    _check_regular(os.fstat(stream.fileno()))
                    receipt = DocumentReceipt(**json.load(stream))
                _receipt_payload(receipt)
                if document is None or receipt.document == document:
                    receipts.append(receipt)
            except (OSError, ValueError, TypeError):
                continue
    except OSError:
        pass
    return receipts
