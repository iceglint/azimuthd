"""Owner-local account metadata and secret custody. No network or native calls."""
from __future__ import annotations

import asyncio
from contextlib import asynccontextmanager, contextmanager
from datetime import datetime
import fcntl
from hashlib import sha256
import json
import math
import os
from pathlib import Path
import re
import shutil
import stat
import tempfile
import time
from uuid import uuid4

from azimuthd.tools.process.atomic_config import write_json
from azimuthd.tools.process.config_guard import config_lock
from azimuthd.core.edge.ports import paths

ID = re.compile(r'[a-zA-Z0-9][a-zA-Z0-9_-]{0,95}')
ENV = re.compile(r'[a-zA-Z_][a-zA-Z0-9_]*')
NATIVE = {
    'codex': Path('auth.json'),
    'agy': Path('.gemini/antigravity-cli/antigravity-oauth-token'),
    'claude': Path('.claude/.credentials.json'),
    'opencode': Path('data/opencode/auth.json'),
}
KEYS = {
    'codex': ('OPENAI_API_KEY',),
    'claude': ('ANTHROPIC_API_KEY', 'ANTHROPIC_AUTH_TOKEN'),
    'dsh': ('DEEPSEEK_API_KEY',),
    'opencode': ('OPENCODE_API_KEY',),
}
BASES = ('OPENAI_BASE_URL', 'ANTHROPIC_BASE_URL', 'DEEPSEEK_BASE_URL', 'OPENCODE_BASE_URL')


class CredentialError(ValueError):
    """A diagnostic safe to show to an operator."""


def valid_id(value):
    return isinstance(value, str) and bool(ID.fullmatch(value))


def check_id(value):
    if not valid_id(value):
        raise CredentialError('invalid account ID')
    return value


def account_ids(cfg):
    single = cfg.get('account')
    pool = cfg.get('account_pool')
    if single is not None and pool is not None:
        raise CredentialError('choose either account or account_pool')
    if single is not None:
        return (check_id(single),)
    if pool is None:
        return ()
    if not isinstance(pool, (list, tuple)) or not pool or not all(map(valid_id, pool)) or len(set(pool)) != len(pool):
        raise CredentialError('account_pool must be a nonempty ordered list of distinct account IDs')
    return tuple(pool)


def private_dir(path, *, create=False):
    if create:
        path.mkdir(mode=0o700, exist_ok=True)
    info = path.lstat()
    if not stat.S_ISDIR(info.st_mode) or info.st_uid != os.geteuid() or stat.S_IMODE(info.st_mode) != 0o700:
        raise CredentialError('credential directory must be service-owned, not a symlink, and mode 0700')
    return path


def private_bytes(path, *, legacy_link=False):
    try:
        if legacy_link and path.is_symlink():
            path = path.resolve(strict=True)
        fd = os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
        with os.fdopen(fd, 'rb') as stream:
            info = os.fstat(stream.fileno())
            if (not stat.S_ISREG(info.st_mode) or info.st_uid != os.geteuid()
                    or stat.S_IMODE(info.st_mode) != 0o600):
                raise CredentialError('credential file must be service-owned and mode 0600')
            return stream.read()
    except FileNotFoundError:
        raise CredentialError('credential file is missing') from None
    except (OSError, RuntimeError):
        raise CredentialError('credential file is unreadable or a symlink') from None


def atomic_bytes(path, data):
    fd, temp = tempfile.mkstemp(prefix='.credential-', dir=path.parent)
    try:
        with os.fdopen(fd, 'wb') as stream:
            stream.write(data)
            stream.flush()
            os.fsync(stream.fileno())
        os.replace(temp, path)
        directory = os.open(path.parent, os.O_RDONLY | os.O_DIRECTORY)
        try:
            os.fsync(directory)
        finally:
            os.close(directory)
    finally:
        Path(temp).unlink(missing_ok=True)


def key_value(raw):
    try:
        value = raw.decode('utf-8').strip()
        if not value or any(not 33 <= ord(c) < 127 for c in value):
            raise ValueError
        return value
    except ValueError:
        raise CredentialError('expected one nonempty ASCII key without whitespace') from None


def validate_native(raw, harness, *, now=None, provider=None):
    def string(value):
        return isinstance(value, str) and bool(value.strip())

    clock = time.time() if now is None else now

    def oauth(access, refresh_fields, expiry_fields):
        # Missing metadata is supported by legacy files. Present metadata
        # must be valid even when the CLI has a refresh token.
        if not string(access) or any(not string(value) for value in refresh_fields):
            return False
        expired = False
        for key, value in expiry_fields:
            try:
                if key == 'expiry':
                    expiry = datetime.fromisoformat(value)
                    if expiry.utcoffset() is None:
                        return False
                    timestamp = expiry.timestamp()
                else:
                    if type(value) not in (int, float) or not math.isfinite(value):
                        return False
                    timestamp = value / (1000 if value > 100_000_000_000 else 1)
            except (ValueError, TypeError, OverflowError, OSError):
                return False
            expired |= timestamp <= clock
        return not expired or bool(refresh_fields)

    def fields(record, *names):
        return [(key, record[key]) for key in names if key in record]

    def refresh(record, name):
        return [record[name]] if name in record else []

    try:
        obj = json.loads(raw)
        if not isinstance(obj, dict):
            raise ValueError
        if harness == 'codex':
            token = obj.get('tokens')
            valid = string(obj.get('OPENAI_API_KEY')) or (isinstance(token, dict)
                    and oauth(token.get('access_token'), refresh(token, 'refresh_token'), fields(token, 'expires_at')))
        elif harness == 'agy':
            token = obj.get('token')
            expiry = fields(obj, 'expiry_date', 'expires_at')
            renew = refresh(obj, 'refresh_token')
            if isinstance(token, dict):
                valid = oauth(token.get('access_token'), renew + refresh(token, 'refresh_token'),
                              expiry + fields(token, 'expiry', 'expiry_date', 'expires_at'))
            else:
                valid = oauth(token, renew, expiry)
        elif harness == 'claude':
            token = obj.get('claudeAiOauth')
            valid = isinstance(token, dict) and oauth(token.get('accessToken'), refresh(token, 'refreshToken'),
                                                       fields(token, 'expiresAt'))
        else:
            records = (obj.get(provider),) if provider else obj.values()
            valid = any(isinstance(record, dict) and (
                (record.get('type') == 'api' and string(record.get('key')))
                or (record.get('type') == 'oauth'
                    and oauth(record.get('access'), refresh(record, 'refresh'), fields(record, 'expires'))))
                for record in records)
        if not valid:
            raise ValueError
    except (ValueError, TypeError, UnicodeError):
        raise CredentialError('native credential is malformed or expired') from None


def _native_identity(raw, harness):
    data = json.loads(raw)
    if harness == 'codex':
        return (data.get('auth_mode') or ('chatgpt' if data.get('tokens') else 'apikey'),
                (data.get('tokens') or {}).get('account_id'))
    if harness == 'claude':
        oauth = data.get('claudeAiOauth') or {}
        return oauth.get('accountUuid'), oauth.get('organizationUuid')
    if harness == 'agy':
        # Native AGY persists the authenticated identity as id_token_email.
        # Keep recognizing the older email field in imported credentials.
        return data.get('account_id'), data.get('id_token_email') or data.get('email')
    return {provider: (entry.get('type'), entry.get('accountId')) for provider, entry in data.items()
            if isinstance(entry, dict)}


def _same_native_identity(before, after, harness):
    old, new = _native_identity(before, harness), _native_identity(after, harness)
    if isinstance(old, dict):
        return old.keys() == new.keys() and all(
            not prev or prev == current for key in old for prev, current in zip(old[key], new[key]))
    return all(not prev or prev == current for prev, current in zip(old, new))


def native_grants(raw, harness):
    """Fingerprint each OAuth grant, never access/expiry metadata if it can refresh."""
    data = json.loads(raw)
    if harness == 'codex':
        tokens = data.get('tokens')
        records = [(tokens, 'refresh_token', 'access_token')] if tokens else []
    elif harness == 'agy':
        token = data.get('token')
        records = [({'refresh': data.get('refresh_token') or (
            token.get('refresh_token') if isinstance(token, dict) else None),
            'access': token.get('access_token') if isinstance(token, dict) else token}, 'refresh', 'access')]
    elif harness == 'claude':
        records = [(data.get('claudeAiOauth'), 'refreshToken', 'accessToken')]
    else:
        records = [(row, 'refresh', 'access') for row in data.values()
                   if isinstance(row, dict) and row.get('type') == 'oauth']
    return {sha256(json.dumps([harness, field, row[field]], separators=(',', ':')).encode()).hexdigest()
            for row, refresh, access in records if isinstance(row, dict)
            for field in [refresh if row.get(refresh) else access]
            if isinstance(row.get(field), str) and row[field]}


class Accounts:
    def __init__(self, cfg):
        self.state = paths.resolve_state_dir(cfg).expanduser().absolute()
        self.path = self.state / 'accounts.json'
        self.credentials = self.state / 'credentials'

    def pending(self, ident):
        return self.state / 'credential-locks' / (check_id(ident) + '.pending')

    def _generation_path(self, ident):
        return self.pending(ident).with_suffix('.generation')

    def refresh_recovery(self, ident, generation):
        return self.pending(ident).with_suffix('.' + (generation or 'initial') + '.refresh-recovery')

    def generation(self, ident):
        path = self._generation_path(ident)
        if not (path.exists() or path.is_symlink()):
            return None
        value = private_bytes(path).decode('ascii')
        if not re.fullmatch(r'[a-f0-9]{32}', value):
            raise CredentialError('invalid credential HOME generation')
        return value

    def matching_native(self, harness, native, *, entries=None, exclude=None):
        grants = native_grants(native, harness)
        if not grants:
            return None
        for ident, row in (self.read() if entries is None else entries).items():
            if ident == exclude or row['harness'] != harness or row['method'] != 'native':
                continue
            try:
                current = self.read_source(ident, row, {}, validate=False)
                if grants & native_grants(current, harness):
                    return ident
            except (CredentialError, ValueError):
                # A broken slot cannot open a writer.
                continue
        return None

    def assert_unique_native(self, ident, harness, native, *, entries=None):
        if other := self.matching_native(harness, native, entries=entries, exclude=ident):
            raise CredentialError(f'native OAuth grant is already registered as {other}; reuse that account ID')

    @contextmanager
    def _lock_descriptor(self, ident):
        check_id(ident)
        self.state.mkdir(parents=True, mode=0o700, exist_ok=True)
        root = private_dir(self.state / 'credential-locks', create=True)
        path = root / (ident + '.lock')
        fd = os.open(path, os.O_RDWR | os.O_CREAT | os.O_NOFOLLOW | os.O_NONBLOCK, 0o600)
        try:
            info = os.fstat(fd)
            if (not stat.S_ISREG(info.st_mode) or info.st_uid != os.geteuid()
                    or stat.S_IMODE(info.st_mode) != 0o600 or info.st_nlink != 1):
                raise CredentialError('invalid managed credential lock')
            yield fd
        finally:
            os.close(fd)

    @contextmanager
    def lock(self, ident):
        with self._lock_descriptor(ident) as fd:
            fcntl.flock(fd, fcntl.LOCK_EX)
            yield

    @asynccontextmanager
    async def lease(self, ident, *, deadline=None, wait=True):
        with self._lock_descriptor(ident) as fd:
            try:
                fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
            except BlockingIOError:
                if not wait:
                    raise TimeoutError('account already in use') from None
                async with asyncio.timeout_at(deadline):
                    while True:
                        await asyncio.sleep(.025)
                        try:
                            fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
                            break
                        except BlockingIOError:
                            continue
            yield

    def commit_refresh(self, ident, row, prior, refreshed, *, provider=None):
        """Called by the holder of the account lease after the native writer stops."""
        if self.read().get(ident) != row or self.read_source(ident, row, {}, validate=False) != prior:
            raise CredentialError('managed credential changed during native execution')
        validate_native(refreshed, row['harness'], provider=provider)
        if refreshed != prior:
            if not _same_native_identity(prior, refreshed, row['harness']):
                raise CredentialError('native process changed the bound account identity')
            path = self.slot(ident)
            parts = Path(row['source']).parts
            for part in parts[:-1]:
                path = private_dir(path / part)
            with config_lock(self.path):
                self.assert_unique_native(ident, row['harness'], refreshed)
                atomic_bytes(path / parts[-1], refreshed)

    def read(self):
        if not self.path.exists() and not self.path.is_symlink():
            return {}
        try:
            data = json.loads(private_bytes(self.path))
            if not isinstance(data, dict) or data.keys() != {'version', 'accounts'} or data['version'] != 1:
                raise ValueError
            entries = data['accounts']
            if not isinstance(entries, dict):
                raise ValueError
            for ident, row in entries.items():
                check_id(ident)
                if (not isinstance(row, dict) or set(row) != {'harness', 'method', 'source'}
                        or row['harness'] not in NATIVE.keys() | KEYS.keys()):
                    raise ValueError
                method, source = row['method'], row['source']
                if method == 'env' and row['harness'] in KEYS and isinstance(source, str) and ENV.fullmatch(source):
                    continue
                if method == 'key' and row['harness'] in KEYS and source == '.env':
                    continue
                if method == 'native' and row['harness'] in NATIVE and source == str(NATIVE[row['harness']]):
                    continue
                raise ValueError
        except CredentialError:
            raise
        except (ValueError, TypeError, UnicodeError):
            raise CredentialError('invalid accounts.json metadata') from None
        return entries

    def slot(self, ident, *, create=False):
        check_id(ident)
        if create:
            self.state.mkdir(parents=True, mode=0o700, exist_ok=True)
        private_dir(self.credentials, create=create)
        return private_dir(self.credentials / ident, create=create)

    @contextmanager
    def edit(self):
        self.state.mkdir(parents=True, mode=0o700, exist_ok=True)
        with config_lock(self.path):
            entries = self.read()
            yield entries
            write_json(self.path, {'version': 1, 'accounts': entries}, mode=0o600)

    def store(self, ident, harness, *, native=None, key=None, env=None):
        check_id(ident)
        if harness not in NATIVE.keys() | KEYS.keys() or sum(x is not None for x in (native, key, env)) != 1:
            raise CredentialError('choose one credential source for a supported harness')
        if native is not None:
            if harness not in NATIVE:
                raise CredentialError('this harness does not use a native login file')
            validate_native(native, harness)
            method, source = 'native', NATIVE[harness]
        elif harness not in KEYS:
            raise CredentialError('this Harness requires a native login file')
        elif key is not None:
            key = key_value(key)
            method, source = 'key', Path('.env')
        else:
            if not isinstance(env, str) or not ENV.fullmatch(env):
                raise CredentialError('expected a valid environment variable name')
            method, source = 'env', env
        with self.lock(ident):
            pending = self.pending(ident)
            unsettled = pending.exists() or pending.is_symlink()
            with self.edit() as entries:
                old = entries.get(ident)
                if old and old['harness'] != harness:
                    raise CredentialError('account ID is already assigned to another harness')
                if native is not None:
                    self.assert_unique_native(ident, harness, native, entries=entries)
                if unsettled:
                    if not old or old['method'] != 'native':
                        raise CredentialError('pending native login must be resolved before reusing this account')
                    prior = self.read_source(ident, old, {}, validate=False)
                    if native is not None and (native == prior or
                            native_grants(native, harness) & native_grants(prior, harness)):
                        raise CredentialError('previous native refresh did not settle; supply a new authorization')
                    # Keep the old writer on its old pathname, even if it
                    # reopens the file after the new authorization is installed.
                    atomic_bytes(self._generation_path(ident), uuid4().hex.encode())
                if method != 'env':
                    slot = self.slot(ident, create=True)
                    parent = slot
                    for part in source.parts[:-1]:
                        parent = private_dir(parent / part, create=True)
                    atomic_bytes(slot / source, native if method == 'native' else ('AZIMUTH_ACCOUNT_KEY=' + key + '\n').encode())
                entries[ident] = {'harness': harness, 'method': method, 'source': str(source)}
            if unsettled:
                pending.unlink()

    def remove(self, ident):
        check_id(ident)
        with self.lock(ident), self.edit() as entries:
            if ident not in entries:
                raise CredentialError('unknown account')
            pending = self.pending(ident)
            if pending.exists() or pending.is_symlink():
                atomic_bytes(self._generation_path(ident), uuid4().hex.encode())
            # Remove the bytes under the same lock before another writer can reuse the slot.
            if self.credentials.exists() or self.credentials.is_symlink():
                private_dir(self.credentials)
                path = self.credentials / ident
                if path.is_symlink():
                    raise CredentialError('credential directory is a symlink')
                if path.exists():
                    shutil.rmtree(private_dir(path))
            projections = self.state / 'credential-homes'
            if projections.exists() or projections.is_symlink():
                private_dir(projections)
                for scope in projections.iterdir():
                    private_dir(scope)
                    target = scope / ident
                    if target.exists() or target.is_symlink():
                        shutil.rmtree(private_dir(target))
            del entries[ident]
            for recovery in pending.parent.glob(ident + '.*.refresh-recovery'):
                recovery.unlink()
            pending.unlink(missing_ok=True)

    def read_source(self, ident, row, env, *, validate=True):
        method, source = row['method'], row['source']
        if method == 'env':
            return key_value(str(env.get(source) or '').encode())
        try:
            target = self.slot(ident)
            relative = Path(source)
            for part in relative.parts[:-1]:
                target = private_dir(target / part)
            raw = private_bytes(target / relative.name)
        except FileNotFoundError:
            raise CredentialError('managed credential slot is missing') from None
        if method == 'native':
            if validate:
                validate_native(raw, row['harness'])
            return raw
        if not raw.startswith(b'AZIMUTH_ACCOUNT_KEY='):
            raise CredentialError('invalid managed key file')
        return key_value(raw.partition(b'=')[2])
