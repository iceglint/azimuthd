"""Shared filesystem lock identity for native session writers."""
import hashlib
import json
from pathlib import Path
import time
from contextlib import AsyncExitStack, asynccontextmanager

from azimuthd.core.edge.ports.contracts import CortexError
from azimuthd.core.runtime.sessions.store import dumps


def lock_path(state_dir, harness, native_session_id):
    identity = json.dumps([harness, native_session_id], ensure_ascii=False, separators=(',', ':')).encode()
    name = hashlib.sha256(identity).hexdigest() + '.lock'
    directory = Path(state_dir) / 'native-locks'
    directory.mkdir(mode=0o700, parents=True, exist_ok=True)
    return directory / name


def creation_lock_path(state_dir, harness):
    identity = json.dumps(harness, ensure_ascii=False).encode()
    directory = Path(state_dir) / 'native-locks'
    directory.mkdir(mode=0o700, parents=True, exist_ok=True)
    return directory / ('creation-' + hashlib.sha256(identity).hexdigest() + '.lock')


class CoreNativeGuard:
    """Reserve and lock each native identity actually selected by an attempt."""

    def __init__(self, store, state_dir, session, turn_id):
        self.store, self.state_dir, self.session, self.turn_id = store, state_dir, session, turn_id
        self.stack = AsyncExitStack()
        self.locked = set()

    async def __aenter__(self):
        await self.stack.__aenter__()
        try:
            if self.session.native_session_id:
                await self.bind(self.session.native_session_id)
        except BaseException:
            await self.stack.aclose()
            raise
        return self

    async def __aexit__(self, *args):
        return await self.stack.__aexit__(*args)

    @asynccontextmanager
    async def creating(self):
        from azimuthd.core.capabilities.media.media import file_lock
        async with file_lock(creation_lock_path(self.state_dir, self.session.harness)):
            yield

    async def bind(self, native_id):
        identity = (self.session.harness, native_id)
        if identity in self.locked:
            return
        with self.store.tx():
            turn = self.store.active_turn(self.session.session_id)
            if not turn or turn['turn_id'] != self.turn_id:
                raise CortexError('native_session_busy', category='worker')
            row = self.store.db.execute('SELECT * FROM native_leases WHERE harness=? AND native_session_id=?', identity).fetchone()
            now = time.time()
            if row and row['owner_kind'] == 'surface_attach' and row['expires'] > now:
                raise CortexError('native_session_busy', category='worker')
            if row and row['owner_kind'] == 'core_worker' and row['session_id'] != self.session.session_id:
                active = self.store.active_turn(row['session_id'])
                if active or (row['lease_token'] and row['expires'] > now):
                    raise CortexError('native_session_busy', category='worker')
            metadata = json.loads(row['metadata'] or '{}') if row else {}
            if row and row['owner_kind'] == 'surface_attach' and row['surface_instance_id']:
                retired = metadata.setdefault('retired_instances', [])
                if row['surface_instance_id'] not in retired:
                    retired.append(row['surface_instance_id'])
            self.store.db.execute('''INSERT INTO native_leases
                (harness,native_session_id,owner_kind,session_id,acquired,heartbeat,expires,metadata)
                VALUES(?,?,'core_worker',?,?,?,?,?)
                ON CONFLICT(harness,native_session_id) DO UPDATE SET owner_kind='core_worker',
                session_id=excluded.session_id,surface=NULL,surface_instance_id=NULL,lease_token=NULL,
                acquired=excluded.acquired,heartbeat=excluded.heartbeat,expires=excluded.expires,metadata=excluded.metadata''',
                (*identity, self.session.session_id, now, now, 1e100, dumps(metadata)))
        from azimuthd.core.capabilities.media.media import file_lock
        await self.stack.enter_async_context(file_lock(lock_path(self.state_dir, *identity)))
        self.locked.add(identity)
