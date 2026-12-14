"""Thin ingress dispatches; durable session owners survive its lifetime."""
from __future__ import annotations

import asyncio
from dataclasses import asdict
from contextlib import asynccontextmanager, nullcontext
import fcntl
from functools import lru_cache
import inspect
import json
import logging
import os
from azimuthd.tools.environment import mirror_env
from pathlib import Path
import signal
import subprocess
import sys
import threading
import time
import uuid

from .budget import SharedBudget,CapacityWait
from .generation import Checkout, dependencies_changed, dependency_graph
from .idle_retirement import IdleRetirement

log = logging.getLogger(__name__)
WORKER_RPC_TIMEOUT = 10


_pipeline_plan_lock = threading.Lock()


def pipeline_pins(root, state_dir, host, target):
    """Return None for an incompatible host, otherwise its target import pins."""
    # A concurrent cache miss must not build the same graphs in several arenas.
    with _pipeline_plan_lock:
        return _pipeline_pins(root, state_dir, host, target)


@lru_cache(maxsize=256)
def _pipeline_pins(root, state_dir, host, target):
    if host.startswith('package:') or dependencies_changed(root, state_dir, host, target, worker=True):
        return None
    graph = dependency_graph(root, state_dir, target)
    return tuple(sorted(graph.closure(graph.worker_entries())))

BOOTSTRAP = '''import fcntl,sys,pathlib
root,state,generation,factory=sys.argv[1:5]
boot_file=sys.argv[5] if len(sys.argv)>5 else None
lock=pathlib.Path(state)/"checkout.lock"
h=lock.open("a+b");fcntl.flock(h.fileno(),fcntl.LOCK_SH)
source=pathlib.Path(root)/"src"
sys.path.insert(0,str(source))
if (source/"azimuthd/core/runtime/bootstrap.py").is_file():
    from azimuthd.core.runtime.bootstrap import main
else:
    import importlib
    # The selected checkout predates the reorganization: this is its real
    # bootstrap, not a compatibility shim in the current generation.
    main=importlib.import_module("cortex.runtime.bootstrap").main
main(root,state,generation,factory,h,boot_file)
'''


class WorkerError(RuntimeError):
    def __init__(self, error):
        super().__init__(error.get('detail') or error.get('code') or 'worker failed')
        self.error = error


class WorkerReplyError(WorkerError):
    """A correlated error reply, not a transport or registry error."""


class BusyWorker(RuntimeError): pass


async def _close_budget(budget, token):
    try:
        await budget.close(token)
    except (OSError, TimeoutError, RuntimeError, subprocess.TimeoutExpired) as exc:
        raise WorkerError({'code': 'worker_budget_cleanup_failed', 'detail': str(exc)}) from exc


def birth(pid):
    try:
        return (Path('/proc/sys/kernel/random/boot_id').read_text().strip() + ':' +
                Path('/proc').joinpath(str(pid), 'stat').read_text().rsplit(')', 1)[1].split()[19])
    except (OSError, IndexError): return ''


def alive(pid, started):
    try:
        stat = Path('/proc').joinpath(str(pid), 'stat').read_text().rsplit(')', 1)[1].split()
        return stat[0] != 'Z' and bool(started) and birth(pid) == started
    except OSError: return False


class ProcessRef:
    """An OS identity, optionally with this ingress's child wait handle."""
    def __init__(self, pid, started, process=None):
        self.pid, self.birth, self.local = pid, started, process

    @property
    def returncode(self):
        if self.local is not None and self.local.returncode is not None:
            return self.local.returncode
        return None if alive(self.pid, self.birth) else 0

    async def wait(self):
        if self.local is not None:
            return await self.local.wait()
        while self.returncode is None: await asyncio.sleep(.05)
        return self.returncode


class WorkerClient:
    def __init__(self, reader, writer, process, generation, token, binding, *, budget,
                 socket_path, event_handler=None):
        self.stream, self.writer, self.process = reader, writer, process
        self.generation, self.token, self.binding = generation, token, binding
        self.host_generation = self.pipeline_generation = generation
        self.budget, self.event_handler, self.socket_path = budget, event_handler, str(socket_path)
        self.pending, self.events = {}, {}
        self.write_lock = asyncio.Lock()
        self.busy, self.closed, self.connected = False, False, True
        self.idle_since=time.monotonic()
        self.pid, self.active_request = process.pid, None
        self.reader = asyncio.create_task(self._read())
        self.startup_stderr_task = None
        self.startup_diagnostic_tail = None

    @classmethod
    async def connect(cls, socket_path, process, generation, token, binding, *, budget, event_handler=None):
        import socket as py_socket, struct
        address = '\0' + str(socket_path)[1:] if str(socket_path).startswith('@') else str(socket_path)
        async with asyncio.timeout(WORKER_RPC_TIMEOUT):
            reader, writer = await asyncio.open_unix_connection(address)
        peer = writer.get_extra_info('socket').getsockopt(py_socket.SOL_SOCKET, py_socket.SO_PEERCRED, struct.calcsize('3i'))
        _pid, uid, _gid = struct.unpack('3i', peer)
        if uid != os.geteuid():
            writer.transport.abort()
            raise WorkerError({'code': 'worker_peer_uid_mismatch'})
        placeholder = process or ProcessRef(0, '')
        client = cls(reader, writer, placeholder, generation, token, binding, budget=budget,
                     socket_path=socket_path, event_handler=event_handler)
        try:
            async with asyncio.timeout(WORKER_RPC_TIMEOUT):
                hello = await client.request('__hello__')
        except BaseException:
            await client.detach()
            raise
        if hello['generation'] != generation:
            await client.detach()
            raise WorkerError({'code': 'worker_identity_mismatch'})
        if process is None:
            client.process = ProcessRef(hello['pid'], hello['birth'])
            client.pid = hello['pid']
        elif hello['pid'] != process.pid or hello['birth'] != process.birth:
            await client.detach()
            raise WorkerError({'code': 'worker_identity_mismatch'})
        client.busy, client.active_request = hello['busy'], hello['active_request']
        client.host_generation = hello.get('host_generation', generation)
        client.pipeline_generation = hello.get('pipeline_generation', generation)
        return client

    async def _message(self, value):
        if value.get('worker_metadata'):
            self.host_generation = value['worker_metadata']['host_generation']
            self.pipeline_generation = value['worker_metadata']['pipeline_generation']
        if 'event' in value:
            callback = self.events.get(value.get('request_id')) or self.event_handler
            if callback:
                result = callback(value['event'])
                if inspect.isawaitable(result): await result
        elif 'id' in value:
            request_id = value['id']
            future = self.pending.pop(request_id, None)
            self.events.pop(request_id, None)
            if self.active_request == request_id:
                self.busy, self.active_request = False, None
                self.idle_since=time.monotonic()
            if future and not future.done():
                if 'error' in value: future.set_exception(WorkerReplyError(value['error']))
                else: future.set_result(value.get('result'))

    async def _read(self):
        error = WorkerError({'code': 'worker_connection_lost', 'detail': 'worker connection lost; inspect core ledger before dispatch'})
        buffer = bytearray()
        try:
            while chunk := await self.stream.read(65536):
                buffer.extend(chunk)
                while b'\n' in buffer:
                    line, _, rest = buffer.partition(b'\n'); buffer[:] = rest
                    if line: await self._message(json.loads(line))
        except Exception as exc: error = exc
        finally:
            self.connected = False
            # If parsing/an observer fails, do not leave a live peer writing to
            # a socket that no longer has a reader.
            self.writer.close()
            if self.process.returncode is not None: self.busy = False
            for future in self.pending.values():
                if not future.done(): future.set_exception(error)

    async def request(self, method, params=None, *, on_event=None, timeout=None, submitted=None, write_started=None):
        if method == 'run' and self.busy: raise BusyWorker('session already has an active run')
        if self.closed or not self.connected: raise WorkerError({'code': 'worker_not_connected'})
        request_id = uuid.uuid4().hex
        frame = (json.dumps({'id': request_id, 'method': method, 'params': params or {},
                             'events':bool(on_event or self.event_handler)}, ensure_ascii=False) + '\n').encode()
        future = asyncio.get_running_loop().create_future()
        self.pending[request_id] = future
        if on_event: self.events[request_id] = on_event
        if method == 'run': self.busy, self.active_request = True, request_id
        attempted = sent = False
        try:
            async with self.write_lock:
                if self.closed or not self.connected or self.writer.is_closing():
                    raise WorkerError({'code': 'worker_not_connected'})
                # write() can send immediately; a failed drain is not proof
                # that the peer never received the request.
                attempted = True
                if write_started is not None:
                    write_started.set()
                self.writer.write(frame)
                await self.writer.drain()
            sent = True
            if submitted is not None:
                # The RPC bytes and worker registry are committed. Detaching
                # this client no longer risks losing the taken Inbox box.
                submitted.set()
            return await asyncio.wait_for(asyncio.shield(future), timeout) if timeout else await asyncio.shield(future)
        finally:
            if not sent:
                self.pending.pop(request_id, None); self.events.pop(request_id, None)
                if future.done() and not future.cancelled():
                    future.exception()
                future.cancel()
                # After a write attempt keep the owner busy until hello
                # establishes actual state, unless its reply already arrived.
                if not attempted and self.active_request == request_id:
                    self.busy, self.active_request = False, None

    async def refresh(self):
        was_busy=self.busy
        # Include the socket write/drain, not just the reply.
        async with asyncio.timeout(WORKER_RPC_TIMEOUT):
            value = await self.request('__hello__')
        if was_busy and not value['busy']:self.idle_since=time.monotonic()
        self.busy, self.active_request = value['busy'], value['active_request']
        self.host_generation = value.get('host_generation', self.generation)
        self.pipeline_generation = value.get('pipeline_generation', self.generation)
        return value

    async def detach(self):
        """Drop only this ingress transport; native execution remains running."""
        # Do not wait for a stalled peer to drain queued RPC bytes.
        self.connected = False
        self.writer.transport.abort()
        await asyncio.gather(self.reader, return_exceptions=True)
        # Retrieve transport exceptions for abandoned caller waits. The core
        # ledger, not this disconnected RPC future, carries completion.
        for future in self.pending.values():
            if future.done() and not future.cancelled(): future.exception()
        self.pending.clear()
        self.events.clear()

    async def close(self, *, force=False):
        if self.closed: return
        if self.busy and not force: raise BusyWorker('worker is still executing a turn')
        if self.process.returncode is None:
            try:
                async with asyncio.timeout(WORKER_RPC_TIMEOUT):
                    await self.request('close', {'force': force})
            except WorkerError as exc:
                if not force:
                    if exc.error.get('code') == 'worker_busy':
                        self.busy = True
                        raise BusyWorker('worker became active before retirement') from exc
                    raise
            except (OSError, TimeoutError):
                if not force: raise
        await self.detach()
        try:
            await asyncio.wait_for(self.process.wait(), 5)
        except asyncio.TimeoutError:
            if not self.budget.enabled and alive(self.process.pid, self.process.birth):
                try: os.killpg(self.process.pid, signal.SIGTERM)
                except ProcessLookupError: pass
            await _close_budget(self.budget, self.token)
            try: await asyncio.wait_for(self.process.wait(), 5)
            except asyncio.TimeoutError:
                if not self.budget.enabled and alive(self.process.pid, self.process.birth):
                    try: os.killpg(self.process.pid, signal.SIGKILL)
                    except ProcessLookupError: pass
                    try: await asyncio.wait_for(self.process.wait(), 5)
                    except TimeoutError: pass
                if self.process.returncode is None:
                    raise WorkerError({'code': 'worker_exit_unconfirmed'})
        else: await _close_budget(self.budget, self.token)
        self.closed = True
        if self.startup_stderr_task:
            await asyncio.gather(self.startup_stderr_task, return_exceptions=True)

class WorkerPool:
    def __init__(self, checkout, state_dir, python=None, *, store=None, budget=None, startup_timeout=30,idle_seconds=600,idle_retirement=None):
        self.checkout = checkout if isinstance(checkout, Checkout) else Checkout(checkout, state_dir) if checkout else None
        self.state_dir, self.python = Path(state_dir).resolve(), str(python or sys.executable)
        from .installed import installed_generation
        self.package_generation = installed_generation() if self.checkout is None else None
        self.store, self.budget = store, budget if budget is not None else SharedBudget()
        self.startup_timeout = startup_timeout
        self.idle_seconds=idle_seconds
        self.idle_policy = IdleRetirement(**(idle_retirement or {}))
        self.idle_observed_at = float('-inf')
        self.idle_observation = (0, {})
        self.clients, self.locks, self.bindings = {}, {}, {}
        self.retirement_retry = {}
        if store:
            store.db.executescript('''CREATE TABLE IF NOT EXISTS runtime_bindings(
              session_id TEXT PRIMARY KEY,workspace TEXT NOT NULL,home TEXT NOT NULL);
              CREATE TABLE IF NOT EXISTS runtime_owners(
              session_id TEXT PRIMARY KEY,generation TEXT NOT NULL,pid INTEGER NOT NULL,birth TEXT NOT NULL,
              token TEXT NOT NULL,socket_path TEXT NOT NULL,state TEXT NOT NULL);
              CREATE TABLE IF NOT EXISTS runtime_launch_locks(session_id TEXT PRIMARY KEY,lock_id TEXT NOT NULL);''')
            for column in ('host_generation', 'pipeline_generation'):
                if column not in {r[1] for r in store.db.execute('PRAGMA table_info(runtime_owners)')}:
                    store.db.execute('ALTER TABLE runtime_owners ADD COLUMN ' + column + ' TEXT')

    def generation(self):
        if self.checkout:
            return self.checkout.generation()
        return self.package_generation

    def launch_argv(self, generation, factory, boot_file):
        if self.checkout:
            args = ['-c', BOOTSTRAP, str(self.checkout.root)]
        else:
            args = ['-m', 'azimuthd.core.runtime.bootstrap']
        return [self.python, '-u', *args, str(self.state_dir), generation, factory,
                *([str(boot_file)] if boot_file else [])]

    def host_changed(self, old, target, factory='azimuthd.core.runner:WorkerHandler'):
        if not self.checkout:
            return old != target
        if old.startswith('package:'):
            return True
        if old == target:
            return False
        if factory == 'azimuthd.core.runner:WorkerHandler':
            return pipeline_pins(str(self.checkout.root), str(self.checkout.state_dir), old, target) is None
        return dependencies_changed(str(self.checkout.root), str(self.checkout.state_dir), old, target,
                                    entries=(factory.partition(':')[0],), worker=True)

    @asynccontextmanager
    async def _session_lock(self, session_id, *, execute=False):
        # Local + advisory interprocess lock: overlapping ingress generations
        # cannot both observe no owner and launch two native session processes.
        lock = self.locks.setdefault(session_id, asyncio.Lock())
        async with lock:
            if not self.store:
                yield
                return
            directory = self.state_dir / 'owner-locks'; directory.mkdir(exist_ok=True)
            db=self.store.db
            lookup='SELECT lock_id FROM runtime_launch_locks WHERE session_id=?'
            while True:
                row=db.execute(lookup,(session_id,)).fetchone()
                handle=None
                if row:
                    lock_id=row[0]
                    try:
                        # Do not recreate an inode just removed by compaction.
                        handle=(directory/(lock_id+'.lock')).open('r+b')
                    except FileNotFoundError:
                        pass
                if handle is None:
                    with self.store.tx():
                        if execute:
                            self._require_executable_session(session_id)
                        row=db.execute(lookup,(session_id,)).fetchone()
                        lock_id=row[0] if row else uuid.uuid4().hex
                        if row is None:
                            db.execute('INSERT INTO runtime_launch_locks VALUES(?,?)',(session_id,lock_id))
                        handle=(directory/(lock_id+'.lock')).open('a+b')
                with handle:
                    while True:
                        try:
                            fcntl.flock(handle.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
                            break
                        except BlockingIOError:
                            await asyncio.sleep(.05)
                    # A waiter can already hold an FD when compaction unlinks
                    # the old lock. Never proceed under a superseded inode.
                    row=db.execute(lookup,(session_id,)).fetchone()
                    if row is None or row[0]!=lock_id:
                        continue
                    if execute:
                        self._require_executable_session(session_id)
                    yield
                    return

    def _require_executable_session(self,sid):
        stored=self.store.db.execute("SELECT json_extract(data,'$.config.compacted') FROM sessions WHERE session_id=?",
                                     (sid,)).fetchone()
        if stored and stored[0]:
            raise WorkerError({'code':'session_compacted','detail':'archived session requires an executable route'})

    def _binding(self, session):
        if session.config.get('compacted'):
            raise WorkerError({'code':'session_compacted','detail':'archived session requires an executable route'})
        home = session.config.get('home') or session.config.get('codex_home') or ''
        value = (str(Path(session.workspace).resolve()), str(Path(home).resolve()) if home else '')
        sid=session.session_id
        def mismatch():
            return WorkerError({'code': 'session_binding_mismatch', 'detail': 'existing workspace/native home binding was preserved'})
        if self.store:
            # Durability is authoritative. A previously retired session may
            # have no row; never resurrect its process-local path as a lock.
            db=self.store.db
            lookup='SELECT workspace,home FROM runtime_bindings WHERE session_id=?'
            self._require_executable_session(sid)
            client=self.clients.get(sid)
            if client is not None and client.process.returncode is None and client.binding!=value:
                raise mismatch()
            row=db.execute(lookup,(sid,)).fetchone()
            if row:
                if tuple(row)!=value:
                    raise mismatch()
                return value
            # The owner file lock is held by callers. Only a first binding
            # needs the SQLite writer; recheck ownership before creating it.
            with self.store.tx():
                self._require_executable_session(sid)
                row=db.execute(lookup,(sid,)).fetchone()
                if row and tuple(row)!=value:
                    raise mismatch()
                if row is None:
                    for table in ('runtime_owners','workers'):
                        owner=db.execute(f"SELECT pid,birth,state FROM {table} WHERE session_id=? "
                                         "AND state NOT IN ('closed','retired','lost')",(sid,)).fetchone()
                        if owner and (owner['state']=='starting' or alive(owner['pid'],owner['birth'])):
                            raise mismatch()
                    db.execute('INSERT INTO runtime_bindings VALUES(?,?,?)',(sid,*value))
        else:
            prior=self.bindings.setdefault(sid,value)
            if prior!=value:
                raise mismatch()
        return value

    def _record(self, session_id, client, state):
        if not self.store: return
        prior = self.store.db.execute('SELECT token,state FROM runtime_owners WHERE session_id=?',
                                      (session_id,)).fetchone()
        if prior and ((prior['token'] == client.token and prior['state'] == 'closed') or
                      (prior['token'] != client.token and state in ('running','idle','lost','retired'))):
            return  # A late finally from a stopped/replaced owner cannot resurrect it.
        self.store.db.execute('INSERT INTO workers(session_id,generation,pid,birth,state,updated) VALUES(?,?,?,?,?,?) ON CONFLICT(session_id) DO UPDATE SET '
                             'generation=excluded.generation,pid=excluded.pid,birth=excluded.birth,state=excluded.state,updated=excluded.updated',
                             (session_id, client.generation, client.pid, client.process.birth, state, time.time()))
        self.store.db.execute('INSERT INTO runtime_owners(session_id,generation,pid,birth,token,socket_path,state) VALUES(?,?,?,?,?,?,?) ON CONFLICT(session_id) DO UPDATE SET '
                             'generation=excluded.generation,pid=excluded.pid,birth=excluded.birth,token=excluded.token,'
                             'socket_path=excluded.socket_path,state=excluded.state',
                             (session_id, client.generation, client.pid, client.process.birth, client.token, client.socket_path, state))
        for table in ('workers', 'runtime_owners'):
            self.store.db.execute('UPDATE ' + table + ' SET host_generation=?,pipeline_generation=? WHERE session_id=?',
                (getattr(client, 'host_generation', client.generation), getattr(client, 'pipeline_generation', client.generation), session_id))

    async def _reattach(self, session_id, binding, event_handler, *, retire=False):
        if not self.store: return None
        deadline = asyncio.get_running_loop().time() + self.startup_timeout
        while True:
            row = self.store.db.execute("SELECT * FROM runtime_owners WHERE session_id=? AND state NOT IN ('closed','retired','lost')", (session_id,)).fetchone()
            if not row: return None
            if not alive(row['pid'], row['birth']):
                if retire:
                    await _close_budget(self.budget, row['token'])
                    self.store.db.execute("UPDATE workers SET state='lost',updated=? WHERE session_id=?",
                                          (time.time(), session_id))
                self.store.db.execute("UPDATE runtime_owners SET state='lost' WHERE session_id=?", (session_id,))
                return None
            try:
                return await WorkerClient.connect(row['socket_path'], ProcessRef(row['pid'], row['birth']),
                        row['generation'], row['token'], binding, budget=self.budget, event_handler=event_handler)
            except (ConnectionRefusedError, FileNotFoundError):
                if row['state'] != 'starting' or asyncio.get_running_loop().time() >= deadline:
                    raise
                await asyncio.sleep(.05)
            # A live owner with a broken socket is a connection fault, not
            # permission to create a second executor for the same session.

    async def acquire(self, session, *, factory='azimuthd.core.runner:WorkerHandler', config=None, event_handler=None, emergency=None,
                      attach_only=False):
        async with self._session_lock(session.session_id,execute=True):
            binding = self._binding(session)
            async with self.checkout.async_locked() if self.checkout else nullcontext():
                generation = self.generation()
                current = self.clients.get(session.session_id)
                if current is not None and self.store:
                    registered = self.store.db.execute(
                        "SELECT token,pid,birth FROM runtime_owners WHERE session_id=? "
                        "AND state NOT IN ('closed','retired','lost')", (session.session_id,)).fetchone()
                    if registered is None or tuple(registered) != (current.token, current.pid, current.process.birth):
                        # Another dispatcher may have already replaced our
                        # cached owner. Drop only the local connection, not
                        # the other dispatcher's execution unit.
                        await current.detach()
                        self.clients.pop(session.session_id, None)
                        current = None
                if current and not current.connected and current.process.returncode is None:
                    current = await WorkerClient.connect(current.socket_path, current.process, current.generation,
                              current.token, binding, budget=self.budget, event_handler=event_handler)
                    self.clients[session.session_id] = current
                if current is None:
                    current = await self._reattach(session.session_id, binding, event_handler)
                    if current: self.clients[session.session_id] = current
                if attach_only and (current is None or current.process.returncode is not None):
                    return None
                staged_floor = (session.config or {}).get('memory_limit_bytes')
                if self.store:
                    try:
                        staged_floor = (self.store.session(session.session_id).config or {}).get('memory_limit_bytes')
                    except KeyError:
                        pass
                if current and current.process.returncode is None:
                    await current.refresh()
                    current.factory = factory
                    if (attach_only or current.busy
                            or not await asyncio.to_thread(self.host_changed, getattr(current, 'host_generation', current.generation), generation, factory)
                            or self._retirement_protected(session.session_id, already_dispatching=True)
                            or self._tools_active(current.token)):
                        if isinstance(staged_floor, int) and staged_floor > 0 and hasattr(self.budget, 'apply_session_floor'):
                            try:
                                await self.budget.apply_session_floor(current.token, staged_floor)
                            except Exception:
                                pass
                        return current
                    await current.close(); self._record(session.session_id, current, 'retired')
                    self.clients.pop(session.session_id, None)
                elif current:
                    await current.close(force=True); self._record(session.session_id, current, 'lost')
                    self.clients.pop(session.session_id, None)
                token = uuid.uuid4().hex
                socket_path = '@cortex-' + str(os.geteuid()) + '-' + token
                # Linux abstract UDS avoids imposing a short workspace path.
                # The server verifies SO_PEERCRED's uid before accepting RPC.
                env = os.environ.copy()
                # glibc reads this at exec, before WorkerHandler is imported.
                # Harness/tool env overrides are still applied by their launchers.
                env['MALLOC_ARENA_MAX'] = '2'
                mirror_env(env, 'AZIMUTH_MANAGED_EXECUTION', '1' if self.budget.enabled else '0')
                mirror_env(env, 'AZIMUTH_EXTERNAL_MEMORY_SUPERVISOR', '1' if self.budget.enabled else '0')
                if binding[1]: env['CODEX_HOME'] = binding[1]
                use_detached = bool(getattr(self.budget, 'detached', False))
                boot_file = None
                err_file = None
                if use_detached:
                    launches = self.state_dir / 'launches'
                    launches.mkdir(parents=True, exist_ok=True, mode=0o700)
                    boot_file = launches / (token + '.bootstrap.json')
                    err_file = launches / (token + '.bootstrap.json.error')
                    fd = os.open(boot_file, os.O_CREAT | os.O_EXCL | os.O_WRONLY | os.O_NOFOLLOW, 0o600)
                    with os.fdopen(fd, 'w', encoding='utf-8') as out:
                        json.dump({'session': asdict(session), 'config': config or {}, 'socket_path': str(socket_path),
                                   'registry_db': self.store.path if self.store else None, 'token': token}, out, ensure_ascii=False)
                argv = self.launch_argv(generation, factory, boot_file)
                process = None; client = None
                try:
                    # Admission can fail before any child exists. It still owns
                    # the bootstrap file created above and must release it.
                    from ..dispatch import is_incident_repair_session
                    use_emergency = is_incident_repair_session(session) if emergency is None else bool(emergency)
                    prep_kwargs = {}
                    if use_emergency and 'emergency' in inspect.signature(self.budget.prepare).parameters:
                        prep_kwargs['emergency'] = True
                    if use_detached:
                        argv = await self.budget.prepare(token, argv, binding[0], env, detached=True, **prep_kwargs)
                    else:
                        argv = await self.budget.prepare(token, argv, binding[0], env, **prep_kwargs)
                    if use_detached:
                        launcher = await asyncio.create_subprocess_exec(
                            *argv, stdin=asyncio.subprocess.DEVNULL,
                            stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.PIPE,
                            cwd=binding[0], env=env,
                        )
                        _out, launch_err = await asyncio.wait_for(launcher.communicate(), self.startup_timeout)
                        if launcher.returncode != 0:
                            raise WorkerError({'code': 'worker_start_failed', 'detail': launch_err.decode(errors='replace')})
                        if self.store:
                            placeholder = type('StartingWorker', (), {'generation': generation, 'pid': 0,
                                          'process': ProcessRef(0, ''), 'token': token, 'socket_path': socket_path})()
                            self._record(session.session_id, placeholder, 'starting')
                        deadline = asyncio.get_running_loop().time() + self.startup_timeout
                        attempts = 0
                        while True:
                            try:
                                client = await WorkerClient.connect(socket_path, None, generation, token, binding,
                                                                    budget=self.budget, event_handler=event_handler)
                                break
                            except (ConnectionRefusedError, FileNotFoundError):
                                if err_file and err_file.exists():
                                    detail = err_file.read_text(errors='replace')
                                    err_file.unlink(missing_ok=True)
                                    raise WorkerError({'code': 'worker_start_failed', 'detail': detail})
                                attempts += 1
                                if attempts % 8 == 0 and hasattr(self.budget, 'unit_status'):
                                    status = await self.budget.unit_status(token)
                                    if status.get('ActiveState') in {'failed', 'inactive'} and status.get('SubState') in {'failed', 'dead'}:
                                        detail = err_file.read_text(errors='replace') if (err_file and err_file.exists()) else json.dumps(status)
                                        if err_file: err_file.unlink(missing_ok=True)
                                        raise WorkerError({'code': 'worker_start_failed', 'detail': detail})
                                if asyncio.get_running_loop().time() >= deadline:
                                    raise WorkerError({'code': 'worker_start_timeout', 'detail': 'detached worker did not bind UDS'})
                                await asyncio.sleep(.025)
                        await self.budget.started(token)
                        if err_file: err_file.unlink(missing_ok=True)
                    else:
                        process = await asyncio.create_subprocess_exec(*argv, stdin=asyncio.subprocess.PIPE,
                                  stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.PIPE,
                                  cwd=binding[0], env=env, start_new_session=True)
                        if self.store:
                            launch = ProcessRef(process.pid, birth(process.pid), process)
                            placeholder = type('StartingWorker', (), {'generation': generation, 'pid': launch.pid,
                                          'process': launch, 'token': token, 'socket_path': socket_path})()
                            self._record(session.session_id, placeholder, 'starting')
                        process.stdin.write((json.dumps({'session': asdict(session), 'config': config or {}, 'socket_path': str(socket_path),
                                             'registry_db': self.store.path if self.store else None, 'token': token}) + '\n').encode())
                        await process.stdin.drain()
                        stderr_tail = bytearray()
                        async def stderr():
                            while chunk := await process.stderr.read(4096):
                                stderr_tail.extend(chunk); del stderr_tail[:-16384]
                        stderr_task = asyncio.create_task(stderr())
                        async def ready():
                            line = await process.stdout.readline()
                            if not line:
                                await stderr_task
                                error = stderr_tail.decode(errors='replace')
                                raise WorkerError({'code': 'worker_start_failed', 'detail': error})
                            return json.loads(line)
                        loaded = await asyncio.wait_for(ready(), self.startup_timeout)
                        ref = ProcessRef(loaded['pid'], loaded['birth'], process)
                        client = await WorkerClient.connect(socket_path, ref, generation, token, binding,
                                                           budget=self.budget, event_handler=event_handler)
                        await self.budget.started(token)
                        client.startup_stderr_task = stderr_task
                        client.startup_diagnostic_tail = stderr_tail
                except BaseException as exc:
                    if boot_file: boot_file.unlink(missing_ok=True)
                    if err_file: err_file.unlink(missing_ok=True)
                    if client: await client.close(force=True)
                    elif process:
                        if not self.budget.enabled:
                            try: os.killpg(process.pid, signal.SIGTERM)
                            except ProcessLookupError: pass
                        await self.budget.failed(token)
                        await process.wait()
                    elif not isinstance(exc,CapacityWait): await self.budget.failed(token)
                    if 'stderr_task' in locals():
                        await asyncio.gather(stderr_task, return_exceptions=True)
                    if self.store and not isinstance(exc,CapacityWait):
                        # Only this launch may be marked lost. Admission can
                        # fail after retiring the previous, healthy owner.
                        self.store.db.execute(
                            "UPDATE workers SET state='lost',updated=? WHERE session_id=? AND EXISTS "
                            "(SELECT 1 FROM runtime_owners WHERE session_id=workers.session_id AND token=?)",
                            (time.time(), session.session_id, token))
                        self.store.db.execute("UPDATE runtime_owners SET state='lost' WHERE session_id=? AND token=?", (session.session_id, token))
                    raise
                self.clients[session.session_id] = client
                client.factory = factory
                self._record(session.session_id, client, 'idle')
                if self.store:
                    try:
                        staged_floor = (self.store.session(session.session_id).config or {}).get('memory_limit_bytes')
                    except KeyError:
                        pass
                if isinstance(staged_floor, int) and staged_floor > 0 and hasattr(self.budget, 'apply_session_floor'):
                    try:
                        await self.budget.apply_session_floor(token, staged_floor)
                    except Exception:
                        pass
                return client

    async def inspect_and_cleanup_lost(self, session_id):
        """Read unit OOM/exit diagnostics before resetting a lost transient execution unit."""
        token = None
        client = self.clients.pop(session_id, None)
        if client is not None:
            token = client.token
            await client.detach()
        if token is None and self.store:
            row = self.store.db.execute('SELECT token FROM runtime_owners WHERE session_id=?', (session_id,)).fetchone()
            if row:
                token = row['token']
        diag = {}
        if token and hasattr(self.budget, 'unit_diagnostics'):
            try:
                diag = await self.budget.unit_diagnostics(token)
            except Exception:
                diag = {}
        if token:
            try:
                await self.budget.close(token)
            except Exception:
                pass
        if self.store:
            self.store.db.execute("UPDATE runtime_owners SET state='lost' WHERE session_id=? AND state NOT IN ('closed','retired')", (session_id,))
            self.store.db.execute("UPDATE workers SET state='lost',updated=? WHERE session_id=? AND state NOT IN ('closed','retired')", (time.time(), session_id))
        return diag

    def _release_session_artifacts(self, session_id):
        """Release an idle binding under the session lock; compaction reaps its lockfile."""
        self.bindings.pop(session_id, None)
        if self.store:
            with self.store.tx():
                for table in ('runtime_owners','workers'):
                    if self.store.db.execute(f"SELECT 1 FROM {table} WHERE session_id=? "
                                             "AND state NOT IN ('closed','retired','lost')",(session_id,)).fetchone():
                        return
                self.store.db.execute("DELETE FROM runtime_bindings WHERE session_id=?", (session_id,))
                self.store.db.execute("DELETE FROM runtime_owners WHERE session_id=?", (session_id,))
                self.store.db.execute("DELETE FROM workers WHERE session_id=?", (session_id,))

    def _tools_active(self, token):
        check = getattr(self.budget, 'tools_active', None)
        try:
            return bool(check and check(token))
        except OSError:
            return True  # Cannot prove that terminating the cgroup is safe.

    def _retirement_protected(self, sid, *, already_dispatching=False):
        if not self.store:
            return False
        db = self.store.db
        active = self.store.active_turn(sid)
        # Dispatcher may have claimed a fresh box but not sent it yet. Reusing
        # that idle owner for a new run need not pin the obsolete generation.
        if active and (not already_dispatching or active['state'] == 'presenting'):
            return True
        return bool(db.execute("""
            SELECT 1 FROM wakeups WHERE session_id=? AND state='armed'
              AND kind IN ('systemd_unit','child_session')
            UNION ALL SELECT 1 FROM deliveries WHERE source_session=?
              AND state IN ('pending','retrying','delivery_unknown','sending')
              AND json_extract(request,'$.source_turn_id') IS NOT NULL
            UNION ALL SELECT 1 FROM outputs o JOIN turns t ON t.turn_id=o.turn_id
              WHERE t.session_id=?
            UNION ALL SELECT 1 FROM sessions s JOIN turns t ON t.session_id=s.session_id
              WHERE json_extract(s.data,'$.config.parent_session_id')=?
              AND t.state IN ('running','presenting') LIMIT 1
            """, (sid, sid, sid, sid)).fetchone())

    async def retire_session(self, session_id, *, cleanup_ephemeral=False, owner_token=None, swap_only=False):
        # One owner failure must neither retire an unconfirmed process nor
        # repeatedly block a 100ms scan on the same broken connection.
        async with self._session_lock(session_id):
            if self._retirement_protected(session_id):
                return False
            client = self.clients.get(session_id)
            token = owner_token if owner_token is not None else client.token if client else None
            try:
                if owner_token is not None:
                    # An old candidate can race another dispatcher's
                    # retirement or relaunch. Never retire its replacement.
                    owner = self.store.db.execute(
                        "SELECT token FROM runtime_owners WHERE session_id=? AND state IN ('idle','running')",
                        (session_id,)).fetchone()
                    if not owner or owner['token'] != owner_token:
                        return False
                    if client is not None and client.token != owner_token:
                        await client.detach()
                        self.clients.pop(session_id, None)
                        client = None
                if self._retirement_delayed(session_id, token):
                    return False
                if swap_only and not self.budget.worker_swap_bytes(token):
                    return False
                attached = False
                if client is None and owner_token is not None:
                    binding = self.store.db.execute(
                        'SELECT workspace,home FROM runtime_bindings WHERE session_id=?', (session_id,)).fetchone()
                    client = await self._reattach(session_id, tuple(binding) if binding else ('', ''), None, retire=True)
                    if client is not None:
                        self.clients[session_id] = client
                        attached = True  # Connect already verified hello.
                if client is not None:
                    if client.process.returncode is None:
                        if not client.connected:
                            client = await WorkerClient.connect(client.socket_path, client.process, client.generation,
                                client.token, client.binding, budget=self.budget, event_handler=client.event_handler)
                            self.clients[session_id] = client
                        elif not attached:
                            await client.refresh()
                        if client.busy:
                            if client.active_request is None:
                                self.retirement_retry[session_id] = (token, time.monotonic() + WORKER_RPC_TIMEOUT)
                            return False
                        # A turn can be taken while hello was in flight.
                        # Non-forced close also checks active_run at the peer.
                        if (self._retirement_protected(session_id) or self._tools_active(client.token)
                                or (swap_only and not self.budget.worker_swap_bytes(client.token))):
                            return False
                    else:
                        # A dead process cannot still own an RPC, even if the
                        # last hello said it was busy.
                        client.busy = False
                    await client.close()
                    self._record(session_id, client, 'retired')
                    self.clients.pop(session_id, None)
            except BusyWorker:
                self.retirement_retry[session_id] = (token, time.monotonic() + WORKER_RPC_TIMEOUT)
                return False
            except (WorkerError, OSError, TimeoutError) as exc:
                self.retirement_retry[session_id] = (token, time.monotonic() + WORKER_RPC_TIMEOUT)
                log.warning('Worker retirement deferred for %s: %s: %s', session_id, type(exc).__name__, exc)
                if client is not None:
                    await client.detach()
                return False
            if cleanup_ephemeral:
                self._release_session_artifacts(session_id)
        self.retirement_retry.pop(session_id, None)
        if cleanup_ephemeral:
            self._trim_local_lock(session_id)
        return True

    def _retirement_delayed(self, sid, token):
        failed_token, deadline = self.retirement_retry.get(sid, (None, 0))
        if token == failed_token and deadline > time.monotonic():
            return True
        self.retirement_retry.pop(sid, None)
        return False

    def _trim_local_lock(self, session_id):
        lock=self.locks.get(session_id)
        if lock is not None and not lock.locked() and not lock._waiters:
            self.locks.pop(session_id,None)

    async def run(self, session, payload, *, factory='azimuthd.core.runner:WorkerHandler', config=None, on_event=None, submitted=None, write_started=None):
        client = await self.acquire(session, factory=factory, config=config)
        if self.checkout and factory == 'azimuthd.core.runner:WorkerHandler':
            payload = {key: value for key, value in payload.items() if key != '_pipeline_refresh'}
            async with self.checkout.async_locked():
                target = self.generation()
                host = client.host_generation
                if target != client.pipeline_generation and not self.checkout.journal_path.exists():
                    pins = await asyncio.to_thread(pipeline_pins, str(self.checkout.root),
                                                   str(self.checkout.state_dir), host, target)
                    if pins is not None:
                        payload = {**payload, '_pipeline_refresh': {'host': host, 'target': target, 'pins': pins}}
        # A failed transport does not tell us whether the run finished. Only
        # the worker publishes run transitions to the durable registry.
        result = await client.request('run', payload, on_event=on_event, submitted=submitted, write_started=write_started)
        if session.config.get('ephemeral') and not client.busy:
            from ..store import sqlite_busy
            try:
                await self.retire_session(session.session_id, cleanup_ephemeral=True)
            except Exception as exc:
                if not sqlite_busy(exc):
                    raise
                # Periodic retirement retries independently of the run result.
        return result

    async def _sweep_idle(self, *, generation=None, pressure=False, exclude=None, swap_only=False):
        owners = {}
        if self.store:
            # Registry state is a candidate hint, not proof of idleness.
            # Include unattached owners left by a previous dispatcher, even
            # when that dispatcher last wrote 'running' before disconnecting.
            owners = {o['session_id']: o for o in self.store.db.execute(
                "SELECT o.session_id,o.token,COALESCE(o.host_generation,o.generation) AS host,"
                " w.updated FROM runtime_owners o LEFT JOIN workers w"
                " ON w.session_id=o.session_id AND w.pid=o.pid AND w.birth=o.birth"
                " WHERE o.state IN ('idle','running') AND NOT EXISTS"
                " (SELECT 1 FROM turns t WHERE t.session_id=o.session_id AND t.state IN ('running','presenting'))")}
        retired, candidates = [], []
        mono_now, wall_now = time.monotonic(), time.time()
        for sid in dict.fromkeys((*self.clients, *owners)):
            if sid == exclude:
                continue
            client, owner = self.clients.get(sid), owners.get(sid)
            if owner and client and client.token != owner['token']:
                client = None
            if not (client or owner) or (client and client.busy and client.connected):
                continue
            age = (wall_now - owner['updated'] if owner and owner['updated'] is not None
                   else mono_now - client.idle_since if client else 0)
            token = owner['token'] if owner else client.token
            if not self._retirement_delayed(sid, token):
                candidates.append((sid, client, owner, age, token))

        if candidates and mono_now - self.idle_observed_at >= 5:
            self.idle_observed_at = mono_now
            sample = getattr(self.budget, 'retirement_snapshot', None)
            if sample is not None:
                try:
                    self.idle_observation = await asyncio.to_thread(sample, [entry[-1] for entry in candidates])
                except (OSError, ValueError, RuntimeError, KeyError):
                    log.debug('Idle worker pressure observation unavailable', exc_info=True)
                    self.idle_observation = (0, {})
        pool_ratio, observed = self.idle_observation
        candidates.sort(key=lambda entry: (*reversed(observed.get(entry[-1], (0, False))), entry[3]), reverse=True)
        if swap_only:
            measure = getattr(self.budget, 'worker_swap_bytes', None)
            if measure is None:
                return []
            candidates = [(measure(item[-1]), item) for item in candidates]
            candidates = [item for charged, item in sorted(candidates, key=lambda entry: -entry[0]) if charged > 0]
        idle_count = len(candidates)
        for sid, client, owner, age, token in candidates:
            ephemeral = False
            if self.store:
                try: ephemeral = bool(self.store.session(sid).config.get('ephemeral'))
                except KeyError: pass
            dead = client is not None and client.process.returncode is not None
            anon, release_pending = observed.get(token, (0, False))
            window, reason = self.idle_policy.window(self.idle_seconds,
                idle_count=idle_count, pool_ratio=pool_ratio, anon_bytes=anon, release_pending=release_pending)
            if not (pressure or dead or ephemeral or age >= window):
                host = owner['host'] if owner else getattr(client, 'host_generation', client.generation)
                if host == generation or not await asyncio.to_thread(
                    self.host_changed, host, generation, getattr(client, 'factory', 'azimuthd.core.runner:WorkerHandler')
                ):
                    continue
                reason = 'generation'
            kwargs = {'swap_only': True} if swap_only else {}
            if await self.retire_session(sid, cleanup_ephemeral=ephemeral,
                                         owner_token=owner['token'] if owner else None, **kwargs):
                retired.append(sid)
                idle_count -= 1
                log.info('Worker retired reason=%s idle_seconds=%.1f anon_bytes=%s pool_ratio=%.2f',
                         'admission_pressure' if pressure else reason, age, anon, pool_ratio)
                if pressure:
                    break
        return retired

    async def retire_idle(self, *, generation=None):
        return await self._sweep_idle(generation=generation or self.generation())

    async def reclaim_idle(self,*,exclude=None,swap_only=False):
        return len(await self._sweep_idle(pressure=True, exclude=exclude, swap_only=swap_only))

    async def detach(self):
        """Ingress handoff only; workers and their native sessions remain live."""
        for client in self.clients.values(): await client.detach()
        self.clients.clear()

    async def close(self, *, force=False):
        failures = []
        for session_id, client in list(self.clients.items()):
            if client.busy and not force: continue
            try:
                await client.close(force=force)
            except BusyWorker:
                continue
            except (WorkerError, OSError, TimeoutError) as exc:
                await client.detach()
                failures.append(exc)
                continue
            self._record(session_id, client, 'closed')
            self.clients.pop(session_id, None)
        if failures:
            raise ExceptionGroup('Worker pool shutdown incomplete', failures)
