"""Generation-pinned session worker with an ingress-independent Unix socket."""
from __future__ import annotations

import asyncio
from dataclasses import dataclass
import inspect
import io
import json
import os
import socket
import struct
import sqlite3
import time
from pathlib import Path
import sys
import traceback

from azimuthd.core.runtime.sessions.generation import Checkout, GenerationImage


@dataclass
class WorkerContext:
    generation: str
    session: dict
    image: GenerationImage | None
    state_dir: Path

    def read_resource(self, relative):
        if self.image is not None:
            return self.image.read_bytes(relative)
        from importlib.resources import files
        package, _, resource = relative.partition('/')
        return files(package).joinpath(resource).read_bytes()


class WorkerBusy(RuntimeError):
    def to_dict(self):
        return {'code': 'worker_busy', 'detail': str(self), 'category': 'state'}


class DiagnosticTail(io.TextIOBase):
    def __init__(self): self.text = ''
    def write(self, text):
        self.text = (self.text + text)[-16384:]
        return len(text)
    def flush(self): pass


def _factory(value):
    module, separator, symbol = value.partition(':')
    if not separator or not module or not symbol:
        raise ValueError('worker factory must be module:callable')
    from azimuthd.core.edge.ports.components import import_component
    return getattr(import_component(module), symbol)


def _birth():
    return (Path('/proc/sys/kernel/random/boot_id').read_text().strip() + ':' +
            Path('/proc/self/stat').read_text().rsplit(')', 1)[1].split()[19])


async def _serve(factory, config, context, socket_path, ready_wire, registry_db=None, token=None):
    def owner_state(state, *, timeout=15):
        if registry_db:
            from contextlib import closing as close_db
            with close_db(sqlite3.connect(registry_db, timeout=timeout)) as db, db:
                sid, pid, birth = context.session['session_id'], os.getpid(), _birth()
                owner = db.execute(
                    "UPDATE runtime_owners SET pid=?,birth=?,state=? WHERE session_id=? AND token=? "
                    "AND state NOT IN ('closed','retired','lost')", (pid, birth, state, sid, token))
                if owner.rowcount:
                    db.execute('UPDATE workers SET pid=?,birth=?,state=?,updated=? WHERE session_id=?',
                               (pid, birth, state, time.time(), sid))
    owner_state('starting')
    handler = factory(context=context, config=config)
    if inspect.isawaitable(handler):
        handler = await handler
    closing = asyncio.Event()
    retiring = False
    active_run = None
    requests = {}  # In-memory wait handles, not a second persisted task ledger.
    connections = set()
    diagnostics = DiagnosticTail()
    registry_retry = None

    def try_owner_state(state):
        try:
            owner_state(state, timeout=0)
        except sqlite3.Error as exc:
            if (getattr(exc, 'sqlite_errorcode', 0) & 0xff) == sqlite3.SQLITE_BUSY:
                return False
            diagnostics.write(f'Worker registry update failed ({state}): {exc}\n')
        return True

    async def retry_owner_state(state):
        delay = .05
        while True:
            await asyncio.sleep(delay)
            if try_owner_state(state):
                return
            delay = min(2 * delay, 1)

    def publish_owner_state(state):
        # The native owner knows when a run finishes even if no RPC observer
        # survives. Retry only its latest transition, without blocking the RPC
        # event loop or changing the user's result on a busy SQLite writer.
        nonlocal registry_retry
        if registry_retry is not None:
            registry_retry.cancel()
        registry_retry = None if try_owner_state(state) else asyncio.create_task(retry_owner_state(state))

    async def connect(reader, writer):
        nonlocal active_run
        peer = writer.get_extra_info('socket').getsockopt(socket.SOL_SOCKET, socket.SO_PEERCRED, struct.calcsize('3i'))
        _pid, uid, _gid = struct.unpack('3i', peer)
        if uid != os.geteuid():
            writer.close(); await writer.wait_closed(); return
        connections.add(writer)
        send_lock = asyncio.Lock()
        async def send(message):
            if writer.is_closing(): return
            try:
                async with send_lock:
                    writer.write((json.dumps(message, ensure_ascii=False, separators=(',', ':')) + '\n').encode())
                    await asyncio.wait_for(writer.drain(),1)
            except (OSError,TimeoutError):
                writer.transport.abort()
                pass  # A disconnected ingress does not cancel native work.

        async def execute(message):
            nonlocal active_run, retiring
            request_id, method = message['id'], message['method']
            params = message.get('params', {})
            async def emit(event):
                # Core production activity has its own reconnecting transport.
                # Keep explicit RPC observers compatible, not a second unused stream.
                if message.get('events',True):await send({'event': event, 'request_id': request_id})
            try:
                if method == '__hello__':
                    result = {'generation': context.generation, 'pid': os.getpid(), 'birth': _birth(),
                              'host_generation': getattr(handler, 'host_generation', context.generation),
                              'pipeline_generation': getattr(handler, 'pipeline_generation', context.generation),
                              'session_id': context.session['session_id'], 'busy': active_run is not None or retiring,
                              'active_request': active_run, 'diagnostic_tail': diagnostics.text}
                elif method == '__wait__':
                    pending = requests.get(params['request_id'])
                    if pending is None:
                        raise ValueError('request result is no longer in worker memory; inspect core ledger')
                    result = await asyncio.shield(pending)
                elif method == 'close':
                    if retiring or (active_run and not params.get('force')):
                        raise WorkerBusy('worker still has an active run')
                    # A close request can outlive its ingress connection. Do
                    # not accept a new run while the handler is shutting down.
                    retiring = True
                    try:
                        if hasattr(handler, 'close'):
                            result = handler.close()
                            if inspect.isawaitable(result): await result
                    except BaseException:
                        retiring = False
                        raise
                    try:
                        await send({'id': request_id, 'result': None})
                    finally:
                        closing.set()
                    return
                else:
                    if method == 'run':
                        if active_run is not None or retiring:
                            raise WorkerBusy('session already has an active run')
                        active_run = request_id
                        publish_owner_state('running')
                    result = handler.handle(method, params, emit)
                    if inspect.isawaitable(result): result = await result
                await send({'id': request_id, 'result': result,
                    'worker_metadata': {'host_generation': getattr(handler, 'host_generation', context.generation),
                                        'pipeline_generation': getattr(handler, 'pipeline_generation', context.generation)}})
                return result
            except asyncio.CancelledError:
                # Cancellation is still a terminal RPC outcome. Without this
                # correlated reply the worker becomes idle but its dispatcher's
                # run future never settles, preventing subsequent Inbox work.
                await send({'id':request_id,'error':{
                    'code':'interrupted','category':'worker',
                    'detail':'Worker request cancelled; inspect the Core ledger before retrying.'}})
                raise
            except Exception as exc:
                error = exc.to_dict() if hasattr(exc, 'to_dict') else {
                    'code': type(exc).__name__, 'detail': str(exc), 'category': 'worker'}
                await send({'id': request_id, 'error': error})
                # Core ledger is the persistent result. Keep only a small wait
                # handle and no duplicated event/history export.
                return {'worker_error': error}
            finally:
                if method == 'run' and active_run == request_id:
                    active_run = None
                    publish_owner_state('idle')

        buffer = bytearray()
        try:
            while chunk := await reader.read(65536):
                buffer.extend(chunk)
                while b'\n' in buffer:
                    line, _, rest = buffer.partition(b'\n'); buffer[:] = rest
                    if not line: continue
                    message = json.loads(line)
                    task = asyncio.create_task(execute(message))
                    requests[message['id']] = task
                    # Preserve the current run and recent completion only.
                    for key, value in list(requests.items()):
                        if len(requests) <= 8: break
                        if value.done() and key != active_run: requests.pop(key, None)
        except (ConnectionError, BrokenPipeError):
            pass
        finally:
            connections.discard(writer)
            writer.close()
            try:await asyncio.wait_for(writer.wait_closed(),.2)
            except (OSError,TimeoutError):writer.transport.abort()
            # Request tasks belong to the worker, not to this transport.

    abstract = str(socket_path).startswith('@')
    address = '\0' + str(socket_path)[1:] if abstract else str(socket_path)
    server = await asyncio.start_unix_server(connect, path=address)
    if not abstract: os.chmod(socket_path, 0o600)
    owner_state('idle')
    if ready_wire is not None:
        ready_wire.write(json.dumps({'ready': True, 'generation': context.generation, 'pid': os.getpid(),
                          'birth': _birth(), 'source_bytes': context.image.memory_bytes if context.image else 0}) + '\n')
        ready_wire.flush()
    # The initial pipe is only a startup handshake. Redirect its descriptors so
    # an ingress process exit cannot break a model run's output/logging path.
    sys.stdout = sys.stderr = diagnostics
    with open(os.devnull, 'r+b', buffering=0) as null:
        for fd in (0, 1, 2): os.dup2(null.fileno(), fd)
    try:
        await closing.wait()
    finally:
        server.close()
        # Server.wait_closed() also waits for accepted connections on Python
        # 3.12+. Other ingress observers may still be attached after the close
        # ACK, so close their transports before waiting for the server.
        for writer in tuple(connections): writer.close()
        await server.wait_closed()
        for task in list(requests.values()):
            if not task.done(): task.cancel()
        await asyncio.gather(*requests.values(), return_exceptions=True)
        if registry_retry is not None:
            registry_retry.cancel()
            await asyncio.gather(registry_retry, return_exceptions=True)
        # The retiring pool also records the terminal state after exit.
        try_owner_state('closed')
        if not hasattr(handler, 'close'):
            pass
        if not abstract: Path(socket_path).unlink(missing_ok=True)


def main(checkout_root, state_dir, expected_generation, factory_name, lock_handle, bootstrap_file=None):
    error_path = Path(bootstrap_file + '.error') if bootstrap_file else None
    try:
        if checkout_root:
            from azimuthd.core.edge.ports.components import canonical_module
            checkout = Checkout(checkout_root, state_dir)
            module, _, symbol = factory_name.partition(':')
            role = 'worker' if canonical_module(module) == 'azimuthd.core.host.composition.worker' and symbol == 'WorkerHandler' else None
            image = GenerationImage.capture(checkout, expected=expected_generation, role=role).install()
            generation = image.generation
        else:
            from azimuthd.core.runtime.sessions.installed import installed_generation
            generation, image = installed_generation(), None
            if generation != expected_generation:
                raise RuntimeError(f'Installed version changed from {expected_generation} to {generation}; restart workers')
        factory = _factory(factory_name)
    except BaseException:
        if lock_handle is not None:
            lock_handle.close()
        if bootstrap_file:
            Path(bootstrap_file).unlink(missing_ok=True)
        if error_path is not None:
            fd = os.open(error_path, os.O_CREAT | os.O_WRONLY | os.O_TRUNC | os.O_NOFOLLOW, 0o600)
            with os.fdopen(fd, 'w', encoding='utf-8') as err:
                err.write(traceback.format_exc()[-16384:])
        raise
    if lock_handle is not None:
        lock_handle.close()
    if bootstrap_file:
        import stat
        fd = os.open(bootstrap_file, os.O_RDONLY | os.O_NOFOLLOW)
        try:
            with os.fdopen(fd, 'r', encoding='utf-8') as stream:
                meta = os.fstat(stream.fileno())
                if not stat.S_ISREG(meta.st_mode) or meta.st_uid != os.geteuid() or meta.st_mode & 0o077:
                    raise PermissionError('unsafe bootstrap file permissions')
                initial = json.load(stream)
        finally:
            Path(bootstrap_file).unlink(missing_ok=True)
        wire = None
    else:
        wire = sys.stdout
        sys.stdout = sys.stderr
        initial = json.loads(sys.stdin.buffer.readline())
    context = WorkerContext(generation, initial['session'], image, Path(state_dir))
    try:
        asyncio.run(_serve(factory, initial.get('config', {}), context, initial['socket_path'], wire, initial.get('registry_db'), initial.get('token')))
    except Exception:
        if error_path is not None:
            fd = os.open(error_path, os.O_CREAT | os.O_WRONLY | os.O_TRUNC | os.O_NOFOLLOW, 0o600)
            with os.fdopen(fd, 'w', encoding='utf-8') as err:
                err.write(traceback.format_exc()[-16384:])
        traceback.print_exc(file=sys.stderr)
        raise
    finally:
        if image is not None:
            image.uninstall()


if __name__ == '__main__':
    main(None, *sys.argv[1:4], None, *sys.argv[4:])
