"""Stable HTTP/control listener, drain barrier and connection-level SSE proxy.

Only standard library dependencies. Routes and upstream readiness are data; this
process never imports the backend or interprets task/model business contracts.
"""
from __future__ import annotations

import asyncio
import json
import os
from pathlib import Path
import signal
import socket
import stat
import struct
import time

from azimuthd.core.edge.http.admin_auth import authorized, is_loopback
from azimuthd.core.edge.ports.task_wire import credential_header


async def close(writer):
    if writer is None:
        return
    writer.close()
    try:
        await asyncio.wait_for(writer.wait_closed(), 1)
    except (OSError, TimeoutError):
        writer.transport.abort()


async def headers(reader):
    raw = await reader.readuntil(b'\r\n\r\n')
    lines = raw.split(b'\r\n')
    fields = {}
    for line in lines[1:]:
        if b':' in line:
            key, value = line.split(b':', 1)
            fields[key.strip().lower()] = value.strip()
    return lines[0], fields, raw


async def body(reader, fields, write, *, response=False, no_body=False, decode_chunks=False):
    if no_body:
        return
    if b'chunked' in fields.get(b'transfer-encoding', b'').lower():
        while True:
            line = await reader.readline()
            if not line:
                raise ConnectionError('incomplete chunk header')
            size = int(line.split(b';', 1)[0], 16)
            if not decode_chunks:
                await write(line)
            if not size:
                while True:
                    trailer = await reader.readline()
                    if not trailer:
                        raise ConnectionError('incomplete chunk trailer')
                    if not decode_chunks:
                        await write(trailer)
                    if trailer == b'\r\n':
                        return
            left = size if decode_chunks else size + 2
            while left:
                data = await reader.read(min(65536, left))
                if not data:
                    raise ConnectionError('incomplete chunk body')
                left -= len(data); await write(data)
            if decode_chunks and await reader.readexactly(2) != b'\r\n':
                raise ConnectionError('invalid chunk delimiter')
    elif b'content-length' in fields:
        left = int(fields[b'content-length'])
        while left:
            data = await reader.read(min(65536, left))
            if not data:
                raise ConnectionError('incomplete content body')
            left -= len(data); await write(data)
    elif response:
        while data := await reader.read(65536):
            await write(data)


def connection_header(raw, value):
    lines = raw.split(b'\r\n')
    return b'\r\n'.join([lines[0], *(line for line in lines[1:] if line and
        not line.lower().startswith(b'connection:')), b'Connection: ' + value, b'', b''])


def is_sse(status, fields):
    return status.split()[1] == b'200' and fields.get(b'content-type', b'').startswith(b'text/event-stream')


class Events:
    """Retain only the unfinished SSE event, never an entire HTTP chunk."""
    def __init__(self):
        self.pending = bytearray()
        self.in_line = self.after_cr = False

    def feed(self, data):
        end = 0
        for i, byte in enumerate(data, len(self.pending)):
            if byte == 10 and self.after_cr:  # optional LF, even across reads
                if end == i:
                    end += 1
            elif byte in (10, 13):
                if not self.in_line:
                    end = i + 1
                self.in_line = False
            else:
                self.in_line = True
            self.after_cr = byte == 13
        self.pending.extend(data)
        if end:
            complete = self.pending[:end]
            del self.pending[:end]
            return complete


def birth(pid):
    try:
        return (Path('/proc/sys/kernel/random/boot_id').read_text().strip() + ':' +
                Path(f'/proc/{pid}/stat').read_text().rsplit(')', 1)[1].split()[19])
    except (OSError, IndexError):
        return ''


_UNKNOWN_OLD_LISTENER = object()


class Route:
    def __init__(self, name, spec):
        self.name, self.spec = name, dict(spec)
        self.ready = asyncio.Event(); self.ready.set()
        self.state = 'active'; self.active = 0; self.held = 0
        self.last_identity = None; self.excluded_identity = None
        self.recovery_started = None
        self.suspended_socket = None
        self.queue = asyncio.Lock()  # asyncio.Lock's FIFO acquisition order
        self.retired = asyncio.Event()

    def update(self, spec):
        self.spec = dict(spec)

    @property
    def group(self):
        return self.spec.get('group', self.name)

    def accept_identity(self, pid, address):
        # Prefer comparable PIDs; missing a PID cannot prove replacement.
        old = self.excluded_identity
        if old is _UNKNOWN_OLD_LISTENER:
            return None
        if old is not None:
            if pid and not isinstance(old, tuple):
                if old == pid:
                    return None
            elif not address or not self.suspended_socket or address == self.suspended_socket:
                return None
        self.last_identity = pid or address
        return self.last_identity

    async def probe(self):
        writer = None
        try:
            async with asyncio.timeout(1):
                address = self.socket_identity()
                if self.spec.get('health_socket', self.spec['upstream']) != self.spec['upstream']:
                    # A separate health endpoint can remain live after the data
                    # listener stops. Do not restart its recovery clock forever.
                    _, data = await asyncio.open_unix_connection(self.spec['upstream'])
                    await close(data)
                reader, writer = await asyncio.open_unix_connection(self.spec.get('health_socket', self.spec['upstream']))
                if self.spec.get('protocol') == 'control' and not self.spec.get('health_socket'):
                    # This socket speaks records, not HTTP. A successful connect
                    # and changed listener inode establish transport readiness.
                    return self.accept_identity(None, address)
                path = self.spec.get('health_path', '/health')
                writer.write(f'GET {path} HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n'.encode())
                await writer.drain()
                first, fields, _ = await headers(reader)
                chunks = []
                async def append(data): chunks.append(data)
                await body(reader, fields, append, response=True, decode_chunks=True)
                if first.split()[1] != b'200':
                    return None
                payload = json.loads(b''.join(chunks))
                if not isinstance(payload, dict):
                    return None
                return self.accept_identity(payload.get('pid'), address)
        except (OSError, ValueError, TimeoutError, asyncio.IncompleteReadError):
            return None
        finally:
            await close(writer)

    def socket_identity(self):
        try:
            info = Path(self.spec['upstream']).stat()
        except OSError:
            return None
        return (info.st_dev, info.st_ino) if stat.S_ISSOCK(info.st_mode) else None

    async def suspend(self):
        if self.state == 'suspended':
            return
        self.suspended_socket = self.socket_identity()
        old_identity = await self.probe()
        self.excluded_identity = old_identity if old_identity is not None else _UNKNOWN_OLD_LISTENER
        self.recovery_started = None
        self.state = 'suspended'; self.ready.clear()

    async def resume(self):
        self.excluded_identity = None
        self.recovering(resume=True)
        if await self.probe() is not None:
            self.state = 'active'
            self.recovery_started = None
            self.ready.set()

    def recovering(self, *, resume=False):
        # Only explicit resume ends a planned drain while data is still live.
        if self.state == 'active' or (resume and self.state == 'suspended'):
            self.state = 'recovering'; self.ready.clear()
            self.recovery_started = time.monotonic()

    async def wait_ready(self, *, connect=False):
        # Count the full FIFO, not just its head. Neither a queued client
        # nor an admitted upload consumes an extra recovery budget.
        self.held += 1
        try:
            async with self.queue:
                while not self.retired.is_set():
                    if not self.ready.is_set():
                        if (self.recovery_started is not None and
                                time.monotonic() - self.recovery_started >= self.spec.get('hold_timeout', 30)):
                            raise TimeoutError('upstream_recovery_timeout')
                        await asyncio.sleep(.025)
                        continue
                    if not connect:
                        return
                    try:
                        return await asyncio.open_unix_connection(self.spec['upstream'])
                    except (ConnectionRefusedError, FileNotFoundError):
                        self.recovering()
                raise ConnectionAbortedError('route retired')
        finally:
            self.held -= 1

    async def connect(self):
        return await self.wait_ready(connect=True)

    async def monitor(self):
        while True:
            if not self.ready.is_set():
                if self.excluded_identity is _UNKNOWN_OLD_LISTENER and self.suspended_socket is not None:
                    current_socket = self.socket_identity()
                    if current_socket is not None and current_socket != self.suspended_socket:
                        self.excluded_identity = None
                        self.recovery_started = time.monotonic()
                identity = await self.probe()
                if identity is not None:
                    self.state = 'active'; self.excluded_identity = None
                    self.recovery_started = None; self.ready.set()
                elif self.recovery_started is None:
                    # Start recovery clock after the old endpoint stops, not
                    # while an old large request/review is still draining.
                    try:
                        Path(self.spec['upstream']).stat()
                        reader, writer = await asyncio.open_unix_connection(self.spec['upstream'])
                        await close(writer)
                    except (FileNotFoundError, ConnectionRefusedError):
                        # Health failure alone is not evidence of a stopped
                        # listener. The data socket has now independently
                        # confirmed that the old endpoint is gone.
                        if self.excluded_identity is _UNKNOWN_OLD_LISTENER:
                            self.excluded_identity = None
                        self.recovery_started = time.monotonic()
                    except OSError:
                        pass
            await asyncio.sleep(.1)


class Router:
    def __init__(self, config_path):
        self.path = Path(config_path); self.routes = {}; self.servers = {}; self.monitors = {}
        self.config = {}
        self.stop = asyncio.Event(); self.tasks = set(); self.mtime = None

    def spawn(self, coro):
        task = asyncio.create_task(coro); self.tasks.add(task)
        def done(task):
            self.tasks.discard(task)
            if not task.cancelled(): task.exception()
        task.add_done_callback(done)
        return task

    async def reload(self):
        config = json.loads(self.path.read_text())
        specs = config['routes']
        if any(spec.get('protocol') == 'management' for spec in specs.values()) and not config.get('admin_token_file'):
            raise ValueError('Router management listeners require admin_token_file')
        # Index the previous generation by endpoint, not by its display name.
        # A port of zero allocates a distinct socket per named listener.
        def endpoint(name, spec):
            listen = spec['listen']
            if isinstance(listen, str):
                return listen
            return (*listen, name if listen[1] == 0 else None)

        owners = {endpoint(name, r.spec): name for name, r in self.routes.items()}
        if len({endpoint(name, spec) for name, spec in specs.items()}) != len(specs):
            raise ValueError('duplicate router listener')
        routes, servers, monitors = {}, {}, {}
        for name, spec in specs.items():
            key = endpoint(name, spec)
            old = owners.get(key)
            if old is None:
                continue
            route = self.routes[old]
            if route.spec.get('protocol', '') != spec.get('protocol', ''):
                continue
            del owners[key]
            route.name = name
            route.update(spec)
            routes[name], servers[name] = route, self.servers[old]
            if old in self.monitors:
                monitors[name] = self.monitors[old]
        for old in owners.values():
            self.routes[old].retired.set()
            self.servers[old].close()
            if old in self.monitors:
                self.monitors[old].cancel()
        self.routes, self.servers, self.monitors = routes, servers, monitors
        for name, spec in specs.items():
            if name in self.routes:
                continue
            route = Route(name, spec); self.routes[name] = route
            async def accept(reader, writer, route=route):
                try:
                    if route.spec.get('protocol') == 'control':
                        await self.control(route, reader, writer)
                    else:
                        await self.http(route, reader, writer)
                except (OSError, ConnectionError, ValueError, asyncio.IncompleteReadError, asyncio.LimitOverrunError):
                    pass
                finally:
                    await close(writer)
            def connected(reader, writer, accept=accept): self.spawn(accept(reader, writer))
            listen = spec['listen']
            if isinstance(listen, str):
                path = Path(listen); path.parent.mkdir(parents=True, exist_ok=True)
                if path.exists():
                    try:
                        _, probe = await asyncio.open_unix_connection(listen)
                    except (FileNotFoundError, ConnectionRefusedError): path.unlink(missing_ok=True)
                    else:
                        await close(probe); raise RuntimeError('active router listener: ' + listen)
                server = await asyncio.start_unix_server(connected, path=listen)
                path.chmod(0o600)
            else:
                server = await asyncio.start_server(connected, host=listen[0], port=listen[1])
            self.servers[name] = server
            if spec.get('protocol') != 'management':
                self.monitors[name] = self.spawn(route.monitor())
        self.config = config; self.mtime = self.path.stat().st_mtime_ns
        pid_file = Path(config.get('pid_file', self.path.with_name('router-pid.json')))
        temp = pid_file.with_suffix('.tmp'); temp.write_text(json.dumps({'pid': os.getpid(), 'birth': birth(os.getpid())}))
        temp.chmod(0o600); temp.replace(pid_file)
        return self.health()

    def health(self):
        return {'ok': True, 'pid': os.getpid(), 'routes': {name: {'state': r.state, 'active': r.active, 'held': r.held,
            'upstream': r.spec['upstream']} for name, r in self.routes.items()
            if r.spec.get('protocol') != 'management'}}

    async def management(self, route, method, path, reader, fields, writer):
        peer = writer.get_extra_info('peername')
        local = isinstance(route.spec['listen'], str) or (peer and is_loopback(peer[0]))
        dedicated = any(r.spec.get('protocol') == 'management' for r in self.routes.values())
        management = route.spec.get('protocol') == 'management'
        if method != b'GET' and not (
            local and (management or not dedicated)
            and authorized(self.config, credential_header({k.decode('latin1'): v.decode('latin1') for k, v in fields.items()}, 'admin') or '')
        ):
            await self.management_response(writer, 403, {'error': 'router_admin_credential_required'}, close=True)
            return False
        size = int(fields.get(b'content-length', b'0'))
        if not 0 <= size <= 65536 or b'transfer-encoding' in fields:
            await self.management_response(writer, 413, {'error': 'router_invalid_control_body'}, close=True)
            return False
        payload = json.loads(await reader.readexactly(size) if size else b'{}')
        status = 200
        if path == '/_router/health' and method == b'GET':
            result = self.health()
        elif path == '/_router/reload' and method == b'POST':
            result = await self.reload()
        elif path in {'/_router/suspend', '/_router/resume'} and method == b'POST':
            for route in self.routes.values():
                if route.spec.get('protocol') != 'management' and route.group == payload.get('group'):
                    if path.endswith('/suspend'): await route.suspend()
                    else:
                        await route.resume()
            result = self.health()
        else:
            status = 404; result = {'error': 'unknown_router_operation'}
        await self.management_response(writer, status, result)
        return True

    @staticmethod
    async def management_response(writer, status, result, *, close=False):
        data = json.dumps(result).encode()
        connection = 'Connection: close\r\n' if close else ''
        writer.write(f'HTTP/1.1 {status} Response\r\nContent-Type: application/json\r\n'
                     f'{connection}Content-Length: {len(data)}\r\n\r\n'.encode() + data)
        await writer.drain()

    async def http(self, route, reader, writer):
        while not reader.at_eof():
            try:
                first, fields, raw = await headers(reader)
            except asyncio.IncompleteReadError:
                return
            method, path, version = first.split(b' ', 2)
            if route.retired.is_set():
                await self.management_response(writer, 503, {'error': 'route_unavailable'}, close=True)
                return
            if path.startswith(b'/_router/'):
                if not await self.management(route, method, path.decode().split('?')[0], reader, fields, writer):
                    return
                continue
            if route.spec.get('protocol') == 'management':
                await self.management_response(writer, 404, {'error': 'unknown_router_operation'}, close=True)
                return
            keep_alive = version == b'HTTP/1.1' and fields.get(b'connection', b'').lower() != b'close'
            upstream = None; sent_response = False; request_complete = False; counted = False
            # Small JSON mutations with a semantic request_key can be replayed.
            # Large/multipart bodies are streamed with backpressure, not copied.
            replay_body = None
            if int(fields.get(b'content-length', b'0')) <= 1024 * 1024 and b'application/json' in fields.get(b'content-type', b'') and b'transfer-encoding' not in fields:
                replay_body = await reader.readexactly(int(fields.get(b'content-length', b'0')))
                request_complete = True
            safe = method in {b'GET', b'HEAD', b'OPTIONS'}
            if replay_body:
                try:
                    key = json.loads(replay_body).get('request_key')
                    safe = safe or (isinstance(key, (str, float, int)) and bool(key))
                except (ValueError, AttributeError): pass
            # A method alone cannot recreate a streamed body.
            if replay_body is None and (b'transfer-encoding' in fields or int(fields.get(b'content-length', 0))):
                safe = False
            retry_until = None
            loop = asyncio.get_running_loop()
            while True:
                try:
                    # Successful probes do not reset a request's retry budget.
                    # Limit admission only; an admitted request may take longer.
                    if retry_until is not None and loop.time() >= retry_until:
                        raise TimeoutError('upstream_recovery_timeout')
                    async with asyncio.timeout_at(retry_until):
                        up_reader, upstream = await route.connect()
                    route.active += 1; counted = True
                    async def send(data): upstream.write(data); await upstream.drain()
                    await send(connection_header(raw, b'close'))
                    if fields.get(b'expect', b'').lower() == b'100-continue':
                        writer.write(b'HTTP/1.1 100 Continue\r\n\r\n'); await writer.drain()
                    if replay_body is not None: await send(replay_body)
                    elif not request_complete:
                        await body(reader, fields, send); request_complete = True
                    response, response_fields, response_raw = await headers(up_reader)
                    while response.split()[1].startswith(b'1'):
                        response, response_fields, response_raw = await headers(up_reader)
                    if safe and method != b'HEAD' and is_sse(response, response_fields):
                        sent_response = True
                        route.active -= 1; counted = False
                        replay = connection_header(raw, b'close') + (replay_body or b'')
                        tasks = [
                            asyncio.create_task(self.sse(route, writer, up_reader, upstream, replay, response_fields)),
                            asyncio.create_task(reader.read(1)),
                            asyncio.create_task(route.retired.wait()),
                        ]
                        try:
                            done, _ = await asyncio.wait(tasks, return_when=asyncio.FIRST_COMPLETED)
                            for task in done:
                                task.result()
                        finally:
                            for task in tasks:
                                task.cancel()
                            await asyncio.gather(*tasks, return_exceptions=True)
                        return
                    writer.write(connection_header(response_raw, b'keep-alive' if keep_alive else b'close')); await writer.drain()
                    sent_response = True
                    async def downstream(data): writer.write(data); await writer.drain()
                    no_body = method == b'HEAD' or response.split()[1] in {b'204', b'304'}
                    await body(up_reader, response_fields, downstream, response=True, no_body=no_body)
                    if b'content-length' not in response_fields and b'transfer-encoding' not in response_fields and not no_body:
                        keep_alive = False
                    break
                except TimeoutError:
                    if not sent_response:
                        data = b'{"error":"upstream_recovery_timeout"}'
                        writer.write(b'HTTP/1.1 504 Gateway Timeout\r\nContent-Type: application/json\r\nConnection: close\r\nContent-Length: ' + str(len(data)).encode() + b'\r\n\r\n' + data)
                        await writer.drain()
                    return
                except (OSError, ConnectionError, asyncio.IncompleteReadError):
                    if sent_response or not safe or not request_complete:
                        raise
                    if retry_until is None:
                        retry_until = loop.time() + route.spec.get('hold_timeout', 30)
                    route.recovering()
                finally:
                    if upstream is not None:
                        if counted:route.active -= 1; counted = False
                        await close(upstream); upstream = None
            if not keep_alive:
                return

    async def sse(self, route, writer, reader, upstream, request_raw, fields):
        writer.write(b'HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nCache-Control: no-cache\r\nTransfer-Encoding: chunked\r\n\r\n')
        await writer.drain()
        async def chunk(data):
            if writer.is_closing():
                raise ConnectionResetError('downstream closed')
            writer.write(f'{len(data):x}\r\n'.encode() + data + b'\r\n'); await writer.drain()

        async def reconnect():
            nonlocal reader, upstream, fields
            delay = .025
            while True:
                route.recovering()
                await asyncio.sleep(delay)
                delay = min(1, delay * 2)
                try:
                    reader, upstream = await route.connect()
                    upstream.write(request_raw)
                    await upstream.drain()
                    response, fields, _ = await headers(reader)
                    while response.split()[1].startswith(b'1'):
                        response, fields, _ = await headers(reader)
                    return is_sse(response, fields)
                except (OSError, asyncio.IncompleteReadError):
                    # Admission timeout or transport EOF before headers is
                    # transient for an already established subscription.
                    await close(upstream)
                    upstream = None

        async def forward(data):
            if complete := events.feed(data):
                await chunk(complete)

        try:
            while True:
                events = Events()
                try:
                    await body(reader, fields, forward, response=True, decode_chunks=True)
                except (OSError, asyncio.IncompleteReadError):
                    if writer.is_closing():
                        return
                if writer.is_closing():
                    return
                await close(upstream); upstream = None
                # Do not finish a partial old event with our heartbeat.
                del events
                connect = asyncio.create_task(reconnect())
                try:
                    while not connect.done():
                        await chunk(b': upstream-reloading\n\n')
                        await asyncio.wait((connect,), timeout=.25)
                    if not connect.result():
                        break
                finally:
                    connect.cancel()
                    await asyncio.gather(connect, return_exceptions=True)
            writer.write(b'0\r\n\r\n')
            await writer.drain()
        except (OSError, asyncio.IncompleteReadError):
            pass
        finally:
            await close(upstream)

    async def control(self, route, reader, writer):
        # Capture before waiting; a reused PID is rejected by backend birth check.
        pid, uid, gid = struct.unpack('3i', writer.get_extra_info('socket').getsockopt(socket.SOL_SOCKET, socket.SO_PEERCRED, 12))
        peer = {'pid': pid, 'uid': uid, 'gid': gid, 'birth': birth(pid)}
        if uid != os.geteuid():
            return
        upstream = None
        try:
            up_reader, upstream = await route.connect()
            route.active += 1
            upstream.write(json.dumps({'_cortex_router_peer': peer}).encode() + b'\n'); await upstream.drain()
            async def copy(source, destination):
                while data := await source.read(65536): destination.write(data); await destination.drain()
            upload = asyncio.create_task(copy(reader, upstream))
            try:
                await copy(up_reader, writer)
            finally:
                upload.cancel(); await asyncio.gather(upload, return_exceptions=True)
        finally:
            if upstream: route.active -= 1
            await close(upstream)

    async def run(self):
        await self.reload()
        loop = asyncio.get_running_loop()
        for sig in (signal.SIGTERM, signal.SIGINT): loop.add_signal_handler(sig, self.stop.set)
        loop.add_signal_handler(signal.SIGHUP, lambda: self.spawn(self.reload()))
        try:
            while not self.stop.is_set():
                if self.path.stat().st_mtime_ns != self.mtime: await self.reload()
                try: await asyncio.wait_for(self.stop.wait(), .5)
                except TimeoutError: pass
        finally:
            for server in self.servers.values(): server.close()
            for task in self.tasks: task.cancel()
            await asyncio.gather(*self.tasks, return_exceptions=True)


def main():
    import argparse
    parser = argparse.ArgumentParser(); parser.add_argument('--config', required=True)
    from azimuthd.tools.process.native_runtime import runtime_path
    config = parser.parse_args().config
    native = runtime_path("router")
    if native:
        os.execv(native, [native, "router", "--config", config])
    asyncio.run(Router(config).run())


if __name__ == '__main__': main()
