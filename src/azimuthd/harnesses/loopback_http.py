"""Small HTTP/1.1 loopback server for harness relays; h11 owns wire framing."""
import asyncio
from http import HTTPStatus
from urllib.parse import parse_qsl

import h11


HOP_HEADERS = frozenset({'connection', 'keep-alive', 'proxy-authenticate', 'proxy-authorization',
                         'te', 'trailer', 'transfer-encoding', 'upgrade', 'host'})


def forwarded(headers):
    nominated = {name.strip().lower() for key, value in headers if key.lower() == 'connection'
                 for name in value.split(',')}
    return [(key, value) for key, value in headers if key.lower() not in HOP_HEADERS | nominated]


class HTTPError(Exception):
    def __init__(self, status):
        self.status = status


class Exchange:
    def __init__(self, reader, writer):
        self.reader, self.writer = reader, writer
        self.protocol = h11.Connection(h11.SERVER)
        self.started = False
        self.body_done = asyncio.Event()

    async def _next(self):
        while (event := self.protocol.next_event()) is h11.NEED_DATA:
            self.protocol.receive_data(await self.reader.read(65536))
        return event

    async def _send(self, event):
        self.writer.write(self.protocol.send(event))
        await self.writer.drain()

    async def request(self):
        request = await self._next()
        if not isinstance(request, h11.Request):
            return False
        self.method = request.method.decode('ascii')
        self.target = request.target.decode('ascii')
        self.path, _, query = self.target.partition('?')
        self.query = parse_qsl(query, keep_blank_values=True)
        self.headers = [(key.decode('ascii'), value.decode('latin-1')) for key, value in request.headers]
        self.has_body = any(key == 'transfer-encoding' or (key == 'content-length' and int(value))
                            for key, value in self.headers)
        if not self.has_body:
            await self._next()  # EndOfMessage is available without reading the socket.
            self.body_done.set()
        elif self.protocol.they_are_waiting_for_100_continue:
            await self._send(h11.InformationalResponse(status_code=100, headers=[]))
        return True

    async def body(self):
        while not self.body_done.is_set():
            event = await self._next()
            if isinstance(event, h11.EndOfMessage):
                self.body_done.set()
            elif isinstance(event, h11.Data):
                yield bytes(event.data)
            else:
                raise ConnectionError('incomplete loopback request')

    async def disconnected(self):
        await self.body_done.wait()
        # This is a one-exchange connection (Connection: close). Do not
        # dispatch pipelined bytes, but do detect peer closure after upload.
        while await self.reader.read(65536):
            pass

    async def respond(self, status, headers=()):
        reason = HTTPStatus(status).phrase if status in HTTPStatus._value2member_map_ else ''
        self.started = True
        await self._send(h11.Response(status_code=status, reason=reason.encode('ascii'),
            headers=[(k.encode('ascii'), v.encode('latin-1')) for k, v in headers] +
                    [(b'connection', b'close')]))

    async def write(self, chunk):
        if chunk and self.method != 'HEAD':
            await self._send(h11.Data(data=chunk))

    async def finish(self):
        await self._send(h11.EndOfMessage())

    def abort(self):
        self.writer.transport.abort()


class LoopbackHTTP:
    def __init__(self, handle):
        self.handle = handle
        self.tasks = set()
        self.server = None
        self.closing = False

    async def start(self):
        self.server = await asyncio.start_server(self._accept, '127.0.0.1', 0)
        return self.server.sockets[0].getsockname()[1]

    def _accept(self, reader, writer):
        if self.closing:
            writer.close()
            return
        task = asyncio.create_task(self._serve(reader, writer))
        self.tasks.add(task)
        task.add_done_callback(self.tasks.discard)

    async def _serve(self, reader, writer):
        exchange = Exchange(reader, writer)
        tasks = ()
        try:
            if not await exchange.request():
                return
            handler = asyncio.create_task(self.handle(exchange))
            disconnect = asyncio.create_task(exchange.disconnected())
            tasks = handler, disconnect
            await asyncio.wait(tasks, return_when=asyncio.FIRST_COMPLETED)
            if handler.done():
                await handler
                await exchange.finish()
        except HTTPError as exc:
            if not exchange.started:
                await exchange.respond(exc.status, [('content-length', '0')])
                await exchange.finish()
            else:
                exchange.abort()
        except (OSError, h11.ProtocolError, UnicodeError):
            exchange.abort()
        finally:
            writer.close()
            for task in tasks:
                task.cancel()
            if tasks:
                await asyncio.gather(*tasks, return_exceptions=True)

    async def close(self):
        if self.server is not None:
            self.server.close()
            self.closing = True
            running = tuple(self.tasks)
            for task in running:
                task.cancel()
            await asyncio.gather(*running, return_exceptions=True)
            await self.server.wait_closed()
