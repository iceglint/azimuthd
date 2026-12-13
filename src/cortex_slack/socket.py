"""Slack Socket Mode wire, preserving the deployed partial-frame/TLS fixes."""
import asyncio,errno,json,logging,select,socket,ssl,threading,time
from queue import Empty
from slack_sdk.socket_mode.builtin import SocketModeClient as _BuiltinSocketModeClient
from slack_sdk.socket_mode.builtin.connection import Connection as _BuiltinConnection,ConnectionState
from slack_sdk.socket_mode.response import SocketModeResponse
log=logging.getLogger('cortex_slack')
DEFAULT_SOCKET_BUFFER_SIZE=65536

class _ResilientSocket:
    """Serialize non-blocking TLS/socket I/O and prevent partial-frame EOF emission."""

    _POLL_SLICE = 0.05

    def __init__(self, sock, timeout: float = 3.0):
        self._sock = sock
        self._timeout = float(timeout) if timeout and timeout > 0 else 3.0
        self._io_lock = threading.Lock()
        self._closing = False
        self._closed = False
        self._state = None
        self.runner_tid = None
        self._batch_reads = 0
        if hasattr(sock, 'setblocking'):
            try:
                sock.setblocking(False)
            except OSError:
                pass

    @property
    def closed(self) -> bool:
        return self._closed

    def bind_state(self, state: ConnectionState, runner_tid: int | None = None) -> None:
        self._state = state
        self.runner_tid = runner_tid

    def start_frame_batch(self) -> None:
        self._batch_reads = 0

    def mark_closing(self) -> None:
        self._closing = True
        state = self._state
        if state is not None:
            state.terminated = True

    def _terminate(self) -> None:
        self._closing = True
        self._closed = True
        state = self._state
        if state is not None:
            state.terminated = True
        with self._io_lock:
            try:
                self._sock.close()
            except OSError:
                pass

    def _wait_io(self, event_read: bool, remaining: float) -> None:
        wait = min(remaining, self._POLL_SLICE)
        if wait <= 0 or self._closing or self._closed:
            return
        try:
            fd = self._sock.fileno()
        except Exception:
            fd = -1
        if not isinstance(fd, int) or fd < 0:
            time.sleep(min(wait, 0.005))
            return
        try:
            poller = select.poll()
            poller.register(fd, select.POLLIN if event_read else select.POLLOUT)
            poller.poll(max(1, int(wait * 1000)))
        except (OSError, ValueError):
            pass

    def recv(self, size: int) -> bytes:
        if size <= 0:
            return b''
        deadline = time.monotonic() + self._timeout
        while True:
            if self._closing or self._closed:
                self._terminate()
                raise socket.timeout('socket closed')
            want_read = True
            try:
                with self._io_lock:
                    chunk = b'' if (self._closing or self._closed) else self._sock.recv(size)
            except ssl.SSLZeroReturnError:
                self._terminate()
                raise socket.timeout('TLS EOF')
            except ssl.SSLWantReadError:
                want_read = True
            except ssl.SSLWantWriteError:
                want_read = False
            except BlockingIOError:
                want_read = True
            except socket.timeout:
                if self._batch_reads > 0:
                    self._terminate()
                raise
            except OSError as exc:
                if exc.errno in (errno.EAGAIN, errno.EWOULDBLOCK, errno.EINTR):
                    want_read = True
                elif exc.errno in (errno.EBADF, errno.ENOTSOCK):
                    self._terminate()
                    raise socket.timeout('socket closed')
                else:
                    raise
            else:
                if not chunk:
                    self._terminate()
                    raise socket.timeout('socket EOF')
                self._batch_reads += 1
                return chunk
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                if self._batch_reads > 0:
                    self._terminate()
                    raise socket.timeout('incomplete frame timeout')
                raise socket.timeout('timed out')
            self._wait_io(want_read, remaining)

    def send(self, data: bytes) -> int:
        total = len(data)
        if total == 0:
            return 0
        sent_total = 0
        deadline = time.monotonic() + self._timeout
        while sent_total < total:
            if self._closing or self._closed:
                raise ssl.SSLZeroReturnError(errno.EBADF, 'socket closed')
            want_read = False
            try:
                with self._io_lock:
                    if self._closing or self._closed:
                        raise ssl.SSLZeroReturnError(errno.EBADF, 'socket closed')
                    buf = data if sent_total == 0 else data[sent_total:]
                    sent = self._sock.send(buf)
            except ssl.SSLZeroReturnError:
                self._terminate()
                raise
            except ssl.SSLWantWriteError:
                want_read = False
            except ssl.SSLWantReadError:
                want_read = True
            except BlockingIOError:
                want_read = False
            except OSError as exc:
                if exc.errno in (errno.EAGAIN, errno.EWOULDBLOCK, errno.EINTR):
                    want_read = False
                elif exc.errno in (errno.EBADF, errno.ENOTSOCK):
                    self._terminate()
                    raise ssl.SSLZeroReturnError(errno.EBADF, 'socket closed') from exc
                else:
                    raise
            else:
                if sent <= 0:
                    self._terminate()
                    raise ssl.SSLZeroReturnError(errno.EBADF, 'socket EOF during send')
                sent_total += sent
                continue
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                raise socket.timeout('send timed out')
            self._wait_io(want_read, remaining)
        return sent_total

    def close(self) -> None:
        self._terminate()

    def __getattr__(self, name: str):
        return getattr(self._sock, name)


class _ResilientConnection(_BuiltinConnection):
    def connect(self) -> None:
        super().connect()
        if self.sock is not None and not isinstance(self.sock, _ResilientSocket):
            self.sock = _ResilientSocket(self.sock, self.receive_timeout)

    def is_active(self) -> bool:
        sock = self.sock
        if isinstance(sock, _ResilientSocket) and threading.get_ident() == sock.runner_tid:
            sock.start_frame_batch()
        return super().is_active()

    def disconnect(self) -> None:
        sock = self.sock
        if isinstance(sock, _ResilientSocket):
            sock.mark_closing()
        super().disconnect()

    def run_until_completion(self, state: ConnectionState) -> None:
        sock = self.sock
        if isinstance(sock, _ResilientSocket):
            sock.bind_state(state, threading.get_ident())
        try:
            super().run_until_completion(state)
        finally:
            if isinstance(self.sock, _ResilientSocket) and self.sock.closed:
                self.disconnect()


class SocketModeClient(_BuiltinSocketModeClient):
    """Built-in Socket Mode client hardened against non-blocking TLS EAGAIN and partial-frame EOF."""

    def __init__(self, app_token: str, *args, **kwargs):
        if len(args) < 8 and 'receive_buffer_size' not in kwargs:
            kwargs['receive_buffer_size'] = DEFAULT_SOCKET_BUFFER_SIZE
        super().__init__(app_token, *args, **kwargs)

    def connect(self) -> None:
        if self.closed:
            return
        old_session = self.current_session
        old_state = self.current_session_state
        if self.wss_uri is None:
            self.wss_uri = self.issue_new_wss_url()
        current_session = _ResilientConnection(
            url=self.wss_uri,
            logger=self.logger,
            ping_interval=self.ping_interval,
            trace_enabled=self.trace_enabled,
            all_message_trace_enabled=self.all_message_trace_enabled,
            ping_pong_trace_enabled=self.ping_pong_trace_enabled,
            receive_buffer_size=self.receive_buffer_size,
            proxy=self.proxy,
            proxy_headers=self.proxy_headers,
            on_message_listener=self._on_message,
            on_error_listener=self._on_error,
            on_close_listener=self._on_close,
            ssl_context=self.web_client.ssl,
        )
        current_session.connect()
        if old_state is not None:
            old_state.terminated = True
        if old_session is not None:
            old_session.close()
        if self.closed:
            current_session.close()
            return
        self.current_session = current_session
        self.current_session_state = ConnectionState()
        self.auto_reconnect_enabled = self.default_auto_reconnect_enabled
        if not self.current_app_monitor_started:
            self.current_app_monitor_started = True
            self.current_app_monitor.start()
        self.logger.info(f"A new session has been established (session id: {self.session_id()})")

    def enqueue_message(self, message: str) -> None:
        if self.closed:
            return
        super().enqueue_message(message)

    def process_message(self) -> None:
        if self.closed:
            return
        try:
            raw_message = self.message_queue.get(timeout=0.2)
        except Empty:
            return
        if self.closed or raw_message is None:
            return
        message = {}
        if raw_message.startswith('{'):
            message = json.loads(raw_message)
        if message.get('type') == 'disconnect':
            if not self.closed:
                self.connect_to_new_endpoint(force=True)
        else:
            self.message_workers.submit(self.run_message_listeners, message, raw_message)


def update_slash(payload):
    if payload.get('command') != '/update':
        return None
    team, channel, actor, trigger, text = (payload.get(k) for k in
        ('team_id', 'channel_id', 'user_id', 'trigger_id', 'text'))
    if not all(isinstance(v, str) and v for v in (team, channel, actor, trigger)) or not isinstance(text, str):
        return None
    # Only retain routing identity and command text, never Slack's token or
    # response_url. The trigger gives retries a stable operation identity.
    return {'event_id': 'update-slash:' + trigger, 'team_id': team, 'update_slash': True,
            'event': {'type': 'app_mention', 'channel': channel, 'user': actor,
                      'ts': 'update-slash:' + trigger, 'text': '/update ' + text}}


def event_receiver(loop, admit, interactive):
    """Acknowledge each envelope after admission finishes, without blocking SDK workers."""
    async def admit_and_ack(client, req, payload, started):
        event = payload.get('event', {})
        identity = (payload.get('event_id'), req.envelope_id,
                    event.get('channel'), event.get('ts'))
        try:
            await admit(payload)
        except Exception:
            log.exception('Event admission failed; ACK withheld event_id=%s envelope_id=%s '
                          'channel=%s message_ts=%s', *identity)
            return
        try:
            await asyncio.to_thread(client.send_socket_mode_response,
                                    SocketModeResponse(envelope_id=req.envelope_id))
        except Exception:
            log.exception('Event ACK send failed after admission event_id=%s envelope_id=%s '
                          'channel=%s message_ts=%s', *identity)
            return
        elapsed = time.monotonic() - started
        if elapsed >= 2:
            log.warning('Event admission completed and ACK sent after %.3fs event_id=%s '
                        'envelope_id=%s channel=%s message_ts=%s', elapsed, *identity)

    def receive(client, req):
        if req.type == 'interactive':
            interactive.handle(client, req)
            return
        payload = (req.payload if req.type == 'events_api' else
                   update_slash(req.payload) if req.type == 'slash_commands' else None)
        if payload is None:
            client.send_socket_mode_response(SocketModeResponse(envelope_id=req.envelope_id))
            return
        work = admit_and_ack(client, req, payload, time.monotonic())
        try:
            return asyncio.run_coroutine_threadsafe(work, loop)
        except Exception:
            work.close()
            log.exception('Event admission scheduling failed; ACK withheld event_id=%s envelope_id=%s',
                          req.payload.get('event_id'), req.envelope_id)
    return receive

