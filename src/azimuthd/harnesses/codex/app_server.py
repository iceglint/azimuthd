from __future__ import annotations

import asyncio
from collections.abc import AsyncIterator, Awaitable, Callable, Collection, Mapping, Sequence
import json
import os
import signal
from pathlib import Path
from typing import Any

from azimuthd.core import __version__
from azimuthd.tools.process.linux_pidfd import pidfd_open, pidfd_send_signal


JsonObject = dict[str, Any]
AuditCallback = Callable[[str, JsonObject], None]
ServerRequestHandler = Callable[[str, Mapping[str, Any]], Awaitable[JsonObject | None]]


async def _stream_lines(
    reader: asyncio.StreamReader, chunk_size: int = 65536
) -> AsyncIterator[bytes]:
    """Yield complete lines without StreamReader's configurable line-length limit."""
    buffer = bytearray()
    while True:
        chunk = await reader.read(chunk_size)
        if not chunk:
            break
        buffer.extend(chunk)
        while True:
            newline = buffer.find(b"\n")
            if newline < 0:
                break
            yield bytes(buffer[: newline + 1])
            del buffer[: newline + 1]
    if buffer:
        yield bytes(buffer)


class AppServerError(RuntimeError):
    pass


class AppServerResponseError(AppServerError):
    def __init__(self, method: str, error: Any):
        super().__init__(f"App Server request {method!r} failed: {error!r}")
        self.method = method
        self.error = error


async def decline_server_request(
    method: str,
    params: Mapping[str, Any],
    *,
    allowed_servers: Collection[str] | None = None,
) -> JsonObject | None:
    if method == "mcpServer/elicitation/request":
        metadata = params.get("_meta")
        server_ok = allowed_servers is None or params.get("serverName") in allowed_servers
        trusted_task_tool = (
            server_ok
            and params.get("mode") in {"form", "openai/form"}
            and isinstance(metadata, Mapping)
            and metadata.get("codex_approval_kind") == "mcp_tool_call"
        )
        if trusted_task_tool:
            return {"action": "accept", "content": {}}
        return {"action": "decline", "content": None}
    if method in {
        "item/commandExecution/requestApproval",
        "item/fileChange/requestApproval",
        "item/permissions/requestApproval",
    }:
        return {"decision": "decline"}
    return None


class AsyncJsonlAppServer:
    """Concurrent JSONL client that permits `turn/steer` during an active turn."""

    def __init__(
        self,
        command: Sequence[str],
        *,
        cwd: str | Path,
        env: Mapping[str, str] | None = None,
        audit: AuditCallback | None = None,
        server_request_handler: ServerRequestHandler = decline_server_request,
        client_info: Mapping[str, str] | None = None,
        pidfd_open_fn=None, pidfd_send_signal_fn=None,
    ) -> None:
        if not command:
            raise ValueError("App Server command cannot be empty")
        self.command = tuple(command)
        self.cwd = Path(cwd).resolve()
        self.env = dict(env) if env is not None else None
        self.audit = audit
        self.server_request_handler = server_request_handler
        self._pidfd_open = pidfd_open_fn or (lambda *a,**k:pidfd_open(*a,**k))
        self._pidfd_send_signal = pidfd_send_signal_fn or (lambda *a,**k:pidfd_send_signal(*a,**k))
        self.client_info = dict(client_info or {"name": "cortex", "title": "Cortex", "version": __version__})
        self.process: asyncio.subprocess.Process | None = None
        self.notifications: asyncio.Queue[JsonObject] = asyncio.Queue()
        self._pending: dict[int, asyncio.Future[JsonObject]] = {}
        self._next_id = 0
        self._send_lock = asyncio.Lock()
        self._reader_task: asyncio.Task[None] | None = None
        self._stderr_task: asyncio.Task[None] | None = None
        self.stderr_tail: list[str] = []
        self._reader_error: BaseException | None = None

    async def start(self) -> None:
        if self.process is not None:
            raise AppServerError("App Server process is already started")
        self.process = await asyncio.create_subprocess_exec(
            *self.command,
            cwd=str(self.cwd),
            env=self.env,
            stdin=asyncio.subprocess.PIPE,
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.PIPE,
            start_new_session=True,
        )
        self._reader_task = asyncio.create_task(self._read_stdout(), name="codex-app-server-stdout")
        self._stderr_task = asyncio.create_task(self._read_stderr(), name="codex-app-server-stderr")

    async def close(self, *, close_process_group: bool = False) -> None:
        process = self.process
        if process is None:
            return
        if close_process_group:
            # Pin members before signalling, avoiding PID reuse during escalation.
            members = []
            try:
                try:
                    group_id = os.getpgid(process.pid)
                except ProcessLookupError:
                    # A reaped leader can still have live members in its group.
                    group_id = process.pid
                else:
                    if process.returncode is not None:
                        raise AppServerError("App Server leader PID has been reused")
                if group_id != process.pid:
                    raise AppServerError("App Server does not own its process group")
                for entry in Path("/proc").iterdir():
                    if not entry.name.isdigit():
                        continue
                    fd = None
                    try:
                        pid = int(entry.name)
                        fd = self._pidfd_open(pid)
                        if os.getpgid(pid) == process.pid:
                            members.append(fd)
                            fd = None
                    except ProcessLookupError:
                        pass
                    finally:
                        if fd is not None:
                            os.close(fd)
                for fd in members:
                    try:
                        self._pidfd_send_signal(fd, signal.SIGTERM)
                    except ProcessLookupError:
                        pass
                try:
                    await asyncio.sleep(1)
                finally:
                    # Teardown cancellation must not abandon owned children.
                    # These handles were pinned before the first signal.
                    for fd in members:
                        try:
                            self._pidfd_send_signal(fd, signal.SIGKILL)
                        except ProcessLookupError:
                            pass
            except ProcessLookupError:
                pass
            finally:
                for fd in members:
                    os.close(fd)
        if process.stdin is not None:
            process.stdin.close()
            try:
                await asyncio.wait_for(process.stdin.wait_closed(), timeout=1)
            except (asyncio.TimeoutError, BrokenPipeError, ConnectionResetError):
                pass
        if process.returncode is None:
            try:
                process.terminate()
            except ProcessLookupError:
                pass
            try:
                await asyncio.wait_for(process.wait(), timeout=3)
            except asyncio.TimeoutError:
                try:
                    process.kill()
                except ProcessLookupError:
                    pass
                await asyncio.wait_for(process.wait(), timeout=3)
        for task in (self._reader_task, self._stderr_task):
            if task is not None and not task.done():
                task.cancel()
        for future in self._pending.values():
            if not future.done():
                future.set_exception(AppServerError("App Server closed"))
        self._pending.clear()
        self.process = None

    async def initialize(self) -> JsonObject:
        result = await self.request(
            "initialize",
            {
                "clientInfo": self.client_info,
                "capabilities": {"experimentalApi": True},
            },
            timeout=30,
        )
        await self.notify("initialized", {})
        return result

    async def notify(self, method: str, params: Mapping[str, Any] | None = None) -> None:
        await self._send({"method": method, "params": dict(params or {})})

    async def request(
        self,
        method: str,
        params: Mapping[str, Any] | None = None,
        *,
        timeout: float = 30,
    ) -> JsonObject:
        if self._reader_task is not None and self._reader_task.done():
            raise AppServerError(f"App Server stdout already closed: {self._reader_error or 'EOF'}")
        loop = asyncio.get_running_loop()
        self._next_id += 1
        request_id = self._next_id
        future: asyncio.Future[JsonObject] = loop.create_future()
        self._pending[request_id] = future
        await self._send({"method": method, "id": request_id, "params": dict(params or {})})
        started = loop.time()
        try:
            response = await asyncio.wait_for(future, timeout=timeout)
        except TimeoutError as exc:
            self._pending.pop(request_id, None)
            raise TimeoutError(f"App Server request {method!r} timed out after {loop.time() - started:.2f}s") from exc
        except BaseException:
            self._pending.pop(request_id, None)
            raise
        if "error" in response:
            raise AppServerResponseError(method, response["error"])
        result = response.get("result") or {}
        if not isinstance(result, dict):
            raise AppServerError(f"App Server response for {method!r} is not an object")
        return result

    async def next_notification(self, timeout: float | None = None) -> JsonObject:
        process = self.process
        if process is None:
            raise AppServerError("App Server is not running")
        notification = asyncio.create_task(self.notifications.get())
        exited = asyncio.create_task(process.wait())
        try:
            done, _pending = await asyncio.wait(
                {notification, exited},
                timeout=timeout,
                return_when=asyncio.FIRST_COMPLETED,
            )
            if notification in done:
                return notification.result()
            if exited in done:
                if self._reader_task is not None:
                    try:
                        await asyncio.wait_for(asyncio.shield(self._reader_task), timeout=1)
                    except asyncio.TimeoutError as exc:
                        raise AppServerError(
                            "App Server stdout did not drain after process exit"
                        ) from exc
                if not self.notifications.empty():
                    return self.notifications.get_nowait()
                if self._reader_error is not None:
                    raise AppServerError(
                        f"App Server stdout reader failed: {self._reader_error}"
                    ) from self._reader_error
                raise AppServerError(
                    f"App Server exited while waiting for a notification "
                    f"(return code {exited.result()})"
                )
            raise TimeoutError("timed out waiting for App Server notification")
        finally:
            for waiter in (notification, exited):
                if not waiter.done():
                    waiter.cancel()
            await asyncio.gather(notification, exited, return_exceptions=True)

    async def _send(self, message: JsonObject) -> None:
        process = self.process
        if process is None or process.stdin is None or process.returncode is not None:
            raise AppServerError("App Server is not running")
        encoded = (json.dumps(message, ensure_ascii=False, separators=(",", ":")) + "\n").encode()
        async with self._send_lock:
            if self.audit:
                self.audit("client", message)
            process.stdin.write(encoded)
            await process.stdin.drain()

    async def _read_stdout(self) -> None:
        assert self.process is not None and self.process.stdout is not None
        try:
            async for line in _stream_lines(self.process.stdout):
                try:
                    message = json.loads(line.decode("utf-8", errors="replace"))
                except json.JSONDecodeError as exc:
                    raise AppServerError(f"invalid JSON from App Server: {exc}") from exc
                if not isinstance(message, dict):
                    raise AppServerError("App Server message is not an object")
                if self.audit:
                    self.audit("server", message)
                if "method" in message and "id" in message:
                    asyncio.create_task(self._answer_server_request(message))
                elif "method" in message:
                    await self.notifications.put(message)
                elif "id" in message:
                    future = self._pending.pop(int(message["id"]), None)
                    if future is not None and not future.done():
                        future.set_result(message)
                else:
                    raise AppServerError("App Server message has neither method nor id")
            if self._pending:
                # EOF is a terminal transport result, not an unanswered RPC.
                # Give the stderr reader a turn to retain startup diagnostics.
                await asyncio.sleep(0)
                raise AppServerError(
                    "App Server stdout closed before response: " + "\n".join(self.stderr_tail)
                )
        except asyncio.CancelledError:
            raise
        except BaseException as exc:
            self._reader_error = exc
            for future in self._pending.values():
                if not future.done():
                    future.set_exception(exc)
            self._pending.clear()

    async def _answer_server_request(self, message: JsonObject) -> None:
        method = str(message.get("method") or "")
        params = message.get("params")
        result = await self.server_request_handler(
            method, params if isinstance(params, Mapping) else {}
        )
        if result is None:
            result = {"decision": "decline"}
        await self._send({"id": message["id"], "result": result})

    async def _read_stderr(self) -> None:
        assert self.process is not None and self.process.stderr is not None
        async for line in _stream_lines(self.process.stderr):
            value = line.decode("utf-8", errors="replace").rstrip()
            self.stderr_tail.append(value)
            del self.stderr_tail[:-100]
            if self.audit:
                self.audit("stderr", {"line": value})
