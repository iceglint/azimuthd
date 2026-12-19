"""Local, lifecycle-bound Responses stream relay for custom Codex providers."""
from __future__ import annotations

import asyncio
import json
import logging
import re
import secrets
import time
from urllib.parse import urlsplit

from contextlib import AsyncExitStack

import httpx

from azimuthd.harnesses.common.loopback_http import HTTPError, LoopbackHTTP, forwarded

log = logging.getLogger(__name__)


def _blank(value):
    return isinstance(value, str) and not value.replace('\u200b', '').replace('\ufeff', '').strip()


def _safe_id(value):
    return value if isinstance(value, str) and re.fullmatch(r'[A-Za-z0-9_.-]{1,160}', value) else ''


class StreamState:
    """Classify events without inspecting or retaining user-facing content."""
    def __init__(self):
        self.added = set()
        self.semantic = False
        self.suspicious = False
        self.last_shape = None

    def observe(self, frame):
        lines = [line[5:].lstrip() for line in frame.splitlines() if line.startswith(b'data:')]
        if not lines:
            return False
        try:
            event = json.loads(b'\n'.join(lines))
        except (ValueError, UnicodeDecodeError):
            return False
        if not isinstance(event, dict):
            return False
        kind = event.get('type', '')
        if not isinstance(kind, str):
            return False
        item = event.get('item') if isinstance(event.get('item'), dict) else {}
        item_id = event.get('item_id') or item.get('id')
        text = event.get('delta')
        has_text = isinstance(text, str)
        if not has_text:
            content = item.get('content') or []
            text_parts = [part['text'] for part in content
                          if isinstance(part, dict) and isinstance(part.get('text'), str)] if isinstance(content, list) else []
            has_text = bool(text_parts)
            text = ''.join(text_parts)
        zero_width = '\u200b' in text
        prefix = next((value for value in ('msg_ft_', 'item_', 'rs_')
                       if str(item_id or '').startswith(value)), '')
        self.last_shape = {'type': _safe_id(kind), 'item_prefix': prefix,
                           'blank': _blank(text), 'zero_width': zero_width}
        if kind == 'response.output_item.added' and item_id:
            self.added.add(item_id)
        progress = False
        if kind in {'response.completed', 'response.failed', 'response.incomplete', 'error'}:
            progress = True
        elif isinstance(event.get('delta'), str) and _blank(event['delta']):
            if not self.semantic and (zero_width or prefix == 'msg_ft_'):
                self.suspicious = True
        elif 'reasoning' in kind or item.get('type') in {'reasoning', 'function_call', 'custom_tool_call'}:
            progress = True
        elif 'function_call' in kind or 'custom_tool_call' in kind:
            progress = True
        elif kind == 'response.output_text.delta':
            delta = event.get('delta')
            if isinstance(delta, str) and not _blank(delta):
                progress = True
        if not self.semantic and has_text and _blank(text) and (zero_width or prefix == 'msg_ft_'):
            self.suspicious = True
        self.semantic |= progress
        return progress


class StreamGuard:
    def __init__(self, upstream, options, *, direct=False, on_pre_header_timeout=None):
        self.upstream = upstream.rstrip('/')
        self.options = options
        self.direct = direct
        self.on_pre_header_timeout = on_pre_header_timeout
        self.token = secrets.token_urlsafe(24)
        self.runner = None
        self.client = None

    async def start(self):
        timeout = float(self.options.get('pre_header_timeout_s', 180))
        self.client = httpx.AsyncClient(trust_env=not self.direct,
            timeout=httpx.Timeout(None, connect=min(timeout, 30)), follow_redirects=False)
        self.runner = LoopbackHTTP(self._handle)
        try:
            port = await self.runner.start()
        except BaseException:
            await self.close()
            raise
        return f'http://127.0.0.1:{port}/{self.token}'

    async def close(self):
        try:
            if self.runner:
                await self.runner.close()
        finally:
            if self.client:
                await self.client.aclose()

    async def _handle(self, request):
        prefix = '/' + self.token
        if not (request.path == prefix or request.path.startswith(prefix + '/')):
            raise HTTPError(404)
        url = self.upstream + request.target[len(prefix):]
        headers = forwarded(request.headers)
        timeout = float(self.options.get('pre_header_timeout_s', 180))
        started = time.monotonic()
        async with AsyncExitStack() as stack:
            try:
                async with asyncio.timeout(timeout):
                    upstream = await stack.enter_async_context(self.client.stream(
                        request.method, url, headers=headers,
                        content=request.body() if request.has_body else None))
            except (TimeoutError, httpx.HTTPError) as exc:
                log.warning('stream guard reason=pre_header host=%s elapsed=%.2fs event=none error=%s',
                            urlsplit(self.upstream).hostname, time.monotonic() - started, type(exc).__name__)
                if isinstance(exc, (TimeoutError, httpx.TimeoutException)) and self.on_pre_header_timeout:
                    try:
                        await self.on_pre_header_timeout()
                    except Exception:
                        log.exception('stream guard could not report pre-header timeout')
                raise HTTPError(504) from None
            response_headers = forwarded(upstream.headers.multi_items())
            is_sse = (request.path.endswith('/responses') and upstream.status_code == 200 and
                      upstream.headers.get('Content-Type', '').lower().startswith('text/event-stream'))
            try:
                if not is_sse:
                    await request.respond(upstream.status_code, response_headers)
                    async for chunk in upstream.aiter_raw():
                        await request.write(chunk)
                    return
                response_headers = [(k, v) for k, v in response_headers
                                    if k.lower() not in ('content-length', 'content-encoding')]
                await self._stream(request, upstream, response_headers)
            except httpx.HTTPError:
                raise HTTPError(502) from None

    async def _stream(self, request, upstream, headers):
        chunks = upstream.aiter_bytes()
        state = StreamState()
        pending = bytearray()
        held = []
        last_progress = time.monotonic()
        suspicious_at = None
        sent_headers = False
        fast_timeout = float(self.options.get('fake_keepalive_stall_timeout_s', 30))
        idle_timeout = float(self.options.get('idle_no_progress_timeout_s', 150))
        buffer_suspicious = self.options.get('buffer_suspicious_preamble', True)
        started = time.monotonic()
        observed_suspicious = False
        request_id = _safe_id(upstream.headers.get('x-oneapi-request-id', ''))
        try:
            while True:
                deadline = last_progress + idle_timeout
                if suspicious_at is not None and not state.semantic:
                    deadline = min(deadline, suspicious_at + fast_timeout)
                try:
                    async with asyncio.timeout(max(0, deadline - time.monotonic())):
                        chunk = await anext(chunks, b'')
                except TimeoutError:
                    reason = 'fake_keepalive' if suspicious_at is not None and not state.semantic else 'idle_no_progress'
                    log.warning('stream guard reason=%s request_id=%s elapsed=%.2fs event=%s',
                        reason, request_id, time.monotonic() - started, state.last_shape)
                    if sent_headers:
                        raise HTTPError(504) from None
                    raise HTTPError(504)
                if not chunk:
                    break
                pending.extend(chunk)
                while b'\n\n' in pending or b'\r\n\r\n' in pending:
                    lf = pending.find(b'\n\n')
                    crlf = pending.find(b'\r\n\r\n')
                    ends = [(pos, length) for pos, length in ((lf, 2), (crlf, 4)) if pos >= 0]
                    pos, length = min(ends)
                    frame = bytes(pending[:pos + length])
                    del pending[:pos + length]
                    was_semantic = state.semantic
                    progress = state.observe(frame)
                    if state.last_shape and not observed_suspicious and (
                            state.last_shape['zero_width'] or state.last_shape['item_prefix'] == 'msg_ft_'):
                        log.warning('stream guard reason=observed request_id=%s elapsed=%.2fs event=%s',
                            request_id, time.monotonic() - started, state.last_shape)
                        observed_suspicious = True
                    if progress:
                        last_progress = time.monotonic()
                    if state.suspicious and suspicious_at is None and not state.semantic:
                        suspicious_at = time.monotonic()
                    if buffer_suspicious and state.suspicious and not was_semantic and not state.semantic:
                        held.append(frame)
                        continue
                    if not sent_headers:
                        await request.respond(upstream.status_code, headers)
                        sent_headers = True
                    if held:
                        for buffered in held:
                            await request.write(buffered)
                        held.clear()
                    await request.write(frame)
            if held and not state.semantic:
                raise HTTPError(504)
            if not sent_headers:
                await request.respond(upstream.status_code, headers)
            for frame in held:
                await request.write(frame)
            if pending:
                await request.write(pending)
        except (ConnectionError, asyncio.CancelledError):
            raise
