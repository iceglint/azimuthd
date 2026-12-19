"""Latest-state SSE consumer; reconnect starts with a snapshot, not replay."""
import asyncio
import json
import logging

import httpx
from azimuthd.core.edge.ports.retry_observer import RetryObserver as _ReconnectFailures, DEFAULT_RETRY_GRACE_SECONDS, RETRY_INITIAL_SECONDS, retryable_transport as _retryable


log = logging.getLogger(__name__)
# One existing read-timeout window (two server keepalive periods) lets the
# local stream reconnect during a rolling deploy. See cortex/operations.md.
DEFAULT_RECONNECT_GRACE_SECONDS = DEFAULT_RETRY_GRACE_SECONDS
RETRY_MAX_SECONDS = 15


async def _payloads(response, stop):
    # Preserve compatibility with streams emitted before Unicode separators
    # were escaped by sse_event. Keep parsing separate from sink application.
    buffer = []
    async for line in response.aiter_lines():
        if stop.is_set():
            return
        if line.startswith('data: '):
            raw = line[6:]
            try:
                payload = json.loads(raw)
            except json.JSONDecodeError:
                buffer = [raw]
                continue
            buffer.clear()
            yield payload
        elif buffer:
            buffer.append(line)
            for sep in ('\u2028', '\u2029', '\x85', '\n'):
                try:
                    payload = json.loads(sep.join(buffer))
                except json.JSONDecodeError:
                    continue
                buffer.clear()
                yield payload
                break


async def consume(base_url, sink, stop, *, on_error=None, on_recovered=None,
                  reconnect_grace_seconds=None, credential_config=None):
    grace = DEFAULT_RECONNECT_GRACE_SECONDS if reconnect_grace_seconds is None else reconnect_grace_seconds
    failures = _ReconnectFailures(grace, on_error, on_recovered, stop)
    delay = RETRY_INITIAL_SECONDS
    try:
        async with httpx.AsyncClient(timeout=httpx.Timeout(30, read=30), trust_env=False) as client:
            while not stop.is_set():
                applying = False
                try:
                    from azimuthd.core.edge.http.activity_auth import headers
                    auth = {'headers': headers(credential_config, base_url)} if credential_config is not None else {}
                    async with client.stream('GET', base_url.rstrip('/') + '/v1/activity/stream', **auth) as response:
                        response.raise_for_status()
                        recovered = False
                        async for payload in _payloads(response, stop):
                            if stop.is_set():
                                return
                            applying = True
                            await sink.activity(payload)
                            applying = False
                            delay = RETRY_INITIAL_SECONDS
                            if not recovered:
                                failures.applied()
                                recovered = True
                            if stop.is_set():
                                return
                    if not stop.is_set():
                        failures.failed(httpx.RemoteProtocolError('Activity event stream closed'), retryable=True)
                except asyncio.CancelledError:
                    raise
                except Exception as error:
                    if stop.is_set():
                        return
                    failures.failed(error, retryable=not applying and _retryable(error))
                try:
                    await asyncio.wait_for(stop.wait(), delay)
                except TimeoutError:
                    pass
                delay = min(RETRY_MAX_SECONDS, delay * 2)
    finally:
        failures.close()
