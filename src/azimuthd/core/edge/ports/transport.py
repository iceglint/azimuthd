"""Shared asynchronous calls and durable transport error classification."""
import asyncio
import inspect as python_inspect
import sqlite3
import httpx
from azimuthd.core.edge.ports.contracts import CortexError
from azimuthd.core.edge.ports.media_errors import FileError, PlatformRejected

PREWRITE_ERRORS = (httpx.ConnectTimeout, httpx.ConnectError, httpx.PoolTimeout)
PREWRITE_ERROR_CODES = frozenset(kind.__name__ for kind in PREWRITE_ERRORS)

async def invoke(function, *args, **kwargs):
    if python_inspect.iscoroutinefunction(function):
        return await function(*args, **kwargs)
    result = await asyncio.to_thread(function, *args, **kwargs)
    return await result if python_inspect.isawaitable(result) else result


def error(exc, *, writing=False):
    if isinstance(exc,FileError):
        return CortexError(exc.code,category='delivery',retryable=exc.status>=500,
            uncertain=writing and not isinstance(exc,PlatformRejected) and exc.status>=500)
    if isinstance(exc, (CortexError, sqlite3.OperationalError)):
        return exc
    if isinstance(exc, (FileNotFoundError, IsADirectoryError)):
        return CortexError('source_missing', str(exc), category='source')
    if isinstance(exc, httpx.HTTPStatusError):
        code = exc.response.status_code
        retry = code == 429 or code >= 500
        return CortexError('platform_http_' + str(code), category='delivery', retryable=retry,
                           uncertain=writing and code >= 500,
                           retry_after=float(exc.response.headers.get('retry-after', 1)))
    if isinstance(exc, PREWRITE_ERRORS):
        return CortexError(type(exc).__name__, str(exc), category='delivery', retryable=True)
    if isinstance(exc, (httpx.RequestError, TimeoutError, OSError)):
        return CortexError(type(exc).__name__, str(exc), category='delivery', retryable=True, uncertain=writing)
    # QQClient's canonical sender already distinguishes definite refusal and
    # unknown response. Preserve that evidence instead of turning both into OK.
    outcome = getattr(exc, 'outcome', None)
    if outcome in {'unknown', 'rejected', 'failed'}:
        return CortexError(type(exc).__name__, str(exc), category='delivery',
                           retryable=outcome == 'unknown', uncertain=outcome == 'unknown')
    return CortexError(type(exc).__name__, str(exc), category='delivery', retryable=True, uncertain=writing)


def failure_diagnostics(exc):
    chain,context,seen=[],{},set()
    while exc is not None and id(exc) not in seen:
        seen.add(id(exc));chain.append(type(exc).__name__)
        context.update(getattr(exc,'delivery_context',{}))
        exc=exc.__cause__ or (None if exc.__suppress_context__ else exc.__context__)
    return {**context,'exception_chain':chain}


class ProviderTransform:
    async def prepare_parts(self,target,parts,*,session,force_markdown_images=False):
        return await self.presentation_prepare(session,parts,force_markdown_images=force_markdown_images)
