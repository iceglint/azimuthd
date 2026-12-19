"""Lightweight client protocol for private control, with no Store dependency."""
from __future__ import annotations

import asyncio
import json
import logging

from azimuthd.tools.process.process import boot_process_birth as process_birth

from azimuthd.core.edge.ports.contracts import CortexError


log = logging.getLogger(__name__)


class ControlProtocolError(ValueError):
    """A complete response frame that violates the control protocol."""


class ControlStoreBusy(ConnectionError):
    """The authenticated control endpoint could not obtain a SQLite write lock."""


async def close_writer(writer):
    """A dead peer must not make cancellation wait for its buffered output."""
    writer.close()
    try:
        await asyncio.wait_for(writer.wait_closed(), .2)
    except (OSError, TimeoutError):
        writer.transport.abort()


async def register(path,session_id,task_id,*,timeout=35):
    payload={'session_id':session_id,'task_id':task_id}
    result=await _retry_request(path,payload,timeout=timeout,label='registration')
    if not all(isinstance(result.get(k),str) and result[k] for k in ('task_token','api_base_url')):
        raise CortexError('control_registration_protocol','registration response missing task_token or api_base_url',
                          category='control',uncertain=False)
    return result


async def _retry_request(path,payload,*,timeout,label):
    last_failure=None
    reported=set()
    # Keep the pre-existing control deadline (the router can hold for 30s);
    # retries share it, rather than adding a new 35-second wait per attempt.
    delay=.25
    try:
        async with asyncio.timeout(timeout):
            while True:
                try:
                    result=await _request_once(path,payload)
                except (ConnectionError,FileNotFoundError) as exc:
                    if type(exc) not in reported:
                        log.warning('Control %s reconnecting: %s: %s',label,type(exc).__name__,exc)
                        reported.add(type(exc))
                    last_failure=exc
                else:
                    return result
                await asyncio.sleep(delay)
                delay=min(delay*2,2.)
    except TimeoutError as exc:
        detail=f'{type(last_failure).__name__}: {last_failure}' if last_failure else 'no response before deadline'
        raise CortexError(f'control_{label}_unavailable',detail,category='control',
                          retryable=True,uncertain=False) from exc
    except ControlProtocolError as exc:
        raise CortexError(f'control_{label}_protocol',str(exc),category='control',
                          uncertain=False) from exc


async def request(path,payload,*,timeout=35):
    if payload.get('operation')=='extend_lease':
        return await _retry_request(path,payload,timeout=timeout,label='extend_lease')
    # Activity uses snapshot recovery, not replay of individual events.
    async with asyncio.timeout(timeout):
        return await _request_once(path,payload)


async def _request_once(path,payload):
    writer=None
    try:
        reader,writer=await asyncio.open_unix_connection(str(path))
        writer.write((json.dumps(payload)+'\n').encode()); await writer.drain()
        try:
            frame=await reader.readline()
        except ValueError as exc:
            raise ControlProtocolError('control response exceeds stream framing limit') from exc
        if not frame.endswith(b'\n'):
            raise ConnectionError('control peer closed before a complete response frame')
        try:
            result=json.loads(frame)
        except (ValueError,RecursionError) as exc:
            raise ControlProtocolError(f'invalid control JSON: {exc}') from exc
        if not isinstance(result,dict) or not isinstance(result.get('ok'),bool):
            raise ControlProtocolError('control response must be an object with a boolean ok field')
        if not result['ok']:
            error=result.get('error','registration_failed')
            if result.get('code')=='control_store_busy':
                raise ControlStoreBusy(f'control_store_busy: {error}')
            if result.get('code')=='control_store_failed':
                raise CortexError('control_store_failed',error,category='control',uncertain=False)
            raise PermissionError(error)
        return result
    finally:
        if writer is not None:
            await close_writer(writer)
