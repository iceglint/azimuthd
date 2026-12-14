"""Private admission socket: worker identity from SO_PEERCRED, never model input."""
from __future__ import annotations

import asyncio
from contextlib import nullcontext
import json
import logging
import os
from pathlib import Path
import socket
import sqlite3
import struct
import time

from ..contracts import CortexError
from ..store import sqlite_busy, turn_lease_ttl, without_busy_wait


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


def process_birth(pid):
    # One shared identity shape across admission, dispatch and worker ownership.
    from .pool import birth
    return birth(pid)



class Control:
    def __init__(self,store,path,*,api_base_url,activity=None,router_pid_file=None):
        self.store,self.path,self.api_base_url=store,Path(path),api_base_url
        self.server=None; self.inode=None
        self.activity=activity
        self.router_pid_file=Path(router_pid_file) if router_pid_file else None
        self.handlers=set()

    async def start(self):
        self.path.parent.mkdir(parents=True,exist_ok=True)
        if self.path.exists():
            with socket.socket(socket.AF_UNIX) as probe:
                probe.settimeout(1)
                try: probe.connect(str(self.path))
                except ConnectionRefusedError: self.path.unlink()
                else: raise RuntimeError('Cortex control socket already active')
        self.server=await asyncio.start_unix_server(self.handle,path=str(self.path),limit=65536)
        self.path.chmod(0o600); self.inode=self.path.stat().st_ino

    async def handle(self,reader,writer):
        self.handlers.add(asyncio.current_task())
        raw={}
        try:
            peer=writer.get_extra_info('socket').getsockopt(socket.SOL_SOCKET,socket.SO_PEERCRED,12)
            pid,uid,gid=struct.unpack('3i',peer)
            # Retain bytes after the first line: router's peer frame and the
            # original request may arrive in one socket read.
            buffer=bytearray()
            async def read_record():
                while b'\n' not in buffer:
                    chunk=await reader.read(65536)
                    if not chunk:raise ConnectionError('incomplete control record')
                    buffer.extend(chunk)
                line,_,rest=buffer.partition(b'\n');buffer[:]=rest
                return bytes(line)
            raw=json.loads(await asyncio.wait_for(read_record(),5))
            forwarded_birth=None
            if '_cortex_router_peer' in raw:
                if self.router_pid_file is None:raise PermissionError('router_peer_not_configured')
                router=json.loads(self.router_pid_file.read_text())
                if uid!=os.geteuid() or pid!=router['pid'] or process_birth(pid)!=router['birth']:
                    raise PermissionError('router_peer_identity_mismatch')
                peer=raw['_cortex_router_peer']
                pid,uid,gid=peer['pid'],peer['uid'],peer['gid'];forwarded_birth=peer['birth']
                raw=json.loads(await asyncio.wait_for(read_record(),5))
            if raw.get('operation') in (None,'extend_lease'):
                # There is no await in _dispatch. Restore the connection's
                # normal timeout before any other Core coroutine can use it.
                # Registration retries at the socket client, not while holding
                # up HTTP, activity and other control traffic on this loop.
                with without_busy_wait(self.store.db):
                    result=self._dispatch(raw,pid,uid,forwarded_birth)
            else:
                result=self._dispatch(raw,pid,uid,forwarded_birth)
        except sqlite3.Error as exc:
            if sqlite_busy(exc):
                result={'ok':False,'code':'control_store_busy','error':str(exc)}
            else:
                result={'ok':False,'code':'control_store_failed','error':str(exc)}
        except Exception as exc:
            result={'ok':False,'error':str(exc)}
        finally:
            try:
                if 'result' in locals():
                    writer.write((json.dumps(result)+'\n').encode())
                    await asyncio.wait_for(writer.drain(),1)
            except (OSError,TimeoutError):pass
            finally:
                await close_writer(writer)
                self.handlers.discard(asyncio.current_task())

    def _dispatch(self,raw,pid,uid,forwarded_birth):
        operation=raw.get('operation')
        if operation not in (None,'activity','extend_lease'):
            raise ValueError('unsupported_control_operation')
        # Registration checks ownership and reuses or issues the lease in one
        # transaction. Activity remains memory-only; it does not take a write lock.
        with self.store.tx() if operation is None else nullcontext():
            row=self.store.db.execute('SELECT * FROM workers WHERE session_id=?',(raw['session_id'],)).fetchone()
            ev=raw.get('event') if operation=='activity' and isinstance(raw.get('event'),dict) else None
            terminal_activity=(operation=='activity' and (
                (ev is not None and ev.get('kind')=='lifecycle' and ev.get('phase') in {'completed','failed','interrupted'})
                or ('snapshot' in raw and isinstance(raw['snapshot'],dict) and not raw['snapshot'].get('turns'))
            ))
            turn_sql=("SELECT * FROM turns WHERE turn_id=? AND session_id=? AND state IN ('running','completed','failed','interrupted')"
                      if terminal_activity else
                      "SELECT * FROM turns WHERE turn_id=? AND session_id=? AND state='running'")
            turn=self.store.db.execute(turn_sql,(raw['task_id'],raw['session_id'])).fetchone()
            if uid!=os.geteuid() or not row or not turn or row['pid']!=pid or row['birth']!=process_birth(pid) or (forwarded_birth is not None and forwarded_birth!=row['birth']) or row['state'] not in {'running','idle'}:
                raise PermissionError('not_current_execution_worker')
            if operation=='activity':
                if self.activity is not None:
                    if raw.get('heartbeat'):
                        return {'ok':True,'needs_snapshot':(raw['session_id'],raw['task_id']) not in self.activity.turns}
                    if 'snapshot' in raw:self.activity.restore(raw['snapshot'],owner=(raw['session_id'],raw['task_id']))
                    else:self.activity.publish(raw['session_id'],raw['task_id'],raw['event'])
                return {'ok':True}
            session=self.store.session(raw['session_id'])
            ttl=turn_lease_ttl(session.config)
            if operation=='extend_lease':
                return {'ok':True,'extended':self.store.extend_lease(raw['task_id'],ttl=ttl)}
            context={'pid':pid,'birth':row['birth'],'public':session.config.get('public',False),
                     'default_target':json.loads(turn['target']) if turn['target'] else None}
            from ..grants import binding as authority_binding
            origin, grant_id, readonly = authority_binding(self.store, session.session_id)
            if origin:
                context['authority_origin'] = origin
            if grant_id:
                context['grant_id'] = grant_id
            if readonly:
                context['authority_readonly'] = True
            from ..managed_actions import make_lease, managed
            if managed(session):
                context['origin_lease'] = make_lease(self.store, session, raw['task_id']).encode()
            # The previous connection may have closed after COMMIT but before
            # its response arrived. The same authenticated owner gets the
            # same unexpired lease, including across message-service restart.
            token=self._registration_token(session.session_id,raw['task_id'],ttl,context)
            return {'ok':True,'task_token':token,'api_base_url':self.api_base_url,
                    **({'turn_origin': context['origin_lease']['turn_origin']} if 'origin_lease' in context else {})}

    def _registration_token(self,session_id,task_id,ttl,context):
        row=self.store.db.execute(
            """SELECT token FROM leases WHERE session_id=? AND task_id=? AND active=1 AND expires>?
               AND json_extract(context,'$.pid')=? AND json_extract(context,'$.birth')=?
               AND json_extract(context,'$.public')=?
               AND json_extract(context,'$.origin_lease') IS json_extract(?,'$.origin_lease')
               ORDER BY expires DESC LIMIT 1""",
            (session_id,task_id,time.time(),context['pid'],context['birth'],bool(context['public']),
             json.dumps(context, ensure_ascii=False, separators=(',', ':')))).fetchone()
        return row['token'] if row else self.store.issue_lease(session_id,task_id,ttl=ttl,context=context)

    async def close(self):
        if self.server:
            self.server.close(); await self.server.wait_closed()
            if self.handlers:await asyncio.gather(*tuple(self.handlers),return_exceptions=True)
            try:
                if self.path.stat().st_ino==self.inode: self.path.unlink()
            except FileNotFoundError: pass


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
