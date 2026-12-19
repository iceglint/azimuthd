"""Private admission socket: worker identity from SO_PEERCRED, never model input."""
from __future__ import annotations

import asyncio
from contextlib import nullcontext
from dataclasses import replace
import json
import logging
import os
from pathlib import Path
import socket
import sqlite3
import struct
import time
import secrets


from azimuthd.core.edge.ports.contracts import CortexError
from azimuthd.core.runtime.sessions.store import sqlite_busy, turn_lease_ttl, without_busy_wait


log = logging.getLogger(__name__)


from azimuthd.core.edge.ports.control import (
    ControlProtocolError, ControlStoreBusy, close_writer, process_birth, register, request,
)


class Control:
    def __init__(self,store,path,*,api_base_url,activity=None,router_pid_file=None):
        self.store,self.path,self.api_base_url=store,Path(path),api_base_url
        self.server=None; self.inode=None
        self.activity=activity
        self.router_pid_file=Path(router_pid_file) if router_pid_file else None
        self.handlers=set()
        self.workspace_surfaces = None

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
            if raw.get('operation') is None and self.workspace_surfaces:
                session = self.store.session(raw['session_id'])
                result.update(await self.workspace_surfaces.admission(
                    session, result['task_token'], turn_id=raw['task_id']))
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
            from azimuthd.core.authority.task_authority import grant_for
            session = self.store.session(raw['session_id'])
            turn_id = raw['task_id']
            grant = grant_for(self.store, session, turn_id=turn_id)
            ttl = turn_lease_ttl(session.config)
            if operation == 'extend_lease':
                return {'ok': True, 'extended': self.store.extend_lease(turn_id, ttl=ttl, only_unexpired=True)}
            grant = self._refresh_transport(session, turn_id, grant)
            context = {'pid': pid, 'birth': row['birth'],
                       'default_target': json.loads(turn['target']) if turn['target'] else None}
            if grant.managed_origin:
                from azimuthd.core.authority.grants.managed_identity import make_lease
                context['origin_lease'] = make_lease(self.store, session, turn_id).encode()
            token = self._registration_token(session, turn_id, ttl, context, grant)
            bound = self.store.lease(token)['context']
            return {'ok': True, 'task_token': token, 'api_base_url': self.api_base_url,
                    'execution_generation': bound['execution_generation'],
                    **({'turn_origin': grant.managed_origin} if grant.managed_origin else {})}

    def _refresh_transport(self, session, turn_id, signed):
        surfaces = self.workspace_surfaces
        if surfaces is None:
            return signed
        binding = {'session_id': session.session_id, 'task_id': turn_id}
        if surfaces.transport_matches(session, binding, signed):
            return signed

        from azimuthd.core.authority.grant import Audience
        from azimuthd.core.authority.task_authority import context_task
        from azimuthd.core.storage.turn_grants import sign

        live = surfaces.transport_grant(session, binding, signed)
        order = (Audience.PUBLIC, Audience.SEMI_PUBLIC, Audience.PRIVATE)
        # Keep the stricter audience independently of the field/action meet.
        first, other = ((live, signed) if order.index(live.audience) <= order.index(signed.audience)
                        else (signed, live))
        narrowed = first.intersect(other)
        narrowed = replace(narrowed, service_routes=live.service_routes, network=replace(
            narrowed.network, upstream_enforces_public_dns=live.network.upstream_enforces_public_dns))
        task = context_task(self.store, binding)
        sign(self.store, session.session_id, turn_id, task, narrowed)
        self.store.db.execute('UPDATE leases SET active=0 WHERE session_id=? AND task_id=?',
                              (session.session_id, turn_id))
        return narrowed

    def _registration_token(self, session, turn_id, ttl, context, grant):
        from azimuthd.core.authority.task_authority import grant_for
        from azimuthd.core.storage.turn_grants import verify

        sid = session.session_id
        # An interrupted socket response may be retried by the same worker.
        # Verify via the ledger, not a second permission fingerprint.
        current = self.store.db.execute(
            """SELECT token FROM leases WHERE session_id=? AND task_id=? AND active=1 AND expires>?
               ORDER BY expires DESC LIMIT 1""", (sid, turn_id, time.time())).fetchone()
        if current:
            try:
                prior = self.store.lease(current['token'])['context']
                if all(prior.get(key) == context.get(key) for key in ('pid', 'birth', 'origin_lease', 'default_target')):
                    return current['token']
            except PermissionError:
                pass
        self.store.db.execute('UPDATE leases SET active=0 WHERE session_id=? AND task_id=?', (sid, turn_id))

        generation = None
        if grant.network.egress_mode == 'direct' and grant.allows('host_ops') and not grant.managed_origin:
            previous = self.store.db.execute(
                """SELECT * FROM leases WHERE session_id=? AND task_id!=?
                   ORDER BY rowid DESC LIMIT 1""", (sid, turn_id)).fetchone()
            if previous:
                try:
                    binding = verify(self.store, previous)
                    if (all(binding.get(key) == context[key] for key in ('pid', 'birth'))
                            and grant_for(self.store, session, turn_id=previous['task_id']) == grant):
                        prior_generation = binding.get('execution_generation')
                        if isinstance(prior_generation, str) and not prior_generation.startswith('-'):
                            generation = prior_generation
                except PermissionError:
                    pass
        context['execution_generation'] = generation or secrets.token_hex(24)
        return self.store.issue_lease(sid, turn_id, ttl=ttl, context=context)

    async def close(self):
        if self.server:
            self.server.close(); await self.server.wait_closed()
            if self.handlers:await asyncio.gather(*tuple(self.handlers),return_exceptions=True)
            try:
                if self.path.stat().st_ino==self.inode: self.path.unlink()
            except FileNotFoundError: pass
