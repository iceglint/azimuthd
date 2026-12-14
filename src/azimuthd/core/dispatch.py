"""Dispatch only; the independent SessionWorker persists actual task results."""
from __future__ import annotations
from azimuthd.core.paths import setting as deployment_setting
from azimuthd.core.egress import Egress

import asyncio
from dataclasses import asdict
import logging
import time
import json

from .runtime.control import process_birth
from .contracts import Part,Target
from .runtime.pool import WorkerError,WorkerReplyError,BusyWorker
from .runtime.budget import CapacityWait
from .egress.activity_client import RETRY_INITIAL_SECONDS
from .egress.ledger_retry import LedgerWrites, retry_sqlite_write, run_sqlite_tick_loop
from .egress.retry_observer import DEFAULT_RETRY_GRACE_SECONDS
from .store import sqlite_busy, without_busy_wait

import os

log = logging.getLogger(__name__)

INCIDENT_REPAIR_CHANNELS = frozenset(filter(None, deployment_setting('CORTEX_INCIDENT_REPAIR_CHANNELS', '').split(',')))


def is_incident_repair_session(session) -> bool:
    if session is None:
        return False
    cfg = getattr(session, 'config', None) or {}
    from .plugin_registry import call
    if cfg.get('incident_repair') or call(None, 'incident_service_session', cfg, default=False):
        return True
    scope = str(cfg.get('execution_scope') or '')
    if scope.startswith('incident:'):
        return True
    sid = str(getattr(session, 'session_id', '') or '')
    if ':execution:incident%3A' in sid or ':execution:incident:' in sid:
        return True
    target = getattr(session, 'target', None)
    if target is not None and getattr(target, 'channel', None) in INCIDENT_REPAIR_CHANNELS:
        return True
    return False


class Dispatcher:
    def __init__(self,store,pool,*,worker_config=None,factory='azimuthd.core.runner:WorkerHandler',bindings=None):
        self.store,self.pool=store,pool
        self.config={'db_path':store.path,**(worker_config or {})}
        from .live_policy import policy_from_config
        self.live_policy = policy_from_config({**self.config, '_policy_on_demand': True})
        self.factory=factory; self.jobs={}; self.stop=asyncio.Event();self.capacity_due={}
        self.submissions={};self.worker_failures={}
        self.controls={}
        self.bindings=bindings
        self.capacity_wait_since={}
        self.capacity_wait_decisions={}
        self.capacity_wait_checked={}
        self.ledger=LedgerWrites(store)

    async def drain_controls(self,sid):
        from .ingress import Ingress
        try:
            await Ingress(self.store,bindings=self.bindings,components=self.config.get('components')).resume(sid)
        except Exception as exc:
            if not sqlite_busy(exc):
                self.ledger.stage(('incident','ingress-control:'+sid), self.store.incident,
                    'ingress-control:'+sid, {'code':type(exc).__name__,'detail':str(exc)})
            self.capacity_due[sid]=time.monotonic()+2
        else:
            self.ledger.stage(('resolved','ingress-control:'+sid), self.store.resolved,
                'ingress-control:'+sid, {'functional_check':'control_drain','result':'passed'})
        self.ledger.flush(defer_busy=True)

    def alive(self,session_id):
        row=self.store.db.execute('SELECT * FROM workers WHERE session_id=?',(session_id,)).fetchone()
        return bool(row and row['state'] not in {'lost','closed','retired'} and row['birth']==process_birth(row['pid']))

    async def _acquire_worker(self,session,*,attach_only=False):
        """A failed session handshake leaves other sessions dispatchable."""
        sid=session.session_id
        try:
            options = {'attach_only': True} if attach_only else {}
            client=await self.pool.acquire(session,factory=self.factory,config=self.config,**options)
            hello = await client.refresh() if hasattr(client,'refresh') else None
        except CapacityWait:
            raise  # Resource admission retains its existing wait/skip semantics.
        except Exception as exc:
            if sqlite_busy(exc):
                raise  # Ledger contention is not a broken worker handshake.
            self._record_worker_acquire_failure(sid,exc)
            return None, None
        if self.worker_failures.pop(sid,None) is not None:
            self.ledger.stage(('resolved','worker-acquire:'+sid), self.store.resolved, 'worker-acquire:'+sid,{'functional_check':'worker_handshake','result':'passed'})
        return client, hello

    def _record_worker_acquire_failure(self,sid,exc):
        attempts=self.worker_failures.get(sid,(0,0))[0]+1
        delay=min(30,2**min(attempts-1,5))
        self.worker_failures[sid]=(attempts,time.monotonic()+delay)
        error={'code':'worker_acquire_failed','detail':str(exc),'error_type':type(exc).__name__}
        if isinstance(exc,WorkerError):error['cause']=exc.error.get('code')
        self.ledger.stage(('incident','worker-acquire:'+sid), self.store.incident, 'worker-acquire:'+sid,error)

    def _wait_for_capacity(self,sid,exc):
        self._record_capacity_wait(sid,getattr(exc,'decision',None))
        self.capacity_due[sid]=time.monotonic()+1

    def _record_capacity_wait(self,sid,decision=None):
        # CapacityWait is an explicit, retryable admission decision, not a failed
        # request. Age alone cannot distinguish legitimate demand from a fault.
        # Keep the latest decision in the existing heartbeat instead of emitting
        # an incident every minute while the same input remains safely queued.
        self.capacity_wait_since.setdefault(sid,time.monotonic())
        self.capacity_wait_decisions[sid]=dict(decision or {})
        self.capacity_wait_checked[sid]=time.time()

    def admission_waits(self):
        """Current bounded-by-queue diagnostics; no second event/history store."""
        now=time.monotonic()
        waits=[]
        for sid,since in self.capacity_wait_since.items():
            items=[row[0] for row in self.store.db.execute(
                "SELECT item_id FROM inbox WHERE session_id=? AND turn_id IS NULL "
                "AND state IN ('queued','staged') AND control IS NULL ORDER BY created,rowid",(sid,))]
            if items:
                waits.append({'session_id':sid,'item_ids':items,'state':'waiting',
                    'wait_seconds':round(max(0.0,now-since),1),
                    'checked_at':self.capacity_wait_checked[sid],
                    'decision':self.capacity_wait_decisions[sid]})
        return waits

    def _clear_capacity_wait(self,sid):
        removed=self.capacity_wait_since.pop(sid,None)
        self.capacity_wait_decisions.pop(sid,None)
        self.capacity_wait_checked.pop(sid,None)
        if removed is None:
            return
        # Compatibility: an old dispatcher may have published this incident.
        # Resolve it only after all observed waits have actually drained.
        if not self.capacity_wait_since:
            self.ledger.stage('admission:capacity_wait', self.store.resolved, 'admission:capacity_wait',{'functional_check':'execution_admission','result':'passed'})

    async def _record_dead_worker_turn(self, session, turn_id, target=None, fallback_detail=''):
        from .resources import format_bytes_human, notify_parent_c2c_event, should_post_session_notice

        cur = self.store.db.execute('SELECT state FROM turns WHERE turn_id=?', (turn_id,)).fetchone()
        if not cur or cur['state'] != 'running':
            client = getattr(self.pool, 'clients', {}).pop(session.session_id, None)
            if client is not None:
                try:
                    await client.detach()
                except Exception:
                    pass
            return False

        diag = {}
        if hasattr(self.pool, 'inspect_and_cleanup_lost'):
            try:
                diag = await self.pool.inspect_and_cleanup_lost(session.session_id) or {}
            except Exception:
                diag = {}
        peak_bytes = diag.get('peak_bytes')
        swap_peak_bytes = diag.get('swap_peak_bytes')
        limit_bytes = diag.get('limit_bytes')
        unit_result = diag.get('unit_result')
        if diag.get('oom_killed'):
            peak_str = format_bytes_human(peak_bytes)
            limit_str = format_bytes_human(limit_bytes)
            detail = (
                f'Cortex 会话宿主因内存超限被内核终止（session_oom_killed，峰值 {peak_str} / 上限 {limit_str}）；'
                f'已消费副作用未自动重放。'
            )
            error = {
                'code': 'session_oom_killed',
                'detail': detail,
                'uncertain': True,
                'unit_result': unit_result or 'oom-kill',
                'peak_bytes': peak_bytes,
                'swap_peak_bytes': swap_peak_bytes,
                'limit_bytes': limit_bytes,
            }
        else:
            detail = fallback_detail or 'Execution owner exited; consumed effects are not automatically replayed.'
            error = {'code': 'worker_lost', 'detail': detail, 'uncertain': True}
            for k in ('unit_result', 'exec_main_status', 'peak_bytes', 'limit_bytes'):
                if diag.get(k) is not None:
                    error[k] = diag[k]

        failed = self.store.fail_turn(turn_id, error, unknown=True)
        if not failed:
            return False
        self.ledger.stage('turn:' + turn_id, self.store.incident, 'turn:' + turn_id, error)
        self.ledger.flush(defer_busy=True)
        effective_target = target or session.target
        from .notices import Notice, notice_projection, project_notice
        notice_text = (
            f'⚠️ {error["detail"]}'
            if error['code'] == 'session_oom_killed'
            else '⚠️ Cortex 执行域异常中断（worker_lost）：当前轮未完成且未自动重放。'
        )
        project_notice(self.store, Notice('worker_lost', error['code'], turn_id, effective_target,
                                         {'incident': 'turn:' + turn_id}), source_session=session.session_id,
                       key='worker-lost:' + turn_id, summary=notice_text,
                       projection=notice_projection(session, target=effective_target, policy=self.live_policy,
                                                    default='user_summary' if should_post_session_notice(session)
                                                    else 'local_only'))
        parent_summary = (
            f'🚨 [Cortex 子线程异常终止] 子线程 `{session.session_id}` 在轮次 `{turn_id}` 发生 `{error["code"]}` 已中断：'
            f'{error["detail"]}\n'
            f'请核查该子线程状态；若因内存额度不足导致，可先执行 '
            f'`azimuthctl memory request 6g --session {session.session_id} --reason "主线程恢复提额"` 再向其重派或接管任务。'
        )
        notify_parent_c2c_event(
            self.store,
            session,
            turn_id=turn_id,
            event_kind='child_' + error['code'],
            request_key='parent-worker-lost:' + turn_id,
            text=parent_summary,
        )
        return True

    def _settle_unowned_turn(self, session, turn_id, *, reply=None):
        from .resources import should_post_session_notice

        prestart = reply is not None and reply.get('code') == 'turn_start_failed'
        error = {
            'code': 'turn_start_failed' if prestart else ('worker_run_failed' if reply else 'worker_run_unsettled'),
            'detail': (reply or {}).get('detail') or 'Worker is idle without a terminal Core turn result.',
            'uncertain': not prestart,
        }
        if reply and not prestart:
            error['cause'] = reply.get('code')

        def settle():
            # LedgerWrites commits the turn, incident and user notice together;
            # a late reply cannot replace a worker result already in Core.
            if not self.store.fail_turn(turn_id, error, unknown=error['uncertain']):
                return
            self.store.incident('turn:' + turn_id, error)
            from .notices import Notice, notice_projection, project_notice
            row = self.store.db.execute('SELECT target FROM turns WHERE turn_id=?', (turn_id,)).fetchone()
            target = Target(**json.loads(row['target'])) if row['target'] else session.target
            message = (
                '⚠️ Cortex 本轮在模型启动前失败，未自动重试。'
                if prestart else '⚠️ Cortex 本轮未能确认执行结果，未自动重放。'
            )
            project_notice(self.store, Notice('worker_lost', error['code'], turn_id, target,
                                             {'incident': 'turn:' + turn_id}), source_session=session.session_id,
                           key='turn-error:' + turn_id, summary=message,
                           projection=notice_projection(session, target=target, policy=self.live_policy,
                                                        default='user_summary' if should_post_session_notice(session)
                                                        else 'local_only'))
            log.warning('Settling turn %s for %s: %s (%s)', turn_id, session.session_id, error['code'], error['detail'])

        self.ledger.stage(('run-settlement', turn_id), settle)

    async def start(self,session,box,submitted=None):
        submitted = submitted if submitted is not None else asyncio.Event()
        write_started = asyncio.Event()
        sid = session.session_id
        try:
            payload = {'box': asdict(box)}
            refresh = getattr(self.bindings, 'refresh_turn_policy', None)
            if refresh is not None:
                session = refresh(session)
            routes = getattr(self.bindings, 'routes', None)
            if routes is not None:
                # C2C and timers can queue directly on an existing session without
                # refreshing its binding. Resolve the latest policy at dispatch.
                from .context_rebuild.control import with_surface_route
                payload['context_policy'] = routes.context_policy(
                    session.target.platform, session.target.channel)
                session = with_surface_route(session, payload['context_policy'])
            await self.pool.run(session,payload,factory=self.factory,config=self.config,
                                submitted=submitted,write_started=write_started)
        except (Exception, asyncio.CancelledError) as exc:
            if not (write_started.is_set() or submitted.is_set()):
                # A taken Inbox box is not proof of submission. Under SQLite
                # contention keep the proven-safe rollback pending until commit.
                self.ledger.stage(('defer-unsubmitted',box.turn_id),self.store.defer_unsubmitted,box.turn_id)
                if isinstance(exc,CapacityWait):
                    self._wait_for_capacity(sid,exc)
                elif not isinstance(exc,(BusyWorker,asyncio.CancelledError)) and not sqlite_busy(exc):
                    self._record_worker_acquire_failure(sid,exc)
                self.ledger.flush(defer_busy=True)
            elif isinstance(exc,WorkerReplyError) and exc.error.get('code') != 'worker_busy':
                # The accepted run has exited, not merely lost its connection.
                self._settle_unowned_turn(session, box.turn_id, reply=exc.error)
                self.ledger.flush(defer_busy=True)
            elif not isinstance(exc,asyncio.CancelledError) and not self.alive(sid):
                # A write may have reached the worker even if drain() failed.
                await self._record_dead_worker_turn(session, box.turn_id, box.items[0].target if (box.items and box.items[0].target) else session.target, str(exc))
            elif not isinstance(exc,asyncio.CancelledError):
                # Ambiguous send/read failure (or rejection due to another
                # active run): wait for the owner's hello, never infer replay.
                log.warning('Run RPC for turn %s needs owner reconciliation: %s: %s', box.turn_id, type(exc).__name__, exc)
            if isinstance(exc,asyncio.CancelledError):
                raise
        finally:
            submitted.set()

    def _pending_sessions(self):
        """Read only the active Inbox slice, ordered by the sparse created index."""
        sessions, oldest = set(), {}
        for sid, state, control, created in self.store.db.execute(
            "SELECT session_id,state,control IS NOT NULL,created FROM inbox "
            "WHERE turn_id IS NULL AND state IN ('preparing','queued','staged') ORDER BY created"
        ):
            oldest.setdefault(sid, created)
            if state != 'preparing' or control:
                sessions.add(sid)
        return sessions, oldest

    async def tick(self):
        self.ledger.flush()
        if self.stop.is_set():return
        from .events.settlement import drain as drain_events, scrub_unstarted
        with without_busy_wait(self.store.db):
            drain_events(self.store)
        for sid,job in list(self.controls.items()):
            if job.done():
                await asyncio.gather(job,return_exceptions=True);self.controls.pop(sid)
        for sid,job in list(self.jobs.items()):
            if job.done():
                result, = await asyncio.gather(job,return_exceptions=True)
                if isinstance(result, Exception):
                    log.error('Dispatch job for %s exited unexpectedly', sid, exc_info=result)
                self.jobs.pop(sid,None); self.submissions.pop(sid,None)
        sids,pending_order=self._pending_sessions()
        sids.update(r[0] for r in self.store.db.execute("SELECT DISTINCT session_id FROM turns WHERE state='running'"))
        sids.update(self.jobs.keys())
        for sid in self.worker_failures.keys()-sids:self.worker_failures.pop(sid)
        for sid in self.capacity_wait_since.keys()-sids:
            self._clear_capacity_wait(sid)
        # Serve incident repair sessions first, then the oldest waiting input; session id breaks ties.
        session_map={sid:self.store.session(sid) for sid in sids}
        sessions=[session_map[sid] for sid in
                  sorted(sids,key=lambda item:(0 if is_incident_repair_session(session_map[item]) else 1,
                                               pending_order.get(item) or float('inf'),item))]
        from .runtime.budget_domain import swap_only_pressure
        reclaim_for = None
        reclaim_swap_only = False
        for session in sessions:
            if self.stop.is_set():break
            sid=session.session_id
            turn=self.store.active_turn(sid)
            if turn and turn['owner_mode'] == 'attached':
                if turn['lease_expires'] is not None and time.time() > turn['lease_expires']:
                    with without_busy_wait(self.store.db), self.store.tx():
                        self.store.db.execute("UPDATE leases SET active=0 WHERE task_id IN "
                                              "(SELECT turn_id FROM turns WHERE turn_id=? AND state='running' "
                                              "AND owner_mode='attached' AND lease_expires<?)",
                                              (turn['turn_id'], time.time()))
                # An attached native process owns its lifecycle, including recovery.
                continue
            if session.config.get('execution_owner') == 'surface':
                continue
            if time.monotonic()<self.worker_failures.get(sid,(0,0))[1]:continue
            with without_busy_wait(self.store.db):
                scrub_unstarted(self.store, sid)
            immediate=self.store.db.execute("SELECT 1 FROM inbox WHERE session_id=? AND state='queued' AND turn_id IS NULL AND control IS NOT NULL AND json_extract(source_context,'$.control_ordered')=0 LIMIT 1",(sid,)).fetchone()
            if immediate and sid not in self.controls and time.monotonic()>=self.capacity_due.get(sid,0):
                self.controls[sid]=asyncio.create_task(self.drain_controls(sid))
            turn=self.store.active_turn(sid)
            if turn:
                # Do not attach steers, interrupt or classify worker loss while
                # the initial RPC handshake (or its DB rollback) is outstanding.
                if ((sid in self.submissions and not self.submissions[sid].is_set())
                        or ('defer-unsubmitted',turn['turn_id']) in self.ledger.pending
                        or ('run-settlement',turn['turn_id']) in self.ledger.pending):
                    continue
                if sid in self.jobs and not self.alive(sid): continue
                if not self.alive(sid):
                    turn_target = Target(**json.loads(turn['target'])) if turn.get('target') else session.target
                    await self._record_dead_worker_turn(
                        session,
                        turn['turn_id'],
                        turn_target,
                        'Execution owner exited; consumed effects are not automatically replayed.',
                    )
                    continue
                try:client,hello=await self._acquire_worker(session,attach_only=True)
                except CapacityWait:continue
                if client is None:continue
                # After a disconnect/restart the job is gone, but the worker
                # owns the native run until its authenticated hello says idle.
                # An idle registry row alone is not sufficient.
                if hello and hello['busy'] is False and hello['active_request'] is None:
                    if sid not in self.jobs:
                        self._settle_unowned_turn(session, turn['turn_id'])
                    continue
                interrupt=self.store.db.execute("SELECT 1 FROM inbox WHERE session_id=? AND state='queued' AND turn_id IS NULL AND mode='interrupt' LIMIT 1",(sid,)).fetchone()
                if interrupt:
                    try: await client.request('interrupt',{'turn_id':turn['turn_id']},timeout=30)
                    except Exception as exc:
                        self.ledger.stage('interrupt:'+turn['turn_id'], self.store.incident,
                            'interrupt:'+turn['turn_id'], {'code':'interrupt_unconfirmed','detail':str(exc)})
                    continue
                with without_busy_wait(self.store.db):
                    items=self.store.stage_steers(turn['turn_id'])
                if items:
                    wire_items = []
                    for i in items:
                        d = asdict(i)
                        for p in d.get('parts', []):
                            if not p.get('files'):
                                p.pop('files', None)
                            if not p.get('source'):
                                p.pop('source', None)
                        wire_items.append(d)
                    try:
                        await client.request('steer',{'turn_id':turn['turn_id'],'items':wire_items},timeout=30)
                    except Exception as exc:
                        err = getattr(exc, 'error', {}) if isinstance(getattr(exc, 'error', None), dict) else {}
                        if err.get('code') == 'steer_rejected' or 'steer_rejected' in str(exc):
                            # Pre-consumption rejection: mark staged rows rejected while the
                            # closing turn runs (or requeue immediately if it already ended).
                            item_ids = tuple(i.item_id for i in items)
                            try:
                                with without_busy_wait(self.store.db):
                                    self.store.defer_rejected_steers(turn['turn_id'], item_ids)
                            except Exception as db_exc:
                                if not sqlite_busy(db_exc):
                                    raise
                                self.ledger.stage(
                                    ('steer-rejected', turn['turn_id'], item_ids),
                                    self.store.defer_rejected_steers,
                                    turn['turn_id'],
                                    item_ids,
                                )
                            continue
                        # Do not infer non-consumption from an RPC failure.
                        self.ledger.stage('steer:'+turn['turn_id'], self.store.incident,
                            'steer:'+turn['turn_id'], {'code':'steer_unconfirmed','detail':str(exc),'item_ids':[i.item_id for i in items]})
                    else:
                        if any(i.kind == 'user' for i in items):
                            self.ledger.stage('lease:'+turn['turn_id'], self.store.extend_lease, turn['turn_id'])
                continue
            if sid not in self.jobs:
                if sid in self.controls:continue
                head=self.store.db.execute("SELECT state,control FROM inbox WHERE session_id=? AND state IN ('queued','preparing') AND turn_id IS NULL ORDER BY created,rowid LIMIT 1",(sid,)).fetchone()
                if head and head['control']:
                    if time.monotonic()>=self.capacity_due.get(sid,0):
                        self.controls[sid]=asyncio.create_task(self.drain_controls(sid))
                    continue
                pending=self.store.db.execute("SELECT 1 FROM inbox WHERE session_id=? AND state='queued' AND turn_id IS NULL LIMIT 1",(sid,)).fetchone()
                if not pending or time.monotonic()<self.capacity_due.get(sid,0):continue
                from .native_bindings import before_turn,admission
                async with admission(session):
                    try:legacy_busy,current=before_turn(session)
                    except Exception as exc:
                        self.ledger.stage('legacy-owner:'+sid, self.store.incident, 'legacy-owner:'+sid,{'code':'legacy_owner_read_failed','detail':str(exc)});continue
                    if legacy_busy:continue
                    if current.native_session_id!=session.native_session_id:
                        self.store.update_native(sid,current.native_session_id);session=current
                    async with self.store.reserve_core_native_while_waiting(session) as reserved:
                        if not reserved:
                            self.capacity_wait_decisions[sid] = {'code': 'native_session_busy'}
                            continue
                        try:
                            client,_=await self._acquire_worker(session)
                        except CapacityWait as exc:
                            if session.config.get('no_capacity_wait'):
                                if hasattr(self.pool,'reclaim_idle'):
                                    kwargs = {'swap_only': True} if swap_only_pressure(exc.decision.get('reasons')) else {}
                                    await self.pool.reclaim_idle(exclude=sid, **kwargs)
                                try:
                                    client,_=await self._acquire_worker(session)
                                except CapacityWait:
                                    self.store.skip_unstarted_observations(sid,reason='busy_skip')
                                    self._clear_capacity_wait(sid)
                                    continue
                            else:
                                self._wait_for_capacity(sid,exc)
                                if reclaim_for is None:
                                    reclaim_for = sid
                                    reclaim_swap_only = swap_only_pressure(exc.decision.get('reasons'))
                                continue
                        self._clear_capacity_wait(sid)
                        if client is None or client.busy or self.stop.is_set():continue
                        with without_busy_wait(self.store.db):
                            box=self.store.take_box(sid)
                        if box:
                            submitted=asyncio.Event();self.submissions[sid]=submitted
                            self.jobs[sid]=asyncio.create_task(self.start(session,box,submitted))
        # Do not hold native admission or postpone starting healthy peers
        # behind best-effort reclamation for a normally queued turn.
        if reclaim_for is not None and hasattr(self.pool,'reclaim_idle'):
            kwargs = {'swap_only': True} if reclaim_swap_only else {}
            await self.pool.reclaim_idle(exclude=reclaim_for, **kwargs)
        await self.pool.retire_idle()
        self.ledger.flush()

    async def run(self):
        await run_sqlite_tick_loop(
            self.store, 'worker-dispatch:sqlite', self.stop, self.tick,
            interval=.1, busy_delay=RETRY_INITIAL_SECONDS,
            label='worker dispatch ledger', grace=DEFAULT_RETRY_GRACE_SECONDS,
            functional_check='dispatch_tick',
        )

    async def _drain_jobs(self):
        self.stop.set()
        await asyncio.gather(*self.controls.values(), return_exceptions=True)
        # Do not cancel take_box -> acquire/run-RPC submission. These are
        # short handshakes, not the long model run. The independent worker
        # owns completion once submission is committed.
        await asyncio.gather(*(event.wait() for event in self.submissions.values()))
        if any(isinstance(key,tuple) and key[0] in {'defer-unsubmitted','run-settlement'} for key in self.ledger.pending):
            await retry_sqlite_write(self.store,self.ledger.flush)
        for job in self.jobs.values():
            job.cancel()
        await asyncio.gather(*self.jobs.values(), return_exceptions=True)

    async def detach_close(self):
        await self._drain_jobs()
        await self.pool.detach()

    async def close(self):
        await self._drain_jobs()
        await self.pool.close()
