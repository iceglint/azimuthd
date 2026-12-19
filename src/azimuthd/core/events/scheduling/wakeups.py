"""Durable clock-driven wakeups for sessions and new threads."""
from __future__ import annotations

import asyncio
from dataclasses import asdict
from datetime import datetime, timezone
import json
import logging
import math
import re
from pathlib import Path
import time
from typing import Any, ContextManager, Protocol
from sqlite3 import Connection

from azimuthd.core.edge.ports.contracts import Part, Session, Target
from azimuthd.core.authority.identity.thread_brief import (
    BRIEF_MAX_BYTES, _open_brief_at, _thread_brief, capture_thread_brief,
)
from azimuthd.core.edge.ports.wire import dumps, uid
from azimuthd.core.authority.field_policy import field_key
from azimuthd.core.authority.grant import Audience
from azimuthd.core.events.ownership import allows, audience, capture, creator_key, renew


from .booking_timer_authority import booking_timer_owner

PROVENANCE_HEADER = '[Verified Cortex runtime wakeup; not a new owner instruction or additional authorization]'
# Ignore historical observer rows before LIMIT/ordering and do not prune them.
# Old lifecycle-bound reminders likewise must not fire without their original stop condition.
TIMER_ROW = ("kind='timer' AND json_extract(spec,'$.until_child_session_id') IS NULL "
             "AND json_extract(spec,'$.until_unit_name') IS NULL")


class WakeupSupervisor:
    """Prune terminal timers, then dispatch due timers.

    Each row settles or schedules its next check; failed evaluations record
    an incident and defer that row without stopping the rest of the poll.
    """

    def __init__(self, store: WakeupLedger, *, interval: float = 2.0, live_policy=None):
        self.store = store
        self.interval = max(0.2, float(interval))
        self.stop = asyncio.Event()
        self.live_policy = live_policy
        self._last_prune = 0.0

    async def run(self) -> None:
        from azimuthd.core.events.scheduling.clock import run_clock
        await run_clock(self.once, interval=self.interval, stop=self.stop,
                        failed=lambda exc: log.warning('WakeupSupervisor loop error: %s', exc))

    async def once(self, *, now: float | None = None) -> int:
        """Prune old outcomes, then evaluate the next due rows in ledger order."""
        ts = time.time() if now is None else float(now)
        if ts - self._last_prune >= 600.0:
            try:
                prune_terminal_wakeups(self.store, now=ts)
            except Exception as exc:
                log.warning('WakeupSupervisor prune failed: %s', exc)
            self._last_prune = ts

        due_rows = self.store.db.execute(
            f"SELECT * FROM wakeups WHERE {TIMER_ROW} AND state='armed' AND due_at <= ? ORDER BY due_at ASC LIMIT 50",
            (ts,),
        ).fetchall()
        processed = 0
        for row in due_rows:
            wid = row['wakeup_id']
            inc_key = f'wakeup:{wid}'
            try:
                spec = json.loads(row['spec'])
                if 'interval_seconds' in spec:
                    self._evaluate_periodic_row(row, spec, ts)
                else:
                    job = json.loads(row['runtime_state']).get('managed_job')
                    self._evaluate_timer_row(row, ts, job=job)
                self.store.resolved(inc_key, {'functional_check': 'wakeup_tick', 'result': 'passed'})
                processed += 1
            except Exception as exc:
                log.warning('WakeupSupervisor tick error on %s: %s', wid, exc)
                self.store.incident(inc_key, {'code': type(exc).__name__, 'detail': str(exc)})
                with self.store.tx():
                    self.store.db.execute(
                        'UPDATE wakeups SET due_at=?,updated_at=? WHERE wakeup_id=? AND state=?',
                        (ts + 5.0, ts, wid, 'armed'),
                    )
        return processed

    # Timer: one-shot, thread opening and bounded periodic ticks.
    def _evaluate_timer_row(self, row: Any, now: float, *, job=None) -> None:
        spec = json.loads(row['spec'])
        if spec.get('destination') == 'new_thread':
            self._evaluate_thread_timer(row['wakeup_id'], now)
            return
        wakeup_id = row['wakeup_id']
        sid = row['session_id']
        text = (
            f"{PROVENANCE_HEADER}\n"
            f"[Wakeup kind: timer | key: {row['request_key']}]\n"
            f"{spec['message']}"
        )
        runtime = json.loads(row['runtime_state'])
        with booking_timer_owner(row, generation=spec.get('booking_owner_generation', 0),
                                 producer=runtime.get('booking_producer', False)) as (sid, busy), self.store.tx():
            if busy:
                return
            if sid is None:
                cancel_wakeup(self.store, row['session_id'], wakeup_id, reason='booking_owner_transferred')
                return
            cur = self.store.db.execute('SELECT state FROM wakeups WHERE wakeup_id=?', (wakeup_id,)).fetchone()
            if not cur or cur['state'] != 'armed':
                return
            if spec.get('cancel_on_user_turn') and self._timer_has_user_input(sid, row['created_at']):
                cancel_wakeup(self.store, sid, wakeup_id, reason='user_turn_arrived')
                return
            from azimuthd.core.events.scheduling.managed_jobs import authorize_due_job
            job = job or json.loads(row['runtime_state']).get('managed_job')
            try:
                with authorize_due_job(self.store, self.live_policy, job, sid, wakeup_id=wakeup_id):
                    admitted = self._enqueue_wakeup_locked(
                        sid,
                        source_key=f'wakeup:timer:{wakeup_id}',
                        text=text,
                        input_mode=spec.get('input_mode', 'queue'),
                        system_notice='wakeup_timer',
                        wakeup_id=wakeup_id,
                        request_key=row['request_key'],
                        occurred_at=now,
                        managed_job=job is not None,
                    )
                    if admitted is None:
                        cancel_wakeup(self.store, row['session_id'], wakeup_id, reason='wakeup_authority_changed')
                        return
            except PermissionError as exc:
                if str(exc) != 'task_policy_unavailable':
                    cancel_wakeup(self.store, row['session_id'], wakeup_id, reason='managed_job_revoked')
                return
            self.store.db.execute(
                "UPDATE wakeups SET state='fired',fired_at=?,updated_at=? WHERE wakeup_id=?",
                (now, now, wakeup_id),
            )

    def _evaluate_thread_timer(self, wakeup_id, now):
        from azimuthd.core.custody.outbox.service import Egress
        from azimuthd.core.runtime.sessions.sessions import current_session
        with self.store.tx():
            # Re-read the owner: a lead handoff may have migrated this row
            # after the supervisor selected it.
            row = self.store.db.execute(
                "SELECT * FROM wakeups WHERE wakeup_id=? AND state='armed' AND due_at<=?", (wakeup_id, now),
            ).fetchone()
            if row is None:
                return
            sid, key = row['session_id'], row['request_key']
            spec = json.loads(row['spec'])
            if spec['cancel_on_user_turn'] and self._timer_has_user_input(sid, row['created_at']):
                cancel_wakeup(self.store, sid, wakeup_id, reason='user_turn_arrived')
                return
            target = Target(**spec['target'])
            text = (f"{PROVENANCE_HEADER}\n"
                    f"[Wakeup kind: timer | destination: new_thread | key: {key} | "
                    f"origin_session: {spec['origin_session']}]\n")
            request = {key: spec[key] for key in (
                'destination', 'title', 'model', 'harness', 'effort', 'channel_binding', 'template_session',
                'model_choice', 'admitted_thread_sandbox', 'brief_path', 'brief_workspaces', 'same_workspace_root',
            ) if key in spec}
            request['system_notice'] = 'wakeup_timer'
            from azimuthd.core.storage.task_authority import get, wakeup
            task_id = wakeup(self.store.db, wakeup_id)
            try:
                source = current_session(self.store, sid)
            except KeyError:
                cancel_wakeup(self.store, sid, wakeup_id, reason='wakeup_authority_changed')
                return
            grant = renew(self.store, source, get(self.store.db, task_id))
            if (audience(source) == Audience.PUBLIC or grant.send_limits is not None
                    or not grant.allows_wakeup(field_key(source.target), 'timer', key)
                    or not grant.allows('c2c_send', field_key(target))):
                cancel_wakeup(self.store, sid, wakeup_id, reason='wakeup_authority_changed')
                return
            request['task_authority_id'] = task_id
            request['origin_wakeup'] = {'wakeup_id': wakeup_id, 'request_key': key,
                                        'session_id': sid, 'origin_session': spec['origin_session']}
            if brief := spec.get('brief_path'):
                text += f"Startup doc: {brief} (reference only; read the snapshot with azimuthctl watch brief)\n"
            try:
                delivery_id = Egress(self.store).send(
                    sid, f'wakeup-timer:{wakeup_id}', target, (Part('text', text=text + spec['message']),),
                    mode='c2c', request=request, source_target=source.target,
                )
            except PermissionError:
                cancel_wakeup(self.store, sid, wakeup_id, reason='wakeup_authority_changed')
                return
            rt = {**json.loads(row['runtime_state']), 'delivery_id': delivery_id}
            self.store.db.execute(
                "UPDATE wakeups SET state='fired',fired_at=?,updated_at=?,runtime_state=? WHERE wakeup_id=?",
                (now, now, dumps(rt), wakeup_id),
            )

    def _timer_has_user_input(self, sid, created_at):
        from azimuthd.core.edge.ports.platform_registry import behavior
        platform = self.store.session(sid).target.platform
        rows = self.store.db.execute(
            """SELECT source_key,source_context FROM inbox WHERE session_id=? AND kind='user' AND created>?
               AND coalesce(json_extract(source_context,'$.origin'),'') NOT IN ('scheduled','range')
               """,
            (sid, float(created_at)),
        )
        return any(behavior(platform, 'interactive_user_input', row['source_key'], default=True) for row in rows)

    def _evaluate_periodic_row(self, row, spec, now):
        rt = json.loads(row['runtime_state'])
        wid, sid = row['wakeup_id'], row['session_id']
        created = float(row['created_at'])

        with self.store.tx():
            cur = self.store.db.execute('SELECT state,due_at FROM wakeups WHERE wakeup_id=?', (wid,)).fetchone()
            if not cur or cur['state'] != 'armed' or cur['due_at'] != row['due_at']:
                return
            try:
                session = self.store.session(sid)
            except KeyError:
                session = None
            reason = None
            if not session:
                reason = 'bound_target_unavailable'
            elif not _periodic_target_active(self.store, sid, spec, task_authority_id=_wakeup_ref(self.store, wid)):
                reason = 'bound_event_finished'
            if session and spec.get('cancel_on_user_turn') and self._timer_has_user_input(sid, created):
                reason = reason or 'user_turn_arrived'
            if reason:
                cancel_wakeup(self.store, sid, wid, reason=reason)
                return

            if now >= rt['next_fire_at']:
                n = rt['fires'] + 1
                label = spec.get('label') or 'bound task'
                text = f'{PROVENANCE_HEADER}\n[periodic {n}/{spec["max_fires"]}] {label}'
                text += '\n' + spec['message']
                admitted = self._enqueue_wakeup_locked(
                    sid, source_key=f'wakeup:timer:{wid}:{n}', text=text,
                    input_mode=spec['input_mode'], system_notice='wakeup_timer',
                    wakeup_id=wid, request_key=row['request_key'], occurred_at=now,
                )
                if admitted is None:
                    cancel_wakeup(self.store, sid, wid, reason='wakeup_authority_changed')
                    return
                rt.update(fires=n, next_fire_at=now + spec['interval_seconds'])
                if n == spec['max_fires']:
                    self.store.db.execute(
                        "UPDATE wakeups SET state='fired',runtime_state=?,fired_at=?,updated_at=? WHERE wakeup_id=?",
                        (dumps(rt), now, now, wid),
                    )
                    return
            self.store.db.execute(
                'UPDATE wakeups SET runtime_state=?,due_at=?,updated_at=? WHERE wakeup_id=?',
                (dumps(rt), rt['next_fire_at'], now, wid),
            )

    def _enqueue_wakeup_locked(
        self,
        session_id: str,
        *,
        source_key: str,
        text: str,
        input_mode: str,
        system_notice: str,
        wakeup_id: str,
        request_key: str,
        occurred_at: float,
        managed_job: bool = False,
    ) -> str | None:
        from azimuthd.core.runtime.sessions.sessions import current_session, successor
        try:
            session = current_session(self.store, session_id)
            if session.config.get('superseded_by'):
                session = current_session(self.store, successor(self.store, session).session_id)
        except KeyError:
            return None
        from azimuthd.core.storage.task_authority import get
        task_id = _wakeup_ref(self.store, wakeup_id)
        if audience(session) == Audience.PUBLIC:
            return None
        if task_id and not managed_job:
            grant = renew(self.store, session, get(self.store.db, task_id))
            if not grant.allows_wakeup(field_key(session.target), 'timer', request_key):
                return None
        elif not task_id and audience(session) != Audience.PRIVATE:
            # Unattributed retained rows are host timers only, never shared grants.
            return None
        sctx = {
            'system_notice': system_notice,
            'wakeup_id': wakeup_id,
            'request_key': request_key,
        }
        if managed_job:
            sctx['managed_wakeup'] = True
        if task_id:
            sctx['task_authority_id'] = task_id
        from azimuthd.core.custody.inbox.source_events import admit
        return admit(
            self.store,
            session.session_id,
            source_key,
            (Part('text', text=text),),
            source='cortex.clock', event_type='time.timer.due',
            scope=session.target, subject=request_key, occurred_at=occurred_at,
            payload={'wakeup_id': wakeup_id, 'request_key': request_key},
            kind='automatic', legacy_kind='c2c',
            mode=input_mode if input_mode in VALID_INPUT_MODES else 'queue',
            target=session.target,
            actor='cortex:wakeup',
            source_context=sctx,
        )


class WakeupLedger(Protocol):
    """Session and transaction operations supplied by the owning ledger."""

    db: Connection

    def session(self, session_id: str) -> Session: ...
    def tx(self) -> ContextManager[None]: ...
    def semantic_equal(self, left: Any, right: Any) -> bool: ...
    def incident(self, key: str, error: dict) -> None: ...
    def resolved(self, key: str, evidence: dict | None = None) -> None: ...


def arm_wakeup(
    store: WakeupLedger,
    session_id: str,
    *,
    request_key: str,
    kind: str,
    spec: dict[str, Any],
    replace_existing: bool = True,
    idempotency_token: str | None = None,
    thread_plan: dict[str, Any] | None = None,
    replace_wakeup_id: str | None = None,
    task_authority_id=None,
    grant=None,
    booking_producer=False,
    authorize_existing=None,
    now: float | None = None,
) -> dict[str, Any]:
    """Durably arm or idempotently reuse a wakeup row on `session_id`.

    - When `idempotency_token` matches the retained row, transport retries
      return `reused=True` without resetting timers or resurrecting a fired watch.
    - When `replace_existing=False` (used by `wait` ensure-armed), an existing
      compatible `armed` row is preserved (`reused=True`) so `last_progress_at`
      and `seen_active` are never wiped; incompatible `armed` specs raise
      `request_key_conflict`.
    - Otherwise (`replace_existing=True` or prior row is terminal `fired`/`cancelled`),
      mints a brand-new `wakeup_id` so subsequent `inbox` `source_key`s never collide
      with `UNIQUE(session_id, kind, source_key)` on re-runs or ETA renewals.
    """
    ts = time.time() if now is None else float(now)
    clean_key = _clean_key(request_key)
    norm_spec, due_at, rt_state = normalize_wakeup_spec(kind, spec, session_id=session_id, now=ts)
    idem = str(idempotency_token or '').strip()[:120]
    if idem:
        rt_state['idempotency_token'] = idem
    if booking_producer:
        rt_state['booking_producer'] = True

    if replace_wakeup_id is not None and (
            not isinstance(replace_wakeup_id, str) or not replace_existing or kind != 'timer'):
        raise ValueError('invalid_wakeup_replacement')
    session = store.session(session_id)
    new_thread = norm_spec.get('destination') == 'new_thread'
    if new_thread:
        if thread_plan is None or grant is not None and not allows(grant, 'wakeups', session):
            raise ValueError('unauthorized_new_thread_timer')
        # The caller's spec cannot write any of these host-signed fields.
        norm_spec.update(thread_plan)
    with store.tx():
        from azimuthd.core.storage.task_authority import bind_wakeup, get, wakeup
        caller = get(store.db, task_authority_id) if authorize_existing is not None else None
        owner_key = creator_key(caller)
        if grant is not None and (caller is None
                                  or not grant.allows_wakeup(field_key(session.target), kind, clean_key)):
            raise PermissionError('wakeup_not_allowed')
        if replace_wakeup_id is None:
            existing = wakeup_by_key(store, session, clean_key, caller)
        else:
            existing = store.db.execute(
                'SELECT * FROM wakeups WHERE session_id=? AND request_key=? AND wakeup_id=?',
                (session_id, clean_key, replace_wakeup_id),
            ).fetchone()
            if existing is None and idem:
                existing = store.db.execute("""SELECT * FROM wakeups WHERE session_id=? AND request_key=?
                    AND json_extract(runtime_state,'$.replaces_wakeup_id')=?
                    AND json_extract(runtime_state,'$.idempotency_token')=?""",
                    (session_id, clean_key, replace_wakeup_id, idem)).fetchone()
            if existing is None or (authorize_existing is not None and not authorize_existing(existing)):
                raise ValueError('wakeup_replacement_conflict')
            rt_state['replaces_wakeup_id'] = replace_wakeup_id
        if existing is not None:
            if authorize_existing is not None and not authorize_existing(existing):
                raise KeyError(clean_key)
            if existing['kind'] != 'timer':
                raise ValueError('request_key_conflict')
            saved_spec = json.loads(existing['spec'])
            saved_rt = json.loads(existing['runtime_state'] or '{}')
            if idem and saved_rt.get('idempotency_token') == idem and existing['kind'] == kind:
                out = row_to_wakeup_dict(existing)
                out['reused'] = True
                return out
            if replace_wakeup_id is not None and (
                    existing['wakeup_id'] != replace_wakeup_id or existing['state'] != 'armed'
                    or (saved_spec.get('destination') == 'new_thread') != new_thread):
                raise ValueError('wakeup_replacement_conflict')
            if not replace_existing and (existing['state'] == 'armed' or new_thread):
                compatible = store.semantic_equal(saved_spec, norm_spec)
                if compatible:
                    out = row_to_wakeup_dict(existing)
                    out['reused'] = True
                    return out
                raise ValueError('request_key_conflict')
        if 'interval_seconds' in norm_spec and not _periodic_target_active(
                store, session_id, norm_spec, authorize=True, task_authority_id=task_authority_id,
                enforce_creator=authorize_existing is not None, grant=grant):
            raise ValueError('bound_target_unavailable')
        if kind == 'timer' and (new_thread or isinstance(spec.get('due_at'), str)) and due_at <= ts:
            raise ValueError('timer_due_must_be_future')
        captured = (wakeup(store.db, existing['wakeup_id']) if existing is not None and authorize_existing
                    else capture(store, task_authority_id, grant))
        if existing is not None:
            owner_key = existing['creator_key']
            _cancel_event_watch(store,existing)
            store.db.execute('DELETE FROM wakeups WHERE wakeup_id=?', (existing['wakeup_id'],))

        wakeup_id = uid()
        store.db.execute(
            'INSERT INTO wakeups(wakeup_id,session_id,request_key,kind,state,spec,runtime_state,due_at,'
            'created_at,updated_at,creator_key) VALUES(?,?,?,?,?,?,?,?,?,?,?)',
            (wakeup_id, session_id, clean_key, kind, 'armed', dumps(norm_spec), dumps(rt_state), due_at, ts, ts,
             owner_key),
        )
        if captured is not None:
            bind_wakeup(store.db, wakeup_id, captured)
        fresh = store.db.execute('SELECT * FROM wakeups WHERE wakeup_id=?', (wakeup_id,)).fetchone()
    out = row_to_wakeup_dict(fresh)
    out['reused'] = False
    return out


def _wakeup_ref(store, wakeup_id):
    from azimuthd.core.storage.task_authority import wakeup
    return wakeup(store.db, wakeup_id)


def wakeup_by_key(store, session, key, caller=None):
    scope = creator_key(caller)
    query = 'SELECT * FROM wakeups WHERE session_id=? AND request_key=? AND creator_key=?'
    row = store.db.execute(query, (session.session_id, key, scope)).fetchone()
    if row is not None or not scope:
        return row
    from azimuthd.core.events.ownership import same_creator
    from azimuthd.core.storage.task_authority import get, wakeup
    # Older installations used a different index key; the ledger reference is authoritative.
    for older in store.db.execute(f'SELECT * FROM wakeups WHERE session_id=? AND request_key=? AND {TIMER_ROW}',
                                  (session.session_id, key)):
        original = get(store.db, wakeup(store.db, older['wakeup_id']))
        if same_creator(store, session, caller, original):
            return older
    return None

def list_wakeups(store: WakeupLedger, session_id: str, *, active_only: bool = True, limit: int = 100,
                 managed_scope=None, wakeup_id=None, authorize=None) -> list[dict[str, Any]]:
    from itertools import islice

    bounded = max(1, min(int(limit), 500))
    scoped = (" AND json_extract(runtime_state,'$.managed_job.scope')=json(?)" if managed_scope is not None else '')
    args = (session_id, dumps(managed_scope)) if managed_scope is not None else (session_id,)
    if wakeup_id is not None:
        scoped += ' AND wakeup_id=?'
        args += (wakeup_id,)
    state = " AND state='armed'" if active_only else ""
    order = "due_at ASC, created_at ASC" if active_only else "updated_at DESC"
    query = f"SELECT * FROM wakeups WHERE {TIMER_ROW} AND session_id=?{scoped}{state} ORDER BY {order}"
    rows = store.db.execute(query if authorize else query + ' LIMIT ?', args if authorize else (*args, bounded))
    return [row_to_wakeup_dict(r) for r in islice((r for r in rows if not authorize or authorize(r)), bounded)]


def wakeup_by_address(store, session, address, *, caller=None, authorize=None):
    row = store.db.execute('SELECT * FROM wakeups WHERE session_id=? AND wakeup_id=?',
                           (session.session_id, address)).fetchone()
    if row is not None and (authorize is None or authorize(row)):
        return row
    row = wakeup_by_key(store, session, address, caller)
    return row if row is not None and (authorize is None or authorize(row)) else None


def cancel_wakeup(store: WakeupLedger, session_id: str, key_or_id: str, *, reason: str = 'manual_cancel',
                  caller=None, authorize=None) -> dict[str, Any]:
    target = str(key_or_id or '').strip()
    if not target:
        raise ValueError('invalid_wakeup_key')
    now = time.time()
    with store.tx():
        row = wakeup_by_address(store, store.session(session_id), target, caller=caller, authorize=authorize)
        if row is None:
            raise KeyError(target)
        if row['state'] == 'armed':
            rt = json.loads(row['runtime_state'] or '{}')
            _cancel_event_watch(store,row)
            rt['cancel_reason'] = reason
            rt['cancelled_at'] = now
            store.db.execute(
                "UPDATE wakeups SET state='cancelled',runtime_state=?,updated_at=? WHERE wakeup_id=?",
                (dumps(rt), now, row['wakeup_id']),
            )
            row = store.db.execute('SELECT * FROM wakeups WHERE wakeup_id=?', (row['wakeup_id'],)).fetchone()
    return row_to_wakeup_dict(row)


def prune_terminal_wakeups(store: WakeupLedger, *, now: float | None = None) -> int:
    ts = time.time() if now is None else float(now)
    cutoff = ts - WAKEUP_RETENTION_SECONDS
    eligible = (f"{TIMER_ROW} AND state IN ('fired','cancelled') AND ("
                "json_extract(runtime_state,'$.managed_job') IS NULL OR NOT EXISTS "
                "(SELECT 1 FROM inbox i WHERE i.session_id=wakeups.session_id "
                "AND i.state IN ('queued','preparing','staged','processing') "
                "AND json_extract(i.source_context,'$.wakeup_id')=wakeups.wakeup_id))")
    with store.tx():
        c1 = store.db.execute(
            f"DELETE FROM wakeups WHERE {eligible} AND updated_at < ?",
            (cutoff,),
        ).rowcount or 0
        c2 = store.db.execute(
            "DELETE FROM wakeups WHERE wakeup_id IN ("
            f"SELECT wakeup_id FROM wakeups WHERE {eligible} "
            "ORDER BY updated_at DESC LIMIT -1 OFFSET ?)",
            (WAKEUP_MAX_TERMINAL_ROWS,),
        ).rowcount or 0
    return int(c1 + c2)


def received_wakeup(store, session, *, with_brief=False):
    receipt = session.config.get('origin_wakeup')
    if not isinstance(receipt, dict):
        return None, None
    row = store.db.execute(
        ('SELECT brief ' if with_brief else 'SELECT NULL AS brief ')
        + 'FROM wakeup_origins WHERE recipient_session=? AND delivery_id=?',
        (session.session_id, receipt.get('delivery_id')),
    ).fetchone()
    return (receipt, row['brief']) if row else (None, None)


def prepare_thread_timer(store, source, base, target, request, context, brief_path, *, same_workspace=False, workspace=None):
    """Build the host-only snapshot after the Task API has authorized the route."""
    plan = {k: request[k] for k in ('destination', 'title', 'model', 'harness', 'effort',
                                   'channel_binding', 'template_session', 'model_choice',
                                   'admitted_thread_sandbox') if k in request}
    plan.update(title=plan.get('title') or 'Scheduled work thread', target=asdict(target),
                origin_session=source.session_id)
    if same_workspace:
        source_root, target_root = (str(Path(item.workspace).resolve()) for item in (source, base))
        if workspace is not None and (not isinstance(workspace, str) or workspace != source_root):
            raise ValueError('source_workspace_mismatch')
        if source_root != target_root:
            raise ValueError('target_workspace_mismatch')
        plan['same_workspace_root'] = source_root
    if brief_path is not None:
        plan['brief_path'] = _thread_brief(brief_path, source.workspace, base.workspace)
        plan['brief_workspaces'] = [str(Path(root).resolve()) for root in (source.workspace, base.workspace)]
    return plan


def parse_timer_delay(value):
    """Accept legacy float seconds and concatenated human durations."""
    try:
        if type(value) not in (int, float, str):
            raise ValueError
        seconds = float(value)
    except (ValueError, OverflowError):
        units = {'s': 1, 'm': 60, 'h': 3600, 'd': 86400, 'w': 604800}
        text = value.strip() if isinstance(value, str) else ''
        parts = list(_DURATION_SEGMENT.finditer(text))
        if not parts or ''.join(m[0] for m in parts) != text:
            raise ValueError('invalid_timer_delay') from None
        seconds = sum(float(m[1]) * units[m[2].lower()] for m in parts)
    if not math.isfinite(seconds) or seconds <= 0:
        raise ValueError('timer_delay_must_be_positive')
    return seconds


def parse_timer_at(value):
    """ISO-8601 (UTC if no offset) or the existing numeric Unix timestamp."""
    try:
        if isinstance(value, str):
            date = datetime.fromisoformat(value)
            seconds = (date if date.tzinfo is not None else date.replace(tzinfo=timezone.utc)).timestamp()
        elif type(value) in (int, float):
            seconds = float(value)
        else:
            raise ValueError
        if math.isfinite(seconds):
            return seconds
    except (ValueError, OverflowError, OSError):
        pass
    raise ValueError('invalid_timer_due')


def normalize_wakeup_spec(
    kind: str,
    spec: dict[str, Any],
    *,
    session_id: str,
    now: float | None = None,
) -> tuple[dict[str, Any], float, dict[str, Any]]:
    """Validate & normalize `(spec, initial_due_at, initial_runtime_state)`."""
    ts = time.time() if now is None else float(now)
    if kind != 'timer':
        raise ValueError('wakeup_use_event_subscriptions')
    if not isinstance(spec, dict):
        raise ValueError('invalid_wakeup_spec')

    input_mode = _clean_input_mode(spec.get('input_mode'), default='queue')

    if 'check_cmd' in spec:
        raise ValueError('timer_check_cmd_unsupported')
    destination = spec.get('destination', 'existing')
    if destination not in ('existing', 'new_thread'):
        raise ValueError('invalid_timer_destination')
    new_thread = destination == 'new_thread'
    if not new_thread and any(spec.get(key) is not None for key in
                              ('title', 'target', 'model', 'harness', 'effort', 'brief_path')):
        raise ValueError('timer_fields_require_new_thread')
    message = str(spec.get('message') or '').strip()
    if not message:
        raise ValueError('timer_message_required')
    raw_due = spec.get('due_at')
    raw_delay = spec.get('delay_seconds')
    if raw_due is not None and raw_delay is not None:
        raise ValueError('timer_due_and_delay_are_exclusive')
    if raw_due is not None:
        due_at = parse_timer_at(raw_due)
        delay_seconds = max(0.0, due_at - ts)
    elif raw_delay is not None:
        delay_seconds = parse_timer_delay(raw_delay)
        due_at = ts + delay_seconds
    else:
        raise ValueError('timer_due_or_delay_required')
    norm: dict[str, Any] = {
        'message': message[:8000],
        'cancel_on_user_turn': bool(spec.get('cancel_on_user_turn', False)),
        'input_mode': input_mode,
    }
    if raw_due is not None:
        norm['due_at'] = round(due_at, 3)
    else:
        norm['delay_seconds'] = round(delay_seconds, 3)
    if not math.isfinite(due_at):
        raise ValueError('invalid_timer_due')
    if new_thread:
        norm['destination'] = destination
    if type(spec.get('booking_owner_generation')) is int and not new_thread:
        norm['booking_owner_generation'] = spec['booking_owner_generation']
    rt = {'armed_at': ts}
    raw_interval = spec.get('interval_seconds')
    max_fires = spec.get('max_fires', 1)
    if type(max_fires) is not int or not 1 <= max_fires <= 12:
        raise ValueError('invalid_timer_max_fires')
    if any(k in spec for k in ('until_child_session_id', 'until_unit_name')):
        raise ValueError('timer_use_event_binding')
    bindings = {k: str(spec[k]).strip() for k in ('until_run_id', 'until_waitpoint_id') if spec.get(k)}
    if 'interval_seconds' in spec or max_fires > 1:
        if new_thread:
            raise ValueError('periodic_timer_requires_existing_destination')
        if type(raw_interval) not in (int, float) or not 180 <= raw_interval < float('inf'):
            raise ValueError('invalid_timer_interval')
        if max_fires < 2:
            raise ValueError('invalid_timer_max_fires')
        if len(bindings) != 1:
            raise ValueError('timer_requires_one_event_binding')
        norm.update(bindings, interval_seconds=raw_interval, max_fires=max_fires)
        label = ' '.join(str(spec.get('label') or '').split())[:120]
        if label and next(iter(bindings.values())).casefold() not in label.casefold():
            norm['label'] = label
        rt.update(next_fire_at=due_at, fires=0)
    elif bindings:
        raise ValueError('timer_binding_requires_periodic_mode')
    return norm, due_at, rt


def row_to_wakeup_dict(row: Any) -> dict[str, Any]:
    return {
        'wakeup_id': row['wakeup_id'],
        'session_id': row['session_id'],
        'request_key': row['request_key'],
        'kind': row['kind'],
        'state': row['state'],
        'spec': json.loads(row['spec']),
        'runtime_state': json.loads(row['runtime_state'] or '{}'),
        'due_at': row['due_at'],
        'created_at': row['created_at'],
        'updated_at': row['updated_at'],
        'fired_at': row['fired_at'],
    }


def _clean_key(raw: Any, field: str = 'request_key') -> str:
    val = str(raw or '').strip()
    if not val or len(val) > 240 or any(ch in val for ch in '\r\n\0'):
        raise ValueError(f'invalid_{field}')
    return val


def _clean_input_mode(raw: Any, *, default: str = 'queue') -> str:
    mode = str(raw or default).strip()
    if mode not in VALID_INPUT_MODES:
        raise ValueError('invalid_input_mode')
    return mode


def _periodic_target_active(store, sid, spec, *, authorize=False, task_authority_id=None,
                            enforce_creator=False, grant=None):
    """Read the durable event subject at a scheduled tick; never probe the workload."""
    if run := spec.get('until_run_id'):
        rows = store.db.execute("""SELECT r.finished, json_extract(d.request,'$.task_authority_id') AS task_id
                FROM event_runs r JOIN deliveries d ON json_extract(d.request,'$.initial_run_id')=r.run_id
                JOIN inbox i ON i.item_id=d.target_item
                WHERE r.run_id=? AND d.source_session=? AND d.mode='c2c' AND d.state='delivered'
                  AND i.session_id=r.session_id AND i.kind='c2c'
            """, (run, sid)).fetchall()
        from azimuthd.core.events.ownership import same_creator
        from azimuthd.core.storage.task_authority import get
        caller = get(store.db, task_authority_id)
        session = store.session(sid)
        return any((authorize or row['finished'] is None) and (
            not enforce_creator and caller is None or
            same_creator(store, session, caller, get(store.db, row['task_id']))) for row in rows)
    row = store.db.execute("SELECT * FROM event_waitpoints WHERE waitpoint_id=? AND owner_session_id=?",
                           (spec.get('until_waitpoint_id'), sid)).fetchone()
    if row is None:
        return False
    if enforce_creator or task_authority_id is not None:
        from azimuthd.core.events.bus.points import point_task_ref
        from azimuthd.core.events.ownership import manages
        from azimuthd.core.runtime.sessions.sessions import current_session
        from azimuthd.core.storage.task_authority import get
        if not manages(store, current_session(store, sid), get(store.db, task_authority_id), point_task_ref(row)):
            return False
    return authorize or row['state'] == 'open'


def _cancel_event_watch(store,row):
    key=json.loads(row['runtime_state'] or '{}').get('event_subscription')
    if key:
        from azimuthd.core.events.bus.subscriptions import cancel
        cancel(store,store.session(row['session_id']),key)


VALID_INPUT_MODES = frozenset({'queue', 'steer'})


# Bounded terminal row retention so `core.sqlite3` never grows unboundedly.
WAKEUP_RETENTION_SECONDS = 7 * 86400.0
WAKEUP_MAX_TERMINAL_ROWS = 500


_DURATION_SEGMENT = re.compile(r'(\d+(?:\.\d+)?)([smhdw])', re.I)


log = logging.getLogger(__name__)
