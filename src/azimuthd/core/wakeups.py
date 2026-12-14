"""Durable post-turn session wakeups (timers, detached units, child-session patrols).

Allows a short Turn to register completion/stall/ETA watchers while holding its
active `X-Cortex-Task` lease, finish the Turn immediately (delivering final reply,
closing activity cards, and releasing memory), and be woken asynchronously by
`WakeupSupervisor` in `cortex-workers` via automatic Inbox items.
"""
from __future__ import annotations
from azimuthd.tools.environment import env_value
from azimuthd.core import paths

import asyncio
from contextlib import contextmanager
from dataclasses import asdict
from datetime import datetime, timezone
import fcntl
import json
import logging
import math
import shlex
import stat
import re
import os
from pathlib import Path
import subprocess
import time
from typing import Any

from .contracts import Part, Target
from .store import Store, dumps, uid

log = logging.getLogger(__name__)

WAKEUP_KINDS = frozenset({'timer', 'systemd_unit', 'child_session'})
VALID_INPUT_MODES = frozenset({'queue', 'steer'})

DEFAULT_UNIT_POLL_SECONDS = 5.0
DEFAULT_CHILD_POLL_SECONDS = 5.0
DEFAULT_UNIT_STALL_SECONDS = 600.0
DEFAULT_CHILD_ETA_SECONDS = 1200.0
DEFAULT_CHILD_IDLE_STALL_SECONDS = 300.0
DEFAULT_REMOTE_PROBE_MIN_INTERVAL = 30.0
UNIT_STARTUP_GRACE_SECONDS = 15.0

# Bounded terminal row retention so `core.sqlite3` never grows unboundedly.
WAKEUP_RETENTION_SECONDS = 7 * 86400.0
WAKEUP_MAX_TERMINAL_ROWS = 500

def _progress_probe():
    return (env_value('AZIMUTH_REMOTE_PROGRESS_PROBE')
            or env_value('AZIMUTH_COLAB_PROGRESS_PROBE')
            or '')

PROVENANCE_HEADER = (
    '[Verified Cortex runtime wakeup; not a new owner instruction or additional authorization]'
)


_DURATION_SEGMENT = re.compile(r'(\d+(?:\.\d+)?)([smhdw])', re.I)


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


def _thread_brief(raw, source_workspace, target_workspace):
    if not isinstance(raw, str) or not raw.strip() or any(c in raw for c in '\r\n\0'):
        raise ValueError('invalid_brief_path')
    try:
        source_root = Path(source_workspace).resolve(strict=True)
        target_root = Path(target_workspace).resolve(strict=True)
        path = source_root / raw
        if '..' in path.parts or not path.is_relative_to(source_root):
            raise ValueError('brief_path_outside_workspace')
        path = path.resolve(strict=True)
        if not path.is_relative_to(source_root) or not path.is_relative_to(target_root):
            raise ValueError('brief_path_outside_workspace')
        if not path.is_file() or not os.access(path, os.R_OK):
            raise ValueError('invalid_brief_path')
        return str(path)
    except (OSError, RuntimeError) as exc:
        raise ValueError('invalid_brief_path') from exc


BRIEF_MAX_BYTES = 1024 * 1024


@contextmanager
def _open_brief_at(root, path):
    root, path = Path(root), Path(path)
    if (not root.is_absolute() or not path.is_relative_to(root) or path == root
            or '..' in path.parts or '..' in root.parts):
        raise ValueError('brief_path_unavailable')
    dirs = os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW
    fd = os.open('/', dirs)
    try:
        # Start at / so replacing an ancestor of a saved workspace cannot
        # redirect this open. Each lookup is relative to a pinned directory.
        for name in (*root.parts[1:], *path.relative_to(root).parts[:-1]):
            child = os.open(name, dirs, dir_fd=fd)
            os.close(fd)
            fd = child
        brief = os.open(path.name, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK, dir_fd=fd)
        with os.fdopen(brief, 'rb') as stream:
            info = os.fstat(stream.fileno())
            if not stat.S_ISREG(info.st_mode):
                raise ValueError('brief_path_unavailable')
            yield stream, (info.st_dev, info.st_ino)
    finally:
        os.close(fd)


def capture_thread_brief(path, source_root, target_root):
    try:
        with _open_brief_at(source_root, path) as (stream, identity), _open_brief_at(target_root, path) as (_, other):
            if identity != other:
                raise ValueError('brief_path_unavailable')
            content = stream.read(BRIEF_MAX_BYTES + 1)
            if len(content) > BRIEF_MAX_BYTES:
                raise ValueError('brief_too_large')
            if b'\0' in content:
                raise ValueError('brief_not_utf8_text')
            return content.decode('utf-8')
    except UnicodeDecodeError as exc:
        raise ValueError('brief_not_utf8_text') from exc
    except OSError as exc:
        raise ValueError('brief_path_unavailable') from exc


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
    from .actor_trust import classify_c2c_provenance
    turn_id = context.get('task_id')
    service = context.get('caller_service')
    provenance = classify_c2c_provenance(
        store, source.session_id, source_turn_id=turn_id, caller_service=service, current_only=True,
    )
    plan = {**request, 'title': request.get('title') or 'Scheduled work thread', 'target': asdict(target), 'origin_session': source.session_id,
            'source_turn_id': turn_id, 'caller_service': service, 'c2c_provenance': provenance,
            'source_target': asdict(source.target)}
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


def normalize_wakeup_spec(
    kind: str,
    spec: dict[str, Any],
    *,
    session_id: str,
    now: float | None = None,
) -> tuple[dict[str, Any], float, dict[str, Any]]:
    """Validate & normalize `(spec, initial_due_at, initial_runtime_state)`."""
    ts = time.time() if now is None else float(now)
    if kind not in WAKEUP_KINDS:
        raise ValueError('invalid_wakeup_kind')
    if not isinstance(spec, dict):
        raise ValueError('invalid_wakeup_spec')

    input_mode = _clean_input_mode(spec.get('input_mode'), default='queue')

    if kind == 'timer':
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
        child = str(spec.get('until_child_session_id') or '').strip()
        unit = str(spec.get('until_unit_name') or '').strip()
        if 'interval_seconds' in spec or max_fires > 1:
            if new_thread:
                raise ValueError('periodic_timer_requires_existing_destination')
            if type(raw_interval) not in (int, float) or not 180 <= raw_interval < float('inf'):
                raise ValueError('invalid_timer_interval')
            if max_fires < 2:
                raise ValueError('invalid_timer_max_fires')
            if bool(child) == bool(unit):
                raise ValueError('timer_requires_one_bound_target')
            if not math.isfinite(due_at):
                raise ValueError('invalid_timer_due')
            norm.update(interval_seconds=raw_interval, max_fires=max_fires)
            norm['until_child_session_id' if child else 'until_unit_name'] = child or unit
            label = ' '.join(str(spec.get('label') or '').split())[:120]
            if label and (child or unit).casefold() not in label.casefold():
                norm['label'] = label
            rt.update(next_fire_at=due_at, fires=0)
            due_at = min(due_at, ts + DEFAULT_CHILD_POLL_SECONDS)
        elif child or unit:
            raise ValueError('timer_binding_requires_periodic_mode')
        return norm, due_at, rt

    if kind == 'systemd_unit':
        unit = str(spec.get('unit') or '').strip()
        if not unit or unit.startswith('-') or any(ch.isspace() for ch in unit) or '/' in unit:
            raise ValueError('invalid_systemd_unit')
        scope = str(spec.get('scope') or 'user').strip().lower()
        if scope not in {'user', 'system'}:
            raise ValueError('invalid_systemd_scope')
        raw_stall = spec.get('stall_seconds', DEFAULT_UNIT_STALL_SECONDS)
        stall_seconds = float(DEFAULT_UNIT_STALL_SECONDS if raw_stall is None else raw_stall)
        if stall_seconds < 0:
            raise ValueError('invalid_stall_seconds')
        if 0 < stall_seconds < 5.0:
            stall_seconds = 5.0
        raw_poll = spec.get('poll_seconds', DEFAULT_UNIT_POLL_SECONDS)
        poll_seconds = max(1.0, min(60.0, float(DEFAULT_UNIT_POLL_SECONDS if raw_poll is None else raw_poll)))
        raw_max_rt = spec.get('max_runtime_seconds')
        max_runtime_seconds = float(raw_max_rt) if raw_max_rt is not None and float(raw_max_rt) > 0 else None
        norm = {
            'unit': unit,
            'scope': scope,
            'job_name': str(spec.get('job_name') or unit).strip()[:160],
            'stall_seconds': round(stall_seconds, 3),
            'poll_seconds': round(poll_seconds, 3),
            'input_mode': input_mode,
        }
        for opt_key in ('meta_path', 'exit_path', 'log_path', 'run_dir', 'expect_meta', 'colab_leases_dir',
                        'attempt_id', 'attempt_path', 'heartbeat_path'):
            val = str(spec.get(opt_key) or '').strip()
            if val:
                norm[opt_key] = val
        milestones = spec.get('milestones')
        if isinstance(milestones, dict):
            norm['milestones'] = {
                path: sample for path, sample in milestones.items()
                if isinstance(path, str) and path and
                (sample is None or isinstance(sample, list) and len(sample) == 3
                 and all(type(v) is int for v in sample))
            }
        if spec.get('submitted_epoch') is not None:
            norm['submitted_epoch'] = round(float(spec['submitted_epoch']), 3)
        if max_runtime_seconds is not None:
            norm['max_runtime_seconds'] = round(max_runtime_seconds, 3)
        note = str(spec.get('note') or '').strip()
        if note:
            norm['note'] = note[:4000]
        rt = {
            'armed_at': ts,
            'last_progress_at': ts,
            'progress_fingerprint': None,
            'stall_alerted_for_fingerprint': False,
            'max_runtime_alerted': False,
            'last_remote_probe_at': 0.0,
            'seen_active': False,
        }
        return norm, ts, rt

    # kind == 'child_session'
    watch_session = _clean_key(spec.get('watch_session'), field='watch_session')
    if watch_session == session_id:
        raise ValueError('cannot_watch_self_as_child_session')
    raw_eta = spec.get('eta_seconds', DEFAULT_CHILD_ETA_SECONDS)
    eta_seconds = float(DEFAULT_CHILD_ETA_SECONDS if raw_eta is None else raw_eta)
    if eta_seconds <= 0:
        raise ValueError('eta_seconds_must_be_positive')
    raw_idle = spec.get('idle_stall_seconds', DEFAULT_CHILD_IDLE_STALL_SECONDS)
    idle_stall_seconds = float(DEFAULT_CHILD_IDLE_STALL_SECONDS if raw_idle is None else raw_idle)
    if idle_stall_seconds < 0:
        raise ValueError('invalid_idle_stall_seconds')
    raw_poll = spec.get('poll_seconds', DEFAULT_CHILD_POLL_SECONDS)
    poll_seconds = max(1.0, min(60.0, float(DEFAULT_CHILD_POLL_SECONDS if raw_poll is None else raw_poll)))
    norm = {
        'watch_session': watch_session,
        'label': str(spec.get('label') or watch_session).strip()[:160],
        'eta_seconds': round(eta_seconds, 3),
        'idle_stall_seconds': round(idle_stall_seconds, 3),
        'poll_seconds': round(poll_seconds, 3),
        'input_mode': input_mode,
    }
    note = str(spec.get('note') or '').strip()
    if note:
        norm['note'] = note[:4000]
    rt = {
        'armed_at': ts,
        'eta_epoch': ts + eta_seconds,
        'idle_since': None,
    }
    return norm, ts + min(poll_seconds, eta_seconds), rt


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


def _authorize_periodic_target(store, session, spec):
    """Use durable session links; never expose whether an unrelated object exists."""
    sid = session.session_id
    child_sid = spec.get('until_child_session_id')
    if child_sid:
        try:
            child = store.session(child_sid)
        except KeyError:
            raise ValueError('bound_target_unavailable') from None
        if child_sid == sid or child.config.get('public'):
            raise ValueError('bound_target_unavailable')
        if child.config.get('c2c_parent_session_id') == sid or store.db.execute(
            """SELECT 1 FROM wakeups WHERE session_id=? AND kind='child_session'
               AND json_extract(spec,'$.watch_session')=? LIMIT 1""", (sid, child_sid)
        ).fetchone() or store.db.execute(
            """SELECT 1 FROM deliveries d LEFT JOIN inbox i ON i.item_id=d.target_item
               WHERE d.source_session=? AND d.mode='c2c' AND d.state='delivered'
                 AND (i.session_id=? OR json_extract(d.request,'$.target_session')=?) LIMIT 1""",
            (sid, child_sid, child_sid),
        ).fetchone():
            return
        raise ValueError('bound_target_unavailable')

    unit = spec['until_unit_name']
    if unit.startswith('-') or any(ch.isspace() or ch in '/*?[]' for ch in unit):
        raise ValueError('bound_target_unavailable')
    rows = store.db.execute(
        """SELECT DISTINCT coalesce(json_extract(spec,'$.scope'),'user') AS scope
           FROM wakeups WHERE session_id=? AND kind='systemd_unit'
             AND json_extract(spec,'$.unit')=?""", (sid, unit),
    ).fetchall()
    if len(rows) != 1:
        raise ValueError('bound_target_unavailable')
    scope = rows[0]['scope']
    # A same-session watch is registration, not proof of ownership for a semi-public
    # caller: check the managed unit's Cortex session association independently.
    semi_public = bool(session.config.get('semi_public'))
    try:
        state = query_systemd_unit(unit, scope, include_environment=True) if semi_public else query_systemd_unit(unit, scope)
        if not state.get('ActiveState') or state.get('LoadState') in {'not-found', ''}:
            raise ValueError
        if semi_public and f'CORTEX_SESSION_ID={sid}' not in shlex.split(state.get('Environment', '')):
            raise ValueError
    except (OSError, ValueError, subprocess.SubprocessError):
        raise ValueError('bound_target_unavailable') from None
    spec['bound_unit_scope'] = scope


def arm_wakeup(
    store: Store,
    session_id: str,
    *,
    request_key: str,
    kind: str,
    spec: dict[str, Any],
    replace_existing: bool = True,
    idempotency_token: str | None = None,
    thread_plan: dict[str, Any] | None = None,
    replace_wakeup_id: str | None = None,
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

    if replace_wakeup_id is not None and (
            not isinstance(replace_wakeup_id, str) or not replace_existing or
            kind != 'timer' or spec.get('destination') != 'new_thread'):
        raise ValueError('invalid_wakeup_replacement')
    session = store.session(session_id)
    new_thread = norm_spec.get('destination') == 'new_thread'
    if new_thread:
        if session.config.get('public') or thread_plan is None:
            raise ValueError('unauthorized_new_thread_timer')
        # The caller's spec cannot write any of these host-signed fields.
        norm_spec.update(thread_plan)
    if 'interval_seconds' in norm_spec:
        if session.config.get('public'):
            raise ValueError('bound_target_unavailable')
        # Replaying the original receipt must also work after the bound unit exits.
        existing = store.db.execute(
            'SELECT * FROM wakeups WHERE session_id=? AND request_key=?', (session_id, clean_key),
        ).fetchone()
        if existing and existing['kind'] == kind and idem and json.loads(existing['runtime_state']).get('idempotency_token') == idem:
            return {**row_to_wakeup_dict(existing), 'reused': True}
        _authorize_periodic_target(store, session, norm_spec)
    with store.tx():
        if kind == 'child_session':
            child_sid = norm_spec['watch_session']
            child_has_pending = bool(
                store.active_turn(child_sid)
                or store.db.execute(
                    "SELECT 1 FROM inbox WHERE session_id=? AND state IN ('preparing','queued','staged','processing') AND control IS NULL LIMIT 1",
                    (child_sid,),
                ).fetchone()
            )
            if child_has_pending:
                prev_turn = store.db.execute(
                    'SELECT turn_id, state FROM turns WHERE session_id=? ORDER BY started DESC LIMIT 1',
                    (child_sid,),
                ).fetchone()
                if prev_turn and prev_turn['state'] in {'failed', 'unknown'}:
                    rt_state['ignored_failed_turn_id'] = prev_turn['turn_id']

        existing = store.db.execute(
            'SELECT * FROM wakeups WHERE session_id=? AND request_key=?',
            (session_id, clean_key),
        ).fetchone()
        if existing is not None:
            saved_spec = json.loads(existing['spec'])
            saved_rt = json.loads(existing['runtime_state'] or '{}')
            if idem and saved_rt.get('idempotency_token') == idem and existing['kind'] == kind:
                out = row_to_wakeup_dict(existing)
                out['reused'] = True
                return out
            if not replace_existing and (existing['state'] == 'armed' or new_thread):
                compatible = existing['kind'] == kind and (
                    (kind == 'systemd_unit' and saved_spec.get('unit') == norm_spec.get('unit'))
                    or store.semantic_equal(saved_spec, norm_spec)
                )
                if compatible:
                    out = row_to_wakeup_dict(existing)
                    out['reused'] = True
                    return out
                raise ValueError('request_key_conflict')
        if replace_wakeup_id is not None and (
                existing is None or existing['wakeup_id'] != replace_wakeup_id
                or existing['state'] != 'armed' or saved_spec.get('destination') != 'new_thread'):
            raise ValueError('wakeup_replacement_conflict')
        if kind == 'timer' and (new_thread or isinstance(spec.get('due_at'), str)) and due_at <= ts:
            raise ValueError('timer_due_must_be_future')
        if existing is not None:
            store.db.execute('DELETE FROM wakeups WHERE wakeup_id=?', (existing['wakeup_id'],))

        wakeup_id = uid()
        store.db.execute(
            'INSERT INTO wakeups(wakeup_id,session_id,request_key,kind,state,spec,runtime_state,due_at,created_at,updated_at,fired_at) '
            'VALUES(?,?,?,?,?,?,?,?,?,?,NULL)',
            (wakeup_id, session_id, clean_key, kind, 'armed', dumps(norm_spec), dumps(rt_state), due_at, ts, ts),
        )
        fresh = store.db.execute('SELECT * FROM wakeups WHERE wakeup_id=?', (wakeup_id,)).fetchone()
    out = row_to_wakeup_dict(fresh)
    out['reused'] = False
    return out


def list_wakeups(store: Store, session_id: str, *, active_only: bool = True, limit: int = 100,
                 managed_scope=None) -> list[dict[str, Any]]:
    bounded = max(1, min(int(limit), 500))
    scoped = (" AND json_extract(runtime_state,'$.managed_job.scope')=json(?)" if managed_scope is not None else '')
    args = (session_id, dumps(managed_scope), bounded) if managed_scope is not None else (session_id, bounded)
    if active_only:
        rows = store.db.execute(
            "SELECT * FROM wakeups WHERE session_id=? AND state='armed'" + scoped +
            " ORDER BY due_at ASC, created_at ASC LIMIT ?", args,
        ).fetchall()
    else:
        rows = store.db.execute(
            'SELECT * FROM wakeups WHERE session_id=?' + scoped + ' ORDER BY updated_at DESC LIMIT ?', args,
        ).fetchall()
    return [row_to_wakeup_dict(r) for r in rows]


def cancel_wakeup(store: Store, session_id: str, key_or_id: str, *, reason: str = 'manual_cancel') -> dict[str, Any]:
    target = str(key_or_id or '').strip()
    if not target:
        raise ValueError('invalid_wakeup_key')
    now = time.time()
    with store.tx():
        row = store.db.execute(
            'SELECT * FROM wakeups WHERE session_id=? AND (request_key=? OR wakeup_id=?)',
            (session_id, target, target),
        ).fetchone()
        if row is None:
            raise KeyError(target)
        if row['state'] == 'armed':
            rt = json.loads(row['runtime_state'] or '{}')
            rt['cancel_reason'] = reason
            rt['cancelled_at'] = now
            store.db.execute(
                "UPDATE wakeups SET state='cancelled',runtime_state=?,updated_at=? WHERE wakeup_id=?",
                (dumps(rt), now, row['wakeup_id']),
            )
            row = store.db.execute('SELECT * FROM wakeups WHERE wakeup_id=?', (row['wakeup_id'],)).fetchone()
    return row_to_wakeup_dict(row)


def prune_terminal_wakeups(store: Store, *, now: float | None = None) -> int:
    ts = time.time() if now is None else float(now)
    cutoff = ts - WAKEUP_RETENTION_SECONDS
    with store.tx():
        c1 = store.db.execute(
            "DELETE FROM wakeups WHERE state IN ('fired','cancelled') AND updated_at < ?",
            (cutoff,),
        ).rowcount or 0
        c2 = store.db.execute(
            "DELETE FROM wakeups WHERE wakeup_id IN ("
            "SELECT wakeup_id FROM wakeups WHERE state IN ('fired','cancelled') "
            "ORDER BY updated_at DESC LIMIT -1 OFFSET ?)",
            (WAKEUP_MAX_TERMINAL_ROWS,),
        ).rowcount or 0
    return int(c1 + c2)


# ---------------------------------------------------------------------------
# Systemd unit & optional remote Colab progress inspection (run in threadpool)
# ---------------------------------------------------------------------------


def _systemctl_env() -> dict[str, str]:
    env = dict(os.environ)
    uid_num = os.getuid()
    xdg = env.get('XDG_RUNTIME_DIR') or f'/run/user/{uid_num}'
    if os.path.isdir(xdg):
        env.setdefault('XDG_RUNTIME_DIR', xdg)
        bus = os.path.join(xdg, 'bus')
        if os.path.exists(bus):
            env.setdefault('DBUS_SESSION_BUS_ADDRESS', f'unix:path={bus}')
    return env


def query_systemd_unit(unit: str, scope: str = 'user', *, include_environment: bool = False) -> dict[str, str]:
    cmd = ['systemctl']
    if scope == 'user':
        cmd.append('--user')
    cmd.extend([
        'show',
        unit,
        '--property=LoadState,ActiveState,SubState,Result,ExecMainStatus,MainPID,ControlGroup'
        + (',Environment' if include_environment else ''),
        '--no-pager',
    ])
    proc = subprocess.run(
        cmd,
        capture_output=True,
        text=True,
        timeout=5,
        check=False,
        env=_systemctl_env() if scope == 'user' else None,
    )
    out: dict[str, str] = {}
    for line in (proc.stdout or '').splitlines():
        if '=' in line:
            k, v = line.split('=', 1)
            out[k.strip()] = v.strip()
    if proc.returncode != 0 and not out:
        out['QueryError'] = (proc.stderr or f'rc={proc.returncode}').strip()[:300]
    return out


def _journal_unit_terminal(unit: str, scope: str, since: float) -> tuple[str, int | None] | None:
    """Use manager-emitted terminal records, scoped to this watch's launch window."""
    cmd = ['journalctl', '--user' if scope == 'user' else '--system', '-u', unit,
           '--since', '@' + str(max(0, since)), '--no-pager', '-o', 'json']
    try:
        proc = subprocess.run(cmd, capture_output=True, text=True, timeout=5, check=False,
                              env=_systemctl_env() if scope == 'user' else None)
        if proc.returncode:
            return None
        terminal = None
        field = 'USER_UNIT' if scope == 'user' else 'UNIT'
        for line in proc.stdout.splitlines():
            row = json.loads(line)
            if row.get(field) != unit or row.get('_COMM') != 'systemd':
                continue
            message = row.get('MESSAGE', '')
            if message.startswith(('Started ' + unit, 'Starting ' + unit)):
                terminal = None
            elif message.startswith('Finished ' + unit):
                terminal = ('succeeded', 0)
            elif (message.startswith(unit + ': Main process exited') and
                  str(row.get('EXIT_STATUS', '')).isdigit()):
                terminal = ('failed', int(row['EXIT_STATUS']))
            elif message.startswith((unit + ': Failed', 'Failed to start ' + unit)):
                terminal = ('failed', terminal[1] if terminal and terminal[0] == 'failed' else None)
        return terminal
    except (OSError, ValueError, TypeError, subprocess.SubprocessError):
        return None


def _read_json_safe(path_str: str | None) -> dict[str, Any] | None:
    if not path_str:
        return None
    p = Path(path_str)
    if not p.is_file():
        return None
    try:
        data = json.loads(p.read_text(encoding='utf-8'))
        return data if isinstance(data, dict) else None
    except Exception:
        return None


def _tail_file_safe(path_str: str | None, *, max_lines: int = 25, max_chars: int = 2400) -> str:
    if not path_str:
        return ''
    p = Path(path_str)
    if not p.is_file():
        return ''
    try:
        size = p.stat().st_size
        with p.open('rb') as fh:
            if size > 32768:
                fh.seek(size - 32768)
            raw = fh.read().decode('utf-8', errors='replace')
        lines = raw.splitlines()[-max_lines:]
        joined = '\n'.join(lines).strip()
        return joined[-max_chars:] if len(joined) > max_chars else joined
    except Exception:
        return ''


def _local_progress_fingerprint(log_path: str | None, run_dir: str | None) -> list[int]:
    log_size = -1
    log_mtime = -1
    if log_path:
        try:
            st = os.stat(log_path)
            log_size = int(st.st_size)
            log_mtime = int(st.st_mtime_ns)
        except OSError:
            pass
    dir_count = 0
    dir_total_size = 0
    dir_max_mtime = -1
    if run_dir and os.path.isdir(run_dir):
        try:
            for root, dirs, files in os.walk(run_dir):
                rel = os.path.relpath(root, run_dir)
                depth = 0 if rel == '.' else rel.count(os.sep) + 1
                if depth >= 2:
                    dirs[:] = []
                for fname in files:
                    fpath = os.path.join(root, fname)
                    try:
                        st = os.stat(fpath)
                        dir_count += 1
                        dir_total_size += int(st.st_size)
                        if int(st.st_mtime_ns) > dir_max_mtime:
                            dir_max_mtime = int(st.st_mtime_ns)
                    except OSError:
                        continue
        except OSError:
            pass
    return [log_size, log_mtime, dir_count, dir_total_size, dir_max_mtime]


def _collect_unit_pids(state: dict[str, str]) -> set[int]:
    pids: set[int] = set()
    try:
        mpid = int(state.get('MainPID') or 0)
        if mpid > 0:
            pids.add(mpid)
    except ValueError:
        pass
    cg = (state.get('ControlGroup') or '').strip().lstrip('/')
    if cg:
        cg_root = Path('/sys/fs/cgroup') / cg
        if cg_root.is_dir():
            for procs_file in (cg_root / 'cgroup.procs', *cg_root.glob('*/cgroup.procs')):
                try:
                    for line in procs_file.read_text(encoding='utf-8').splitlines():
                        if line.strip().isdigit():
                            pids.add(int(line.strip()))
                except OSError:
                    continue
    # Include immediate child PIDs from /proc in case cgroup path wasn't readable
    for pid in list(pids):
        children_path = Path(f'/proc/{pid}/task/{pid}/children')
        try:
            for tok in children_path.read_text(encoding='utf-8').split():
                if tok.isdigit():
                    pids.add(int(tok))
        except OSError:
            continue
    return pids


def _remote_unit_progress(
    sys_state: dict[str, str], leases_dir: str | None, *, fetch_tail: bool = False,
) -> dict[str, Any] | None:
    """Delegate remote observation without reading provider credentials."""
    pids = _collect_unit_pids(sys_state)
    if not pids:
        return None
    helper = _progress_probe()
    if not helper or not Path(helper).is_file():
        return None  # Remote progress is optional for local unit watchers.
    cmd = [helper]
    for pid in sorted(pids):
        cmd.extend(('--pid', str(pid)))
    if leases_dir:
        cmd.extend(('--leases-dir', leases_dir))
    if fetch_tail:
        cmd.append('--tail')
    result = subprocess.run(cmd, capture_output=True, text=True, timeout=10, check=True)
    info = json.loads(result.stdout)
    if info is not None and not isinstance(info, dict):
        raise ValueError('invalid_colab_progress_probe')
    return info


def _file_sample(path: str | None) -> list[int] | None:
    if not path:
        return None
    try:
        p = Path(path)
        stat = p.stat()
        return [stat.st_mtime_ns, stat.st_size, stat.st_ino] if p.is_file() else None
    except OSError:
        return None


def _observe_managed_attempt(spec: dict[str, Any]) -> dict[str, Any]:
    helper = _progress_probe()
    if not helper or not Path(helper).is_file():
        return {'state': 'observer_lost'}
    cmd = [helper, '--attempt-file', spec['attempt_path']]
    if spec.get('colab_leases_dir'):
        cmd.extend(('--leases-dir', spec['colab_leases_dir']))
    try:
        result = subprocess.run(cmd, capture_output=True, text=True, timeout=12, check=True)
        data = json.loads(result.stdout)
        if isinstance(data, dict):
            return data
    except (OSError, subprocess.SubprocessError, ValueError):
        pass
    return {'state': 'observer_lost'}


def _milestones(spec: dict[str, Any], rt: dict[str, Any]) -> list[dict[str, Any]]:
    alerted = set(rt.get('milestones_fired', ()))
    alerts = []
    for path, baseline in (spec.get('milestones') or {}).items():
        if path in alerted:
            continue
        fp = _file_sample(path)
        if fp is not None and fp != baseline:
            alerted.add(path)
            alerts.append({'kind': 'milestone', 'name': Path(path).name, 'identity': path})
    if alerted:
        rt['milestones_fired'] = sorted(alerted)
    return alerts


def inspect_systemd_wakeup_sync(spec: dict[str, Any], rt_state: dict[str, Any], now: float) -> dict[str, Any]:
    """Evaluate a `systemd_unit` wakeup outside the event loop."""
    meta = _read_json_safe(spec.get('meta_path'))
    if meta and (meta.get('cancelled_at') or meta.get('status') == 'cancelled'):
        return {'action': 'cancel', 'reason': 'job_cancelled'}

    exit_info = _read_json_safe(spec.get('exit_path'))
    if exit_info is not None and type(exit_info.get('exit_code') if exit_info.get('exit_code') is not None
                                      else exit_info.get('returncode')) is not int:
        exit_info = None
    attempt_id = spec.get('attempt_id')
    attempt = _read_json_safe(spec.get('attempt_path')) or {}
    if not attempt_id or attempt.get('bg_attempt_id') != attempt_id:
        attempt = {}
    if attempt_id and exit_info and exit_info.get('attempt_id') != attempt_id:
        exit_info = None
    sys_state = query_systemd_unit(spec['unit'], spec.get('scope', 'user'))
    load_state = sys_state.get('LoadState', '')
    active_state = sys_state.get('ActiveState', '')
    if 'QueryError' in sys_state or not active_state:
        raise RuntimeError(sys_state.get('QueryError') or f"empty_systemd_state:{spec['unit']}")
    sub_state = sys_state.get('SubState', '')
    result_prop = sys_state.get('Result', '')
    exec_status = sys_state.get('ExecMainStatus', '')

    rt = dict(rt_state)
    if active_state in {'active', 'activating', 'reloading'}:
        rt['seen_active'] = True

    is_running = active_state in {'active', 'activating', 'reloading'} or sub_state == 'auto-restart'
    attempt_state = attempt.get('state')
    compshare_terminal = (
        attempt.get('backend') == 'compshare'
        and attempt_state in {'disposition_pending', 'retained_recovery', 'completed'}
        and type(attempt.get('returncode')) is int
        and exit_info is not None
        and type(exit_info.get('returncode')) is int
    )
    managed_uncertainty_since = None
    if not is_running and attempt_id:
        if compshare_terminal:
            # Both receipts match this watch. The remote workload is already done,
            # while the local exit reflects sync/disposition, not a lost observer.
            rt.pop('reattached', None)
            rt.pop('uncertainty_since', None)
            rt.pop('uncertainty_alerted', None)
        elif attempt_state == 'completed' and exit_info is None:
            exit_info = {**attempt, 'attempt_id': attempt_id}
        elif attempt and attempt_state != 'completed' and not (
                attempt_state == 'launching' and exit_info and not attempt.get('launch_dispatched')):
            # The observer is gone (or returned nonzero while transferring output).
            # Do not turn its exit into the workload's exit.
            min_probe = min(DEFAULT_REMOTE_PROBE_MIN_INTERVAL, float(spec.get('stall_seconds') or 60) / 2)
            if now - float(rt.get('last_attempt_probe') or 0) >= max(2.0, min_probe):
                rt['reattached'] = _observe_managed_attempt(spec)
                rt['last_attempt_probe'] = now
            remote = rt.get('reattached') or {}
            if remote.get('state') == 'completed' and type(remote.get('returncode')) is int:
                exit_info = {'attempt_id': attempt_id, 'returncode': remote['returncode'], 'finished_epoch': now,
                             'artifacts_pending': remote.get('artifacts_pending', False)}
            else:
                attempt_state = remote.get('state', 'observer_lost')
                if attempt_state == 'running':
                    managed_uncertainty_since = None
                    rt.pop('uncertainty_since', None)
                    rt.pop('uncertainty_alerted', None)
                else:
                    managed_uncertainty_since = rt.setdefault('uncertainty_since', now)
                is_running = True  # Keep the same watch/poll state for the remote attempt.
        if not is_running and exit_info is None:
            attempt_state = 'terminal_evidence_pending'
            managed_uncertainty_since = rt.setdefault('uncertainty_since', now)
            is_running = True

    recovery_needed = compshare_terminal and attempt_state != 'completed'
    if (not is_running and attempt_id and exit_info and not recovery_needed
            and int(exit_info.get('returncode', 1)) == 0):
        run_dir = spec.get('run_dir') or (meta or {}).get('run_dir')
        expected = (spec.get('expect_meta') or (meta or {}).get('expect_meta')
                    or (str(Path(run_dir) / 'REMOTE_RUN_META.json') if run_dir else None))
        if expected and _read_json_safe(expected) is None:
            attempt_state = 'terminal_evidence_pending'
            managed_uncertainty_since = rt.setdefault('uncertainty_since', now)
            is_running = True

    if not is_running:
        # Unit is terminal OR vanished/not-yet-registered
        submitted_epoch = float(spec.get('submitted_epoch') or (meta or {}).get('submitted_epoch') or 0.0)
        if exit_info is not None:
            raw_rc = exit_info.get('exit_code')
            if raw_rc is None:
                raw_rc = exit_info.get('returncode', 1)
            rc = int(raw_rc)
            fin_epoch = float(exit_info.get('finished_epoch') or now)
            valid_exit = fin_epoch >= submitted_epoch - 1.0 if submitted_epoch > 0 else True
            outcome = 'succeeded' if (valid_exit and rc == 0 and not recovery_needed) else 'failed'
            elapsed = exit_info.get('elapsed_seconds')
            if elapsed is None and submitted_epoch > 0:
                elapsed = round(max(0.0, fin_epoch - submitted_epoch), 2)
        elif load_state == 'not-found' and spec.get('exit_path') and not rt.get('exit_flush_rechecked'):
            rt['exit_flush_rechecked'] = True
            return {'action': 'keep', 'runtime_state': rt, 'next_due': now + 1.5}
        elif load_state == 'not-found' and not rt.get('seen_active') and (now - float(rt.get('armed_at', now))) < UNIT_STARTUP_GRACE_SECONDS:
            return {'action': 'keep', 'runtime_state': rt, 'next_due': now + 1.5}
        elif load_state == 'not-found':
            since = submitted_epoch or float(rt.get('armed_at', now))
            terminal = _journal_unit_terminal(spec['unit'], spec.get('scope', 'user'), since)
            outcome, rc = terminal if terminal else ('unknown', None)
            if spec.get('exit_path') and outcome != 'failed':
                outcome, rc = 'failed', None
            elapsed = round(max(0.0, now - float(submitted_epoch or rt.get('armed_at', now))), 2)
        elif spec.get('exit_path'):
            # Unit declared natural-exit evidence (.exit.json), so external `systemctl stop`
            # without `.exit.json` MUST NOT report succeeded. Give one 1.5s post-exit flush check.
            if not rt.get('exit_flush_rechecked'):
                rt['exit_flush_rechecked'] = True
                return {'action': 'keep', 'runtime_state': rt, 'next_due': now + 1.5}
            rc = int(exec_status) if exec_status.lstrip('-').isdigit() and int(exec_status) != 0 else None
            outcome = 'failed'
            elapsed = round(max(0.0, now - float(submitted_epoch or rt.get('armed_at', now))), 2)
        elif active_state == 'inactive' and result_prop in {'', 'success'} and exec_status in {'', '0'}:
            rc = 0
            outcome = 'succeeded'
            elapsed = round(max(0.0, now - float(submitted_epoch or rt.get('armed_at', now))), 2)
        else:
            rc = int(exec_status) if exec_status.lstrip('-').isdigit() else 1
            outcome = 'failed'
            elapsed = round(max(0.0, now - float(submitted_epoch or rt.get('armed_at', now))), 2)

        expect_meta_path = spec.get('expect_meta') or (meta or {}).get('expect_meta')
        default_remote_meta_path = (
            str(Path(spec['run_dir']) / 'REMOTE_RUN_META.json') if spec.get('run_dir') else None
        )
        remote_meta = _read_json_safe(expect_meta_path or default_remote_meta_path)
        if outcome == 'succeeded':
            if expect_meta_path and remote_meta is None:
                outcome = 'failed'
            elif remote_meta is not None:
                if remote_meta.get('ok') is False or int(remote_meta.get('returncode', 0)) != 0:
                    outcome = 'failed'
                    if rc == 0 and remote_meta.get('returncode') is not None:
                        rc = int(remote_meta['returncode'])
        return {
            'action': 'complete',
            'outcome': outcome,
            'exit_code': rc,
            'elapsed_seconds': elapsed,
            'systemd_state': sys_state,
            'remote_meta': remote_meta,
            'artifacts_pending': bool((exit_info or {}).get('artifacts_pending')) or (
                compshare_terminal and attempt.get('artifacts_confirmed') is False),
            **({'compshare_terminal': {'state': attempt_state, 'returncode': attempt['returncode']}}
               if compshare_terminal else {}),
            'log_tail': _tail_file_safe(spec.get('log_path')),
            'runtime_state': rt,
            'milestones': [a['name'] for a in _milestones(spec, rt)],
        }

    # Unit is actively running: track progress & check stall / max_runtime
    is_local_active = active_state in {'active', 'activating', 'reloading'}
    reattached = (rt.get('reattached') or {}) if not is_local_active else {}
    managed_fp = reattached.get('progress')
    if managed_fp is None:
        managed_fp = attempt.get('progress')
    heartbeat_path = spec.get('heartbeat_path')
    structured = managed_fp is not None or bool(heartbeat_path)
    local_fp = _local_progress_fingerprint(None, None) if structured else _local_progress_fingerprint(
        spec.get('log_path'), spec.get('run_dir') or attempt.get('local_out_dir'))

    prev_fp = rt.get('progress_fingerprint')
    prev_local = prev_fp[:5] if isinstance(prev_fp, list) and len(prev_fp) >= 5 else None
    remote_fp = prev_fp[5:7] if isinstance(prev_fp, list) and len(prev_fp) > 6 else [-1, '']

    stall_seconds = float(spec.get('stall_seconds') or 0.0)
    last_progress_at = float(rt.get('last_progress_at') or now)
    probe_interval = min(DEFAULT_REMOTE_PROBE_MIN_INTERVAL, max(2.0, stall_seconds / 2.0)) if stall_seconds > 0 else DEFAULT_REMOTE_PROBE_MIN_INTERVAL

    log_bytes = ((reattached if reattached else attempt).get('activity') or {}).get('log_bytes')
    remote_probe = not structured and log_bytes is None
    leased_info: dict[str, Any] | None = None
    if remote_probe and stall_seconds > 0 and prev_local == local_fp and (now - float(rt.get('last_remote_probe_at') or 0.0)) >= probe_interval:
        leased_info = _remote_unit_progress(sys_state, spec.get('colab_leases_dir'))
        rt['last_remote_probe_at'] = now
        if leased_info is not None and leased_info.get('exists'):
            remote_fp = [int(leased_info.get('size') or 0), str(leased_info.get('last_modified') or '')]

    heartbeat = _file_sample(heartbeat_path)
    extra = [heartbeat, managed_fp] if structured else [log_bytes] if log_bytes is not None else []
    if structured or log_bytes is not None:
        remote_fp = [-1, '']
    combined_fp = [*local_fp, *remote_fp, *extra]
    if prev_fp is None or combined_fp != prev_fp:
        rt['progress_fingerprint'] = combined_fp
        rt['last_progress_at'] = now
        rt['stall_alerted_for_fingerprint'] = False
        last_progress_at = now

    alerts = _milestones(spec, rt)
    if alerts:
        rt['last_progress_at'] = last_progress_at = now
        rt['stall_alerted_for_fingerprint'] = False
    if active_state in {'active', 'activating', 'reloading'} and attempt_state == 'observer_lost':
        managed_uncertainty_since = rt.setdefault('uncertainty_since', now)
    elif active_state in {'active', 'activating', 'reloading'}:
        rt.pop('uncertainty_since', None)
        rt.pop('uncertainty_alerted', None)
    if (managed_uncertainty_since is not None and not rt.get('uncertainty_alerted')
            and now - managed_uncertainty_since >= (stall_seconds or DEFAULT_UNIT_STALL_SECONDS)):
        rt['uncertainty_alerted'] = True
        alerts.append({'kind': attempt_state or 'observer_lost'})
    stalled_for = now - last_progress_at
    if managed_uncertainty_since is None and stall_seconds > 0 and stalled_for >= stall_seconds and not rt.get('stall_alerted_for_fingerprint'):
        remote_tail_info = (_remote_unit_progress(sys_state, spec.get('colab_leases_dir'), fetch_tail=True)
                            if remote_probe else None)
        # Re-verify remote size didn't advance right before alerting!
        if remote_tail_info and remote_tail_info.get('exists'):
            fresh_remote_fp = [int(remote_tail_info.get('size') or 0), str(remote_tail_info.get('last_modified') or '')]
            if fresh_remote_fp != remote_fp:
                rt['progress_fingerprint'] = [*local_fp, *fresh_remote_fp]
                rt['last_progress_at'] = now
                rt['stall_alerted_for_fingerprint'] = False
                return {
                    'action': 'keep',
                    'runtime_state': rt,
                    'next_due': now + float(spec.get('poll_seconds', DEFAULT_UNIT_POLL_SECONDS)),
                }
        rt['stall_alerted_for_fingerprint'] = True
        alerts.append({
            'kind': 'stall',
            'stalled_seconds': round(stalled_for, 1),
            'progress_epoch': int(last_progress_at),
            'systemd_state': sys_state,
            'local_log_tail': _tail_file_safe(spec.get('log_path'), max_lines=15, max_chars=1400),
            'remote_colab': remote_tail_info,
        })

    max_rt = spec.get('max_runtime_seconds')
    elapsed_total = now - float(rt.get('armed_at') or now)
    if max_rt and elapsed_total >= float(max_rt) and not rt.get('max_runtime_alerted'):
        rt['max_runtime_alerted'] = True
        alerts.append({
            'kind': 'max_runtime',
            'elapsed_seconds': round(elapsed_total, 1),
            'max_runtime_seconds': float(max_rt),
            'systemd_state': sys_state,
            'local_log_tail': _tail_file_safe(spec.get('log_path'), max_lines=15, max_chars=1400),
        })

    return {
        'action': 'alert_and_keep' if alerts else 'keep',
        'alerts': alerts,
        'runtime_state': rt,
        'next_due': now + float(spec.get('poll_seconds', DEFAULT_UNIT_POLL_SECONDS)),
    }


def _format_unit_wakeup(
    row: Any,
    spec: dict[str, Any],
    *,
    event: str,
    body_lines: Sequence[str],
    tails: Sequence[tuple[str, str | None]] = (),
) -> str:
    lines = [
        PROVENANCE_HEADER,
        f"[Wakeup kind: systemd_unit | event: {event} | key: {row['request_key']}]",
        *body_lines,
    ]
    for label, tail in tails:
        if tail:
            lines.append(f'{label}\n{tail}')
    return '\n'.join(lines)


def _format_unit_completion_text(row: Any, spec: dict[str, Any], outcome_data: dict[str, Any]) -> str:
    job = spec.get('job_name') or spec['unit']
    body = [
        f"Job: {job} (unit={spec['unit']}, scope={spec.get('scope', 'user')})",
        f"Outcome: {outcome_data['outcome']} (exit_code={outcome_data['exit_code']}, elapsed_seconds={outcome_data['elapsed_seconds']})",
    ]
    if spec.get('run_dir'):
        body.append(f"Run dir: {spec['run_dir']}")
    if spec.get('log_path'):
        body.append(f"Log path: {spec['log_path']}")
    if outcome_data.get('milestones'):
        body.append('Milestones: ' + ', '.join(outcome_data['milestones']))
    if outcome_data.get('artifacts_pending'):
        body.append('Remote exit confirmed; artifacts are not yet available locally.')
    compshare = outcome_data.get('compshare_terminal')
    if compshare:
        body.append(f"CompShare workload exit_code={compshare['returncode']}; disposition={compshare['state']}.")
        if compshare['state'] == 'disposition_pending':
            body.append('Cloud disposition not confirmed; inspect or reattach the original lease.')
        elif compshare['state'] == 'retained_recovery':
            body.append('Instance retained for recovery; inspect or reattach the original lease.')
    rm = outcome_data.get('remote_meta')
    if rm:
        body.append(
            f"Remote summary: ok={rm.get('ok')} elapsed={rm.get('elapsed_seconds')}s "
            f"downloaded_files={len(rm.get('downloaded_files') or [])}"
        )
    if spec.get('note'):
        body.append(f"Context note: {spec['note']}")
    return _format_unit_wakeup(
        row, spec, event='completed', body_lines=body,
        tails=(('Log tail:', outcome_data.get('log_tail')),),
    )


def _format_unit_alert_text(row: Any, spec: dict[str, Any], alert: dict[str, Any]) -> str:
    job = spec.get('job_name') or spec['unit']
    if alert['kind'] in {'milestone', 'terminal_evidence_pending', 'observer_lost'}:
        detail = {
            'milestone': f"Artifact appeared or changed: {alert.get('name')}",
            'terminal_evidence_pending': 'Waiting for attempt-matched exit or artifact evidence; failure is not confirmed.',
            'observer_lost': 'Observation disconnected; rechecking the original attempt without relaunching the job.',
        }[alert['kind']]
        return _format_unit_wakeup(row, spec, event=alert['kind'], body_lines=(f'Job: {job}', detail))
    if alert['kind'] == 'stall':
        body = [
            f"Job: {job} (unit={spec['unit']}) has produced ZERO new log/artifact output for {alert['stalled_seconds']}s (threshold={spec.get('stall_seconds')}s).",
            'Completion watch remains armed; inspect live progress and either let compilation/step finish or cancel/restart if deadlocked.',
        ]
        rc = alert.get('remote_colab')
        if rc:
            body.append(
                f"Remote Colab ({rc.get('slot')} {rc.get('remote_log')}): exists={rc.get('exists')} "
                f"size={rc.get('size')} last_modified={rc.get('last_modified')}"
            )
        return _format_unit_wakeup(
            row, spec, event='stalled', body_lines=body,
            tails=(
                ('Remote log tail:', rc.get('tail') if rc else None),
                ('Local log tail:', alert.get('local_log_tail')),
            ),
        )
    return _format_unit_wakeup(
        row, spec, event='max_runtime_exceeded',
        body_lines=(
            f"Job: {job} (unit={spec['unit']}) exceeded max_runtime_seconds={alert['max_runtime_seconds']}s (elapsed={alert['elapsed_seconds']}s).",
        ),
        tails=(('Local log tail:', alert.get('local_log_tail')),),
    )


# ---------------------------------------------------------------------------
# WakeupSupervisor (runs inside `cortex-workers.service`)
# ---------------------------------------------------------------------------


@contextmanager
def _booking_wakeup_owner(row, *, booking_id=None, redirect=False, generation=0):
    key, sid = row['request_key'], row['session_id']
    if booking_id is None:
        matched = re.fullmatch(r'gpu-book(?:-[a-z-]+)?:(bk-[a-zA-Z0-9-]+)(?::[0-9]+)?', key)
        booking_id = matched[1] if matched else None
    if not booking_id:
        yield sid, False
        return
    base = Path(os.environ.get('COLAB_WORKBENCH_STATE_DIR')
                or paths.setting('CORTEX_BOOKING_STATE_DIR', paths.resolve_state_dir() / 'bookings'))
    try:
        lock = (base / 'bookings.lock').open('rb')
    except OSError:
        yield None, True
        return
    with lock:
        try:
            fcntl.flock(lock, fcntl.LOCK_SH | fcntl.LOCK_NB)
        except BlockingIOError:
            yield sid, True  # Retry on next supervisor pass; don't block the event loop.
            return
        ledger = _read_json_safe(str(base / 'bookings.json'))
        if ledger is None or not isinstance(ledger.get('bookings'), list) or not isinstance(ledger.get('history', []), list):
            yield None, True
            return
        for record in reversed(ledger.get('history', []) + ledger['bookings']):
            if record['booking_id'] != booking_id:
                continue
            if sid in record.get('previous_owner_sessions', ()) and record.get('session_id') != sid:
                yield record.get('session_id') if redirect else None, False
                return
            if not redirect and sid == record.get('session_id') and generation != int(record.get('owner_generation') or 0):
                yield None, False
                return
            break
        yield sid, False


class WakeupSupervisor:
    """Host-side zero-token event/timer/stall wakeup engine."""

    def __init__(self, store: Store, *, interval: float = 2.0, live_policy=None):
        self.store = store
        self.interval = max(0.2, float(interval))
        self.stop = asyncio.Event()
        self.live_policy = live_policy
        self._last_prune = 0.0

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
        extra_ctx: dict[str, Any] | None = None,
    ) -> str | None:
        try:
            session = self.store.session(session_id)
        except KeyError:
            return None
        if session.config.get('superseded_by'):
            from .lead_handoff import successor
            session = successor(self.store, session)
        if session.config.get('public'):
            return None
        sctx = {
            'system_notice': system_notice,
            'wakeup_id': wakeup_id,
            'request_key': request_key,
            **(extra_ctx or {}),
        }
        from .source_events import admit
        subject = sctx.get('unit') or sctx.get('watch_session') or request_key
        if system_notice == 'wakeup_timer':
            event_type = 'time.timer.due'
        elif system_notice.startswith('wakeup_unit_'):
            event_type = 'time.unit.' + system_notice.removeprefix('wakeup_unit_')
        else:
            event_type = 'time.child.' + system_notice.removeprefix('wakeup_').removeprefix('child_')
        return admit(
            self.store,
            session.session_id,
            source_key,
            (Part('text', text=text),),
            source='cortex.clock', event_type=event_type,
            scope=session.target, subject=subject, occurred_at=occurred_at,
            payload={'wakeup_id': wakeup_id, 'request_key': request_key,
                     **{k: v for k, v in (extra_ctx or {}).items() if k != 'watch_session'}},
            kind='automatic', legacy_kind='c2c',
            mode=input_mode if input_mode in VALID_INPUT_MODES else 'queue',
            target=session.target,
            actor='cortex:wakeup',
            source_context=sctx,
        )

    def _child_c2c_status_to_session(self, source_sid: str, dest_sid: str, since_epoch: float) -> str:
        """Return `'delivered'`, `'in_flight'`, or `'none'` for C2C from `source_sid` -> `dest_sid`."""
        try:
            dest_session = self.store.session(dest_sid)
        except KeyError:
            return 'none'
        rows = self.store.db.execute(
            "SELECT target, target_item, request, state FROM deliveries "
            "WHERE source_session=? AND mode='c2c' AND created >= ? AND state != 'delivery_failed' "
            'ORDER BY created DESC LIMIT 25',
            (source_sid, since_epoch - 2.0),
        ).fetchall()
        saw_in_flight = False
        for r in rows:
            req = json.loads(r['request']) if r['request'] else {}
            if isinstance(req, dict) and req.get('system_notice'):
                continue
            matched = False
            if isinstance(req, dict) and req.get('target_session') == dest_sid:
                matched = True
            elif r['target_item']:
                inb = self.store.db.execute('SELECT session_id FROM inbox WHERE item_id=?', (r['target_item'],)).fetchone()
                if inb and inb['session_id'] == dest_sid:
                    matched = True
            if not matched:
                try:
                    tgt = json.loads(r['target'])
                except ValueError:
                    tgt = {}
                if (
                    tgt.get('platform') == dest_session.target.platform
                    and tgt.get('channel') == dest_session.target.channel
                    and (tgt.get('thread') or None) == (dest_session.target.thread or None)
                ):
                    matched = True
            if not matched:
                continue
            if r['state'] == 'delivered':
                return 'delivered'
            saw_in_flight = True
        return 'in_flight' if saw_in_flight else 'none'

    def _resolve_c2c_row_dest_session(self, row: Any) -> str | None:
        req = json.loads(row['request']) if row['request'] else {}
        if isinstance(req, dict) and req.get('target_session'):
            return str(req['target_session']).strip() or None
        if row['target_item']:
            inb = self.store.db.execute('SELECT session_id FROM inbox WHERE item_id=?', (row['target_item'],)).fetchone()
            if inb and inb['session_id']:
                return str(inb['session_id'])
        try:
            tgt = json.loads(row['target'])
        except ValueError:
            return None
        if not isinstance(tgt, dict) or not tgt.get('platform') or not tgt.get('channel'):
            return None
        return self.store.wakeup_target_session(tgt['platform'], tgt['channel'], tgt.get('thread'))


    def _evaluate_timer_row(self, row: Any, now: float) -> None:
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
        with _booking_wakeup_owner(row, generation=spec.get('booking_owner_generation', 0)) as (sid, busy), self.store.tx():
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
            from .managed_jobs import authorize_due_job
            job = json.loads(row['runtime_state']).get('managed_job')
            try:
                with authorize_due_job(self.store, self.live_policy, job, sid):
                    self._enqueue_wakeup_locked(
                        sid,
                        source_key=f'wakeup:timer:{wakeup_id}',
                        text=text,
                        input_mode=spec.get('input_mode', 'queue'),
                        system_notice='wakeup_timer',
                        wakeup_id=wakeup_id,
                        request_key=row['request_key'],
                        occurred_at=now,
                    )
            except PermissionError as exc:
                if str(exc) != 'task_policy_unavailable':
                    cancel_wakeup(self.store, row['session_id'], wakeup_id, reason='managed_job_revoked')
                return
            self.store.db.execute(
                "UPDATE wakeups SET state='fired',fired_at=?,updated_at=? WHERE wakeup_id=?",
                (now, now, wakeup_id),
            )

    def _evaluate_thread_timer(self, wakeup_id, now):
        from .egress import Egress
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
                'model_choice', 'source_turn_id', 'caller_service', 'brief_path', 'brief_workspaces', 'same_workspace_root',
            ) if key in spec}
            request['system_notice'] = 'wakeup_timer'
            request['origin_wakeup'] = {'wakeup_id': wakeup_id, 'request_key': key,
                                        'session_id': sid, 'origin_session': spec['origin_session']}
            if brief := spec.get('brief_path'):
                text += f"Startup doc: {brief} (reference only; read the snapshot with azimuthctl watch brief)\n"
            delivery_id = Egress(self.store).send(
                sid, f'wakeup-timer:{wakeup_id}', target,
                (Part('text', text=text + spec['message']),),
                mode='c2c', request=request, source_target=Target(**spec['source_target']),
                frozen_provenance=spec['c2c_provenance'],
            )
            rt = {**json.loads(row['runtime_state']), 'delivery_id': delivery_id}
            self.store.db.execute(
                "UPDATE wakeups SET state='fired',fired_at=?,updated_at=?,runtime_state=? WHERE wakeup_id=?",
                (now, now, dumps(rt), wakeup_id),
            )

    def _timer_has_user_input(self, sid, created_at):
        from .platform_registry import behavior
        platform = self.store.session(sid).target.platform
        rows = self.store.db.execute(
            """SELECT source_key,source_context FROM inbox WHERE session_id=? AND kind='user' AND created>?
               AND coalesce(json_extract(source_context,'$.origin'),'') NOT IN ('scheduled','range')
               """,
            (sid, float(created_at)),
        )
        return any(behavior(platform, 'interactive_user_input', row['source_key'], default=True) for row in rows)

    async def _evaluate_periodic_row(self, row, spec, now):
        rt = json.loads(row['runtime_state'])
        wid, sid = row['wakeup_id'], row['session_id']
        created = float(row['created_at'])
        reason = None
        child = spec.get('until_child_session_id')
        if child:
            c2c, _, _, _, latest, busy = self._child_lifecycle(child, sid, created)
            # A progress C2C is not final while the child or its downstream is still busy.
            if busy is None or (not busy and (c2c == 'delivered' or (
                latest and latest['state'] in {'failed', 'unknown'}
                and float(latest['finished'] or latest['started']) >= created - 5.0
            ))):
                reason = 'bound_child_finished'
            elif busy:
                rt.pop('idle_since', None)
            else:
                rt.setdefault('idle_since', now)
                if now - rt['idle_since'] >= DEFAULT_CHILD_IDLE_STALL_SECONDS:
                    reason = 'bound_child_finished'
        else:
            # Reuse the same seen_active/startup/exit rules, with no file or remote
            # stall probes and no unit detail attached to the reminder.
            decision = await asyncio.to_thread(inspect_systemd_wakeup_sync, {
                'unit': spec['until_unit_name'], 'scope': spec['bound_unit_scope'],
            }, rt, now)
            rt = decision.get('runtime_state', rt)
            if decision['action'] in {'complete', 'cancel'}:
                reason = 'bound_unit_finished'

        with self.store.tx():
            cur = self.store.db.execute('SELECT state,due_at FROM wakeups WHERE wakeup_id=?', (wid,)).fetchone()
            if not cur or cur['state'] != 'armed' or cur['due_at'] != row['due_at']:
                return
            try:
                session = self.store.session(sid)
            except KeyError:
                session = None
            if not session or session.config.get('public'):
                reason = 'bound_target_unavailable'
            if spec.get('cancel_on_user_turn') and self._timer_has_user_input(sid, created):
                reason = reason or 'user_turn_arrived'
            if reason:
                cancel_wakeup(self.store, sid, wid, reason=reason)
                return

            if now >= rt['next_fire_at']:
                n = rt['fires'] + 1
                label = spec.get('label') or 'bound task'
                text = f'{PROVENANCE_HEADER}\n[periodic {n}/{spec["max_fires"]}] {label}'
                if not session.config.get('semi_public'):
                    text += '\n' + spec['message']
                self._enqueue_wakeup_locked(
                    sid, source_key=f'wakeup:timer:{wid}:{n}', text=text,
                    input_mode=spec['input_mode'], system_notice='wakeup_timer',
                    wakeup_id=wid, request_key=row['request_key'], occurred_at=now,
                )
                rt.update(fires=n, next_fire_at=now + spec['interval_seconds'])
                if n == spec['max_fires']:
                    self.store.db.execute(
                        "UPDATE wakeups SET state='fired',runtime_state=?,fired_at=?,updated_at=? WHERE wakeup_id=?",
                        (dumps(rt), now, now, wid),
                    )
                    return
            self.store.db.execute(
                'UPDATE wakeups SET runtime_state=?,due_at=?,updated_at=? WHERE wakeup_id=?',
                (dumps(rt), min(rt['next_fire_at'], now + DEFAULT_CHILD_POLL_SECONDS), now, wid),
            )

    def _child_has_active_downstream_c2c(self, child_sid: str, parent_sid: str, since_epoch: float) -> bool:
        try:
            parent_target = self.store.session(parent_sid).target
        except KeyError:
            parent_target = None
        lt = self.store.db.execute(
            'SELECT started FROM turns WHERE session_id=? ORDER BY started DESC LIMIT 1',
            (child_sid,),
        ).fetchone()
        floor = (min(since_epoch, float(lt['started'])) if lt and lt['started'] else since_epoch) - 3600.0
        rows = self.store.db.execute(
            "SELECT state, target, target_item, request, created FROM deliveries "
            "WHERE source_session=? AND mode='c2c' AND created >= ? AND state != 'delivery_failed' "
            'ORDER BY created DESC LIMIT 20',
            (child_sid, floor),
        ).fetchall()
        for r in rows:
            req = json.loads(r['request']) if r['request'] else {}
            if isinstance(req, dict) and req.get('system_notice'):
                continue
            try:
                tgt = json.loads(r['target'] or '{}')
            except ValueError:
                tgt = {}
            if parent_target is not None and (
                tgt.get('platform') == parent_target.platform
                and tgt.get('channel') == parent_target.channel
                and (tgt.get('thread') or None) == (parent_target.thread or None)
            ):
                continue
            if r['state'] != 'delivered':
                return True
            ds_sid = self._resolve_c2c_row_dest_session(r)
            if not ds_sid or ds_sid in {child_sid, parent_sid}:
                continue
            reply_status = self._child_c2c_status_to_session(ds_sid, child_sid, float(r['created']))
            if reply_status == 'delivered':
                continue
            if reply_status == 'in_flight' or self.store.active_turn(ds_sid):
                return True
            if self.store.db.execute(
                "SELECT 1 FROM inbox WHERE session_id=? AND state IN ('preparing','queued','staged','processing') AND control IS NULL LIMIT 1",
                (ds_sid,),
            ).fetchone():
                return True
            if self.store.db.execute(
                "SELECT 1 FROM wakeups WHERE session_id=? AND state='armed' LIMIT 1",
                (ds_sid,),
            ).fetchone():
                return True
        return False

    def _child_lifecycle(self, child_sid, parent_sid, created_at):
        parent_c2c = self._child_c2c_status_to_session(child_sid, parent_sid, created_at)
        try:
            self.store.session(child_sid)
        except KeyError:
            return parent_c2c, None, None, None, None, None
        active_turn = self.store.active_turn(child_sid)
        pending_inbox = self.store.db.execute(
            "SELECT 1 FROM inbox WHERE session_id=? AND state IN ('preparing','queued','staged','processing') AND control IS NULL LIMIT 1",
            (child_sid,),
        ).fetchone()
        child_armed_wakeup = self.store.db.execute(
            "SELECT request_key, kind FROM wakeups WHERE session_id=? AND state='armed' LIMIT 1",
            (child_sid,),
        ).fetchone()
        latest_turn = self.store.db.execute(
            'SELECT turn_id, state, started, finished, result FROM turns WHERE session_id=? ORDER BY started DESC LIMIT 1',
            (child_sid,),
        ).fetchone()

        busy = bool(active_turn or pending_inbox or child_armed_wakeup or parent_c2c == 'in_flight'
                    or self._child_has_active_downstream_c2c(child_sid, parent_sid, created_at))
        return parent_c2c, active_turn, pending_inbox, child_armed_wakeup, latest_turn, busy

    def _evaluate_child_row(self, row: Any, now: float) -> None:
        spec = json.loads(row['spec'])
        rt = json.loads(row['runtime_state'] or '{}')
        wakeup_id = row['wakeup_id']
        parent_sid = row['session_id']
        child_sid = spec['watch_session']
        created_at = float(row['created_at'])

        parent_c2c, active_turn, pending_inbox, child_armed_wakeup, latest_turn, busy = (
            self._child_lifecycle(child_sid, parent_sid, created_at)
        )
        if parent_c2c == 'delivered' or busy is None:
            cancel_wakeup(self.store, parent_sid, wakeup_id, reason=(
                'child_c2c_received' if parent_c2c == 'delivered' else 'child_session_missing'
            ))
            return

        from .spin_guard import Metrics, projection
        spin = projection(active_turn)
        interrupted = self.store.db.execute(
            "SELECT * FROM turns WHERE session_id=? AND state='interrupted' AND finished>=? "
            "AND result=? ORDER BY finished DESC LIMIT 1",
            (child_sid, created_at, dumps({'code': 'spin_guard_repeated_failure'})),
        ).fetchone()
        fire_event: str | None = None
        detail_line = ''
        if interrupted:
            fire_event = 'child_spin_interrupted'
            detail_line = f"Child {child_sid} interrupted after repeated identical failures; check saved progress."
        elif (
            not busy
            and latest_turn
            and latest_turn['state'] in {'failed', 'unknown'}
            and latest_turn['turn_id'] != rt.get('ignored_failed_turn_id')
            and float(latest_turn['finished'] or latest_turn['started']) >= created_at - 5.0
        ):
            fire_event = 'child_failed'
            detail_line = (
                f"Child session {spec.get('label')} ({child_sid}) entered terminal failure state={latest_turn['state']} "
                f"(turn_id={latest_turn['turn_id']}) without C2C report."
            )
        else:
            if busy:
                rt['idle_since'] = None
            else:
                if rt.get('idle_since') is None:
                    rt['idle_since'] = now
                idle_stall = float(spec.get('idle_stall_seconds') or 0.0)
                if idle_stall > 0 and (now - float(rt['idle_since'])) >= idle_stall:
                    fire_event = 'child_stalled'
                    detail_line = (
                        f"Child session {spec.get('label')} ({child_sid}) has been silently idle for "
                        f"{round(now - float(rt['idle_since']), 1)}s (no active turn, pending inbox, armed wakeup, or C2C report)."
                    )

        eta_epoch = float(rt.get('eta_epoch') or (created_at + float(spec.get('eta_seconds', DEFAULT_CHILD_ETA_SECONDS))))
        if fire_event is None and now >= eta_epoch:
            fire_event = 'child_eta'
            parked_desc = (
                f"running turn {active_turn['turn_id']}"
                if active_turn
                else f"parked on armed wakeup ({child_armed_wakeup['kind']}:{child_armed_wakeup['request_key']})"
                if child_armed_wakeup
                else 'queued inbox pending'
                if pending_inbox
                else 'idle'
            )
            detail_line = (
                f"Child session {spec.get('label')} ({child_sid}) reached ETA checkpoint "
                f"({spec.get('eta_seconds')}s) without C2C completion; current state: {parked_desc}."
            )

        with self.store.tx():
            cur = self.store.db.execute('SELECT state FROM wakeups WHERE wakeup_id=?', (wakeup_id,)).fetchone()
            if not cur or cur['state'] != 'armed':
                return
            # An advisory must not consume the completion/ETA watch.
            if (not fire_event and spin and spin.get('spin_state') == 'spinning'
                    and spin.get('mode') in ('steer', 'steer_and_interrupt')
                    and rt.get('spin_warned') != active_turn['turn_id']):
                metrics = Metrics(**{k: spin[k] for k in Metrics.__annotations__ if k in spin})
                self._enqueue_wakeup_locked(
                    parent_sid,
                    source_key=f"wakeup:child_spin_warning:{parent_sid}:{active_turn['turn_id']}",
                    text=f"{PROVENANCE_HEADER}\n[Wakeup event: child_spin_warning] {child_sid} {metrics.summary()}",
                    input_mode=spec.get('input_mode', 'queue'),
                    system_notice='wakeup_child_spin_warning', wakeup_id=wakeup_id,
                    request_key=row['request_key'], occurred_at=now, extra_ctx={'watch_session': child_sid},
                )
                rt['spin_warned'] = active_turn['turn_id']
            if fire_event is not None:
                lines = [
                    PROVENANCE_HEADER,
                    f"[Wakeup kind: child_session | event: {fire_event} | key: {row['request_key']}]",
                    detail_line,
                ]
                if spec.get('note'):
                    lines.append(f"Context note: {spec['note']}")
                self._enqueue_wakeup_locked(
                    parent_sid,
                    source_key=f'wakeup:{fire_event}:{wakeup_id}',
                    text='\n'.join(lines),
                    input_mode=spec.get('input_mode', 'queue'),
                    system_notice=f'wakeup_{fire_event}',
                    wakeup_id=wakeup_id,
                    request_key=row['request_key'],
                    occurred_at=now,
                    extra_ctx={'watch_session': child_sid},
                )
                self.store.db.execute(
                    "UPDATE wakeups SET state='fired',runtime_state=?,fired_at=?,updated_at=? WHERE wakeup_id=?",
                    (dumps(rt), now, now, wakeup_id),
                )
            else:
                next_due = min(eta_epoch, now + float(spec.get('poll_seconds', DEFAULT_CHILD_POLL_SECONDS)))
                self.store.db.execute(
                    'UPDATE wakeups SET runtime_state=?,due_at=?,updated_at=? WHERE wakeup_id=?',
                    (dumps(rt), next_due, now, wakeup_id),
                )

    async def _evaluate_systemd_row(self, row: Any, now: float) -> None:
        spec = json.loads(row['spec'])
        rt = json.loads(row['runtime_state'] or '{}')
        wakeup_id = row['wakeup_id']
        sid = row['session_id']

        decision = await asyncio.to_thread(inspect_systemd_wakeup_sync, spec, rt, now)
        action = decision['action']
        if action == 'cancel':
            cancel_wakeup(self.store, sid, wakeup_id, reason=decision.get('reason', 'job_cancelled'))
            return

        meta = _read_json_safe(spec.get('meta_path')) if row['request_key'].startswith('gpu-bg:') else None
        booking_id = (meta or {}).get('booking_id')
        with _booking_wakeup_owner(row, booking_id=booking_id, redirect=True) as (sid, busy), self.store.tx():
            if busy or not sid:
                return
            # Re-check the destination classification at delivery.
            if sid != row['session_id']:
                try:
                    if self.store.session(sid).config.get('public'):
                        return
                except KeyError:
                    return
            cur = self.store.db.execute('SELECT state FROM wakeups WHERE wakeup_id=?', (wakeup_id,)).fetchone()
            if not cur or cur['state'] != 'armed':
                return
            if action == 'complete':
                text = _format_unit_completion_text(row, spec, decision)
                self._enqueue_wakeup_locked(
                    sid,
                    source_key=f'wakeup:done:{wakeup_id}',
                    text=text,
                    input_mode=spec.get('input_mode', 'queue'),
                    system_notice='wakeup_unit_completed',
                    wakeup_id=wakeup_id,
                    request_key=row['request_key'],
                    occurred_at=now,
                    extra_ctx={'unit': spec['unit'], 'outcome': decision['outcome'], 'exit_code': decision['exit_code']},
                )
                self.store.db.execute(
                    "UPDATE wakeups SET state='fired',runtime_state=?,fired_at=?,updated_at=? WHERE wakeup_id=?",
                    (dumps(decision['runtime_state']), now, now, wakeup_id),
                )
                return

            if action == 'alert_and_keep':
                for alert in decision.get('alerts') or ():
                    suffix = f"{alert['kind']}:{alert.get('identity', alert.get('progress_epoch', 0))}"
                    self._enqueue_wakeup_locked(
                        sid,
                        source_key=f'wakeup:{suffix}:{wakeup_id}',
                        text=_format_unit_alert_text(row, spec, alert),
                        input_mode=spec.get('input_mode', 'queue'),
                        system_notice=f"wakeup_unit_{alert['kind']}",
                        wakeup_id=wakeup_id,
                        request_key=row['request_key'],
                        occurred_at=now,
                        extra_ctx={'unit': spec['unit']},
                    )
            self.store.db.execute(
                'UPDATE wakeups SET runtime_state=?,due_at=?,updated_at=? WHERE wakeup_id=?',
                (dumps(decision['runtime_state']), float(decision['next_due']), now, wakeup_id),
            )

    async def once(self, *, now: float | None = None) -> int:
        ts = time.time() if now is None else float(now)
        if ts - self._last_prune >= 600.0:
            try:
                prune_terminal_wakeups(self.store, now=ts)
            except Exception as exc:
                log.warning('WakeupSupervisor prune failed: %s', exc)
            self._last_prune = ts

        due_rows = self.store.db.execute(
            "SELECT * FROM wakeups WHERE state='armed' AND due_at <= ? ORDER BY due_at ASC LIMIT 50",
            (ts,),
        ).fetchall()
        processed = 0
        for row in due_rows:
            wid = row['wakeup_id']
            inc_key = f'wakeup:{wid}'
            try:
                kind = row['kind']
                if kind == 'timer':
                    spec = json.loads(row['spec'])
                    if 'interval_seconds' in spec:
                        await self._evaluate_periodic_row(row, spec, ts)
                    else:
                        self._evaluate_timer_row(row, ts)
                elif kind == 'child_session':
                    self._evaluate_child_row(row, ts)
                elif kind == 'systemd_unit':
                    await self._evaluate_systemd_row(row, ts)
                else:
                    cancel_wakeup(self.store, row['session_id'], wid, reason='unsupported_kind')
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

    async def run(self) -> None:
        from .scheduling.clock import run_clock
        await run_clock(self.once, interval=self.interval, stop=self.stop,
                        failed=lambda exc: log.warning('WakeupSupervisor loop error: %s', exc))
