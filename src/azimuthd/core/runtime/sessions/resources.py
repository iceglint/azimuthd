"""Session memory budget management, external host supervisor, and C2C parent alerts."""
from __future__ import annotations

from azimuthd.tools.process.environment import env_value
from azimuthd.core.edge.ports.paths import setting as deployment_setting
import asyncio
from dataclasses import asdict, replace
import inspect
import json
import os
from pathlib import Path
import time
import uuid

from azimuthd.core.edge.ports.contracts import CortexError, Part, Target
from azimuthd.core.policy.routes.route_view import configured_field_access
from azimuthd.core.runtime.sessions.ledger_retry import LedgerWrites, run_sqlite_tick_loop
from azimuthd.core.edge.ports.retry_observer import DEFAULT_RETRY_GRACE_SECONDS
from azimuthd.core.runtime.sessions.memory_events import MemoryEventWake
from azimuthd.core.edge.ports.harness_registry import sweep_host_tool_descendants
from azimuthd.core.edge.ports.retry_observer import RETRY_INITIAL_SECONDS


def format_bytes_human(num_bytes: int | None) -> str:
    if not isinstance(num_bytes, int) or num_bytes < 0:
        return 'unknown'
    gib = 1024 ** 3
    mib = 1024 ** 2
    if num_bytes >= gib and num_bytes % mib == 0:
        val = num_bytes / gib
        return f'{int(val)} GiB' if val.is_integer() else f'{val:.2f} GiB'
    return f'{round(num_bytes / mib, 1)} MiB'


def auto_expand_ceiling(policy: dict, grant: dict | None, configured_floor: int | None = None) -> int:
    default_cap = int(policy.get('auto_expand_max_bytes') or (4 * 1024 ** 3))
    explicit = int((grant or {}).get('explicit_bytes') or 0)
    if isinstance(grant, dict) and grant.get('source') != 'auto' and explicit == 0:
        explicit = int(grant.get('target_bytes') or 0)
    floor = int(configured_floor or 0)
    return max(default_cap, explicit, floor)


def session_used_for_growth(module, session_state: dict) -> int | None:
    if hasattr(module, 'session_pressure_bytes'):
        pressure_used = module.session_pressure_bytes(session_state)
        if isinstance(pressure_used, int):
            return pressure_used
    used = session_state.get('memory.stat.anon')
    if used is None:
        used = session_state.get('memory.current')
    swap = session_state.get('memory.swap.current') or 0
    return (used + swap) if isinstance(used, int) else None


def _growth_applied(result, limit, target):
    actual = result.get('actual_limit_bytes')
    return (isinstance(actual, int) and
            (actual >= target or (result.get('status') == 'approved' and actual > limit)))


async def _request_after_idle_reclaim(request, cfg, target, *, reclaim=None, **kwargs):
    """Never retire under admission.lock; every retry makes a fresh locked decision."""
    from azimuthd.core.runtime.sessions.budget_domain import MEMORY_PRESSURE_REASONS, swap_only_pressure

    result = await asyncio.to_thread(request, cfg, target, **kwargs)
    while (reclaim is not None and result.get('status') == 'deferred'
           and MEMORY_PRESSURE_REASONS.intersection(result.get('reasons', ()))):
        previous = result
        swap_only = swap_only_pressure(previous['reasons'])
        retired = await reclaim(swap_only=swap_only)
        result = await asyncio.to_thread(request, cfg, target, **kwargs)
        # PSI's rolling averages cannot drop immediately after a retire.
        # Reconsider on the next scheduling attempt rather than draining warm
        # workers to chase a stale average in this same request.
        if not retired or not swap_only:
            break
        keys = {'host_swap_exhaustion': 'host_swap_free_bytes', 'pool_swap_exhaustion': 'pool_swap_free_bytes'}
        if not any(isinstance(result.get(key), int) and isinstance(previous.get(key), int)
                   and result[key] > previous[key]
                   for reason, key in keys.items() if reason in previous['reasons']):
            break
    return result


async def _request_with_local_idle_reclaim(store, sid, module, cfg, target, **kwargs):
    """Explicit resource API may run outside the dispatcher's process."""
    from azimuthd.core.edge.ports.paths import resolve_state_dir
    from azimuthd.core.runtime.sessions.budget import SharedBudget
    from azimuthd.core.runtime.sessions.pool import WorkerPool

    pool = None

    async def reclaim(*, swap_only):
        nonlocal pool
        if pool is None:
            pool = WorkerPool(None, resolve_state_dir(), store=store, budget=SharedBudget(cfg, module=module))
        return await pool.reclaim_idle(exclude=sid, swap_only=swap_only)

    try:
        return await _request_after_idle_reclaim(module.request_memory, cfg, target, reclaim=reclaim, **kwargs)
    finally:
        if pool is not None:
            await pool.detach()


def _safe_shrink_tiers(policy, used, tools_used, floor, limit):
    from azimuthd.core.runtime.sessions.budget_domain import memory_tiers_catalog, subgroup_limits

    startup = int(policy.get('startup_bytes') or 0)
    tiers = {row['bytes'] for row in memory_tiers_catalog(policy).values()}
    for tier in sorted({floor, *tiers}):
        if not floor <= tier < limit or used + max(startup, tier // 4) > tier:
            continue
        _, _, tools_max = subgroup_limits(tier)
        if tools_used is None or tools_used + max(startup // 2, tools_max // 4) <= tools_max:
            yield tier


def should_post_session_notice(session) -> bool:
    if session is None:
        return False
    cfg = getattr(session, 'config', None) or {}
    if cfg.get('notice_projection') == 'local_only':
        return False
    if cfg.get('observation') or configured_field_access(cfg) != 'private' or cfg.get('ephemeral') or cfg.get('companion'):
        return False
    sid = str(getattr(session, 'session_id', '') or '')
    if sid.startswith('companion:'):
        return False
    scope = str(cfg.get('execution_scope') or '')
    if scope.startswith(('incident:', 'companion:')):
        return False
    return True


NON_COORDINATOR_CHANNELS = frozenset(filter(None, deployment_setting('CORTEX_NON_COORDINATOR_CHANNELS', '').split(',')))


def _valid_parent_candidate(store, child_session_id: str, candidate_sid: str | None):
    if not candidate_sid or not isinstance(candidate_sid, str):
        return None
    candidate_sid = candidate_sid.strip()
    if not candidate_sid or candidate_sid == child_session_id or candidate_sid.startswith('companion:'):
        return None
    try:
        parent = store.session(candidate_sid)
    except KeyError:
        return None
    pcfg = parent.config or {}
    if configured_field_access(pcfg) != 'private' or pcfg.get('ephemeral') or pcfg.get('observation') or pcfg.get('companion'):
        return None
    if parent.target.channel in NON_COORDINATOR_CHANNELS:
        return None
    from azimuthd.core.edge.ports.platform_registry import behavior
    if behavior(parent.target.platform, 'root_cannot_coordinate', parent, default=False):
        return None
    return parent


def _parent_deliveries(store, session_id):
    # An accepted-but-retired receipt never opened the recipient or delegated work.
    return store.db.execute(
        """SELECT d.source_session, d.request FROM deliveries d
           LEFT JOIN inbox i ON i.item_id=d.target_item
           WHERE d.mode='c2c' AND d.request LIKE ?
             AND coalesce(i.disposition,'') NOT IN ('route_inactive','source_inactive')
           ORDER BY d.created DESC LIMIT 10""", (f'%{session_id}%',),
    )


def _is_c2c_spawned_or_dispatched_child(store, session_id: str, child) -> bool:
    """True only when session was created via C2C new_thread or initially opened by C2C work dispatch.

    Owner-started top-level threads (first inbox item kind='user' without c2c_parent_session_id)
    are coordinator/discussion threads watched directly by the owner; lateral peer C2C notes
    sent into them must not turn them into children of peer threads.
    """
    if child is not None and (child.config or {}).get('c2c_parent_session_id'):
        return True
    first_row = store.db.execute(
        """SELECT kind FROM inbox WHERE session_id=?
             AND coalesce(disposition,'') NOT IN ('route_inactive','source_inactive')
           ORDER BY created ASC, rowid ASC LIMIT 1""",
        (session_id,),
    ).fetchone()
    if first_row is not None:
        return first_row['kind'] == 'c2c'
    return _parent_deliveries(store, session_id).fetchone() is not None


def resolve_c2c_parent_session(store, session_id: str, turn_id: str | None = None):
    """Locate the private upstream C2C coordinator session, enforcing a strict 1-hop anti-loop guard."""
    try:
        child = store.session(session_id)
    except KeyError:
        child = None
    if not _is_c2c_spawned_or_dispatched_child(store, session_id, child):
        return None

    if turn_id:
        turn_rows = store.db.execute(
            'SELECT kind, actor, source_context FROM inbox WHERE turn_id=? ORDER BY created DESC, rowid DESC',
            (turn_id,),
        ).fetchall()
        if turn_rows:
            parsed_ctxs = []
            for row in turn_rows:
                try:
                    sctx = json.loads(row['source_context']) if row['source_context'] else {}
                except ValueError:
                    sctx = {}
                parsed_ctxs.append((row['kind'], row['actor'], sctx if isinstance(sctx, dict) else {}))
            if parsed_ctxs and all(bool(sctx.get('system_notice')) for _, _, sctx in parsed_ctxs):
                return None
            for kind, actor, sctx in parsed_ctxs:
                if kind != 'c2c' or sctx.get('system_notice') or sctx.get('caller_service'):
                    continue
                if str(actor or '').startswith('companion:'):
                    continue
                parent = _valid_parent_candidate(store, session_id, sctx.get('source_session'))
                if parent is not None:
                    return parent

    history_rows = store.db.execute(
        """SELECT i.actor, i.source_context FROM inbox i JOIN deliveries d ON d.target_item=i.item_id
           WHERE i.session_id=? AND i.kind='c2c' AND d.mode='c2c'
             AND coalesce(i.disposition,'') NOT IN ('route_inactive','source_inactive')
             AND d.delivery_id=json_extract(i.source_context,'$.delivery_id')
             AND d.source_session=json_extract(i.source_context,'$.source_session')
           ORDER BY i.created DESC, i.rowid DESC""",
        (session_id,),
    ).fetchall()
    for row in history_rows:
        if str(row['actor'] or '').startswith('companion:'):
            continue
        try:
            sctx = json.loads(row['source_context']) if row['source_context'] else {}
        except ValueError:
            continue
        if not isinstance(sctx, dict) or sctx.get('system_notice') or sctx.get('caller_service'):
            continue
        parent = _valid_parent_candidate(store, session_id, sctx.get('source_session'))
        if parent is not None:
            return parent

    if child is not None:
        parent = _valid_parent_candidate(store, session_id, (child.config or {}).get('c2c_parent_session_id'))
        if parent is not None:
            return parent

    if turn_id is None:
        # A pending/failed request is not a coordinator relationship.
        return None
    for row in _parent_deliveries(store, session_id):
        try:
            req = json.loads(row['request']) if row['request'] else {}
        except ValueError:
            continue
        if isinstance(req, dict) and req.get('target_session') == session_id and not req.get('system_notice'):
            parent = _valid_parent_candidate(store, session_id, row['source_session'])
            if parent is not None:
                return parent
    return None


def notify_parent_c2c_event(store, child_session, *, turn_id: str | None, event_kind: str, request_key: str, text: str) -> str | None:
    """Send an idempotent single-hop C2C alert to wake the upstream parent session."""
    sid = child_session.session_id
    try:
        with store.tx():
            child = store.session(sid)
            parent = resolve_c2c_parent_session(store, sid, turn_id)
            if parent is None or (not turn_id and not should_post_session_notice(child)):
                return None
            parts = (Part('text', text=text),)
            request = {'original_parts': [asdict(p) for p in parts],
                       'target_session': parent.session_id, 'system_notice': event_kind}
            if turn_id:
                request['source_turn_id'] = turn_id
            return store.submit_output(sid, request_key, parent.target, parts, mode='c2c',
                                       request=request, source_target=child.target,
                                       parent_alert=not turn_id)
    except PermissionError:
        # A denied notification must not stop the memory supervisor. SQLite
        # contention, in contrast, still belongs to its retry ledger.
        return None


def live_session_execution_group(store, cfg: dict, session_id: str):
    """Return (unit_group_path, owner_row) if session currently owns a live bounded execution cgroup."""
    import sqlite3
    from azimuthd.core.runtime.sessions.pool import alive
    from azimuthd.core.runtime.sessions import budget_domain as bd

    if not cfg.get('enabled'):
        return None, None
    try:
        row = store.db.execute(
            "SELECT session_id, pid, birth, token, state FROM runtime_owners WHERE session_id=?",
            (session_id,),
        ).fetchone()
    except sqlite3.OperationalError:
        return None, None
    if not row or row['state'] in {'closed', 'retired', 'lost'}:
        return None, None
    if not alive(row['pid'], row['birth']):
        return None, None
    group = Path(cfg['cgroup_path']) / bd._unit(row['token'])
    try:
        if not group.exists() or not bd._populated(group):
            return None, None
    except OSError:
        return None, None
    return group, row


def _persist_session_memory_floor(store, session_id: str, limit_bytes: int | None, *, expected=None) -> bool:
    try:
        session = store.session(session_id)
    except KeyError:
        return False
    cfg = dict(session.config or {})
    if expected is not None and (cfg.get('memory_limit_bytes'), cfg.get('memory_limit_granted_at')) != expected:
        return False  # A newer owner grant must not be cleared by deferred cleanup.
    if limit_bytes is None:
        if 'memory_limit_bytes' not in cfg and 'memory_limit_granted_at' not in cfg:
            return False
        cfg.pop('memory_limit_bytes', None)
        cfg.pop('memory_limit_granted_at', None)
    else:
        cfg['memory_limit_bytes'] = int(limit_bytes)
        cfg['memory_limit_granted_at'] = time.time()
    store.put_session(replace(session, config=cfg), default_mode=cfg.get('input_mode', 'steer'))
    return True


async def host_session_resources_status(store, caller_lease: dict, target_session_id: str | None = None) -> dict:
    from azimuthd.core.runtime.sessions import budget_domain as bd

    sid = target_session_id or caller_lease['session_id']
    cfg = bd.policy()
    if not cfg.get('enabled'):
        if sid == caller_lease['session_id']:
            return await worker_operation(store, caller_lease, 'resources/status', {})
        return {'enabled': False, 'session_id': sid, 'reason': 'shared_budget_disabled'}

    session = store.session(sid)
    public = configured_field_access(session.config) == 'public'
    configured = (session.config or {}).get('memory_limit_bytes')
    group, _ = live_session_execution_group(store, cfg, sid)

    def _read():
        if group is not None:
            result = bd.memory_budget_status(cfg, group, public=public)
            result.pop('commands', None)
            result['session_id'] = sid
            result['worker_state'] = 'live'
            result['configured_limit_bytes'] = configured
            result['session'] = bd.group_state(group)
            result['sampled_at'] = time.time()
            return result
        return {
            'enabled': bd.memory_requests_enabled(cfg),
            'session_id': sid,
            'worker_state': 'offline',
            'actual_limit_bytes': configured or cfg['session_max_bytes'],
            'configured_limit_bytes': configured,
            'default_limit_bytes': cfg['session_max_bytes'],
            'auto_expand_max_bytes': cfg.get('auto_expand_max_bytes', bd.DEFAULTS['auto_expand_max_bytes']),
            'min_limit_bytes': min(bd.MIN_SESSION_MEMORY_BYTES, cfg['session_max_bytes']),
            'current_tier': bd.tier_name_for_bytes(configured or cfg['session_max_bytes'], cfg),
            'tiers': bd.memory_tiers_catalog(cfg),
            'sampled_at': time.time(),
        }

    return await asyncio.to_thread(_read)


async def host_session_memory_mutate(
    store,
    caller_lease: dict,
    *,
    target_session_id: str | None = None,
    action: str | None = None,
    target_bytes: int | None = None,
    tier: str | None = None,
    reason: str = '',
) -> dict:
    from azimuthd.core.runtime.sessions import budget_domain as bd

    sid = target_session_id or caller_lease['session_id']
    cross_session = sid != caller_lease['session_id']
    act = str(action or '').strip().lower()
    is_release = act == 'release' or (isinstance(tier, str) and tier.strip().lower() == 'release')
    cfg = bd.policy()
    if not cfg.get('enabled'):
        if not cross_session:
            if is_release:
                return await worker_operation(store, caller_lease, 'memory/request', {'action': 'release', 'reason': reason})
            return await worker_operation(store, caller_lease, 'memory/request', {
                'target_bytes': target_bytes, 'tier': tier, 'reason': reason,
            })
        raise CortexError('no_independent_budget_domain', category='resources')

    default_limit = cfg['session_max_bytes']
    group, _ = live_session_execution_group(store, cfg, sid)
    if is_release:
        had_floor = _persist_session_memory_floor(store, sid, None)
        if group is not None:
            res = await asyncio.to_thread(bd.release_memory, cfg, group=group)
            res['session_id'] = sid
            res['worker_state'] = 'live'
            return res
        return {
            'status': 'released' if had_floor else 'no_grant',
            'changed': had_floor,
            'session_id': sid,
            'worker_state': 'offline',
            'actual_limit_bytes': default_limit,
            'default_limit_bytes': default_limit,
            'reserved_bytes': 0,
        }

    assert isinstance(target_bytes, int) and target_bytes > 0
    min_floor = min(bd.MIN_SESSION_MEMORY_BYTES, default_limit)
    if target_bytes < min_floor:
        return {
            'status': 'below_minimum',
            'reasons': ['target_below_session_minimum'],
            'min_limit_bytes': min_floor,
            'requested_limit_bytes': target_bytes,
            'session_id': sid,
        }
    host = await asyncio.to_thread(bd.host_state)
    if target_bytes > cfg['memory_high_bytes'] or target_bytes > host['total_bytes'] - cfg['host_available_min_bytes']:
        return {
            'status': 'infeasible',
            'reasons': ['target_exceeds_available_pool_or_host'],
            'requested_limit_bytes': target_bytes,
            'session_id': sid,
        }

    if group is not None:
        res = await _request_with_local_idle_reclaim(store, sid, bd, cfg, target_bytes, source='explicit', group=group)
        if res.get('status') == 'approved':
            if cross_session and target_bytes > default_limit:
                _persist_session_memory_floor(store, sid, target_bytes)
            elif target_bytes <= default_limit:
                _persist_session_memory_floor(store, sid, None)
        res['session_id'] = sid
        res['worker_state'] = 'live'
        return res

    # Offline child session: stage explicit floor so next worker launch starts with this claim.
    if target_bytes <= default_limit:
        _persist_session_memory_floor(store, sid, None)
    else:
        _persist_session_memory_floor(store, sid, target_bytes)
    return {
        'status': 'approved',
        'changed': True,
        'direction': 'staged_for_launch',
        'staged_for_launch': True,
        'session_id': sid,
        'worker_state': 'offline',
        'configured_limit_bytes': target_bytes if target_bytes > default_limit else None,
        'actual_limit_bytes': target_bytes,
        'requested_limit_bytes': target_bytes,
        'source': 'explicit',
        'tier': bd.tier_name_for_bytes(target_bytes, cfg),
    }


class MemoryManager:
    def __init__(self, store, session_id, *, module=None, managed=None, idle_release_seconds=120, in_turn_shrink_seconds=None):
        from azimuthd.core.runtime.sessions import budget_domain as shared
        self.module = module or shared
        self.policy = self.module.policy()
        self.managed = (env_value('AZIMUTH_MANAGED_EXECUTION') == '1') if managed is None else managed
        self.external_supervisor = (
            managed is None and env_value('AZIMUTH_EXTERNAL_MEMORY_SUPERVISOR') == '1'
        )
        self.store, self.session_id = store, session_id
        self.stop = asyncio.Event()
        self.active = False
        self.next_try = 0
        self.delay = 1
        self.idle_release_seconds = idle_release_seconds
        self.in_turn_shrink_seconds = (
            self.policy.get('in_turn_shrink_seconds', 120)
            if in_turn_shrink_seconds is None
            else in_turn_shrink_seconds
        )
        self.idle_since = None
        self.idle_wall_at = None
        self.shrink_low_since = {}

    async def status(self):
        if not self.managed:
            return {'enabled': False, 'reason': 'not_an_independent_budget_domain'}

        def snapshot():
            group = self.module.execution_group(self.policy)
            result = self.module.memory_budget_status(self.policy, group)
            result.pop('commands', None)
            result['session'] = self.module.group_state(group)
            result['sampled_at'] = time.time()
            return result

        return await asyncio.to_thread(snapshot)

    async def release(self, *, only_if_tools_empty=False):
        if not self.managed:
            raise CortexError('no_independent_budget_domain', category='resources')
        if not hasattr(self.module, 'release_memory'):
            return {'status': 'unsupported'}
        kwargs = {'only_if_tools_empty': True} if only_if_tools_empty else {}
        return await asyncio.to_thread(self.module.release_memory, self.policy, **kwargs)

    async def request(self, target=None, reason='', *, tier=None, action=None, source='explicit', at_least=False):
        if not self.managed:
            raise CortexError('no_independent_budget_domain', category='resources')
        act = str(action or '').strip().lower()
        raw_tier = str(tier).strip().lower() if isinstance(tier, str) else ''
        raw_target = str(target).strip().lower() if isinstance(target, str) else ''
        if act == 'release' or raw_tier == 'release' or raw_target == 'release':
            return await self.release()
        chosen = tier if tier is not None else target
        if chosen is None:
            raise CortexError('invalid_memory_target', 'target_bytes or tier is required', category='resources')
        if hasattr(self.module, 'parse_memory_target'):
            try:
                parsed = self.module.parse_memory_target(chosen, self.policy)
            except ValueError as exc:
                raise CortexError('invalid_memory_target', str(exc), category='resources') from exc
        else:
            parsed = int(chosen)
        fn = self.module.request_memory
        params = inspect.signature(fn).parameters
        variadic = any(p.kind == inspect.Parameter.VAR_KEYWORD for p in params.values())
        kwargs = {}
        if 'source' in params or variadic:
            kwargs['source'] = source
        if at_least and ('at_least' in params or variadic):
            kwargs['at_least'] = True
        return await _request_with_local_idle_reclaim(self.store, self.session_id, self.module,
                                                     self.policy, parsed, **kwargs)

    async def _maybe_shrink_in_turn(self, state, used, limit, grant, default_limit, now):
        if (not isinstance(self.in_turn_shrink_seconds, (int, float))
                or self.in_turn_shrink_seconds <= 0
                or not isinstance(grant, dict)
                or grant.get('phase') != 'active'
                or grant.get('source') != 'auto'
                or not isinstance(default_limit, int)):
            self.shrink_low_since.clear()
            return
        floor_limit = max(default_limit, int(grant.get('explicit_bytes') or 0))
        if limit <= floor_limit:
            self.shrink_low_since.clear()
            return
        effective = state.get('current_effective_bytes')
        shrink_used = max(used, effective) if isinstance(effective, int) else used
        eligible = _safe_shrink_tiers(self.policy, shrink_used, state.get('tools_shrink_used_bytes'), floor_limit, limit)
        self.shrink_low_since = {c: self.shrink_low_since.get(c, now) for c in eligible}
        ready = [c for c in self.shrink_low_since if now - self.shrink_low_since[c] >= self.in_turn_shrink_seconds]
        if not ready:
            return
        shrink_target = min(ready)
        self.shrink_low_since.clear()
        try:
            await self.request(shrink_target, 'Auto-shrinking unused auto-expanded memory limit in turn', source='auto')
        except Exception:
            pass

    async def tick(self):
        if not self.managed or self.external_supervisor:
            return
        now = time.monotonic()
        if not self.active:
            self.shrink_low_since.clear()
            if self.idle_since is None:
                self.idle_since = now
                self.idle_wall_at = time.time()
            elif hasattr(self.module, 'release_memory') and now - self.idle_since >= self.idle_release_seconds:
                try:
                    state = await self.status()
                    grant = state.get('grant')
                    if state.get('enabled') and grant:
                        granted_at = grant.get('granted_at')
                        if isinstance(granted_at, (int, float)) and self.idle_wall_at is not None and granted_at > self.idle_wall_at:
                            self.idle_since = now
                            self.idle_wall_at = granted_at
                            return
                        await self.release(only_if_tools_empty=True)
                except Exception:
                    pass
                self.idle_since = now
                self.idle_wall_at = time.time()
            return
        self.idle_since = None
        self.idle_wall_at = None
        if now < self.next_try:
            return
        try:
            state = await self.status()
            if not state.get('enabled'):
                return
            used = session_used_for_growth(self.module, state['session'])
            limit = state['actual_limit_bytes']
            if not isinstance(limit, int) or not isinstance(used, int):
                return
            grant = state.get('grant')
            default_limit = state.get('default_limit_bytes') or self.policy.get('session_max_bytes')
            startup = int(self.policy.get('startup_bytes') or 0)
            if (isinstance(grant, dict) and grant.get('phase') == 'release_pending'
                    and isinstance(default_limit, int) and hasattr(self.module, 'release_memory')
                    and used + min(startup, default_limit // 4) <= default_limit):
                await self.release()
                state = await self.status()
                limit = state['actual_limit_bytes']
                grant = state.get('grant')
                if not isinstance(limit, int):
                    return
            headroom = max(startup, limit // 4)
            if limit - used >= headroom:
                if self.store.db.execute('SELECT 1 FROM incidents WHERE incident_key=? AND resolved IS NULL', ('memory:' + self.session_id,)).fetchone():
                    self.store.resolved('memory:' + self.session_id, {
                        'functional_check': 'memory_headroom', 'result': 'passed',
                        'actual_limit_bytes': limit, 'used_bytes': used, 'headroom_bytes': limit - used,
                    })
                self.delay = 1
                await self._maybe_shrink_in_turn(state, used, limit, grant, default_limit, now)
                return
            self.shrink_low_since.clear()
            auto_cap = auto_expand_ceiling(self.policy, grant)
            if limit >= auto_cap:
                return
            target = min(auto_cap, limit + max(startup, limit // 2))
            result = await self.request(target, 'Current task is approaching its verified memory limit',
                                        source='auto', at_least=True)
            if not _growth_applied(result, limit, target):
                raise CortexError('memory_growth_pending', str(result.get('status', 'not_granted')), category='resources', retryable=True)
            self.store.resolved('memory:' + self.session_id, {
                'functional_check': 'memory_limit_growth', 'result': 'passed',
                'actual_limit_bytes': result.get('actual_limit_bytes'), 'requested_limit_bytes': target,
            })
            self.delay = 1
        except Exception as exc:
            self.store.incident('memory:' + self.session_id, {'code': getattr(exc, 'code', type(exc).__name__), 'detail': str(exc)})
            self.next_try = time.monotonic() + self.delay
            self.delay = min(60, self.delay * 2)

    async def run(self):
        while not self.stop.is_set():
            await self.tick()
            try:
                await asyncio.wait_for(self.stop.wait(), 1)
            except TimeoutError:
                pass


class PoolMemorySupervisor:
    """Host-plane memory monitor running in cortex-workers outside session cgroups."""

    def __init__(self, store, *, module=None, interval=0.2, idle_release_seconds=120, live_policy=None, reclaim_idle=None):
        from azimuthd.core.runtime.sessions import budget_domain as shared
        self.store = store
        self.module = module or shared
        self.live_policy = live_policy
        self.interval = interval
        self.idle_release_seconds = idle_release_seconds
        self.stop = asyncio.Event()
        self.memory_wake = MemoryEventWake(self.stop)
        self.reclaim_idle = reclaim_idle
        self.next_psi_sample = 0.0
        self.psi_history = []
        self.started_wall_at = time.time()
        self.idle_since: dict[str, float] = {}
        self.idle_wall_at: dict[str, float] = {}
        self.had_active_turn: set[str] = set()
        self.shrink_low_since: dict[str, dict[int, float]] = {}
        self.backoff_until: dict[str, tuple[float, float]] = {}
        self.seen_tool_oom: dict[str, int] = {}
        self.tool_oom_samples: dict[str, tuple[int, str | None]] = {}
        self.started_monotonic_us = time.monotonic_ns() // 1000
        self.notified_keys: set[str] = set()
        self.expanded_notice_keys: set[str] = set()
        self.ledger = LedgerWrites(store)
        self.floor_releases = {}

    async def _request(self, cfg, target, *, sid, **kwargs):
        async def reclaim(*, swap_only):
            return await self.reclaim_idle(exclude=sid, swap_only=swap_only)

        return await _request_after_idle_reclaim(
            self.module.request_memory, cfg, target, reclaim=reclaim if self.reclaim_idle else None, **kwargs)

    def _notice_committed(self, key, *superseded):
        for value in (key, *superseded):
            self._emit_once(value)

    def _emit_once(self, key: str) -> bool:
        if key in self.notified_keys:
            return False
        self.notified_keys.add(key)
        if len(self.notified_keys) > 4096:
            # Keep bounded memory across months of daemon uptime.
            self.notified_keys = set(list(self.notified_keys)[-2048:])
        return True

    def _already_delivered_key(self, source_session: str, request_key: str) -> bool:
        row = self.store.db.execute(
            'SELECT 1 FROM deliveries WHERE source_session=? AND request_key=? LIMIT 1',
            (source_session, request_key),
        ).fetchone()
        return row is not None

    def _already_delivered_body(self, source_session: str, request_key: str) -> str | None:
        row = self.store.db.execute(
            'SELECT parts FROM deliveries WHERE source_session=? AND request_key=? LIMIT 1',
            (source_session, request_key),
        ).fetchone()
        if row is None:
            return None
        try:
            parts = json.loads(row['parts']) if row['parts'] else []
            return str(parts[0].get('text') or '') if parts and isinstance(parts[0], dict) else ''
        except (ValueError, TypeError, KeyError, IndexError):
            return ''

    def _is_active_turn_sample(self, turn_id: str | None, prev_turn: str | None) -> bool:
        return bool(
            turn_id and turn_id == prev_turn and self.store.db.execute(
                "SELECT 1 FROM turns WHERE turn_id=? AND state='running'", (turn_id,),
            ).fetchone()
        )

    @staticmethod
    def _next_tier_suggestion(limit: int) -> tuple[str, str]:
        gib = 1024 ** 3
        if limit < 6 * gib:
            tier = '6g'
        elif limit < 8 * gib:
            tier = '8g'
        else:
            return (
                '已达共享执行池上限，请改用远端 GPU 或拆分负载。',
                '已达共享执行池上限，请通知该子线程改用远端 GPU 或拆分负载。',
            )
        return (
            f'如需更高本机内存可执行 `azimuthctl memory request {tier} --reason "..."` 或改用远端 GPU。',
            f'你可检查该子线程负载合理性；若确需在本机放行更高内存，可执行：\n'
            f'`azimuthctl memory request {tier} --session {{sid}} --reason "主线程审批提额"`（或通知子线程改用远端 GPU）。',
        )

    def _notify_ceiling_or_oom(self, session, turn_id: str | None, *, kind: str, limit: int, used: int | None, peak: int | None, reason_note: str, grown_limit: int | None = None, execution_wave: str | None = None, wave_counts: tuple[int, int] | None = None):
        sid = session.session_id
        notice = self.store.prepare_notice(
            session, 'memory', kind, turn_id, {'limit': limit, 'peak': peak, 'used': used},
            policy=self.live_policy,
            default='user_summary' if should_post_session_notice(session) else 'local_only',
        )

        def stage_notice(key, text, applied):
            from functools import partial
            self.ledger.stage(key, partial(notice, key=key, summary=text), applied=applied)

        limit_str = format_bytes_human(limit)
        # Reused worker units retain cumulative memory.peak from earlier higher-grant turns;
        # bound reported turn peak to the active limit unless swap overage is within 512 MiB.
        bounded_peak = (
            min(peak, limit)
            if isinstance(peak, int) and peak > limit
            else peak
        )
        eff_peak = max(used or 0, bounded_peak or 0) or used or peak
        peak_str = format_bytes_human(eff_peak)
        self_hint, parent_hint_tpl = self._next_tier_suggestion(limit)
        parent_hint = parent_hint_tpl.replace('{sid}', sid)
        if kind == 'tool_oom':
            identity = execution_wave or turn_id
            base_key = f'tool-oom:{identity}:{limit}'
            self_key = base_key
            if execution_wave is None and turn_id is not None:
                prior_body = None
                key_used = base_key in self.notified_keys or base_key in self.ledger.pending
                if not key_used:
                    prior_body = self._already_delivered_body(sid, base_key)
                    key_used = prior_body is not None
                if key_used:
                    if grown_limit is not None and wave_counts is not None:
                        # A subsequent OOM-with-expansion at the same (turn_id, limit) — e.g. after
                        # in-turn shrink & re-expand, explicit raise, or earlier blocked-expansion —
                        # needs a fresh wave-scoped receipt so the user and Layer 0 can verify it.
                        self_key = f'tool-oom:{turn_id}:{wave_counts[0]}:{wave_counts[1]}:{limit}'
                    elif grown_limit is None and reason_note.startswith('自动扩容受阻：'):
                        prior_was_expanded = (
                            (prior_body is not None and '已自动扩容至 ' in prior_body)
                            or base_key in self.expanded_notice_keys
                        )
                        if prior_was_expanded:
                            self_key = f'tool-oom:{turn_id}:blocked:{limit}'
            if self_key not in self.notified_keys and not self._already_delivered_key(sid, self_key):
                followup = (
                    f'已自动扩容至 {format_bytes_human(grown_limit)}，但被终止的命令不会自动恢复。'
                    if grown_limit is not None else self_hint
                )
                msg = (
                    f'⚠️ 工具子进程触发内存硬上限被终止（OOMKilled，峰值 {peak_str} / 当时会话上限 {limit_str}，{reason_note}）；'
                    f'Agent 宿主仍存活。{followup}'
                )
                if grown_limit is not None and execution_wave is None and turn_id is not None:
                    self.expanded_notice_keys.add(base_key)
                    if len(self.expanded_notice_keys) > 4096:
                        self.expanded_notice_keys = set(list(self.expanded_notice_keys)[-2048:])
                stage_notice(self_key, msg, lambda self_key=self_key: self._notice_committed(
                        self_key, f'mem-pressure:{turn_id}:{limit}', f'parent-pressure:{turn_id}:{limit}'))
            if grown_limit is not None:
                # The local command failed, but there is no admission decision for a parent to make.
                return
            parent_slot = f'parent-tool-oom:{identity}:{limit}'
        else:
            self_key = f'mem-pressure:{turn_id}:{limit}'
            if (not self._already_delivered_key(sid, f'tool-oom:{turn_id}:{limit}')
                    and f'tool-oom:{turn_id}:{limit}' not in self.ledger.pending
                    and self_key not in self.notified_keys
                    and not self._already_delivered_key(sid, self_key)):
                msg = (
                    f'⚠️ 会话自动扩容受池余量限制暂缓（当前上限 {limit_str}，实测占用 {peak_str}，{reason_note}）；'
                    f'{self_hint}'
                )
                stage_notice(self_key, msg, lambda self_key=self_key: self._notice_committed(self_key))
            parent_slot = f'parent-pressure:{turn_id}:{limit}'

        parent_key = f'parent-{kind}:{execution_wave or turn_id}:{limit}'
        if (kind == 'tool_oom' or not self._already_delivered_key(sid, f'parent-tool_oom:{turn_id}:{limit}')) and parent_slot not in self.notified_keys and not self._already_delivered_key(sid, parent_key):
            label = '工具子进程超限被杀（exit 137，子线程宿主仍存活）' if kind == 'tool_oom' else '内存自动扩容受共享池余量限制暂缓'
            when = f'在轮次 `{turn_id}`' if turn_id else '在后台工具运行时'
            parent_msg = (
                f'⚠️ [Cortex 子线程内存告警] 子线程 `{sid}` {when}发生{label}：'
                f'当前上限 {limit_str}，实测占用/峰值 {peak_str}（{reason_note}）。\n'
                f'{parent_hint}'
            )
            self.ledger.stage(parent_slot, notify_parent_c2c_event, self.store, session,
                turn_id=turn_id,
                event_kind=f'child_{kind}',
                request_key=parent_key,
                text=parent_msg,
                applied=lambda parent_slot=parent_slot: self._notice_committed(parent_slot),
            )

    def _notify_pre_transition_tool_oom(self, session, turn_id, *, token, old_limit, grown_limit,
                                        own, prev_count, new_count, prev_start, end_us, active_sample):
        if session is None or new_count <= prev_count:
            return
        execution_wave = (
            None if active_sample else
            f'exec:{token}:{prev_count}:{new_count}:{prev_start}:{end_us}'
        )
        self._notify_ceiling_or_oom(
            session, turn_id if active_sample else None, kind='tool_oom', limit=old_limit,
            used=session_used_for_growth(self.module, own), peak=own.get('memory.peak'),
            reason_note='扩容前已触发工具 OOM', grown_limit=grown_limit,
            execution_wave=execution_wave, wave_counts=(prev_count, new_count),
        )

    async def _handle_tool_oom(self, cfg, group, session, turn_id, *, limit, own, grant,
                               configured_floor, startup, token, prev_count, tools_oom,
                               prev_start, sample_end_us, active_sample):
        auto_cap = auto_expand_ceiling(cfg, grant, configured_floor=configured_floor)
        base_auto_cap = auto_expand_ceiling(cfg, None)
        grown_limit = None
        effective_count = tools_oom
        effective_end_us = sample_end_us
        next_sample_start_us = None
        if limit < auto_cap:
            target = max(configured_floor, min(auto_cap, limit + max(startup, limit // 2)))
            source = 'explicit' if configured_floor >= target else 'auto'
            try:
                res = await self._request(cfg, target, sid=session.session_id if session else None,
                                          source=source, group=group, at_least=True)
            except Exception as exc:
                res = {'status': type(exc).__name__}
            actual = res.get('actual_limit_bytes', target)
            if (res.get('status') == 'approved' and res.get('changed')
                    and isinstance(actual, int) and actual > limit):
                grown_limit = actual
                reason_note = '扩容前已触发工具 OOM'
                if session is not None:
                    self.backoff_until.pop(session.session_id, None)
                pre_sync_count = res.get('tools_oom_before_sync')
                pre_sync_us = res.get('tools_oom_pre_sync_us')
                if isinstance(pre_sync_count, int) and pre_sync_count > effective_count:
                    effective_count = pre_sync_count
                    if isinstance(pre_sync_us, (tuple, list)) and len(pre_sync_us) == 2:
                        next_sample_start_us = int(pre_sync_us[0])
                        effective_end_us = max(effective_end_us, int(pre_sync_us[1]))
                    else:
                        effective_end_us = max(effective_end_us, time.monotonic_ns() // 1000)
            elif res.get('status') == 'approved' and isinstance(actual, int) and actual > limit:
                reason_note = f'发现工具 OOM 时上限已提高至 {format_bytes_human(actual)}'
            else:
                reason_note = f"自动扩容受阻：{','.join(res.get('reasons') or [str(res.get('status'))])}"
                if hasattr(self.module, 'release_soft_throttle'):
                    try:
                        await asyncio.to_thread(self.module.release_soft_throttle, group)
                    except (OSError, RuntimeError):
                        pass
        elif limit > base_auto_cap:
            reason_note = f'已达当前显式上限 {format_bytes_human(limit)}'
        else:
            reason_note = f'已达自动扩容上限 {format_bytes_human(base_auto_cap)}'
        execution_wave = (
            None if active_sample else
            f'exec:{token}:{prev_count}:{effective_count}:{prev_start}:{effective_end_us}'
        )
        if session is not None:
            self._notify_ceiling_or_oom(
                session, turn_id if active_sample else None, kind='tool_oom', limit=limit,
                used=session_used_for_growth(self.module, own), peak=own.get('memory.peak'),
                reason_note=reason_note, grown_limit=grown_limit, execution_wave=execution_wave,
                wave_counts=(prev_count, effective_count),
            )
        return effective_count, next_sample_start_us

    async def _reconcile_post_mutation_tool_oom(
        self, cfg, group, tools_dir, session, turn_id, *, token, old_limit, res,
        own, grant, configured_floor, startup, prev_turn, prev_start,
    ):
        if not isinstance(res, dict) or not res.get('changed'):
            return False
        actual = res.get('actual_limit_bytes')
        if not isinstance(actual, int) or actual == old_limit:
            return False
        prev_count = self.seen_tool_oom.get(token)
        if not isinstance(prev_count, int):
            return False
        pre_sync_count = res.get('tools_oom_before_sync')
        pre_sync_us = res.get('tools_oom_pre_sync_us')
        post_tools_own = self.module.group_state(tools_dir) if tools_dir.exists() else None
        post_end_us = time.monotonic_ns() // 1000
        post_count = (post_tools_own.get('memory.events') or {}).get('oom_kill') if post_tools_own else None
        if not isinstance(pre_sync_count, int):
            pre_sync_count = post_count if isinstance(post_count, int) else None
        if not isinstance(pre_sync_count, int) or pre_sync_count <= prev_count:
            return False
        if isinstance(pre_sync_us, (tuple, list)) and len(pre_sync_us) == 2:
            next_start_us = int(pre_sync_us[0])
            if isinstance(post_count, int) and post_count > pre_sync_count:
                end_us = int(pre_sync_us[1])
            else:
                end_us = max(int(pre_sync_us[1]), post_end_us)
        else:
            next_start_us = post_end_us
            end_us = post_end_us
        active_sample = self._is_active_turn_sample(turn_id, prev_turn)
        if actual > old_limit:
            self._notify_pre_transition_tool_oom(
                session, turn_id, token=token, old_limit=old_limit, grown_limit=actual,
                own=own, prev_count=prev_count, new_count=pre_sync_count,
                prev_start=prev_start, end_us=end_us, active_sample=active_sample,
            )
            self.seen_tool_oom[token] = pre_sync_count
            self.tool_oom_samples[token] = (next_start_us, turn_id)
        else:
            eff_count, handle_start = await self._handle_tool_oom(
                cfg, group, session, turn_id, limit=old_limit, own=own, grant=grant,
                configured_floor=configured_floor, startup=startup, token=token,
                prev_count=prev_count, tools_oom=pre_sync_count,
                prev_start=prev_start, sample_end_us=end_us, active_sample=active_sample,
            )
            self.seen_tool_oom[token] = eff_count
            self.tool_oom_samples[token] = (handle_start if handle_start is not None else next_start_us, turn_id)
        if session is not None:
            self.idle_since.pop(session.session_id, None)
            self.idle_wall_at.pop(session.session_id, None)
        return True

    def _floor_consumed_by_turn(self, sid: str, floor_granted_at: float | None) -> bool:
        if not isinstance(floor_granted_at, (int, float)):
            return True
        row = self.store.db.execute(
            'SELECT MAX(started), MAX(finished) FROM turns WHERE session_id=?',
            (sid,),
        ).fetchone()
        if not row:
            return False
        max_started, max_finished = row[0], row[1]
        # Consumed once a turn either started after floor_granted_at, or was running across floor_granted_at
        # ONLY if floor_granted_at was requested for that in-flight turn? Wait: if parent approved 6g while
        # turn 1 was wrapping up after tool_oom to prepare turn 2, require a turn that STARTED >= floor_granted_at
        # OR >1800s TTL expiry so pre-approved next-turn retries are never wiped before turn 2 starts!
        if isinstance(max_started, (int, float)) and max_started >= floor_granted_at - 0.001:
            return True
        return (time.time() - floor_granted_at) >= 1800.0

    async def _inspect_and_act(self):
        try:
            cfg = self.module.policy()
        except Exception:
            return
        if not cfg.get('enabled') or not self.module.memory_requests_enabled(cfg):
            self.memory_wake.close()
            return
        self.memory_wake.watch(Path(cfg['cgroup_path']) / 'memory.events')
        if time.monotonic() >= self.next_psi_sample and hasattr(self.module, 'sample_psi_history'):
            try:
                self.psi_history = await asyncio.to_thread(self.module.sample_psi_history, cfg, self.psi_history)
            except (OSError, ValueError):
                pass  # No fresh confirmation; hard RAM/Swap guards remain in force.
            self.next_psi_sample = time.monotonic() + self.module.PSI_SAMPLE_SECONDS

        rows = self.store.db.execute(
            "SELECT r.session_id, r.pid, r.birth, r.token, r.state, t.turn_id "
            "FROM runtime_owners r "
            "LEFT JOIN turns t ON t.session_id = r.session_id AND t.state = 'running' "
            "WHERE r.state NOT IN ('closed', 'retired', 'lost')"
        ).fetchall()

        live_tokens = set()
        live_sids = set()
        now = time.monotonic()
        startup = int(cfg.get('startup_bytes') or 0)
        default_limit = int(cfg.get('session_max_bytes') or (1024 ** 3))
        in_turn_shrink = cfg.get('in_turn_shrink_seconds', 120)

        grants, _ = await asyncio.to_thread(self.module.read_growth_grants, cfg)

        for row in rows:
            sid, worker_pid, token, turn_id = row['session_id'], row['pid'], row['token'], row['turn_id']
            group = Path(cfg['cgroup_path']) / self.module._unit(token)
            if not group.exists():
                continue
            live_tokens.add(token)
            live_sids.add(sid)

            # Host-plane fallback sweep for workspace-write (bwrap) and direct execve tool descendants
            await asyncio.to_thread(sweep_host_tool_descendants, group, worker_pid)

            own = self.module.group_state(group)
            limit = own.get('memory.max')
            if not isinstance(limit, int):
                continue
            tools_dir = group / 'tools'
            sample_start_us = time.monotonic_ns() // 1000
            tools_own = self.module.group_state(tools_dir) if tools_dir.exists() else None
            sample_end_us = time.monotonic_ns() // 1000
            grant = grants.get(group.name)

            try:
                session_obj = self.store.session(sid)
            except KeyError:
                session_obj = None
            sess_cfg = (session_obj.config or {}) if session_obj is not None else {}
            configured_floor = int(sess_cfg.get('memory_limit_bytes') or 0)
            floor_granted_at = sess_cfg.get('memory_limit_granted_at')
            if self.floor_releases.get(sid) == (configured_floor, floor_granted_at):
                configured_floor = 0  # The cgroup release succeeded; only bookkeeping is pending.

            tools_oom = (tools_own.get('memory.events') or {}).get('oom_kill') if tools_own else None
            if isinstance(tools_oom, int):
                prev_count = self.seen_tool_oom.get(token)
                prev_start, prev_turn = self.tool_oom_samples.get(token, (self.started_monotonic_us, turn_id))
                if prev_count is None:
                    try:
                        inherited = group.stat().st_mtime < (self.started_wall_at - 1.0)
                    except OSError:
                        inherited = False
                    prev_count = tools_oom if inherited else 0
                if tools_oom > prev_count:
                    # The previous poll may belong to a different turn. Bind
                    # the delta to the execution and observation window, not
                    # to a fabricated previous/next turn.
                    active_sample = self._is_active_turn_sample(turn_id, prev_turn)
                    cursor_count = prev_count
                    cursor_start = prev_start
                    transitions = (grant or {}).get('limit_transitions') if isinstance(grant, dict) else None
                    if isinstance(transitions, list):
                        pending_tr = [
                            tr for tr in transitions
                            if isinstance(tr, dict)
                            and isinstance(tr.get('tools_oom'), int)
                            and isinstance(tr.get('from_bytes'), int)
                            and isinstance(tr.get('to_bytes'), int)
                            and cursor_count < tr['tools_oom'] <= tools_oom
                        ]
                        for tr in sorted(pending_tr, key=lambda item: item['tools_oom']):
                            tr_oom = tr['tools_oom']
                            if tr_oom <= cursor_count:
                                continue
                            tr_from = tr['from_bytes']
                            tr_to = tr['to_bytes']
                            tr_start = tr.get('start_us')
                            tr_end = tr.get('end_us')
                            if isinstance(tr_end, int):
                                wave_end_us = tr_end if tools_oom > tr_oom else max(tr_end, sample_end_us)
                            else:
                                wave_end_us = sample_end_us
                            if tr_to > tr_from:
                                self._notify_pre_transition_tool_oom(
                                    session_obj, turn_id, token=token, old_limit=tr_from, grown_limit=tr_to,
                                    own=own, prev_count=cursor_count, new_count=tr_oom,
                                    prev_start=cursor_start, end_us=wave_end_us, active_sample=active_sample,
                                )
                            else:
                                await self._handle_tool_oom(
                                    cfg, group, session_obj, turn_id, limit=tr_from, own=own, grant=grant,
                                    configured_floor=configured_floor, startup=startup, token=token,
                                    prev_count=cursor_count, tools_oom=tr_oom,
                                    prev_start=cursor_start, sample_end_us=wave_end_us, active_sample=active_sample,
                                )
                            cursor_count = tr_oom
                            if isinstance(tr_start, int):
                                cursor_start = tr_start
                    next_sample_start_us = sample_start_us
                    if tools_oom > cursor_count:
                        eff_count, handle_start = await self._handle_tool_oom(
                            cfg, group, session_obj, turn_id, limit=limit, own=own, grant=grant,
                            configured_floor=configured_floor, startup=startup, token=token,
                            prev_count=cursor_count, tools_oom=tools_oom,
                            prev_start=cursor_start, sample_end_us=sample_end_us, active_sample=active_sample,
                        )
                        cursor_count = eff_count
                        if handle_start is not None:
                            next_sample_start_us = handle_start
                    self.seen_tool_oom[token] = cursor_count
                    self.tool_oom_samples[token] = next_sample_start_us, turn_id
                    self.idle_since.pop(sid, None)
                    self.idle_wall_at.pop(sid, None)
                    continue
                self.seen_tool_oom[token] = tools_oom
                self.tool_oom_samples[token] = sample_start_us, turn_id

            if not turn_id:
                self.shrink_low_since.pop(sid, None)
                if configured_floor > limit and now >= self.backoff_until.get(sid, (0.0, 1.0))[0]:
                    try:
                        f_res = await self._request(cfg, configured_floor, sid=sid,
                                                    source='explicit', group=group, at_least=True)
                        if f_res.get('status') == 'approved':
                            await self._reconcile_post_mutation_tool_oom(
                                cfg, group, tools_dir, session_obj, None, token=token,
                                old_limit=limit, res=f_res, own=own, grant=grant,
                                configured_floor=configured_floor, startup=startup,
                                prev_turn=None, prev_start=sample_start_us,
                            )
                    except Exception:
                        pass
                if sid not in self.idle_since:
                    self.idle_since[sid] = now
                    self.idle_wall_at[sid] = time.time()
                idle_start = self.idle_since[sid]
                if now - idle_start >= self.idle_release_seconds and (grant or limit > default_limit):
                    from azimuthd.core.runtime.sessions.budget_domain import tools_quiescent

                    if not tools_quiescent(group):
                        self.idle_since.pop(sid, None)
                        self.idle_wall_at.pop(sid, None)
                        continue
                    if configured_floor > default_limit and not self._floor_consumed_by_turn(sid, floor_granted_at):
                        self.idle_since[sid] = now
                        continue
                    granted_at = (grant or {}).get('granted_at')
                    idle_wall = self.idle_wall_at.get(sid)
                    if isinstance(granted_at, (int, float)) and idle_wall is not None and granted_at > idle_wall:
                        self.idle_since[sid] = now
                        self.idle_wall_at[sid] = granted_at
                    else:
                        try:
                            res = await asyncio.to_thread(self.module.release_memory, cfg, group=group,
                                                          only_if_tools_empty=True)
                            if res.get('status') in {'released', 'no_grant'}:
                                await self._reconcile_post_mutation_tool_oom(
                                    cfg, group, tools_dir, session_obj, None, token=token,
                                    old_limit=limit, res=res, own=own, grant=grant,
                                    configured_floor=configured_floor, startup=startup,
                                    prev_turn=None, prev_start=sample_start_us,
                                )
                                if configured_floor > 0:
                                    expected = (configured_floor, floor_granted_at)
                                    self.floor_releases[sid] = expected
                                    self.ledger.stage('floor:'+sid, _persist_session_memory_floor,
                                        self.store, sid, None, expected=expected,
                                        applied=lambda sid=sid: self.floor_releases.pop(sid, None))
                                self.had_active_turn.discard(sid)
                        except Exception:
                            pass
                        self.idle_since[sid] = now
                        self.idle_wall_at[sid] = time.time()
                continue

            self.idle_since.pop(sid, None)
            self.idle_wall_at.pop(sid, None)
            self.had_active_turn.add(sid)
            used = session_used_for_growth(self.module, own)
            if not isinstance(used, int):
                continue

            tools_near = False
            if tools_own and isinstance(tools_own.get('memory.max'), int):
                t_max = tools_own['memory.max']
                t_used = session_used_for_growth(self.module, tools_own) or 0
                tools_near = (t_max - t_used) < max(startup // 2, t_max // 4)

            due, delay = self.backoff_until.get(sid, (0.0, 1.0))
            if configured_floor > limit and now >= due:
                old_limit = limit
                try:
                    f_res = await self._request(cfg, configured_floor, sid=sid,
                                                source='explicit', group=group, at_least=True)
                    if f_res.get('status') == 'approved':
                        limit = f_res.get('actual_limit_bytes', limit)
                        if f_res.get('changed'):
                            grant = {'phase': 'active', 'source': 'explicit', 'target_bytes': limit, 'explicit_bytes': limit}
                        self.backoff_until.pop(sid, None)
                        await self._reconcile_post_mutation_tool_oom(
                            cfg, group, tools_dir, session_obj, turn_id, token=token,
                            old_limit=old_limit, res=f_res, own=own, grant=grant,
                            configured_floor=configured_floor, startup=startup,
                            prev_turn=turn_id, prev_start=sample_start_us,
                        )
                    else:
                        self.backoff_until[sid] = (now + delay, min(15.0, delay * 2))
                except Exception:
                    self.backoff_until[sid] = (now + delay, min(15.0, delay * 2))

            auto_cap = auto_expand_ceiling(cfg, grant, configured_floor=configured_floor)

            due, delay = self.backoff_until.get(sid, (0.0, 1.0))
            if now < due:
                if configured_floor > limit and tools_own and limit < auto_cap:
                    if tools_near and tools_own.get('memory.high') is not None and hasattr(self.module, 'release_soft_throttle'):
                        await asyncio.to_thread(self.module.release_soft_throttle, group)
                    elif not tools_near and tools_own.get('memory.high') is None and hasattr(self.module, 'restore_tools_throttle'):
                        await asyncio.to_thread(self.module.restore_tools_throttle, cfg, group, limit)
                continue

            if (isinstance(grant, dict) and grant.get('phase') == 'release_pending'
                    and used + min(startup, default_limit // 4) <= default_limit):
                try:
                    r_res = await asyncio.to_thread(self.module.release_memory, cfg, group=group)
                    await self._reconcile_post_mutation_tool_oom(
                        cfg, group, tools_dir, session_obj, turn_id, token=token,
                        old_limit=limit, res=r_res, own=own, grant=grant,
                        configured_floor=configured_floor, startup=startup,
                        prev_turn=turn_id, prev_start=sample_start_us,
                    )
                except Exception:
                    pass
                continue

            headroom = max(startup, limit // 4)
            if (limit - used) >= headroom and not tools_near:
                if (limit < auto_cap and sid in self.backoff_until and tools_own
                        and tools_own.get('memory.high') is None and hasattr(self.module, 'restore_tools_throttle')):
                    await asyncio.to_thread(self.module.restore_tools_throttle, cfg, group, limit)
                if self.store.db.execute('SELECT 1 FROM incidents WHERE incident_key=? AND resolved IS NULL', ('memory:' + sid,)).fetchone():
                    self.ledger.stage('resolved:'+sid, self.store.resolved, 'memory:' + sid, {
                        'functional_check': 'memory_headroom', 'result': 'passed',
                        'actual_limit_bytes': limit, 'used_bytes': used, 'headroom_bytes': limit - used,
                    })
                self.backoff_until.pop(sid, None)
                floor_limit = max(default_limit, int((grant or {}).get('explicit_bytes') or 0), configured_floor)
                if (isinstance(in_turn_shrink, (int, float)) and in_turn_shrink > 0 and limit > floor_limit
                        and isinstance(grant, dict) and grant.get('phase') == 'active'
                        and grant.get('source') == 'auto'):
                    from azimuthd.core.runtime.sessions.budget_domain import effective_memory_bytes
                    shrink_used = max(used, effective_memory_bytes(own) or 0)
                    tools_shrink_used = (max(session_used_for_growth(self.module, tools_own) or 0,
                                             effective_memory_bytes(tools_own) or 0) if tools_own else None)
                    eligible = _safe_shrink_tiers(cfg, shrink_used, tools_shrink_used, floor_limit, limit)
                    tracked = self.shrink_low_since.get(sid, {})
                    tracked = {c: tracked.get(c, now) for c in eligible}
                    self.shrink_low_since[sid] = tracked
                    ready = [c for c in tracked if now - tracked[c] >= in_turn_shrink]
                    if ready:
                        self.shrink_low_since.pop(sid, None)
                        try:
                            s_res = await asyncio.to_thread(self.module.request_memory, cfg, min(ready), source='auto', group=group)
                            await self._reconcile_post_mutation_tool_oom(
                                cfg, group, tools_dir, session_obj, turn_id, token=token,
                                old_limit=limit, res=s_res, own=own, grant=grant,
                                configured_floor=configured_floor, startup=startup,
                                prev_turn=turn_id, prev_start=sample_start_us,
                            )
                        except Exception:
                            pass
                else:
                    self.shrink_low_since.pop(sid, None)
                continue

            self.shrink_low_since.pop(sid, None)
            if limit >= auto_cap:
                # At >= auto_cap, soft throttling is already released (memory.high=max);
                # passing commands that fit below tools/memory.max must NOT emit false-positive
                # warnings or wake C2C parents. Real OOMs trigger tool_oom immediately above.
                continue

            target = max(configured_floor, min(auto_cap, limit + max(startup, limit // 2)))
            req_src = 'explicit' if configured_floor >= target else 'auto'
            try:
                res = await self._request(cfg, target, sid=sid, source=req_src, group=group, at_least=True)
                if not _growth_applied(res, limit, target):
                    reasons = ','.join(res.get('reasons') or [str(res.get('status', 'not_granted'))])
                    self.ledger.stage('incident:'+sid, self.store.incident, 'memory:' + sid, {'code': 'memory_growth_pending', 'detail': reasons})
                    self.backoff_until[sid] = (now + delay, min(15.0, delay * 2))
                    if hasattr(self.module, 'release_soft_throttle'):
                        await asyncio.to_thread(self.module.release_soft_throttle, group)
                    if (limit - used) <= max(128 * 1024 ** 2, limit // 10) or tools_near:
                        if session_obj is not None:
                            self._notify_ceiling_or_oom(
                                session_obj, turn_id, kind='memory_deferred', limit=limit,
                                used=used, peak=own.get('memory.peak'),
                                reason_note=f'共享池/宿主机余量不足暂缓扩容（{reasons}）',
                            )
                else:
                    self.ledger.stage('resolved:'+sid, self.store.resolved, 'memory:' + sid, {
                        'functional_check': 'memory_limit_growth', 'result': 'passed',
                        'actual_limit_bytes': res.get('actual_limit_bytes'), 'requested_limit_bytes': target,
                    })
                    self.backoff_until.pop(sid, None)
                    await self._reconcile_post_mutation_tool_oom(
                        cfg, group, tools_dir, session_obj, turn_id, token=token,
                        old_limit=limit, res=res, own=own, grant=grant,
                        configured_floor=configured_floor, startup=startup,
                        prev_turn=turn_id, prev_start=sample_start_us,
                    )
            except Exception as exc:
                self.ledger.stage('incident:'+sid, self.store.incident, 'memory:' + sid, {'code': type(exc).__name__, 'detail': str(exc)})
                self.backoff_until[sid] = (now + delay, min(15.0, delay * 2))
                if hasattr(self.module, 'release_soft_throttle'):
                    await asyncio.to_thread(self.module.release_soft_throttle, group)

        for stale_tok in set(self.seen_tool_oom) - live_tokens:
            self.seen_tool_oom.pop(stale_tok, None)
            self.tool_oom_samples.pop(stale_tok, None)
        for stale_sid in set(self.idle_since) - live_sids:
            self.idle_since.pop(stale_sid, None)
            self.idle_wall_at.pop(stale_sid, None)
            self.had_active_turn.discard(stale_sid)
        for stale_sid in set(self.shrink_low_since) - live_sids:
            self.shrink_low_since.pop(stale_sid, None)
        for stale_sid in set(self.backoff_until) - live_sids:
            self.backoff_until.pop(stale_sid, None)

    async def tick(self):
        # Memory safety must still run even while its notice ledger is busy.
        self.ledger.flush(defer_busy=True)
        await self._inspect_and_act()
        self.ledger.flush()

    async def run(self):
        try:
            await run_sqlite_tick_loop(
                self.store, 'pool-memory:sqlite', self.stop, self.tick,
                interval=lambda: self.interval, busy_delay=RETRY_INITIAL_SECONDS,
                label='pool memory ledger', grace=DEFAULT_RETRY_GRACE_SECONDS,
                functional_check='memory_tick', wait_for_tick=self.memory_wake.wait,
            )
        finally:
            self.memory_wake.close()


async def worker_operation(store, lease, method, payload):
    from azimuthd.core.runtime.sessions.pool import birth
    row = store.db.execute('SELECT * FROM runtime_owners WHERE session_id=?', (lease['session_id'],)).fetchone()
    if not row or row['birth'] != birth(row['pid']) or row['pid'] != lease['context'].get('pid'):
        raise CortexError('execution_owner_unavailable', category='resources', retryable=True)
    path = row['socket_path']
    path = '\0' + path[1:] if path.startswith('@') else path
    reader, writer = await asyncio.wait_for(asyncio.open_unix_connection(path, limit=1024 * 1024), 5)
    try:
        key = uuid.uuid4().hex
        writer.write((json.dumps({'id': key, 'method': method, 'params': payload}) + '\n').encode())
        await writer.drain()
        while True:
            raw = await asyncio.wait_for(reader.readline(), 30)
            if not raw:
                raise CortexError('execution_connection_lost', category='resources', retryable=True)
            result = json.loads(raw)
            if result.get('id') == key:
                if 'error' in result:
                    error = result['error']
                    raise CortexError(error.get('code', 'resource_operation_failed'), error.get('detail', ''), category='resources')
                return result['result']
    finally:
        writer.close()
        await writer.wait_closed()
