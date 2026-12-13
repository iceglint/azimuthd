"""Task-bound context controls and occupancy policy shared by API and runner."""
from __future__ import annotations

import asyncio
import json
from re import search, MULTILINE
import sqlite3
from pathlib import Path


CONTEXT_GUIDANCE = (
    'GET /cortex/v1/context/status for current watermarks, and after delivering a completed task '
    'POST /cortex/v1/context/rebuild with {request_key,mode:"task_close",completed:[...],active:[...]} '
    'to schedule a reset for the next turn. Record conclusions and still-running work; do not poll. '
    'When preparation ends and the next phase only needs artifacts and frozen constraints, cut now. '
    'Use lead-handoff when the Surface supports a separate work thread, otherwise use reset --mode phase_cut. '
    'Use mode:"epoch" only for an intentional topic reset.'
)
SLACK_TOPIC_GUIDANCE = (
    'Use lead-handoff for a major phase/topic change or a saturated conversation.'
)


WATERMARKS = dict(task_close_tokens=80_000, task_close_delta=35_000,
                  idle_tokens=120_000, busy_tokens=160_000, hint_tokens=100_000)


def surface_behavior(session, action, *args, default=None):
    from ..platform_registry import activate
    adapter = activate(session.target.platform)
    callback = (adapter.context_policy or adapter.context_behavior) if adapter else None
    if callback is None:
        return default
    result = callback(action, session, *args)
    return default if result is None else result


def settings_for(session):
    explicit = session.config.get('context_rebuild') or {}
    route = session.config.get('_context_rebuild_route') or {}
    defaults = route.get('settings') or {}
    if not defaults:
        return explicit
    merged = {**defaults, **explicit}
    # Precedence applies to tuning, never to a route or session veto.
    for key in ('enabled', 'staircase_enabled'):
        if defaults.get(key) is False or explicit.get(key) is False:
            merged[key] = False
    if defaults.get('strategy'):
        merged['strategy'] = defaults['strategy']
    if 'watermarks_by_family' in defaults and 'watermarks_by_family' in explicit:
        families = dict(defaults['watermarks_by_family'] or {})
        for family, overrides in (explicit['watermarks_by_family'] or {}).items():
            families[family] = {**families.get(family, {}), **overrides}
        merged['watermarks_by_family'] = families
    return merged


def with_surface_route(session, policy):
    from dataclasses import replace
    return replace(session, config={**session.config, '_context_rebuild_route': policy})


def with_slack_route(session, policy):
    """Compatibility name for callers from the Slack-era route contract."""
    return with_surface_route(session, policy)


def is_context_exempt(session):
    from ..paths import setting

    if surface_behavior(session, 'context_exempt', default=False):
        return True
    roots = setting('CORTEX_CONTEXT_EXEMPT_WORKSPACES', ())
    if isinstance(roots, str):
        roots = roots.split(',')
    return bool(session.workspace and any(
        Path(session.workspace).resolve().is_relative_to(Path(root).resolve()) for root in roots if root
    ))


def managed(session):
    settings = settings_for(session)
    return (not is_context_exempt(session) and settings.get('enabled', True)
            and not settings.get('strategy')
            and not session.config.get('observation'))


def qq_controls(session):
    """Compatibility alias retained for existing callers and tests."""
    return surface_behavior(session, 'qq_controls', default=False)


def quota_exempt(session):
    """Use the effective attempt route, not the channel default or pinned choice."""
    from cortex_harness.custom_provider import definition

    cfg = session.config
    if session.harness == 'codex':
        from cortex_harness.custom_provider import codex_route_provider

        provider = codex_route_provider(cfg)
    elif session.harness == 'dsh':
        from cortex_harness.dsh_provider import route_provider

        provider = route_provider(cfg)
    else:
        provider = cfg.get('provider')
    namespace, separator, _ = str(cfg.get('model') or '').partition('/')
    names = dict.fromkeys((provider, namespace if separator else None))
    return any((definition(name, cfg) or {}).get('context_quota_exempt') is True
               for name in names if name)


def surface_hint_allowed(session):
    return surface_behavior(session, 'hint_allowed', default=False)


def slack_hint_allowed(session):
    """Compatibility alias retained for existing callers and tests."""
    return surface_hint_allowed(session)


def slack_controls(session):
    """Compatibility alias retained for existing callers and tests."""
    return surface_behavior(session, 'staircase', default=False)


def context_controls(session):
    return surface_behavior(session, 'controls', default=False)


def staircase(session):
    return surface_behavior(session, 'staircase', default=False)


def threshold(session, key):
    from . import policy
    settings = settings_for(session)
    families = settings.get('watermarks_by_family') or {}
    family = policy(session)[0]
    defaults = surface_behavior(session, 'watermarks', default=WATERMARKS)
    return int(settings.get(key, families.get(family, {}).get(key, defaults[key])))


def active_watches(store, session_id):
    return store.db.execute(
        "SELECT count(*) FROM wakeups WHERE session_id=? AND state='armed'", (session_id,),
    ).fetchone()[0]


def episode(store, session, *, before_turn=None):
    from . import ensure_schema
    ensure_schema(store)
    if not session.native_session_id:
        return [], []
    rows = store.db.execute(
        'SELECT turn_id,started,finished,context_decision FROM turns WHERE session_id=? AND native_session_id=? '
        'AND (? IS NULL OR turn_id!=?) ORDER BY started,rowid',
        (session.session_id, session.native_session_id, before_turn, before_turn),
    ).fetchall()
    return rows, [json.loads(row['context_decision'] or '{}') for row in rows]


def human_idle(store, session, rows, now, *, before_turn):
    if not rows:
        return None
    # An idle-triggered episode opens a new window even if it was woken by
    # C2C; subsequent C2C turns in that same episode do not extend the window.
    anchor = rows[0]['started']
    # The inbox already belongs to the current turn by the time prepare runs.
    # Only earlier human input can anchor the idle gap this turn is closing.
    observed = store.db.execute(
        "SELECT max(created) FROM inbox WHERE session_id=? AND kind='user' "
        "AND turn_id!=? AND created>=? AND created<?",
        (session.session_id, before_turn, anchor, now),
    ).fetchone()[0]
    return max(0, now - max(anchor, observed or anchor))


def latest_metrics(decisions):
    last, peak, compact = None, None, None
    for data in decisions:
        if data.get('turn_last_input_tokens') is not None:
            last = data['turn_last_input_tokens']
        if data.get('turn_peak_input_tokens') is not None:
            peak = max(peak or 0, data['turn_peak_input_tokens'])
        if data.get('native_compaction_count') is not None:
            compact = data['native_compaction_count']
    return last, peak, compact


def aging(store, session, rows):
    totals = store.db.execute(
        """SELECT count(*), count(*) FILTER (
               WHERE json_extract(context_decision,'$.decision')='rebuild'
               AND json_extract(context_decision,'$.new_native') IS NOT NULL
               AND json_extract(context_decision,'$.request_key') IS NULL)
           FROM turns WHERE session_id=? AND finished IS NOT NULL""",
        (session.session_id,),
    ).fetchone()
    return dict(total_turns=totals[0], episode_turns=sum(r['finished'] is not None for r in rows),
                rebuild_count=totals[1])


def aged(session, data):
    return (data.get('rebuild_count', 0) >= threshold(session, 'lead_handoff_rebuilds')
            or data.get('total_turns', 0) >= threshold(session, 'lead_handoff_turns'))


async def status(store, session, *, include_provenance=False, source_turn_id=None):
    from .report import native_usage
    rows, decisions = episode(store, session)
    last, peak, compact = latest_metrics(decisions)
    first, model = None, session.config.get('model')
    for d in reversed(decisions):
        model = model or next((a.get('model') for a in reversed(d.get('attempts', []))
                               if a.get('native_id') == session.native_session_id and a.get('model')), None)
    if session.native_session_id:
        try:
            calls = await asyncio.wait_for(asyncio.to_thread(
                native_usage, store.path, session.session_id, session.native_session_id,
                session=session,
            ), timeout=3)
        except (OSError, ValueError, ImportError, TimeoutError, sqlite3.Error):
            calls = []
        usage = [c['inp'] for c in calls if c.get('inp') is not None]
        if usage:
            first, last, peak = usage[0], usage[-1], max(peak or 0, max(usage))
            model = calls[-1].get('model') or model
    count = active_watches(store, session.session_id)
    buffered = store.db.execute("SELECT count(*),min(created) FROM inbox WHERE session_id=? AND state='buffered'",
                                (session.session_id,)).fetchone()
    metric_session = session
    if surface_behavior(session, 'use_reported_model', default=False) and model and not session.config.get('model'):
        from dataclasses import replace
        metric_session = replace(session, config={**session.config, 'model': model})
    limited = threshold(metric_session, 'busy_tokens' if count else 'idle_tokens')
    low = below_task_close(metric_session, last, first)
    action = 'none'
    age = aging(store, session, rows)
    if surface_hint_allowed(session) and (aged(metric_session, age) or
            (session.harness == 'codex' and last is not None and last >= threshold(metric_session, 'codex_hint_tokens'))):
        action = 'lead_handoff'
    elif context_controls(session) and ((last is not None and last >= limited) or compact):
        action = 'phase_cut'
    elif context_controls(session) and last is not None and not low:
        action = 'task_close'
    result = dict(session_id=session.session_id, harness=session.harness, model=model,
                input_tokens=last, peak_input_tokens=peak,
                turns_since_reset=sum(r['finished'] is not None for r in rows),
                active_watches_count=count,
                buffered_c2c_count=buffered[0], oldest_buffered_at=buffered[1],
                pending_rebuild=bool(session.config.get('context_rebuild_request')),
                recommended_action=action, **age,
                superseded_by=session.config.get('superseded_by'))
    extra = surface_behavior(session, 'status_fields', metric_session, limited, default={})
    result.update(extra)
    if include_provenance and not any(session.config.get(k) for k in ('public', 'semi_public')):
        from ..actor_trust import classify_c2c_provenance_detail
        verdict, _, hops = classify_c2c_provenance_detail(store, session.session_id, source_turn_id=source_turn_id)
        result.update(outbound_c2c_provenance=verdict, outbound_c2c_hops=hops)
    return result, first


def below_task_close(session, last, first):
    return (last is not None and first is not None
            and last < threshold(session, 'task_close_tokens')
            and last - first < threshold(session, 'task_close_delta'))


def terminal_wakeup(item):
    notice = (item.source_context or {}).get('system_notice', '')
    if item.kind not in {'automatic', 'wakeup'} and not (
            item.kind == 'c2c' and item.actor == 'cortex:wakeup'):
        return False
    if notice in {'wakeup_bound_child_finished', 'wakeup_bound_unit_finished',
                  'wakeup_child_completed', 'wakeup_child_failed', 'wakeup_completed',
                  'wakeup_failed', 'wakeup_unit_completed', 'wakeup_unit_failed'}:
        return True
    return any(search(r'^\[Wakeup kind: [^\n]+? \| event: (?:bound_(?:child|unit)_finished|completed|failed|child_completed|child_failed|unit_completed|unit_failed) \|', p.text or '', flags=MULTILINE)
               for p in item.parts if p.kind in {'text', 'markdown'})


def add_hint(session, items, data):
    hint_allowed = surface_hint_allowed(session)
    codex = session.harness == 'codex' and hint_allowed
    if not items or not (context_controls(session) or codex):
        return tuple(items)
    data = data or {}
    last = data.get('context_input_tokens')
    if data.get('model') and not session.config.get('model'):
        from dataclasses import replace
        session = replace(session, config={**session.config, 'model': data['model']})
    terminal = any(terminal_wakeup(i) for i in items)
    if codex:
        high = last is not None and last >= threshold(
            session, 'codex_terminal_hint_min_tokens' if terminal else 'codex_hint_tokens')
        if not high and not aged(session, data):
            return tuple(items)
    elif not terminal and not (hint_allowed and aged(session, data)) and (last is None or last < threshold(session, 'hint_tokens')):
        return tuple(items)
    from dataclasses import replace
    size = f'{last // 1000}k' if last is not None else 'unknown'
    age_hint = aged(session, data) if hint_allowed else False
    action = surface_behavior(session, 'hint_action', terminal, age_hint,
                              default='task_close' if terminal else 'phase_cut')
    hint = (f"[ctx-hint] in={size} ep_turns={data.get('episode_turns', 0)} total_turns={data.get('total_turns', 0)} "
            f"rebuilds={data.get('rebuild_count', 0)} watches={data.get('active_watches_count', 0)}; "
            f"phase done → {action}.")
    if data.get('outbound_c2c_provenance'):
        hint += f" c2c_out={data['outbound_c2c_provenance']}"
        if data.get('outbound_c2c_hops', 0) >= 32:
            hint += f" c2c_hops={data['outbound_c2c_hops']}"
    item = items[-1]
    return (*items[:-1], replace(item, source_context={**item.source_context, '_context_tail_hint': hint}))
