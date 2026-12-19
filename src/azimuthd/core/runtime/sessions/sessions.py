"""Logical sessions and accepted bindings, independent of IM presentation."""
from copy import deepcopy
from dataclasses import replace
import json
from azimuthd.core.edge.ports.contracts import CortexError
from azimuthd.core.policy.models.model_selection import apply_choice, bind_choice, default_choice
from azimuthd.core.edge.ports.wire import uid
from azimuthd.core.policy.routes.route_view import (
    binding_identity, context_rebuild_settings, configured_field_access, same_workspace, session_route,
)


def current_session(store, sid):
    session = store.session(sid)
    table = getattr(store, 'event_route_table', None)
    if table is None:
        return session
    from azimuthd.core.edge.ports.platform_registry import behavior
    policy = behavior(session.target.platform, 'subscription_route', table, session, default={}) or {}
    if policy.get('disabled'):
        raise KeyError(sid)
    audience = configured_field_access(policy)
    if audience != 'private' and configured_field_access(session.config) != 'public':
        session = replace(session, config={**session.config, 'access': audience})
    return session


_COORDINATES = """json_extract(data,'$.target.platform'),json_extract(data,'$.target.channel'),
                  json_extract(data,'$.workspace'),json_extract(data,'$.config.workspace_generation')"""


def stored_binding(store, sid):
    """Read only routing facts, including for lease checks on large sessions."""
    row = store.db.execute(f"SELECT json_extract(data,'$.config._route_binding'),{_COORDINATES} "
                           "FROM sessions WHERE session_id=?", (sid,)).fetchone()
    if row is None:
        return None, None
    return json.loads(row[0]) if row[0] else None, list(row[1:])


def independent_producer(session):
    """A service's own work directory is independent of its display target."""
    service = session.config.get('caller_service')
    return bool(service and session.config.get('companion') is True
                and session.config.get('execution_base_session') == session.session_id == f'companion:{service}')


def route_binding_for_write(store, session):
    """Pin the first host-observed binding. Ignore copied or supplied markers."""
    pin, coordinates = stored_binding(store, session.session_id)
    if pin:
        return pin
    if independent_producer(session):
        return None
    source, route = session_route(getattr(store, 'event_route_table', None), session)
    # A refresh cannot prove that a legacy session was born on the default.
    # Leave it eligible for matching against a historical declaration.
    if source == 'default' and coordinates == binding_identity(session):
        return None
    if source and route and route.get('workspace'):
        return [source, *(coordinates or binding_identity(session))]
    return None


def record_declared_bindings(store, table, *, snapshot=None):
    """Upgrade live matches, or match a trusted historical route/ledger pair.

    A past channel declaration alone cannot date a thread. With a preimage
    require the same session and physical coordinates in both ledgers.
    """
    if snapshot is None and table is not getattr(store, 'event_route_table', None):
        raise ValueError('binding_snapshot_required')
    if snapshot is not None:
        # Reopening today's ledger read-only does not make it a preimage.
        from os.path import samefile
        old_file = snapshot.execute('PRAGMA database_list').fetchone()[2]
        current_file = store.db.execute('PRAGMA database_list').fetchone()[2]
        if snapshot is store.db or (old_file and current_file and samefile(old_file, current_file)):
            raise ValueError('binding_snapshot_required')
    declarations = {(platform, channel): entry for platform in table.data['platforms']
                    for channel, entry in table.entries(platform, enabled_only=False).items()
                    if entry.get('workspace')}
    if not declarations:
        return 0
    count = 0
    # Use sessions_route and project only coordinates for ordinary sessions.
    projection = f"""SELECT {_COORDINATES}, json_extract(data,'$.target.thread'),
                       json_extract(data,'$.config._route_binding') FROM sessions"""
    with store.tx():
        for (platform, channel), entry in declarations.items():
            rows = store.db.execute(f"""SELECT session_id,json_extract(data,'$.config.execution_base_session'),
                       {_COORDINATES},json_extract(data,'$.target.thread')
                FROM sessions
                WHERE json_extract(data,'$.target.platform')=? AND json_extract(data,'$.target.channel')=?
                  AND json_type(data,'$.config._route_binding') IS NULL""",
                                    (platform, channel)).fetchall()
            changes = []
            for sid, base, *coordinates in rows:
                _, _, workspace, generation, _ = coordinates
                if not same_workspace(workspace, generation, entry):
                    continue
                if base == sid and independent_producer(store.session(sid)):
                    continue
                binding = ['declared', *coordinates[:-1]]
                if snapshot is not None:
                    old = snapshot.execute(projection + ' WHERE session_id=?', (sid,)).fetchone()
                    if old is None or list(old[:-1]) != coordinates:
                        continue
                    if old[-1] is not None and json.loads(old[-1]) != binding:
                        continue
                changes.append((json.dumps(binding), sid))
            if changes:
                store.db.executemany("""UPDATE sessions SET data=json_set(data,'$.config._route_binding',json(?))
                                        WHERE session_id=?""", changes)
                count += len(changes)
    return count


def promote_phase(store, session_id, edge):
    store.db.execute("""UPDATE sessions SET data=json_remove(data,'$.config.explore_delivery'),
        execution_phase='execute' WHERE session_id=? AND json_extract(data,'$.config.explore_delivery')=?""",
        (session_id, edge))


def derive_session(store, base, target, model=None, *, session_id=None,
                   request_key='', reuse_target=False, session_role=None,
                   mission_id=None, execution_phase=None):
    if session_id:
        try:
            existing = store.session(session_id)
        except KeyError:
            existing = None
        if existing:
            if existing.workspace != base.workspace or (existing.target.platform, existing.target.channel) != (target.platform, target.channel):
                raise CortexError('session_binding_changed', session_id, category='routing')
            return existing
    elif request_key:
        found = store.session_for_spawn_request(base.session_id, request_key)
        if found:
            return found
    if reuse_target and not session_id:
        matched = store.sessions_at(target)
        if len(matched) > 1:
            raise CortexError('session_route_not_unique', str(target), category='routing')
        if matched:
            return matched[0]
    cfg = deepcopy(base.config)
    for field in ('turn_grant', 'explore_delivery', 'alignment_guard', 'native_sessions', 'continuation_context', 'context_rebuild_request', 'context_snapshot',
                  'context_epoch_at', 'context_phase_checkpoint', 'superseded_by',
                  'legacy_session', 'origin_wakeup', 'channel_session_key', 'session_choice', 'model_binding', 'actual_model', 'runtime_model_evidence', 'inbound_control_handler'):
        cfg.pop(field, None)
    cfg['parent_session_id'] = base.session_id
    if request_key:
        cfg['spawn_request_key'] = request_key
    fresh = replace(base, session_id=session_id or base.session_id + ':session:' + uid(),
                    target=target, native_session_id=None, config=cfg,
                    session_role=session_role, mission_id=mission_id, execution_phase=execution_phase)
    chosen = default_choice(store, base, target)
    fresh = apply_choice(bind_choice(fresh, chosen), chosen)
    if model is not None:
        if not isinstance(model, dict):
            raise TypeError('model must be a catalog-resolved route')
        fresh = apply_choice(fresh, model, bind=True)
    return fresh


def historical_leads(db):
    """Read historical C2C parents and handoff successors without hydrating sessions."""
    leads = set()
    for parent, successor in db.execute("""SELECT json_extract(data,'$.config.c2c_parent_session_id'),
            json_extract(data,'$.config.superseded_by.session_id') FROM sessions"""):
        if parent:
            leads.add(parent)
        if successor:
            leads.add(successor)
    return leads


def successor(store, session):
    limit = int(context_rebuild_settings(session).get('superseded_chain_max_hops', 8))
    visited = {session.session_id}
    current = session
    for _ in range(max(0, limit)):
        edge = current.config.get('superseded_by')
        if not edge:
            return current
        sid = edge['session_id']
        if sid in visited:
            raise CortexError('superseded_chain_cycle', category='routing')
        visited.add(sid)
        current = store.session(sid)
    if current.config.get('superseded_by'):
        raise CortexError('superseded_chain_too_long', category='routing')
    return current
