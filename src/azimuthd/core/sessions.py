"""Logical sessions and accepted bindings, independent of IM presentation."""
from copy import deepcopy
from dataclasses import replace
from .contracts import CortexError
from .model_selection import apply_choice, bind_choice, default_choice
from .store import uid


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
    for field in ('native_sessions', 'continuation_context', 'context_rebuild_request', 'context_snapshot',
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
