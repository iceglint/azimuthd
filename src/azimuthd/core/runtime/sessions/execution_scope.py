"""Reusable work-scoped execution identities, independent of the display target."""
from dataclasses import replace
from copy import deepcopy
from urllib.parse import quote

from azimuthd.core.edge.ports.contracts import CortexError
from azimuthd.core.policy.models.model_selection import apply_choice, bind_choice, resolve_source_model_choice

WORK_STATE = ('native_sessions', 'continuation_context', 'context_rebuild_request', 'context_snapshot',
              'session_choice', 'inherited_model_choice', 'model_binding', 'native_model',
              'native_goal', 'explicit_final_turn_id', 'explicit_final_delivery_id', 'explicit_final_silent',
              'confirmed_reaction_turn_id', 'confirmed_reactions')


def execution_session(store, base, key):
    """Inherit the accepted base binding; never copy its native conversation.

    The caller owns the meaning/lifetime of key. Core owns execution identity.
    No routing entry is installed: ordinary IM traffic still resolves to base.
    """
    if not isinstance(key, str) or not key:
        raise ValueError('execution scope requires a nonempty work key')
    with store.tx():
        return _execution_session(store, base, key)


def _execution_session(store, base, key):
    sid = base.session_id + ':execution:' + quote(key, safe='')
    try:
        saved = store.session(sid)
    except KeyError:
        saved = None
    cfg = deepcopy(base.config)
    for field in (*WORK_STATE, 'channel_session_key', 'legacy_session'):
        cfg.pop(field, None)
    cfg.update(execution_scope=key, execution_base_session=base.session_id, parent_session_id=base.session_id)
    source_choice = resolve_source_model_choice(store, base)
    if saved:
        if (saved.target != base.target or saved.workspace != base.workspace
                or saved.config.get('execution_base_session') != base.session_id):
            raise CortexError('execution_binding_changed', sid, category='routing')
        if saved.harness != base.harness:
            for field in ('model', 'effort'):
                cfg.pop(field, None)
        for field in (*WORK_STATE, 'preferred_harness', 'harnesses', 'model', 'effort', 'companion', 'caller_service', 'source_model_choice'):
            if field in saved.config:
                cfg[field] = saved.config[field]
        result = replace(saved, config=cfg)
        if not saved.config.get('model_binding') and source_choice is not None:
            # Convert an old work scope without importing the parent's native ID.
            from azimuthd.core.policy.models.model_selection import baseline
            result = bind_choice(result, baseline(saved))
    else:
        from azimuthd.core.runtime.sessions.sessions import derive_session
        # This scope inherits the accepted caller runtime (and follows live
        # source channel/group model defaults when present), not a stale snapshot.
        result = replace(derive_session(store, base, base.target, session_id=sid), harness=base.harness, config=cfg)
        if source_choice is not None:
            result = apply_choice(bind_choice(result, source_choice), source_choice)
    row = store.db.execute('SELECT default_mode FROM sessions WHERE session_id=?',
                           (base.session_id,)).fetchone()
    store.put_session(result, default_mode=row[0] if row else 'steer')
    return result
