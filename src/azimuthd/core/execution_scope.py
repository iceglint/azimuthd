"""Reusable work-scoped execution identities, independent of the display target."""
from dataclasses import replace
from copy import deepcopy
from urllib.parse import quote

from .contracts import CortexError
from .model_selection import apply_choice, bind_choice, resolve_source_model_choice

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
            from .model_selection import baseline
            result = bind_choice(result, baseline(saved))
    else:
        from .sessions import derive_session
        # This scope inherits the accepted caller runtime (and follows live
        # source channel/group model defaults when present), not a stale snapshot.
        result = replace(derive_session(store, base, base.target, session_id=sid), harness=base.harness, config=cfg)
        if source_choice is not None:
            result = apply_choice(bind_choice(result, source_choice), source_choice)
    row = store.db.execute('SELECT default_mode FROM sessions WHERE session_id=?',
                           (base.session_id,)).fetchone()
    store.put_session(result, default_mode=row[0] if row else 'steer')
    return result


def owner_outsource(store, base, target, source_key):
    """Allocate a fresh non-routable native conversation for this Owner input."""
    from dataclasses import asdict
    from .grants import binding, inherit
    key = 'owner-ingress:' + source_key
    sid = base.session_id + ':execution:' + quote(key, safe='')
    origin = {**asdict(target), 'audience': 'semi_public'}
    with store.tx():
        existing, _, _ = binding(store, sid)
        if existing is not None:
            if existing != origin:
                raise CortexError('execution_binding_changed', category='authorization')
            return store.session(sid)
        fresh = execution_session(store, base, key)
        cfg = dict(fresh.config)
        for field in ('semi_public', 'managed_capabilities', 'managed_origin', 'turn_executor',
                      'channel_context', 'observer_result_consumer'):
            cfg.pop(field, None)
        cfg.update(hidden_c2c=True, isolated_context=True, approval_policy='never',
                   sandbox='danger-full-access')
        fresh = replace(fresh, config=cfg)
        store.put_session(fresh)
        inherit(store, fresh.session_id, {'origin': origin, 'readonly': False})
        return fresh
