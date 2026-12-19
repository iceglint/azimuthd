"""Authenticated native identities and historical presentation compatibility."""


def integration_turn_authority(store, session, turn_id, *, lease_context=None):
    from azimuthd.core.authority.task_authority import grant_for
    try:
        grant = grant_for(store, session, turn_id=turn_id, context=lease_context)
    except (KeyError, PermissionError):
        return None
    return grant.prompt_profile.actor if grant.allows('integration') else None


def preference_scopes(store, sid, tid):
    """Only accepted trigger addresses; never grant authority from this metadata."""
    if not tid:
        return []
    rows = store.db.execute("""SELECT DISTINCT json_extract(source_context,'$.authority_scopes')
        FROM inbox WHERE session_id=? AND turn_id=? AND mode!='passive' AND control IS NULL
        AND coalesce(disposition,'')!='steer_rejected' AND kind!='user'""", (sid, tid))
    import json
    scopes = {}
    for row in rows:
        for scope in json.loads(row[0]) if row[0] else ():
            key = (scope['platform'], scope['channel'], scope.get('thread') or '')
            if key not in scopes or scope.get('shared'):
                scopes[key] = scope
    return [scopes[key] for key in sorted(scopes)]


def identity(actor, owner_user_id, *, human):
    """Nonhuman workflow inputs are neither owner nor collaborator."""
    return {
        'owner_user_id': owner_user_id,
        'actor_role': (('owner' if actor == owner_user_id else 'collaborator')
                       if human and actor else None),
    }


def may_interrupt(store, session, actor, turn_id, *, verified_starter=None):
    from azimuthd.core.edge.ports.platform_registry import activate
    surface = activate(session.target.platform)
    return bool(surface and surface.may_interrupt and
                surface.may_interrupt(store, session, actor, turn_id, verified_starter=verified_starter))


def accepted_origin_inputs(store, session_id, turn_id):
    return store.db.execute("""SELECT item_id,actor,kind,source_key,target,source_context,
        session_id,mode,created FROM inbox
        WHERE session_id=? AND turn_id=? AND control IS NULL
        AND (state='processing' OR (state='staged' AND disposition='turn_input'))
        ORDER BY created,rowid""", (session_id, turn_id)).fetchall()
