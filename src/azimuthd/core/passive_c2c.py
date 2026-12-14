"""Validation and admission of owner-lineage context for a later wake."""
import json
import unicodedata


def validate_options(mode, request):
    request = request if isinstance(request, dict) else {}
    wake = request.get('wake', 'now')
    if wake not in {'now', 'next_turn'}:
        raise ValueError('invalid_c2c_wake')
    if wake == 'next_turn':
        if mode != 'c2c' or request.get('destination') == 'new_thread':
            raise ValueError('passive_c2c_requires_existing_c2c')
    elif request.get('display') is not None or request.get('coalesce_key') is not None:
        raise ValueError('display_and_coalesce_require_passive_c2c')
    if request.get('display') is not None and not isinstance(request['display'], bool):
        raise ValueError('invalid_passive_c2c_display')
    key = request.get('coalesce_key')
    if key is not None:
        if (not isinstance(key, str) or not key.strip() or len(key.strip()) > 128
                or any(unicodedata.category(c).startswith('C') for c in key)):
            raise ValueError('invalid_coalesce_key')
        request['coalesce_key'] = key.strip()


def owner_id(session):
    from .platform_registry import activate
    surface = activate(session.target.platform)
    return (surface.owner_id(session.config) if surface and surface.owner_id
            else session.config.get('owner_user_id'))


def require_target(session, provenance):
    if provenance != 'owner':
        raise ValueError('passive_c2c_requires_owner_provenance')
    if (session is None or not owner_id(session) or any(session.config.get(k) for k in ('public', 'semi_public', 'companion'))
            or session.config.get('execution_owner') == 'surface'):
        raise ValueError('passive_c2c_requires_private_owner_target')


def compatible_trigger(session, rows):
    from .actor_trust import is_owner_input
    from .store import _input_kind
    try:
        require_target(session, 'owner')
    except ValueError:
        return False
    owner = owner_id(session)
    for row in rows:
        ctx = json.loads(row['source_context'] or '{}')
        kind = _input_kind(row['kind'], row['source_key'], row['actor'], ctx)
        if ctx.get('caller_service') or ctx.get('c2c_provenance') in {'service', 'collaborator', 'unverified'}:
            return False
        if kind == 'user':
            if not is_owner_input(row['actor'], owner, ctx):
                return False
        elif kind == 'c2c':
            if ctx.get('c2c_provenance') != 'owner':
                return False
        elif kind not in {'automatic', 'wakeup', 'delivery_recovery'}:
            return False
    return True
