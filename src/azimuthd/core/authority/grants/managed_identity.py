"""Read admitted identities, frozen authority and the route's privacy ceiling."""
import json

from azimuthd.core.policy.routes.live_policy import OriginLease
from azimuthd.core.policy.routes.route_view import configured_field_access


def managed_config(config):
    # Even an empty capability ceiling selects the managed authority path.
    return 'managed_capabilities' in config


def managed(session):
    if 'turn_grant' in session.config:
        from azimuthd.core.authority.grant import session_grant
        return bool(session_grant(session).managed_origin)
    return managed_config(session.config)


def private_prompt_unavailable(*configs):
    """Offline host inspection has no turn. Check each binding before decoding."""
    return any(cfg.get('disabled') or managed_config(cfg) or configured_field_access(cfg) != 'private'
               for cfg in configs)


def prompt_route_configs(table, target):
    if table is None:
        return ()
    platform, channel = target.platform, target.channel
    defaults = getattr(table, 'defaults', None) or {}
    route = table.route(platform, channel) if hasattr(table, 'route') else None
    return (defaults, defaults.get(platform) or {},
            route or {},
            table.session_policy(platform, channel) if hasattr(table, 'session_policy') else {},
            table.context_policy(platform, channel) if hasattr(table, 'context_policy') else {'disabled': True})


def admission_principal(row):
    # FIFO batching/steering uses the same trusted principal boundary as issue.
    facts = json.loads(row['source_context'] or '{}')
    return (row['kind'], row['actor'], facts.get('actor_role') if row['kind'] == 'user' else None)


def turn_identity(store, session, task_id):
    lease = make_lease(store, session, task_id)
    return lease.turn_origin, lease.subject


def make_lease(store, session, task_id):
    from azimuthd.core.authority.task_authority import grant_for
    grant = grant_for(store, session, turn_id=task_id)
    if not grant.managed_origin or not grant.managed_subject:
        raise PermissionError('task_capability_denied')
    return OriginLease(grant.managed_origin, session.target.platform, session.target.channel,
                       grant.managed_subject, tuple(sorted(grant.allowed_actions)))


def issued_origin(store, session, turn_id):
    """Read the minted ceiling; never refresh a queued grant from route defaults."""
    row = store.db.execute("""SELECT context FROM leases WHERE session_id=? AND task_id=?
                           AND json_type(context,'$.origin_lease')='object'
                           ORDER BY rowid DESC LIMIT 1""", (session.session_id, turn_id)).fetchone()
    if row:
        origin = OriginLease(**json.loads(row['context'])['origin_lease'])
        if origin == make_lease(store, session, turn_id):
            return origin
    return None


def bound_final_authority(store, session, turn_id):
    """An automatic final is also a managed write; keep its original ceiling."""
    origin = issued_origin(store, session, turn_id)
    if origin and 'reply.final' in origin.capabilities:
        return {'origin': origin.encode(), 'capability': 'reply.final'}
    return None
