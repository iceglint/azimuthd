"""Eligibility and inherited identity of private lead threads."""
from dataclasses import replace


def private_thread_role(session, table=None):
    """Role placement for an authorized handoff, including a shared lead."""
    route = table.route(session.target.platform, session.target.channel) if table else None
    return _thread_role_allowed(session, (session.config, route or {}))


def _thread_role_allowed(session, configs):
    from azimuthd.core.policy.routes.route_view import configured_field_access
    from azimuthd.core.edge.ports.platform_registry import supports
    from azimuthd.core.policy.routes.review_context import is_isolated_review

    if (not supports(session.target.platform, 'threads')
            or any(cfg.get('disabled') or cfg.get('isolated_context') or configured_field_access(cfg) == 'public'
                   for cfg in configs)):
        return False
    return not any(is_isolated_review(replace(session, config=cfg)) for cfg in configs)


def can_infer_thread_role(session, table=None):
    """Ordinary delegation and historical inference require an unmanaged private context."""
    from azimuthd.core.authority.grant import Audience, session_grant
    from azimuthd.core.authority.grants.managed_identity import private_prompt_unavailable, prompt_route_configs

    if 'turn_grant' in session.config:
        grant = session_grant(session)
        if grant.audience != Audience.PRIVATE or grant.managed_origin:
            return False
    configs = (session.config, *prompt_route_configs(table, session.target))
    return not private_prompt_unavailable(*configs) and _thread_role_allowed(session, configs)


def restore_historical_lead(session, lookup, table=None):
    if (session.session_role is not None or session.config.get('c2c_parent_session_id')
            or not can_infer_thread_role(session, table)):
        return session
    if session.config.get('superseded_by') or (lookup and lookup(session.session_id)):
        return replace(session, session_role='lead')
    return session
