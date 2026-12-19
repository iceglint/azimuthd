"""Decide an inbound move from host-supplied facts, without reading state."""


def transfer_denial(*, domain, same_domain, source_tier, target_tier, actor,
                    target_actors=(), g_matches=False, older=False, authorized=False,
                    target_accepts_actor=False, source_audience=None, target_audience=None):
    if domain == 'request':
        if not same_domain or source_tier != target_tier:
            return 'transfer_domain_denied'
        if set(target_actors) != {actor}:
            return 'transfer_actor_denied'
        if not g_matches:
            return 'transfer_governance_denied'
        if not older:
            return 'transfer_direction_denied'
        return None
    if (domain != 'private_thread' or source_tier not in ('private', 'semi_public') or target_tier != 'private'
            or not authorized or not target_accepts_actor
            or (target_actors and set(target_actors) != {actor})):
        return 'transfer_domain_denied'
    if not (source_audience and target_audience and target_audience <= source_audience):
        return 'transfer_audience_denied'
    if source_tier == 'semi_public' and not target_audience < source_audience:
        return 'transfer_audience_denied'
    return None
