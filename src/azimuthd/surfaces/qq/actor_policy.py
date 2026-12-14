"""QQ actor identity and non-owner collaboration policy."""


def owner_id(config):
    return config.get('qq_owner_user_id')


def owner_matches(config, actor):
    owner = owner_id(config)
    owners = config.get('owner_user_ids') or ()
    if isinstance(owners, (str, int)):
        owners = (owners,)
    return bool(actor and any(str(actor) == str(value) for value in (*owners, owner) if value))


def collaborator_input(session, item):
    if item.kind == 'c2c':
        return item.source_context.get('c2c_provenance') == 'collaborator'
    owner = owner_id(session.config)
    return (item.kind == 'user' and bool(item.actor)
            and (item.source_context.get('actor_role') == 'collaborator'
                 or (bool(owner) and str(item.actor) != str(owner))))


def actor_policy(session, actor):
    return None


def may_interrupt(store, session, actor, turn_id, *, verified_starter=None):
    return False
