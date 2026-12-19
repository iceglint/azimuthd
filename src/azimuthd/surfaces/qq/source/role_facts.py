"""Fresh group-role evidence from the host-bound QQ transport."""
import time

from azimuthd.core.authority.identity.actor_roles import resolve_actor_roles
from azimuthd.surfaces.qq.gateway.protocol.identities import signed_message_id

ROLE_FACT = 'native_role_fact'


async def verified_role_fact(store, route, target, actor, source_key):
    # The dynamic group-owner capability belongs to the public QQ product.
    # Neither the message's sender_role nor its arbitrary metadata enters the lookup.
    if (not route or route.get('access') != 'public' or not actor.isascii() or not actor.isdecimal()
            or not signed_message_id(source_key.rpartition(':')[2])):
        return None
    table = getattr(store, 'event_route_table', None)
    if table is None:
        return None
    entry = table.qq_group(target.channel)
    if (table.last_error or not entry or entry.get('access') != 'public'
            or entry.get('enabled') is False or entry.get('archive_only')):
        return None
    if not ((entry.get('configuration') or {}).get('napcat_base_url')
            or (table.root.get('providers', {}).get('qq') or {}).get('napcat_base_url')):
        return None
    roles = await resolve_actor_roles(table, entry, target, actor)
    if not roles or table.qq_group(target.channel) != entry or table.last_error:
        return None
    from azimuthd.core.storage.turn_grants import seal_native_roles
    return seal_native_roles(store, {
        'actor': actor, 'field': f'qq:{target.channel}', 'source_key': source_key,
        'roles': sorted(roles), 'checked_at': time.time(),
    })
