"""Host-only recognition of native speakers. Roles never confer owner lineage."""
import asyncio
from dataclasses import asdict, dataclass
from functools import lru_cache
from importlib.metadata import entry_points
import inspect
import json
import re
from typing import Protocol

from azimuthd.core.edge.ports.entrypoints import installed
from azimuthd.core.edge.ports.platform_registry import behavior
from azimuthd.core.authority.identity.actors import accepted_origin_inputs


class RoleResolver(Protocol):
    def __call__(self, route_table, route_entry, target, actor_id, *, surface_provider=None,
                 context=None): ...


_resolvers: dict[str, RoleResolver] = {}


def register(name, resolver):
    if not callable(resolver) or name in _resolvers:
        raise ValueError('invalid_role_resolver')
    _resolvers[name] = resolver


@lru_cache
def extensions():
    return tuple(ep.load() for ep in installed('role_resolvers', entry_points))


def roles(values):
    if not isinstance(values, (set, list, tuple, frozenset)) or not all(
            isinstance(v, str) and re.fullmatch(r'(?:role:)?[a-z][a-z0-9_.-]*', v)
            and v not in ('service', 'scoped_admin') for v in values):
        raise ValueError('invalid_roles')
    return frozenset(values)


class RoleLookupUnavailable(RuntimeError):
    """No authoritative answer. Never treat this as a verified revocation."""


async def resolve_actor_roles(table, entry, target, actor, *, surface_provider=None,
                              context=None, timeout=5, retry_unavailable=False):
    async def invoke(fn):
        args = table, entry, target, actor
        kw = dict(surface_provider=surface_provider, context=context)
        value = (fn(*args, **kw) if inspect.iscoroutinefunction(fn)
                 else await asyncio.to_thread(fn, *args, **kw))
        return roles(await value if inspect.isawaitable(value) else value) - {'owner'}

    try:
        async with asyncio.timeout(timeout):
            result = roles(entry.get('actor_roles', {}).get(actor, [])) - {'owner'}
            # Only the compiler may map a speaker to privileged actions.
            adapter = behavior(target.platform, 'resolve_actor_roles')
            resolvers = (*_resolvers.values(), *await asyncio.to_thread(extensions))
            if adapter:
                resolvers += (adapter,)
            return result.union(*await asyncio.gather(*(invoke(fn) for fn in resolvers)))
    except Exception as exc:
        if retry_unavailable:
            raise RoleLookupUnavailable('role_lookup_unavailable') from exc
        return frozenset()


def native_input(row, target):
    origin = json.loads(row['source_context'] or '{}')
    actor = row['actor']
    mid = origin.get('source_message_id') or origin.get('message_ts')
    if (row['kind'] != 'user' or not isinstance(actor, str) or not actor.strip()
            or not mid or origin.get('caller_service') or origin.get('system_notice')
            or origin.get('source_session') or origin.get('delivery_id') or origin.get('task_authority_id')
            or origin.get('origin', target.platform) != target.platform
            or row['source_key'] != f'{target.platform}:{target.channel}:{mid}'
            or json.loads(row['target'] or 'null') != asdict(target)
            or not behavior(target.platform, 'native_admin_input', actor, mid, default=True)):
        raise PermissionError('non_native_input')
    return row['item_id'], actor, str(mid)


def turn_inputs(store, session, ctx):
    sid = session.session_id
    active = store.active_turn(sid)
    if (session.config.get('observation') or ctx.get('caller_service')
            or not active or active['turn_id'] != ctx['task_id'] or ctx['session_id'] != sid):
        raise PermissionError('invalid_turn')
    rows = accepted_origin_inputs(store, sid, ctx['task_id'])
    if not rows:
        raise PermissionError('missing_inputs')
    return tuple(native_input(row, session.target) for row in rows)


@dataclass(frozen=True)
class Speakers:
    inputs: tuple
    actors: frozenset
    roles: frozenset


async def verify_clean_turn(store, table, session, ctx, *, provider=None, lookup=None, resolve=None):
    from azimuthd.core.policy.routes.route_view import require_enabled_route as route
    lookup = lookup or (lambda: route(table, session.target))
    entry = lookup()
    inputs = turn_inputs(store, session, ctx)
    actors = frozenset(actor for _, actor, _ in inputs)
    common = await (resolve or intersect)(table, entry, session, actors, provider)
    if (lookup() != entry or store.session(session.session_id) != session
            or inputs != turn_inputs(store, session, ctx)):
        raise PermissionError('turn_changed')
    return Speakers(inputs, actors, common)


async def intersect(table, entry, session, actors, provider, *, retry_unavailable=False):
    if not actors:
        raise PermissionError('missing_actor')
    return frozenset.intersection(*await asyncio.gather(*(
        resolve_actor_roles(table, entry, session.target, actor, surface_provider=provider,
                            context=session.config, retry_unavailable=retry_unavailable) for actor in actors)))
