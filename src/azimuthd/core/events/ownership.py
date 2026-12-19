"""Durable resource identity is separate from current execution and disclosure."""
from dataclasses import replace

from azimuthd.core.authority.field_policy import field_key, resolved_task_actor
from azimuthd.core.authority.grant import Audience, TurnGrant
from azimuthd.core.edge.ports.wire import uid
from azimuthd.core.policy.routes.route_view import configured_field_access
from azimuthd.core.storage.task_authority import freeze, get


def audience(session):
    return Audience(configured_field_access(session.config))


def current_grant(store, session, *, context=None, turn_id=None):
    """Consume the signed grant of this exact turn or authenticated request."""
    from azimuthd.core.authority.task_authority import grant_for

    return grant_for(store, session, context=context, turn_id=turn_id)


def renew(store, session, task):
    """Revalidate a host-captured task at an independent activation boundary."""
    if task is None:
        return TurnGrant(audience=audience(session))
    from azimuthd.core.authority.task_authority import grant_for_task

    try:
        return grant_for_task(store, session, task)
    except PermissionError:
        return TurnGrant(audience=audience(session))


def allows(grant, action, session):
    return grant.allows(action, field_key(session.target))


def creator_key(task):
    if task is None:
        return ''
    if task.source_message_refs:
        return 'actor:' + task.origin_actor
    if task.origin_actor.startswith('service:'):
        return 'actor:' + task.origin_actor
    return 'task:' + task.task_id


def capture(store, task_id, grant=None):
    """Freeze continuation state without treating an anonymous task as a speaker."""
    if task_id is None:
        return None
    task = get(store.db, task_id)
    if task is None:
        raise KeyError(task_id)
    if grant is not None:
        from azimuthd.core.authority.task_authority import capture_obligation

        ref = 'scheduled:' + uid()
        actor = resolved_task_actor(store, task)
        return capture_obligation(
            store, store.db, replace(task, task_id=ref, origin_actor=actor, writer_session_id=ref), grant,
        ).task_id
    return freeze(store.db, task_id) if creator_key(task).startswith('actor:') else task_id


def same_creator(store, session, caller, original):
    """Compare verified source identities, or the exact task for anonymous inputs."""
    if not (caller and original):
        return False
    if caller.task_id == original.task_id or creator_key(caller) == creator_key(original):
        return True
    caller_actor = (caller.origin_actor if caller.source_message_refs or caller.origin_actor.startswith('service:')
                    else resolved_task_actor(store, caller, session=session))
    original_actor = (original.origin_actor if original.source_message_refs or original.origin_actor.startswith('service:')
                      else resolved_task_actor(store, original, session=session))
    return bool(':' in caller_actor and caller_actor == original_actor)


def manages(store, session, caller, creator_ref, *, grant=None, edit=False):
    """Creator access and separately delegated administration; never container ownership."""
    if not creator_ref or caller is None:
        return False
    original = get(store.db, creator_ref)
    if original is None:
        return False
    own = same_creator(store, session, caller, original)
    if own and not edit:
        return True
    if not grant or not (own or grant.manages(field_key(session.target))):
        return False
    from azimuthd.core.storage.turn_grants import ceiling

    try:
        return grant.covers(ceiling(store, original) or renew(store, session, original))
    except PermissionError:
        return False


def private_fact_access(store, task, *sessions):
    """Private result bodies are separate from shared completion status."""
    return bool(task and sessions) and all(
        audience(session) == Audience.PRIVATE and
        allows(renew(store, session, task), 'events.tree', session)
        for session in sessions
    )
