"""Authorization of versioned QQ taskbooks. The Core ledger signs each capture."""
from collections.abc import Callable
from dataclasses import dataclass
import json

from azimuthd.core.authority.grant import Audience, TurnGrant
from azimuthd.core.authority.model import TaskAuthority, actor_key
from azimuthd.core.storage import task_authority as ledger, turn_grants


def plan_session(target, route):
    """Describe the QQ room for predecessor checks without creating a session."""
    from azimuthd.core.edge.ports.contracts import Session
    if target.platform != 'qq' or not target.channel.isdecimal() or target.thread is not None:
        raise PermissionError('schedule_legacy_target_mismatch')
    if not route.get('workspace'):
        raise PermissionError('target_workspace_required')
    return Session(f'field-plan:qq:{target.channel}', target, str(route['workspace']), config=route)


@dataclass(frozen=True, kw_only=True)
class PlanCaller:
    task_id: str
    scope_id: str
    principal_id: str
    source_ref: str
    grant: TurnGrant
    core: object
    session: object
    management_scope: str = 'creator'
    action: str = 'self_schedule'
    revalidate: Callable[[], object] | None = None
    expected_versions: tuple[int | None, int | None] | None = None

    @property
    def field(self):
        return actor_key('qq', self.scope_id)

    def require(self):
        if not self.grant.prompt_profile.actor or not self.grant.allows(self.action, self.field):
            raise PermissionError('schedule_management_denied')

    def require_current(self):
        self.require()
        if self.revalidate is not None:
            self.revalidate()

    def includes(self, scope_id, creator_id):
        return str(scope_id) == self.scope_id and (
            self.management_scope == 'group' or str(creator_id) == self.principal_id
        )


def obligation_key(origin, plan_id, version=None):
    # Old captures used a plan-level key. New keys encode an unambiguous tuple.
    if version is None:
        return f'qq-schedule:{origin}:{plan_id}'
    return 'qq-taskbook:' + json.dumps([origin, plan_id, int(version)], separators=(',', ':'))


def capture(core, db, origin, plan_id, version, field, grant, source_ref):
    from azimuthd.core.authority.task_authority import capture_obligation
    key = obligation_key(origin, plan_id, version)
    task = TaskAuthority(key, grant.prompt_profile.actor, field, key,
                         source_message_refs=(source_ref,) if source_ref else ())
    return capture_obligation(core, db, task, grant)


def bound_task(db, origin, plan_id, version):
    return ledger.get(db, obligation_key(origin, plan_id, version))


def _references(book):
    return tuple(dict.fromkeys(value for value in (
        book['source_message_id'], book['confirmed_message_id']
    ) if value))


def _native_sender(db, field, ref):
    # Reference lookup is restricted to the exact room and native source
    # key. Logical task IDs are not substitutes for message identity.
    scope = field.split(':', 1)[1]
    source_key = ref if ref.startswith(field + ':') else f'{field}:{ref}'
    rows = db.execute("""SELECT i.actor FROM inbox i JOIN sessions s USING(session_id)
        WHERE json_extract(s.data,'$.target.platform')='qq'
          AND json_extract(s.data,'$.target.channel')=?
          AND i.kind='user' AND i.source_key=?""",
                      (scope, source_key)).fetchall()
    actors = {actor_key('qq', row[0]) for row in rows if row[0]}
    return actors


def legacy_grant(core, db, session, origin, plan, book):
    """Translate trusted predecessor records at the version boundary.

    A per-plan historic signature cannot attest an arbitrary new draft. For
    mixed-reader rooms require matching source+confirmation evidence, or the
    exact historic binding reference (including the verified import batch).
    """
    from azimuthd.core.authority.task_authority import admit_native, grant_for_task
    from azimuthd.core.policy.routes.route_view import configured_field_access
    field = actor_key('qq', plan['group_id'])
    plan_id = plan['plan_id']
    if session is None or (session.target.platform, session.target.channel) != ('qq', plan['group_id']):
        raise PermissionError('schedule_legacy_target_mismatch')
    if not (book['status'] == 'draft' or (
            book['status'] in ('confirmed', 'superseded') and book['confirmed_at'])):
        raise PermissionError('schedule_confirmation_unverified')
    creator = actor_key('qq', plan['creator_id'])
    previous = ledger.get(db, obligation_key(origin, plan_id))
    refs = _references(book)
    source_ref = book['source_message_id']
    verified_refs = {source_ref, f'{field}:{source_ref}'} if source_ref else set()
    linked = (previous is not None and previous.origin_field == field
              and bool(set(previous.source_message_refs) & verified_refs))
    source_actors = (
        _native_sender(db, field, book['source_message_id'])
        if book['source_message_id'] else set()
    )
    confirm_actors = (
        _native_sender(db, field, book['confirmed_message_id'])
        if book['confirmed_message_id'] else set()
    )
    if (source_actors and source_actors != {creator}) or (confirm_actors and confirm_actors != {creator}):
        raise PermissionError('schedule_version_author_mismatch')
    if previous and previous.origin_field != field:
        raise PermissionError('schedule_binding_mismatch')
    if previous and previous.origin_actor not in (creator, 'owner'):
        raise PermissionError('schedule_binding_mismatch')

    if book['status'] == 'draft':
        if not (linked or source_actors == {creator}):
            raise PermissionError('schedule_draft_author_unverified')
    elif not (linked or source_actors == confirm_actors == {creator} or (
            configured_field_access(session.config) == Audience.PRIVATE and len(refs) == 1
            and book['source_message_id'] == book['confirmed_message_id'])):
        raise PermissionError('schedule_confirmation_unverified')
    # The old installation alias is evidence only; issue to the real platform
    # principal. Retain explicit domain narrowing on a predecessor binding.
    grant = admit_native(core, session, plan['creator_id'], source_ref=refs[-1])
    if previous and previous.allowed_target_fields is not None:
        from dataclasses import replace
        grant = grant.intersect(grant_for_task(core, session, replace(previous, origin_actor=creator)))

    return grant


def version_grant(core, db, session, origin, plan, book):
    task = bound_task(db, origin, plan['plan_id'], book['version'])
    if task is not None:
        cap = turn_grants.ceiling(core, task, db=db)
        if cap is None or task.origin_field != actor_key('qq', plan['group_id']):
            raise PermissionError('schedule_binding_missing')
        return cap
    return legacy_grant(core, db, session, origin, plan, book)
