"""Custody of accepted thread mail when its declared route goes away."""
from dataclasses import asdict, replace

from azimuthd.core.authority.field_policy import field_key, require_current_binding, runtime_policy
from azimuthd.core.authority.model import Field
from azimuthd.core.authority.task_authority import grant_for_task
from azimuthd.core.edge.ports.platform_registry import supports
from azimuthd.core.policy.routes.route_view import configured_field_access


def _address(session):
    cfg = session.config
    return dict(session=session.session_id, target=asdict(session.target),
                workspace=str(session.workspace), generation=cfg.get('workspace_generation'),
                access=configured_field_access(cfg), audience=cfg.get('channel_audience'),
                owner=cfg.get('owner_user_id'), team=cfg.get('team_id'))


def _route(entry):
    # An independent sender can have a binding without a route document.
    if entry is None:
        return None
    return {k: entry.get(k) for k in ('workspace', 'workspace_generation', 'field',
                                      'channel_audience', 'access', 'scope', 'owner_user_id')}


def check_and_capture(store, request, source, target, task):
    """Check existing recipients at acceptance; only pinned threads allow later custody."""
    request.pop('accepted_route', None)
    if request.get('destination', 'existing') != 'existing':
        return
    entry = None
    if supports(target.platform, 'pin_c2c_thread'):
        table = getattr(store, 'event_route_table', None)
        entry = getattr(table, 'declared_route', lambda *_: None)(target.platform, target.channel)
    # Remember the declaration even for non-ordinary jobs: disappearance
    # must not cause their execution via the durable session fallback.
    declared = entry is not None and entry.get('enabled', True)
    if declared:
        request['accepted_route'] = {'route': _route(entry)}

    sid = request.get('target_session')
    matches = store.sessions_at(target, durable=True)
    if len(matches) != 1 or (sid and sid != matches[0].session_id):
        if sid:
            require_current_binding(store, store.session(sid))
        return
    recipient = matches[0]
    if (not declared or configured_field_access(entry) == 'public'
            or recipient.config.get('superseded_by')
            or not request.get('source_turn_id') or request.get('wake', 'now') != 'now'
            or task.origin_actor.startswith('service:') or any(request.get(k) for k in (
                'lead_handoff', 'hide_handoff_brief', 'origin_wakeup', 'system_notice',
                'route_to_mission', 'report_kind', 'promote_to_execute', 'completion',
                'action_authority', 'input_transfer_root', 'explore', 'execution_phase'))):
        # These jobs skip grant_for_task below. Check any known binding now:
        # the old route could be back by the time a prepared delivery runs.
        require_current_binding(store, recipient)
        return
    policy = runtime_policy(store)
    sender = require_current_binding(store, source)
    if grant_for_task(store, recipient, task, policy=policy).audience == 'public':
        return
    request['accepted_route'].update(source=_address(source), recipient=_address(recipient),
                                     sender=_route(sender), origin=policy.field_key(field_key(source.target)),
                                     actor=policy.actor(task.origin_actor),
                                     field=policy.field_key(field_key(target)))


def inactive(store, request, target):
    if not isinstance(request, dict) or 'accepted_route' not in request:
        return False
    table = getattr(store, 'event_route_table', None)
    entry = table.declared_route(target.platform, target.channel) if table else None
    return entry is None or not entry.get('enabled', True)


def recheck(store, request, source, recipient, task):
    """Recheck the sender, never compile a grant for the retired recipient."""
    accepted = request['accepted_route']
    table = getattr(store, 'event_route_table', None)
    target = recipient.target
    field = field_key(target)
    if (not table or request.get('lead_route_pinned') != recipient.session_id
            or accepted.get('recipient') != _address(recipient)
            or accepted.get('source') != _address(source)
            or recipient.config.get('superseded_by')):
        raise PermissionError('c2c_binding_changed')
    entry = table.declared_route(target.platform, target.channel)
    policy = runtime_policy(store)
    sender = require_current_binding(store, source)
    if (getattr(table, 'last_error', None) or table.route(target.platform, target.channel) is not None
            or (entry is not None and _route(entry) != accepted['route'])
            or policy.actor(task.origin_actor) != accepted['actor']
            or policy.field_key(field) != accepted['field']
            or policy.field_key(field_key(source.target)) != accepted['origin']
            or _route(sender) != accepted['sender']):
        raise PermissionError('c2c_custody_authority_changed')
    # A disabled address drops out of the compiler's destination enumeration.
    # Supply only its observed audience to evaluate the *sender's* current
    # policy. Never restore a route, actor rule, membership, or target grant.
    domain = policy.field_key(field)
    if domain not in policy.fields:
        policy = replace(policy, fields={**policy.fields, domain: Field(accepted['recipient']['access'])})
    return grant_for_task(store, source, task, policy=policy)
