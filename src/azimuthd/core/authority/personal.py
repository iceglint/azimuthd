"""The personal policy is the only mapping from local roles to mechanisms."""
from dataclasses import replace

from azimuthd.core.exposure.profile import ACCESS, ALL, PUBLIC, SHARED, validate_exposure

from .grant import (
    Audience, FileSystem, Network, PromptProfile, TurnGrant, _ALL, _NETWORK, _has, _meet, _names,
)

_CHAT = frozenset({
    'read', 'discover', 'display', 'status', 'send_status', 'task_authority', 'self_chat',
    'qq.history', 'qq.reply', 'qq.members', 'web.search', 'plugin.invoke', 'workspace_exec',
    'reply.final', 'reply.commentary', 'history.read', 'search', 'control.model.read',
})
_MEMBER = _CHAT | {
    'context_ctl', 'context_status', 'context_preview', 'context_history', 'context_rebuild',
    'control.update.read', 'control.stop_own', 'input_transfer', 'resources',
    'events.subscribe', 'self_schedule', 'wakeups',
}
_ADMIN = {'preferences.read', 'preferences.write', 'control.goal', 'control.model',
          'control.stop', 'control.queue', 'resource_admin', 'cross_field_manage'}
_HOST = _MEMBER | _ADMIN | {
    'host_ops', 'cross_session', 'c2c_send', 'lead_handoff', 'memory', 'service_admin',
    'control.update', 'assets.issue', 'assets.revoke', 'qq.groups', 'qq.groups.create', 'qq.forward', 'qq.pr',
    'qq.observation.manage', 'qq.routes.reload', 'recovery', 'incident.resolve', 'integration', 'subthreads', 'automation.range.nominate', 'service.dispatch', 'service.bind_receipt',
    'service.status', 'service.receipts', 'send_retry',
    'events.waitpoint', 'events.publish', 'events.health', 'events.tree', 'events.read_private',
    'jobs.register', 'jobs.monitor', 'events.barrier', 'events.promote',
}
_HUMAN = frozenset({'calibration', 'preferences.learn', 'control.login', 'preferences.registry',
                    'slack.native_intake', 'slack.native_fork'})
_SURFACE_ACTIONS = {
    'host_ops': {'host_ops', 'control.login', 'control.update', 'integration'},
    'memory': {'memory', 'preferences.registry', 'preferences.learn'},
    # Subscriptions share a router with schedules, not the timer permission.
    'self_schedule': {'self_schedule', 'events.subscribe'},
    'assets': {'assets.issue', 'assets.revoke'},
    'wakeups': {'wakeups', 'events.waitpoint', 'events.publish',
                'events.health', 'events.tree', 'events.read_private', 'jobs.register', 'jobs.monitor',
                'events.barrier', 'events.promote'},
    'c2c_send': {'c2c_send', 'c2c_return'},
    'service_admin': {'service_admin', 'service.dispatch', 'service.bind_receipt', 'service.status', 'service.receipts'},
    'self_chat': {'context_status', 'context_rebuild'},
    'context_ctl': {'context_ctl', 'context_preview', 'context_history', 'lead_handoff'},
}


def _policy_actor(principal, context, policy):
    actor = principal.actor
    if principal.caller_service:
        actor = context.service_delegate or ('owner' if policy.personal else principal.actor)
    elif actor == 'local:automation' and policy.personal:
        actor = 'owner'
    return policy.actor(actor)


def personal_grant(principal, field, audience, context):
    from .model import FieldPolicy

    policy = context.policy or FieldPolicy()
    actor = _policy_actor(principal, context, policy)
    if actor in context.subjects:
        return _subject_grant(audience, context.subjects[actor], policy)
    origin = field if context.origin_field is None else context.origin_field
    policy = policy.for_origin(origin if principal.human else None)
    host = all(policy.unrestricted(actor, key, 'full') for key in ('*', field, origin))
    if not host and audience == Audience.PRIVATE and not policy.allows(actor, field, 'member'):
        return limited_grant(principal, field, audience, context)

    base = limited_grant(principal, field, audience, context)
    actions = set(_HOST if host else base.allowed_actions)
    if host and principal.human:
        actions.update(_HUMAN)
    if host:
        actions.update(base.allowed_actions)
        actions.update('qq.capability:' + name for name in context.route.get('capabilities', ()))
    profile = PromptProfile(host and principal.human, host and audience == Audience.PRIVATE,
                            base.prompt_profile.calibration, principal.actor)
    destinations = set(policy.fields) | set(policy.field_aliases) | {field}
    rules, managers, writes = {}, set(), set()
    governed = False
    for target in destinations:
        current = target == field
        if not current and not policy.allows(actor, target, 'read'):
            continue
        admin = policy.unrestricted(actor, target, 'admin')
        allowed = set(actions) if current or (host and admin) else set()
        if not current:
            allowed.discard('personal_preferences')
        if admin:
            managers.add(target)
            allowed.update(_ADMIN)
        for name, readonly in context.operations:
            if policy.operation_allowed(actor, target, name,
                                        required_level='read' if readonly else 'admin'):
                governed = True
                allowed.add(name)
                if not readonly and not admin:
                    writes.add((target, name))
        if _can_send(context, policy, actor, target, field, host):
            allowed.add('c2c_send')
        else:
            allowed.discard('c2c_send')
        rules[target] = allowed

    actions = frozenset().union(*rules.values())
    surfaces = ALL if host else SHARED
    if managers or governed:
        surfaces |= {'cross_field_manage'}
    if not host:
        return replace(base, api_surfaces=surfaces, allowed_actions=actions, field_actions=rules,
                       target_fields=set(rules), management_fields=managers, operation_writes=writes,
                       prompt_profile=profile)
    return TurnGrant(audience, FileSystem('host_unrestricted'), Network('direct'), surfaces,
                     actions, context.plugins, context.service_mounts, _ALL, set(rules), managers,
                     profile, field_actions=rules, operation_writes=writes)


def _can_send(context, policy, actor, target, field, host):
    if target in getattr(policy, 'physical_public_fields', ()) or (
            policy.field_key(target) in policy.fields and policy.field_access(target) == 'public'):
        return False
    if host:
        return policy.unrestricted(actor, target, 'member')
    if target != field and not policy.unrestricted(actor, target, 'member'):
        return False
    if context.related_fields is not None:
        return target in context.related_fields
    declared = (context.route.get('exposure') or {}).get('allowed_c2c_fields')
    return target == field or declared is not None


def limited_grant(principal, field, audience, context):
    """Physical ceiling for a public source, or for missing identity evidence."""
    route = context.route
    shared = principal.verified and audience == Audience.SEMI_PUBLIC
    calibration = bool(principal.verified and principal.human and (
        audience != Audience.PUBLIC or route.get('allow_member_calibration') is True))
    actions = set(_MEMBER if shared else _CHAT)
    if audience == Audience.PUBLIC:
        actions.discard('task_authority')
    if principal.verified and principal.human:
        actions.update(('member_preferences.read', 'input_transfer', 'context_status'))
        if audience == Audience.PRIVATE:
            actions.add('control.update.read')
        if audience == Audience.PUBLIC:
            actions.add('events.subscribe')
    if calibration:
        actions.add('calibration')
    if route.get('observation'):
        actions.add('qq.observation.reply')
    nested = (route.get('configuration') or {}).get('bindings', {})
    binding = nested.get(field.partition(':')[2]) or route.get('binding') or {}
    if not isinstance(binding, dict):
        binding = {}
    if principal.verified and principal.human and principal.actor.partition(':')[0] == field.partition(':')[0]:
        if audience == Audience.PUBLIC and context.native_self_rebuild and context.origin_field in (None, field):
            actions.add('context_rebuild')
        if context.native_member_preferences:
            actions.add('personal_preferences')
        if (audience == Audience.PUBLIC and context.native_channel_model_switch
                and context.policy and context.policy.unrestricted(principal.actor, '*', 'full')
                and context.policy.unrestricted(principal.actor, field, 'full')):
            actions.add('control.model.channel')
        approvers = route.get('public_approver_ids') or binding.get('public_approver_ids') or ()
        if ('group_owner' in principal.verified_roles
                or principal.actor.partition(':')[2] in {str(item) for item in approvers}):
            actions.add('qq.governance')
        if route.get('member_preferences'):
            actions.update(('member_preferences.set', 'member_preferences.remove', 'member_preferences.propose'))
    aliases = route.get('history_source_aliases') or binding.get('history_source_aliases') or {}
    actions.update('qq.history.alias:' + alias for alias in aliases)
    declared = validate_exposure(audience, route)
    tools = context.public_plugins
    services = context.public_mounts
    if audience == Audience.PUBLIC or context.source_public:
        tools = tools | (declared.plugins & context.route_plugins)
        services = services | (declared.service_mounts & context.route_data_services)
    elif audience == Audience.SEMI_PUBLIC:
        tools = tools | declared.plugins
        services = services | declared.service_mounts
    surfaces = SHARED if shared else PUBLIC
    enabled = route.get('schedules_enabled', route.get('group_schedules', binding.get('schedules_enabled')))
    if principal.verified and principal.human and enabled is True:
        actions.add('self_schedule')
    if actions & _SURFACE_ACTIONS['self_schedule']:
        surfaces |= {'self_schedule'}
    views = context.verified_readonly_views if audience == Audience.PUBLIC else ()
    return TurnGrant(audience, FileSystem('bwrap_rw', ro_roots=views), Network(), surfaces,
                     actions, tools, services, declared.asset_scopes, {field}, (),
                     PromptProfile(False, False, calibration, principal.actor))


def constrain(grant, principal, field, audience, context):
    """Host restrictions apply after plugin evaluation; no role information is consumed here."""
    route, policy = context.route, context.policy
    spec = route.get('exposure') or {}
    exposure = validate_exposure(audience, route)
    targets = grant.target_fields
    if '*' in targets and policy and (policy.fields or policy.field_aliases):
        targets = frozenset(policy.fields) | frozenset(policy.field_aliases) | {field}
    if context.target_fields is not None:
        targets = _meet(targets, _expand(context.target_fields, policy))
    narrowed_preset = 'preset' in spec and spec['preset'] != ACCESS[audience]
    surfaces = grant.api_surfaces
    if 'api_surfaces' in spec or narrowed_preset:
        selection = spec.get('api_surfaces')
        if isinstance(selection, dict) and not narrowed_preset:
            surfaces = surfaces - _names(selection.get('remove', ()))
        else:
            surfaces = _meet(surfaces, exposure.api_surfaces)
    actions = grant.allowed_actions
    blocked = set()
    for surface, names in _SURFACE_ACTIONS.items():
        if not _has(surfaces, surface):
            blocked.update(names)
    if not principal.human or not principal.verified:
        blocked.update(_HUMAN)
    if (context.target_fields is not None or exposure.allowed_management_fields is not None
            or exposure.allowed_c2c_fields is not None):
        blocked.update(('preferences.registry', 'qq.routes.reload', 'qq.groups.create'))
    if 'api_surfaces' in spec and not _has(surfaces, 'memory'):
        blocked.update(('preferences.read', 'preferences.write'))
    if audience != Audience.PRIVATE:
        blocked.add('control.login')
    if '*' in actions and blocked:
        actions = _HOST | _HUMAN | _CHAT | {name for name, _ in context.operations}
    actions = actions - blocked
    managers = _meet(grant.management_fields, targets)
    if exposure.allowed_management_fields is not None:
        managers = _meet(managers, _expand(exposure.allowed_management_fields, policy))
    field_actions = dict(grant.field_actions)
    if exposure.allowed_management_fields is not None:
        controlled = {name for name, _ in context.operations} | _ADMIN
        for key in targets - _expand(exposure.allowed_management_fields, policy):
            field_actions[key] = _meet(field_actions.get(key, _ALL), actions - controlled)
    tools = _selected(grant.plugins, context.plugins, spec.get('plugins'))
    services = _selected(grant.services, context.service_mounts, spec.get('service_mounts'))
    scopes = grant.asset_scopes if _has(surfaces, 'assets') else frozenset()
    fs = grant.fs
    mode = grant.network.egress_mode
    if 'egress_mode' in spec or narrowed_preset:
        mode = min(mode, exposure.egress_mode, key=_NETWORK.index)
    limit = route.get('thread_sandbox_override')
    if route.get('explore_delivery') or route.get('sandbox') == 'read-only':
        limit = 'read-only'
    if limit or mode != 'direct' or narrowed_preset:
        if limit == 'read-only' or fs.mode == 'bwrap_ro':
            fs = FileSystem('bwrap_ro', (), fs.ro_roots + fs.rw_roots)
        elif fs.mode == 'host_unrestricted':
            fs = FileSystem('bwrap_rw')
    if fs.mode != 'host_unrestricted':
        if mode == 'direct':
            mode = 'netns_socket_proxy'
        roots = {str(path) for key, path in context.asset_roots.items() if _has(scopes, key)}
        fs = replace(fs, ro_roots=set(fs.ro_roots) | roots | set(exposure.fs_ro_roots))
    if 'c2c_send' in actions:
        allowed = exposure.allowed_c2c_fields
        if allowed is not None:
            allowed = _expand(allowed, policy)
        direct = (fs.mode == 'host_unrestricted' and mode == 'direct' and 'host_ops' in actions
                  and principal.verified and principal.human and grant.send_limits is None)
        # This shared room's scoped surface limits delegated execution. Only
        # an unrestricted writer keeps their own already-authorized private sends.
        receipt = None
        if (direct and context.native_writer and audience == Audience.SEMI_PUBLIC and allowed
                and context.target_fields is None and exposure.allowed_management_fields is None):
            allowed |= {key for key in targets if policy.field_access(key) == Audience.PRIVATE}
            if field not in allowed and grant.allows('c2c_send', field):
                receipt = field
        if allowed is not None:
            for key in targets - allowed:
                field_actions[key] = _meet(field_actions.get(key, _ALL), actions - {'c2c_send'})
        origin = context.origin_field
        if (direct and context.bound_private_origin and audience == Audience.PRIVATE
                and origin not in targets and (allowed is None or origin in allowed)
                and (context.target_fields is None or origin in _expand(context.target_fields, policy))):
            receipt = origin
            targets = targets | {origin}
            field_actions[origin] = frozenset()
        if receipt:
            # Not a send permission. Only a verified delivery can bind a
            # receipt to an exact thread; no sibling gets a new operation.
            field_actions = {key: field_actions.get(key, actions) for key in targets}
            field_actions[receipt] |= {'c2c_return'}
            actions |= {'c2c_return'}
    profile = grant.prompt_profile
    profile = PromptProfile(bool(profile.human_authority and principal.human and principal.verified),
                            bool(profile.private_context and audience == Audience.PRIVATE and principal.verified),
                            bool(profile.calibration and _has(actions, 'calibration')), principal.actor)
    result = replace(grant, service_routes=context.service_routes, fs=fs, network=Network(mode), plugins=tools, services=services,
                     isolated_credentials=grant.isolated_credentials or bool(route.get('isolated_context')),
                     asset_scopes=scopes, api_surfaces=surfaces, target_fields=targets,
                     field_actions=field_actions, management_fields=managers, allowed_actions=actions,
                     prompt_profile=profile, managed_origin='', managed_subject='')
    if 'managed_capabilities' in route and not (
            audience == Audience.SEMI_PUBLIC and result.allows('host_ops')):
        # At public admission the compiler has already narrowed the verified
        # view leaves. Do not import subsequent exposure or catalog mounts.
        views = grant.fs.ro_roots if audience == Audience.PUBLIC else ()
        result = _managed(result, principal, audience, route, field, views)
    if context.subjects:
        # Public ingress, managed routes and custom compilers can all bypass
        # personal_grant. Named producer constraints remain an upper bound.
        from .model import FieldPolicy
        policy = policy or FieldPolicy()
        spec = context.subjects.get(_policy_actor(principal, context, policy))
        if spec is not None:
            ro_roots = set(exposure.fs_ro_roots) | (
                set(context.verified_readonly_views) if audience == Audience.PUBLIC else set())
            result = result.intersect(_subject_grant(audience, spec, policy, ro_roots=ro_roots))
    return result


def _subject_grant(audience, spec, policy, *, ro_roots=()):
    """A named non-human or enterprise identity, independent of any HTTP transport."""
    actions = _names(spec['allowed_actions'])
    targets = _expand(spec['target_fields'], policy)
    managers = _expand(spec.get('management_fields', ()), policy)
    if '*' in actions or actions & _HUMAN:
        raise ValueError('expected explicit non-human actions')
    surfaces = PUBLIC | {name for name, keys in _SURFACE_ACTIONS.items() if actions & keys}
    if managers:
        surfaces |= {'cross_field_manage'}
    return TurnGrant(audience, FileSystem('bwrap_rw', ro_roots=ro_roots), Network(), surfaces, actions,
                     target_fields=targets, management_fields=managers,
                     send_limits=spec.get('send_limits'), wakeup_limits=spec.get('wakeup_limits'))


def _managed(grant, principal, audience, route, field, views):
    subject = principal.actor.partition(':')[2] if principal.verified and principal.human else ''
    origin = route.get('managed_origin')
    if origin in ('observer', 'scheduled'):
        subject = str(route.get('managed_subject') or origin)
    elif audience == Audience.PUBLIC or origin == 'public_frontend':
        origin = 'public_frontend'
    else:
        origin = 'owner' if grant.prompt_profile.human_authority else 'collaborator'
    actions = _names(route['managed_capabilities'].get(origin, ())) if subject else frozenset()
    if '*' in actions:
        raise ValueError('managed capabilities require explicit actions')
    surfaces = _meet(grant.api_surfaces, PUBLIC)
    if audience == Audience.PUBLIC or origin == 'public_frontend':
        actions &= grant.allowed_actions
    else:
        privileged = _HOST | _HUMAN | _ADMIN
        denied = set(privileged - grant.allowed_actions)
        if origin != 'owner' or not principal.human or not principal.verified:
            denied |= _HUMAN
        if origin in ('observer', 'scheduled'):
            denied |= privileged - _MEMBER
        for surface, names in _SURFACE_ACTIONS.items():
            if not _has(surfaces, surface):
                denied.update(names)
        actions = actions - denied
    scopes = grant.asset_scopes if _has(surfaces, 'assets') else frozenset()
    return replace(grant, managed_origin=origin, managed_subject=subject or 'unverified',
                   fs=FileSystem('bwrap_ro', ro_roots=views), network=Network(), plugins=(), services=(),
                   api_surfaces=surfaces, asset_scopes=scopes,
                   target_fields={key for key in grant.target_fields if key == field},
                   management_fields=(), operation_writes=(), field_actions=(), allowed_actions=actions,
                   prompt_profile=PromptProfile(actor=principal.actor))


def _expand(names, policy):
    values = _names(names)
    if not policy:
        return values
    return values | {key for key, canonical in policy.field_aliases.items() if canonical in values}


def _selected(granted, available, declaration):
    result = _meet(granted, _names(available))
    if declaration is None:
        return result
    if isinstance(declaration, dict):
        return result - _names(declaration.get('remove', ()))
    return result & _names(declaration)
