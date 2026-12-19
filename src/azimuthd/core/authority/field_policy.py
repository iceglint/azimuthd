"""Compile the same field rules for native admission, presentation and task HTTP."""
from azimuthd.core.authority.model import FieldPolicy, actor_key
from azimuthd.core.policy.routes.route_view import binding_identity, configured_field_access, same_workspace, session_route


def field_key(target):
    return actor_key(target.platform, target.channel)


def _runtime_inputs(store, routes=None, root=None):
    table = routes or getattr(store, "event_route_table", None)
    config = {**getattr(table, "root", {}), **(root or {}), **getattr(store, "plugin_config", {})}
    document = getattr(table, "data", {}) if table is not None else {}
    return config, document


def _actor_config(config, document, platforms):
    policy = {**config.get("authority_policy", {}), **document.get("authority_policy", {})}
    aliases = dict(policy.get("aliases", {}))
    # Infrastructure identity comes from installation config, never from a
    # route owner or a service's request body.
    if policy.get("personal", True):
        for platform, spec in (config.get("providers") or {}).items():
            owner = spec.get("owner_user_id") if isinstance(spec, dict) else None
            if owner:
                aliases.setdefault(actor_key(platform, owner), "owner")
        from azimuthd.core.edge.ports.platform_registry import behavior
        for platform in platforms:
            owner = config.get(f"{platform}_owner_user_id")
            if owner is None:
                owner = behavior(platform, 'legacy_installation_owner', config)
            if owner:
                aliases.setdefault(actor_key(platform, owner), "owner")
    policy["aliases"] = aliases
    return policy


def native_owner_ids(store, platform, *, root=None):
    """Project the installation's native aliases (None means legacy, unconfigured)."""
    config, document = _runtime_inputs(store, root=root)
    policy = _actor_config(config, document, (platform,))
    prefix = platform + ":"
    if not policy.get("personal", True):
        return ()
    native = [(key[len(prefix):], actor) for key, actor in policy["aliases"].items()
              if key.startswith(prefix)]
    return tuple(sorted(key for key, actor in native if actor == "owner")) if native else None


def runtime_policy(store, *, routes=None, session=None, extra_platforms=()):
    config, document = _runtime_inputs(store, routes)
    platforms = set(document.get("platforms", {})) | {p for p in extra_platforms if p}
    if session:
        platforms.add(session.target.platform)
    policy = _actor_config(config, document, platforms)
    if session is not None:
        platform, channel = session.target.platform, session.target.channel
        platforms = dict(document.get("platforms", {}))
        section = dict(platforms.get(platform, {}))
        if not any(channel in section.get(key, {}) for key in ("routes", "groups", "channels")):
            section["routes"] = {**section.get("routes", {}), channel: {
                **session.config, "workspace": session.workspace}}
            platforms[platform] = section
            document = {**document, "platforms": platforms}
    return FieldPolicy.from_runtime_config(document, policy)


def resolved_task_actor(store, task, *, routes=None, policy=None, session=None):
    """Map a host-imported v21 private owner obligation to its verified platform owner."""
    if task is None:
        return ''
    actor = task.origin_actor
    origin_platform, _, origin_channel = task.origin_field.partition(':')
    if not origin_platform or not origin_channel:
        return actor
    v21 = (not task.source_message_refs
           and task.task_id.startswith(('v21:wakeup:', 'v21:subscription:', 'v21:turn:', 'v21:delivery:')))
    plan_prefix = origin_platform + '-plan:'
    host_plan = (len(task.source_message_refs) == 1 and task.writer_session_id == task.task_id
                 and task.task_id.startswith(plan_prefix)
                 and len(task.task_id) == len(plan_prefix) + 64)
    if actor != 'owner' or task.determined_level != 'full' or not (v21 or host_plan):
        return actor
    table = routes or getattr(store, 'event_route_table', None)
    config, _ = _runtime_inputs(store, table)
    if hasattr(store, 'db'):
        from azimuthd.core.storage import task_authority as ledger
        saved = ledger.get(store.db, task.task_id, include_intent=False)
        if (saved is None or saved.origin_actor != 'owner' or saved.origin_field != task.origin_field
                or saved.determined_level != 'full' or saved.source_message_refs != task.source_message_refs):
            return actor
        if v21:
            kind, key = task.task_id[4:].split(':', 1)
            linked = (
                store.db.execute('SELECT 1 FROM wakeup_task_authority WHERE task_id=? LIMIT 1',
                                 (task.task_id,)).fetchone() is not None
                or store.db.execute('SELECT 1 FROM subscription_task_authority WHERE task_id=? LIMIT 1',
                                    (task.task_id,)).fetchone() is not None
                or store.db.execute('SELECT 1 FROM turn_task_authority WHERE task_id=? LIMIT 1',
                                    (task.task_id,)).fetchone() is not None
                or (kind == 'delivery' and store.db.execute(
                    "SELECT 1 FROM deliveries WHERE delivery_id=? AND mode='c2c'", (key,)).fetchone() is not None)
                or store.db.execute(
                    "SELECT 1 FROM deliveries WHERE mode='c2c' AND json_extract(request,'$.task_authority_id')=? LIMIT 1",
                    (task.task_id,)).fetchone() is not None
                or store.db.execute(
                    "SELECT 1 FROM inbox WHERE json_extract(source_context,'$.task_authority_id')=? LIMIT 1",
                    (task.task_id,)).fetchone() is not None
            )
            if not linked:
                return actor
    if policy is None:
        policy = runtime_policy(store, routes=table, session=session, extra_platforms=(origin_platform,))
    if not policy.personal:
        return actor
    physical = getattr(policy, 'physical_public_fields', ())
    if task.origin_field in physical:
        return actor
    if policy.field_key(task.origin_field) in policy.fields and policy.field_access(task.origin_field) != 'private':
        return actor
    if hasattr(table, 'route'):
        origin_route = (table.declared_route(origin_platform, origin_channel)
                        if hasattr(table, 'declared_route') else None) or table.route(origin_platform, origin_channel)
        if origin_route is not None and configured_field_access(origin_route) != 'private':
            return actor
    prefix = origin_platform + ':'
    candidates = [key for key, target in policy.aliases.items()
                  if target == 'owner' and key.startswith(prefix) and key[len(prefix):]]
    if not candidates:
        return actor
    preferred = (config.get(f'{origin_platform}_owner_user_id')
                 or ((config.get('providers') or {}).get(origin_platform) or {}).get('owner_user_id'))
    if preferred and actor_key(origin_platform, preferred) in candidates:
        chosen = actor_key(origin_platform, preferred)
    elif len(candidates) == 1:
        chosen = candidates[0]
    else:
        return actor
    if not (policy.unrestricted(chosen, '*', 'full') and policy.unrestricted(chosen, task.origin_field, 'full')):
        return actor
    return chosen


def require_current_binding(store, session, *, routes=None):
    """Validate execution against the host's binding, without issuing a grant."""
    from azimuthd.core.runtime.sessions.sessions import independent_producer, stored_binding

    table = routes or getattr(store, 'event_route_table', None)
    pin, coordinates = stored_binding(store, session.session_id) if hasattr(store, 'db') else (None, None)
    if coordinates and coordinates != binding_identity(session):
        raise PermissionError('inactive_field')
    # Only unmarked durable rows need the original adapter's binding metadata.
    bound = store.session(session.session_id) if coordinates and not pin else session
    source, live = session_route(table, bound)
    if live is not None and (not live.get('enabled', True) or live.get('archive_only')):
        raise PermissionError('inactive_field')
    if pin and (pin[1:] != coordinates or not (live or {}).get('workspace')
                or pin[0] == 'declared' and source != 'declared'):
        raise PermissionError('inactive_field')
    if source and live is None and coordinates:
        raise PermissionError('inactive_field')
    if (live and live.get('workspace') and (pin or not independent_producer(bound))
            and not same_workspace(bound.workspace, bound.config.get('workspace_generation'), live)):
        raise PermissionError('inactive_field')
    return live


def _private_writer(store, table, task):
    """A concrete default-route writer, never a wildcard or guessed destination."""
    if not hasattr(store, 'session'):
        return False
    try:
        writer = store.session(task.writer_session_id)
        require_current_binding(store, writer, routes=table)
    except (KeyError, PermissionError):
        return False
    if (field_key(writer.target) != task.origin_field
            or configured_field_access(writer.config) != 'private'):
        return False
    target = writer.target
    if hasattr(table, 'declared_route') and table.declared_route(target.platform, target.channel) is not None:
        return False
    if hasattr(table, 'session_policy'):
        return configured_field_access(table.session_policy(target.platform, target.channel)) == 'private'
    return table is None


def runtime_grant(store, session, principal, *, routes=None, policy=None, target_fields=None,
                  origin_field=None, compiler=None, verified_roles=(), delegated=False):
    """Collect only host facts; the task row, not an ingress role label, binds identity."""
    from dataclasses import replace
    from .grant import Audience, DefaultPersonalCompiler, GrantContext, Principal, compile_grant
    from .model import TaskAuthority
    from .field_operations import registered_operations
    from azimuthd.core.capabilities.plugins.plugin_registry import call
    from azimuthd.core.capabilities.plugins.plugin_support import manifest_inventory
    from azimuthd.core.edge.ports.paths import setting
    from azimuthd.core.edge.ports.platform_registry import behavior, supports
    from azimuthd.core.policy.routes.review_context import REVIEW_CHANNEL, is_isolated_review
    from azimuthd.core.policy.routes.route_view import relation_targets

    table = routes or getattr(store, 'event_route_table', None)
    live = require_current_binding(store, session, routes=table)
    config, document = _runtime_inputs(store, routes)
    field = field_key(session.target)
    task = principal if isinstance(principal, TaskAuthority) else None
    extra_platforms = (task.origin_field.partition(':')[0],) if task is not None else ()
    policy = policy or runtime_policy(store, routes=table, session=session, extra_platforms=extra_platforms)
    if task is not None:
        actor = resolved_task_actor(store, task, routes=table, policy=policy, session=session)
        origin_field, target_fields = principal.origin_field, principal.allowed_target_fields
        service = actor.partition(':')[2] if actor.startswith('service:') else None
        principal = Principal(actor, verified=bool(actor and ':' in actor),
                              human=not service and actor != 'local:automation', caller_service=service,
                              verified_roles=frozenset(verified_roles) if origin_field == field else frozenset())
    if principal is None:
        principal = Principal('unverified', verified=False)
    if not isinstance(principal, Principal):
        raise TypeError('principal must be host-bound')
    platform, channel = session.target.platform, session.target.channel
    route = dict(session.config)
    route.pop('_route_binding', None)
    if live is not None:
        # Omission on the current route revokes a previous explicit selection.
        extra_selections = behavior(platform, 'revocable_route_selections', config, default=())
        for selection in ('exposure', 'exposure_ro_roots', 'capabilities', *extra_selections):
            route.pop(selection, None)
        if 'configuration' not in live:
            route.pop('configuration', None)
        route.update(live)
    review_channel = setting('CORTEX_REVIEW_CHANNEL', '') or REVIEW_CHANNEL
    if is_isolated_review(replace(session, config=route), review_channel=review_channel):
        route['isolated_context'] = True
    if 'capabilities' not in route:
        declared_caps = behavior(platform, 'declared_capabilities', route, channel, config, default=())
        if declared_caps:
            route['capabilities'] = list(declared_caps)
    physical = getattr(policy, 'physical_public_fields', ())
    if field in physical or configured_field_access(live or {}) == 'public':
        audience = Audience.PUBLIC
    elif configured_field_access(session.config) == 'private' and configured_field_access(live or {}) == 'semi_public':
        audience = Audience.SEMI_PUBLIC
    else:
        audience = Audience(configured_field_access(session.config))
    source_public = bool(origin_field and origin_field != field and (
        origin_field in physical or
        (policy.field_key(origin_field) in policy.fields and policy.field_access(origin_field) == 'public')))
    related = (relation_targets(document, table, field, policy)
               if hasattr(table, 'effective_targets') else None)
    inventory = manifest_inventory(config)
    source, _, subject = principal.actor.partition(':')
    native = (principal.verified and principal.human and source == platform
              and (origin_field is None or origin_field == field))
    compiler = (compiler or getattr(store, 'policy_compiler', None) or getattr(table, 'policy_compiler', None)
                or call(config, 'policy_compiler', config))
    writer = bool(task and task.source_message_refs and principal.verified and principal.human
                  and policy.personal and (compiler is None or type(compiler) is DefaultPersonalCompiler)
                  and source == origin_field.partition(':')[0])
    # A removed route cannot fall back to a view saved in an older binding.
    views = ()
    if audience == Audience.PUBLIC and (table is None or live is not None):
        views = behavior(platform, 'verified_readonly_views', session, live, default=())
    context = GrantContext(
        policy=policy, route=route, services=config.get('services', {}),
        native_writer=writer and native and not delegated and task.writer_session_id == session.session_id,
        bound_private_origin=(writer and audience == Audience.PRIVATE and origin_field != field
                              and policy.field_key(origin_field) not in policy.fields
                              and _private_writer(store, table, task)),
        verified_readonly_views=tuple(views),
        native_self_rebuild=native and audience == Audience.PUBLIC and supports(platform, 'public_self_rebuild'),
        native_member_preferences=native and behavior(
            platform, 'native_member_preferences', route, channel, audience, subject) is True,
        native_channel_model_switch=native and behavior(
            platform, 'native_channel_model_switch', route, channel) is True,
        target_fields=target_fields, origin_field=origin_field, source_public=source_public,
        related_fields=related, plugins=frozenset(inventory['plugins']),
        public_plugins=frozenset(inventory['public_plugins']),
        route_plugins=frozenset(inventory.get('route_plugins', ())),
        service_routes=inventory['services'],
        subjects={**config.get('authority_policy', {}).get('subjects', {}),
                  **document.get('authority_policy', {}).get('subjects', {})},
        service_mounts=frozenset(inventory['services']).union(inventory.get('data_services', ())),
        public_mounts=frozenset(inventory['public_services']).union(inventory.get('public_data_services', ())),
        route_data_services=frozenset(inventory.get('route_data_services', ())),
        asset_roots=config.get('asset_catalogs', {}),
        upstream_enforces_public_dns=config.get('workspace_upstream_enforces_public_dns', False),
        operations=tuple((name, spec.readonly) for name, spec in registered_operations(store).items()),
    )
    return compile_grant(principal, field, audience, context, compiler=compiler)


def shared_grant(store, session, *, routes=None):
    """The anonymous projection is stable across speaker changes."""
    from .grant import Principal
    return runtime_grant(store, session, Principal('unverified', verified=False), routes=routes)
