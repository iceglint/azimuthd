"""Lazy business hooks for this platform."""
from azimuthd.core.edge.ports.platform_registry import PlatformAdapter
from azimuthd.surfaces.qq.product.presentation_options import presentation_options
from azimuthd.surfaces.qq.product.surface_policy import behavior as surface_policy
from azimuthd.surfaces.qq.product.hot_policy import FIELDS, inspect_target


def onboarding(action, *args):
    from azimuthd.surfaces.qq.product import lifecycle
    callback = getattr(lifecycle, action, None)
    return callback(*args) if callback else None



def up(action, *args):
    from azimuthd.surfaces.qq.product import lifecycle
    callback = getattr(lifecycle, action, None)
    return callback(*args) if callback else None


def doctor(*args):
    from azimuthd.surfaces.qq.product.lifecycle import doctor as inspect
    return inspect(*args)


def context_behavior(action, session, *args):
    from azimuthd.core.cognition.projection.context_rebuild.control import WATERMARKS, managed, settings_for
    from azimuthd.core.edge.ports.paths import setting

    if action == 'context_exempt':
        sid = str(session.session_id)
        channel = str(session.target.channel)
        groups = setting('CORTEX_CONTEXT_EXEMPT_QQ_GROUPS', ())
        if isinstance(groups, str):
            groups = groups.split(',')
        if sid == 'qq:obs' or sid.startswith('qq:obs:'):
            return True
        return any(sid == f'qq:{group}' or sid.startswith(f'qq:{group}:')
                   or str(session.config.get('coordinator_qq_group')) == group
                   or channel == group for group in groups)
    if action == 'qq_controls':
        return managed(session)
    if action == 'human_idle_clock':
        return managed(session)
    if action == 'controls':
        return managed(session)
    if action == 'staircase':
        settings = settings_for(session)
        return managed(session) and settings.get(
            'staircase_enabled', session.harness == 'agy')
    if action == 'watermarks':
        return WATERMARKS
    if action == 'hint_action':
        terminal, aged = args
        return 'phase_cut' if aged else 'task_close' if terminal else 'phase_cut'
    if action == 'task_api_options':
        return {
            'context_guidance': (
                'GET /v1/context/status for current watermarks. After completing a task, '
                'POST /v1/context/rebuild with {request_key,mode:"task_close",completed:[...],active:[...]} '
                'to schedule the next-turn reset. Keep the thread or use reset --mode phase_cut for a phase change. '
                'Use mode:"epoch" only for an intentional topic reset.'
            ),
        }
    return None


def behavior(action, *args):
    if action == 'binding_fallback':
        table, session = args
        # Persisted native group bindings have no implicit workspace.
        if (session.config.get('core_db') and session.config.get('group_id')
                and getattr(table, 'data', {}).get('schema_version') == 3):
            return {}
        return None
    if action == 'verified_readonly_views':
        from azimuthd.surfaces.qq.product.group_layout import verified_readonly_views
        return verified_readonly_views(*args)
    if action == 'declared_capabilities':
        route, channel, root = args
        if 'capabilities' in route:
            explicit = route.get('capabilities')
            return tuple(explicit) if isinstance(explicit, (list, tuple, set, frozenset)) else ()
        from azimuthd.core.capabilities.plugins.extensions import component, hook
        module = component(root or {}, 'qq.capabilities')
        if module is not None and hasattr(module, 'declared_capabilities'):
            return tuple(hook(module, 'qq.capabilities', 'declared_capabilities')(route, channel, root))
        return ()
    if action == 'revocable_route_selections':
        (root,) = args
        legacy = (root or {}).get('qq_legacy_behavior_key')
        return ('group_behavior', 'workspace_tuning', *((legacy,) if legacy else ()))
    if action == 'native_channel_model_switch':
        route, _channel = args
        return route.get('channel_model_switch') is True
    if action == 'native_member_preferences':
        from azimuthd.surfaces.qq.gateway.protocol.personal_preferences import member_preference_route, verified_member_sender
        route, channel, audience, subject = args
        binding = ((route.get('configuration') or {}).get('bindings') or {}).get(channel) or {}
        return (not route.get('_cognitive_member_state') and not binding.get('_cognitive_member_state')
                and verified_member_sender(subject)
                and member_preference_route(
                    public=audience == 'public', semi_public=audience == 'semi_public',
                    member_context_enabled=bool(binding.get('member_context_enabled', route.get('member_context_enabled'))),
                    observation=bool(route.get('observation') or binding.get('observation'))))
    if action == 'governance_history':
        from azimuthd.surfaces.qq.product.task_history import governance_history
        return governance_history(*args)
    if action == 'content_refusal_retry_items':
        from azimuthd.surfaces.qq.product.context import prepare_content_refusal_retry_items
        return prepare_content_refusal_retry_items(*args)
    if action == 'live_policy_consumer':
        key, route = args
        if key == 'overlay':
            return 'qq.prompt'
        if key == 'require_mention':
            return 'qq.ingress+proactive'
        if key == 'commentary_projection' and route:
            from azimuthd.core.policy.routes.route_view import configured_field_access
            if (configured_field_access(route) != 'public' and not route.get('hidden_c2c')
                    and route.get('qq_thread_mode') != 'coordinator'
                    and route.get('commentary_projection', True)
                    and (route.get('commentary') or {}).get('enabled', True)):
                return 'commentary'
    if action == 'legacy_import_source':
        from azimuthd.surfaces.qq.product.migration import Source
        return Source()
    if action == 'capability_config':
        root, table, channel, model = args
        from azimuthd.surfaces.qq.product.configuration import parse_route
        from azimuthd.surfaces.qq.product.native_policy import execution_capability_config
        from pathlib import Path
        route = {**table.route('qq', channel), '_model_spec': model}
        config = parse_route(route, root)
        binding = config.bindings[channel]
        spec = execution_capability_config(config, binding, root, route=route,
                                           codex_home=route.get('codex_home') or binding.codex_home or str(Path.home()/'.codex'))
        if executable := ((route.get('codex') or {}).get('executable') or getattr(config.codex, 'executable', None)):
            spec['codex_executable'] = str(executable)
        return spec
    if action == 'format_channel':
        platform, channel_id, channels = args
        name = channels.get(channel_id, '')
        return f'qq:{name}({channel_id})' if name else f'qq:{channel_id}'
    if action == 'continuity_skip':
        return False
    if action == 'render_context_cards':
        return args[0]
    if action == 'subscription_route':
        table, session = args
        route = table.route(session.target.platform, session.target.channel)
        if route is None and table.route(session.target.platform, session.target.channel) is None:
            section = table.data.get('platforms', {}).get(session.target.platform, {})
            entries = section.get('groups') or {}
            if entries:
                return {'disabled': True}
            return {}
        binding = ((route.get('configuration') or {}).get('bindings') or {}).get(session.target.channel, {})
        access = route.get('access') or binding.get('access')
        return {'access': access}
    if action == 'native_output_anchor':
        return False
    if action == 'context_status_fields':
        return {}
    if action == 'root_cannot_coordinate':
        return False
    if action == 'thread_announcement':
        session = args[0]
        return False
    if action == 'redirect_superseded_input':
        return False
    return None


def compile_routes(section, defaults):
    from azimuthd.core.policy.routes.route_view import compile_routes as compile_view
    return compile_view(section, defaults, 'qq', collection='groups', explicit_account=True)


def normalize_routes(section, defaults, root, *, strict, roles):
    from azimuthd.core.policy.routes.routes import _validate_agy_preference, _validate_generation
    from azimuthd.core.policy.models.model_roles import resolve_effective_model
    groups = section.get('groups') or {}
    if not isinstance(groups, dict):
        raise ValueError('qq.groups must be an object')
    normalized = {}
    for group_id, entry in groups.items():
        if not isinstance(entry, dict):
            raise ValueError(f'qq group {group_id} must be an object')
        if str(entry.get('group_id') or group_id) != str(group_id):
            raise ValueError(f'qq group {group_id} mismatched group_id')
        _validate_agy_preference(entry)
        if entry.get('archive_only') is True:
            account = str(entry.get('archive_expected_self_id') or '')
            if not account.isdecimal() or int(account) <= 0:
                raise ValueError(f'qq archive group {group_id} requires archive_expected_self_id')
            normalized[str(group_id)] = {**entry, 'group_id': str(group_id), 'enabled': False}
            continue
        from azimuthd.surfaces.qq.product.route_policy import materialize_legacy
        materialize_legacy(entry, strict)
        route = normalize_route(str(group_id), entry, defaults, root, strict=strict)
        _validate_generation(route)
        if route.get('workspace_generation') and (route['scope'] != 'private' or route['session_mode'] != 'persistent'):
            raise ValueError('QQ workspace_generation requires a private persistent route')
        normalized[str(group_id)] = route
    section = {**section, 'groups': normalized}
    if strict:
        for group_id, group in normalized.items():
            if not group.get('archive_only'):
                group['_model_spec'] = resolve_effective_model(
                    {'platforms': {'qq': section}, 'defaults': defaults, 'model_roles': roles}, 'qq', group_id)[0]
    return section


def validate_document(platforms, defaults, root, *, schema_version):
    qq = platforms['qq']
    slack = platforms.get('slack', {})
    if schema_version == 3:
        _check_public_roots(qq.get('groups', {}), slack.get('channels', {}), defaults, slack, root)


def canonicalize_route(entry, normalized, group_id):
    if entry.get('archive_only'):
        return
    if 'field_origins' not in normalized:
        entry['access'] = normalized['access']
        if normalized.get('preset'):
            entry['preset'] = normalized['preset']
    entry.pop('scope', None)
    entry.pop('configuration_source', None)
    if entry.get('legacy_config_path') and not entry.get('configuration'):
        raise ValueError('import external QQ configuration with route migrate-legacy first')
    entry.pop('legacy_config_path', None)
    nested = ((entry.get('configuration') or {}).get('bindings') or {}).get(group_id, {})
    nested.pop('access', None)


def part_option_keys(part):
    from azimuthd.surfaces.qq.product.presentation_options import option_keys
    return option_keys(part)


def is_markdown_image(part):
    from pathlib import Path
    return part.kind == 'image' and bool(
        part.source.endswith(':md_img') or presentation_options(part).get('md_img')
        or part.path and '.qq-image-delivery' in Path(part.path).parts)


def validate_part_options(keys):
    if keys & {'forward_bundle', 'forward', 'forward_reason', 'forward_meta'}:
        raise ValueError('qq_forward_source_options_forbidden')



def forward_option(value):
    from pydantic import TypeAdapter
    return TypeAdapter(bool).validate_python(value)


def forward_meta_option(value):
    from azimuthd.surfaces.qq.product.presentation_options import normalize_forward_meta
    return normalize_forward_meta(value)


def send_options(options, body, target):
    from azimuthd.surfaces.qq.product.presentation_options import normalize_forward_meta
    forwarded = options.get('qq_forward', False)
    metadata = options.get('qq_forward_meta')
    if metadata is not None and not forwarded:
        raise ValueError('qq_forward_meta_requires_qq_forward')
    if not forwarded:
        return {}
    if (target.platform != 'qq' or body.mode != 'display' or body.destination != 'existing'
            or body.replace_message_id):
        raise ValueError('qq_forward_requires_qq_display')
    if any(part.kind not in {'text', 'markdown', 'image'} for part in body.parts):
        raise ValueError('qq_forward_unsupported_part_kind')
    result = {'qq_forward': True}
    normalized = normalize_forward_meta(metadata)
    if normalized:
        result['qq_forward_meta'] = normalized
    return result


def recurring(spec, now):
    from azimuthd.surfaces.qq.product.random_schedule_manager import tick_files
    slots=tick_files(spec['config'],spec['state'],at=now)['slots']
    return {kind:{k:v for k,v in slot.items() if k in ('phase','due','date')}
            for kind,slot in slots.items()}


def continuation(path):
    from azimuthd.surfaces.qq.product.native_roots import workspace_continuations
    return workspace_continuations(path)


def normalize_route(*args, **kwargs):
    from azimuthd.surfaces.qq.product.configuration import normalize_route as normalize
    return normalize(*args, **kwargs)


def check_route(route, root):
    from azimuthd.surfaces.qq.product.configuration import parse_route
    return parse_route(route, root)


def discover_routes(root):
    import httpx
    from azimuthd.surfaces.qq.gateway.endpoints import gateway_url
    service = root.get('providers', {}).get('qq', {})
    url = (service.get('base_url') or gateway_url()).rstrip('/')
    headers = {}
    token_file = service.get('credential_file') or (service.get('local_gateway') or {}).get('token_file')
    if token_file:
        from pathlib import Path
        headers['Authorization'] = 'Bearer ' + Path(token_file).read_text().strip()
    response = httpx.get(url+'/api/groups', headers=headers, timeout=10)
    if response.status_code != 200:
        raise ValueError(f'QQ gateway /api/groups returned HTTP {response.status_code}')
    rows = response.json().get('groups')
    if not isinstance(rows, dict):
        raise ValueError('invalid QQ gateway groups response')
    return rows


def mount_task_controls(*args):
    from azimuthd.surfaces.qq.product.task_controls import mount
    return mount(*args)


def configure_route(*args, **kwargs):
    from azimuthd.surfaces.qq.product.group_routes import candidate
    return candidate(*args, **kwargs)


def display_references(url, label, audience):
    from urllib.parse import urlsplit
    from azimuthd.im.presentation.audience import Reference
    try:
        address = urlsplit(url)
    except ValueError:
        return None
    if address.hostname == 'app.slack.com' and address.path.startswith(('/archives/', '/client/')):
        return Reference('restricted_workspace_link', url, label)
    return None


def prepare_human(parts, meta, audience):
    from azimuthd.im.presentation.audience import Audience, project_human, visibility
    parts, meta, target, source_target, audience_session = audience
    return project_human(parts, meta, Audience(target, source_target, visibility(audience_session)), adapter=ADAPTER)


def project_commentary(text, target, session):
    from azimuthd.im.presentation.audience import Audience, project_text, visibility
    return project_text(text, Audience(target, session.target, visibility(session)), ADAPTER)


def prepare_delivery(request):
    from azimuthd.surfaces.qq.product.presentation_options import normalize_forward_meta
    options = {key: request[key] for key in ('qq_forward', 'qq_forward_meta') if key in request}
    metadata = options.get('qq_forward_meta')
    if metadata is not None and not options.get('qq_forward'):
        raise ValueError('qq_forward_meta_requires_qq_forward')
    normalized = normalize_forward_meta(metadata)
    return {
        'meta': normalized,
        'session_config': {
            '_delivery_qq_forward': bool(options.get('qq_forward')),
            **({'_delivery_qq_forward_meta': normalized} if normalized else {}),
        },
    }


def target_guard(target, operation, route_table):
    if operation not in {'display', 'c2c', 'recovery'} or route_table is None:
        return None
    archive_only = getattr(route_table, 'qq_archive_only', None)
    if archive_only and archive_only(target.channel):
        return {'status': 403, 'code': 'qq_archive_only'}
    return None


ADAPTER = PlatformAdapter('qq', configuration_aliases={'workspace_data_root': ('qq_work_data_root',)}, onboarding=onboarding, up=up, doctor=doctor, policy=surface_policy, capabilities=frozenset({
                             'threads', 'synthetic_c2c_thread', 'native_forward', 'group_dialogue',
                             'model_switch_queue', 'private_media_destination', 'reply_anchor',
                             'interactive_commands', 'public_self_rebuild',
                         }), compile_routes=compile_routes, route_collection='groups',
                         legacy_config_key='qq', route_requires_workspace=False,
                          canonicalize_route=canonicalize_route,
                         normalize_routes=normalize_routes, validate_document=validate_document,
                         model_route_disabled=lambda route: route.get('archive_only') is True,
                         owned_send_options=('qq_forward', 'qq_forward_meta'),
                         legacy_send_fields=('qq_forward', 'qq_forward_meta'),
                         platform_options={'qq_forward': forward_option, 'qq_forward_meta': forward_meta_option},
                         send_options=send_options, part_option_keys=part_option_keys,
                         validate_part_options=validate_part_options,
                         part_options={'qq': presentation_options},
                         is_markdown_image=is_markdown_image,
                         target_guard=target_guard,
                         continuation=continuation, normalize_route=normalize_route,
                         check_route=check_route, discover_routes=discover_routes,
                         configure_route=configure_route,
                         mount_task_controls=mount_task_controls,
                         control_plane=mount_task_controls,
                         display_references=display_references,
                         prepare_human=prepare_human,
                         prepare_delivery=prepare_delivery,
                         project_commentary=project_commentary,
                         context_behavior=context_behavior, context_policy=context_behavior,
                         behaviors={'capability_config': behavior, 'format_channel': behavior, 'continuity_skip': behavior,
                                    'native_channel_model_switch': behavior, 'native_member_preferences': behavior,
                                    'verified_readonly_views': behavior, 'declared_capabilities': behavior,
                                    'revocable_route_selections': behavior, 'binding_fallback': behavior,
                                    'legacy_import_source': behavior, 'governance_history': behavior, 'live_policy_consumer': behavior,
                                    'render_context_cards': behavior, 'subscription_route': behavior,
                                    'native_output_anchor': behavior, 'thread_announcement': behavior,
                                    'redirect_superseded_input': behavior, 'context_status_fields': behavior,
                                    'root_cannot_coordinate': behavior, 'subturn_final': behavior,
                                    'content_refusal_retry_items': behavior},
                         policy_fields=FIELDS, inspect_target=inspect_target,
                         ticks={'recurring.recurrence': ('recurring', recurring)})


def _check_public_roots(groups, channels, defaults, slack, root):
    from pathlib import Path
    from azimuthd.core.policy.models.surface_harness import public_accounts_root

    def roots(entry):
        return [Path(entry[key]).resolve() for key in ('workspace', 'project_dir', 'codex_home', 'agy_home') if entry.get(key)]

    shared = {Path(value) for entry in groups.values() for field in ('_shared_views', '_cross_group_views')
              for value in entry.get(field, {}).values()}
    impressions = [entry['cross_group_impressions_dir'] for entry in groups.values()
                   if entry.get('cross_group_impressions_dir')]
    if len(impressions) != len(set(impressions)):
        raise ValueError('QQ impression directory is bound to more than one group')
    for entry in (*groups.values(), *channels.values(), slack.get('default_workspace') or {}):
        for path in roots(entry):
            if any(path.is_relative_to(view) or view.is_relative_to(path) for view in shared):
                raise ValueError('QQ shared resource overlaps a route workspace or native home')
    for entry in groups.values():
        for key in ('db_path', 'archive_source', 'media_root'):
            if not entry.get(key):
                continue
            state = Path(entry[key]).resolve()
            if any(state.is_relative_to(view) for view in shared):
                raise ValueError('QQ shared resource contains group state')
            if entry.get('access') == 'public' and state.is_relative_to(Path(entry['workspace']).resolve()):
                raise ValueError('QQ public group state cannot be stored in its execution workspace')

    reserved = [Path.home().joinpath(name).resolve() for name in ('.codex','.config','.ssh')]
    reserved.extend(Path(name).resolve() for name in ('/etc','/proc','/sys','/dev','/boot','/usr','/root'))
    reserved.extend(Path(path).resolve() for path in root.get('qq_private_roots', []))
    for entry in (*channels.values(),
                  slack.get('default_workspace') or {}, defaults, defaults.get('slack') or {}, defaults.get('qq') or {},
                  *(entry for entry in groups.values() if entry.get('access') != 'public')):
        reserved.extend(roots(entry))
    for gid, entry in groups.items():
        if entry.get('access') != 'public':
            continue
        native_roots = roots(entry)
        if entry.get('preferred_agy_account') not in (None, 'primary'):
            mirrors = public_accounts_root(entry['agy_home'])
            if mirrors.resolve() != mirrors or any(
                    mirrors.is_relative_to(view) or view.is_relative_to(mirrors) for view in shared):
                raise ValueError(f'QQ public group {gid} AGY account mirror overlaps shared resources or uses a symlink')
            native_roots.append(mirrors)
        for path in native_roots:
            if path == Path('/') or any(path.is_relative_to(p) or p.is_relative_to(path) for p in reserved):
                raise ValueError(f'QQ public group {gid} path overlaps another public or private root: {path}')
            for key in ('data_dir', 'state_dir'):
                if root.get(key) and Path(root[key]).resolve().is_relative_to(path):
                    raise ValueError(f'QQ public group {gid} path covers the {key}')
            reserved.append(path)
