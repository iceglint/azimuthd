from __future__ import annotations

from dataclasses import replace
from pathlib import Path
from typing import Any
from uuid import uuid4

from azimuthd.core.policy.routes.routes import generation_key
from azimuthd.core.edge.ports.paths import resolve_codex_executable
from azimuthd.core.edge.ports.contracts import Session, Target
from azimuthd.core.capabilities.plugins.extensions import configured_bindings
from azimuthd.core.policy.models.model_selection import refresh_model
from azimuthd.core.policy.models.surface_harness import DEFAULT_DSH_MODEL
from azimuthd.core.runtime.sessions.native_bindings import assemble_session, binding_environment
from azimuthd.core.policy.models.surface_harness import default_agy_model, reconcile_fallback_harnesses
from azimuthd.core.policy.models.surface_harness import sync_binding_config
from azimuthd.surfaces.qq.product.configs.qq import DEFAULT_QQ_CONTEXT_WINDOW_K, DEFAULT_QQ_PROGRESS_BOX_INTERVAL_SECONDS, DEFAULT_QQ_PUBLIC_CANDIDATE_WINDOW_SECONDS, DEFAULT_QQ_PUBLIC_REPLY_REUSE_SECONDS, DEFAULT_QQ_PUBLIC_REUSE_MAX_INPUT_TOKENS, DEFAULT_QQ_PUBLIC_REUSE_MAX_TURNS, DEFAULT_QQ_PUBLIC_ROUTER_MAX_CANDIDATES, DEFAULT_QQ_PUBLIC_UNQUOTED_REUSE_SECONDS, DEFAULT_QQ_PUBLIC_UNQUOTED_SHORT_BURST_SECONDS, DEFAULT_QQ_REPLY_CHAIN_MAX_HOPS, DEFAULT_QQ_ROUTER_MAX_CANDIDATES, DEFAULT_QQ_ROUTER_TIMEOUT_SECONDS, DEFAULT_QQ_SCHEDULED_IMAGE_FORWARD_THRESHOLD

from azimuthd.surfaces.qq.product.configuration import route_turn_timeout, session_route


def _sync_policy(cfg, route):
    from azimuthd.core.edge.ports.provider_refusal import normalize_content_refusal_recovery
    from azimuthd.core.policy.routes.routes import sync_preferred_agy_account
    for key in ('policy_packs', 'policy_pack_locale', 'prompt_capabilities', 'alignment_guard'):
        cfg.pop(key, None)
        if key in route:
            cfg[key] = route[key]
    cfg.pop('content_refusal_recovery', None)
    if route.get('content_refusal_recovery') is not None:
        cfg['content_refusal_recovery'] = normalize_content_refusal_recovery(route['content_refusal_recovery'])
    if route.get('project_dir'):
        cfg['prompt_capabilities'] = {**cfg.get('prompt_capabilities', {}), 'dev': True}
    sync_preferred_agy_account(cfg, route)
    if 'fallback_harnesses' in route:
        cfg['fallback_harnesses'] = route['fallback_harnesses']


def resolved_route(routes, gid, route=None):
    route = route if route is not None else routes.qq_group(gid)
    if not route:
        return None
    data = getattr(routes, 'data', {})
    return {**route, **routes.session_policy('qq', gid), 'model_roles': data.get('model_roles', {})}


def qq_session_key(group_id, route, thread=None):
    base = f'qq:{group_id}' if thread is None else f'qq:{group_id}:s:{thread}'
    return generation_key(base, route)


def _group_dialogue(session):
    """Only group-facing persistent QQ conversations, not isolated work scopes."""
    target = session.target
    return (target.platform == 'qq'
            and session.session_id == qq_session_key(target.channel, session.config, target.thread)
            and session.config.get('access') != 'public'
            and not any(session.config.get(key) for key in (
                'ephemeral', 'execution_scope', 'execution_base_session',
                'hidden_c2c', 'scheduled_isolated', 'observation')))


def sync_group_dialogues(store, root, choice):
    """Rebind only the current group's unpinned dialogues before acknowledging !m."""
    from azimuthd.core.policy.models.model_selection import apply_choice, bind_choice, choice_spec, dialogue_choice, legacy_binding
    from azimuthd.core.custody.inbox.surface_ledger import session_modes_by_identity

    if root.target.thread or not _group_dialogue(root):
        return False
    with store.tx():
        rows = session_modes_by_identity(store, root.session_id, f'qq:{root.target.channel}:s:*')
        for sid, mode in rows:
            session = store.session(sid)
            if (session.target.channel != root.target.channel or not _group_dialogue(session)
                    or session.config.get('workspace_generation') != root.config.get('workspace_generation')
                    or legacy_binding(session).get('pinned')):
                continue
            changed = bind_choice(session, choice)
            active = store.active_turn(sid)
            if active:
                if (session.config.get('model_switch_after_turn') == active['turn_id']
                        or (session.harness, session.config.get('model') or 'default') != (choice['backend'], choice['model'])
                        or any(session.config.get(key) != choice.get(key) for key in ('provider', 'effort'))
                        or choice_spec(choice) != choice_spec(dialogue_choice(store, session))):
                    changed.config['model_switch_after_turn'] = active['turn_id']
            else:
                changed = apply_choice(changed, choice)
            if changed != session:
                store.put_session(changed, default_mode=mode)
    return True


def normalize_qq_thread_id(group_id: str, thread_id: str | None) -> str | None:
    """Strip accidental repeated `qq:<gid>:s:` prefixes and normalize root aliases to None."""
    if thread_id is None:
        return None
    gid = str(group_id or '').strip()
    tid = str(thread_id).strip()
    if not tid or tid.lower() == 'main':
        return None
    if gid:
        root_sid = f'qq:{gid}'
        sub_prefix = f'{root_sid}:s:'
        while tid.startswith(sub_prefix):
            tid = tid[len(sub_prefix):].strip()
        if not tid or tid == root_sid or tid.lower() == 'main':
            return None
    return tid

_TUNING_SPECS: tuple[tuple[str, Any, Any], ...] = (
    ('qq_context_window_k', int, DEFAULT_QQ_CONTEXT_WINDOW_K),
    ('qq_public_reply_reuse_seconds', int, DEFAULT_QQ_PUBLIC_REPLY_REUSE_SECONDS),
    ('qq_public_unquoted_reuse_seconds', int, DEFAULT_QQ_PUBLIC_UNQUOTED_REUSE_SECONDS),
    ('qq_public_candidate_window_seconds', int, DEFAULT_QQ_PUBLIC_CANDIDATE_WINDOW_SECONDS),
    ('qq_public_router_max_candidates', int, DEFAULT_QQ_PUBLIC_ROUTER_MAX_CANDIDATES),
    ('qq_public_unquoted_short_burst_seconds', int, DEFAULT_QQ_PUBLIC_UNQUOTED_SHORT_BURST_SECONDS),
    ('qq_public_reuse_max_turns', int, DEFAULT_QQ_PUBLIC_REUSE_MAX_TURNS),
    ('qq_public_reuse_max_input_tokens', int, DEFAULT_QQ_PUBLIC_REUSE_MAX_INPUT_TOKENS),
    ('qq_router_timeout_seconds', float, DEFAULT_QQ_ROUTER_TIMEOUT_SECONDS),
    ('qq_router_max_candidates', int, DEFAULT_QQ_ROUTER_MAX_CANDIDATES),
    ('qq_reply_chain_max_hops', int, DEFAULT_QQ_REPLY_CHAIN_MAX_HOPS),
    ('qq_scheduled_image_forward_threshold', int, DEFAULT_QQ_SCHEDULED_IMAGE_FORWARD_THRESHOLD),
)


def _resolve_qq_tuning(
    route: dict[str, Any] | None,
    binding: Any = None,
    root: dict[str, Any] | None = None,
    existing_cfg: dict[str, Any] | None = None,
) -> dict[str, Any]:
    resolved: dict[str, Any] = {}
    for key, cast, default in _TUNING_SPECS:
        value = None
        if isinstance(route, dict) and route.get(key) is not None:
            value = route[key]
        elif binding is not None and getattr(binding, key, None) is not None:
            value = getattr(binding, key)
        elif isinstance(root, dict) and root.get(key) is not None:
            value = root[key]
        elif isinstance(existing_cfg, dict) and existing_cfg.get(key) is not None:
            value = existing_cfg[key]
        else:
            value = default
        resolved[key] = cast(value)
    text_fwd = None
    if isinstance(route, dict) and route.get('qq_text_forward_threshold') is not None:
        text_fwd = int(route['qq_text_forward_threshold'])
    elif binding is not None and getattr(binding, 'qq_text_forward_threshold', None) is not None:
        text_fwd = int(getattr(binding, 'qq_text_forward_threshold'))
    elif isinstance(root, dict) and root.get('qq_text_forward_threshold') is not None:
        text_fwd = int(root['qq_text_forward_threshold'])
    elif route is None and binding is None and isinstance(existing_cfg, dict) and existing_cfg.get('qq_text_forward_threshold') is not None:
        text_fwd = int(existing_cfg['qq_text_forward_threshold'])
    resolved['qq_text_forward_threshold'] = text_fwd if (text_fwd is not None and text_fwd > 0) else None
    return resolved


def _binding_attr(binding: Any, key: str, default: Any = None) -> Any:
    if isinstance(binding, dict):
        return binding.get(key, default)
    return getattr(binding, key, default) if binding is not None else default


def _resolve_qq_coordinator_fields(
    route: dict[str, Any] | None,
    binding: Any = None,
    existing_cfg: dict[str, Any] | None = None,
    *,
    include_unset_optional: bool = True,
) -> dict[str, Any]:
    route_map = route or {}
    prev = existing_cfg or {}
    mode = str(
        route_map.get('qq_thread_mode')
        or _binding_attr(binding, 'qq_thread_mode')
        or prev.get('qq_thread_mode')
        or 'routed'
    )
    eng = str(
        route_map.get('engineering_methodology')
        or _binding_attr(binding, 'engineering_methodology')
        or prev.get('engineering_methodology')
        or 'off'
    )
    if 'coordinator_slack_channel' in route_map:
        raw_slack_ch = route_map.get('coordinator_slack_channel')
    else:
        raw_slack_ch = _binding_attr(binding, 'coordinator_slack_channel')
        if raw_slack_ch is None:
            raw_slack_ch = prev.get('coordinator_slack_channel')
    slack_channel = str(raw_slack_ch).strip() if raw_slack_ch else None
    interval = route_map.get('progress_box_interval_seconds')
    if interval is None:
        interval = _binding_attr(binding, 'progress_box_interval_seconds')
    if interval is None:
        interval = prev.get('progress_box_interval_seconds')
    if interval is not None:
        resolved_interval: float | None = float(interval)
    elif mode == 'coordinator':
        resolved_interval = float(DEFAULT_QQ_PROGRESS_BOX_INTERVAL_SECONDS)
    else:
        resolved_interval = None

    render_img = route_map.get('progress_box_render_image')
    if render_img is None:
        render_img = _binding_attr(binding, 'progress_box_render_image')
    if render_img is None:
        render_img = prev.get('progress_box_render_image')

    fields: dict[str, Any] = {
        'qq_thread_mode': mode,
        'engineering_methodology': eng,
    }
    if slack_channel is not None or include_unset_optional:
        fields['coordinator_slack_channel'] = slack_channel
    if resolved_interval is not None or include_unset_optional:
        fields['progress_box_interval_seconds'] = resolved_interval
    if render_img is not None:
        fields['progress_box_render_image'] = bool(render_img)
    return fields


def _apply_qq_subthread_metadata(
    cfg: dict[str, Any],
    gid: str,
    thread_id: str | None,
    title: str | None = None,
) -> None:
    cfg.pop('legacy_session', None)
    cfg['ephemeral'] = False
    cfg['session_scope'] = 'thread'
    cfg.setdefault('parent_session_id', 'qq:' + gid)
    raw_tid = str(thread_id or '')
    if raw_tid.startswith('c2c-'):
        cfg['hidden_c2c'] = True
    elif raw_tid.startswith('sched-'):
        cfg['scheduled_isolated'] = True
        cfg['reply_to_message_id'] = None
    if title:
        cfg['thread_title'] = str(title).strip()


def _qq_turn_timeout(agent, route):
    if 'turn_timeout_seconds' in route:
        return route_turn_timeout(route)
    codex = route.get('codex') or {}
    selected = (route.get('agy') or {}) if agent == 'agy' else codex
    return selected.get('turn_timeout_seconds') or codex.get('turn_timeout_seconds') or 3600


def _build_persistent_qq_base(
    store,
    route: dict[str, Any],
    defaults: dict[str, Any] | None,
    *,
    sid: str | None = None,
    target: Target | None = None,
    is_subthread: bool = False,
    title: str | None = None,
    persist: bool = True,
) -> tuple[Session, Session | None]:
    defaults = defaults or {}
    gid = str(route['group_id'])
    sid = sid or qq_session_key(gid, route)
    target = target or Target('qq', gid)
    try:
        existing = store.session(sid)
    except KeyError:
        existing = None
    if existing and Path(existing.workspace).resolve() != Path(route['workspace']).resolve():
        raise ValueError('QQ route would move an existing workspace binding: ' + sid)
    generation = route.get('workspace_generation')
    primary_agent = str((route.get('_model_spec') or {}).get('harness') or route.get('agent') or 'codex')
    agent = existing.harness if existing else primary_agent
    native = existing.native_session_id if existing else (None if is_subthread or generation else route.get('initial_native_session_id'))
    codex_cfg = dict(route.get('codex') or {})
    agy_cfg = dict(route.get('agy') or {})
    env, home = binding_environment(
        {**(existing.config.get('environment', {}) if existing else {}), **dict(route.get('environment') or {})},
        codex_home=(existing.config.get('codex_home') if existing else None) or codex_cfg.get('home') or str(Path.home() / '.codex'),
    )
    state_dir = str(defaults.get('state_dir') or Path(store.path).resolve().parent)
    selected = agy_cfg if agent == 'agy' else {} if agent == 'dsh' else codex_cfg
    initial_model = selected.get('model') or (
        default_agy_model(defaults, route) if agent == 'agy' else
        defaults.get('dsh_model') or DEFAULT_DSH_MODEL if agent == 'dsh' else None)
    cfg: dict[str, Any] = {
        **(existing.config if existing else {}),
        **({'workspace_generation': generation} if generation else {}),
        'codex_home': home,
        'environment': env,
        'model': existing.config.get('model', initial_model) if existing else initial_model,
        'effort': existing.config.get('effort', selected.get('effort')) if existing else selected.get('effort'),
        'codex_executable': codex_cfg.get('executable') or resolve_codex_executable(defaults),
        'artifact_dir': str(Path(state_dir) / 'artifacts' / sid.replace('/', '_')),
        'renderer_url': route.get('renderer_url') or defaults.get('renderer_url'),
        'turn_timeout': _qq_turn_timeout(agent, route),
        **({'fallback_harnesses': existing.config['fallback_harnesses']}
           if existing and 'fallback_harnesses' in existing.config else {}),
        'preferred_harness': existing.config.get('preferred_harness', primary_agent) if existing else primary_agent,
        'access': 'private',
        'group_id': gid,
        'controller_id': route.get('controller_id') or gid,
        'core_db': str(store.path),
    }
    _sync_policy(cfg, route)
    cfg.setdefault('context_provider', 'azimuthd.surfaces.qq.product.context:sections')
    cfg.setdefault('context_consumer', 'azimuthd.surfaces.qq.product.context:consumed')
    cfg.update(_resolve_qq_tuning(route, None, defaults, existing.config if existing else None))
    if route.get('legacy_db_path'):
        cfg.setdefault('legacy_source', str(route['legacy_db_path']))
        if not is_subthread:
            cfg.setdefault('legacy_session', gid)
        cfg.setdefault('legacy_db_paths', [str(route['legacy_db_path'])])
    if is_subthread:
        _apply_qq_subthread_metadata(cfg, gid, target.thread, title=title)
    cfg.pop('shared_registry', None)
    cfg.pop('base_instructions_config', None)
    cfg.pop('base_instructions_owner', None)
    if route.get('preference_learning'):
        for key in ('profile_preferences_file', 'team_id', 'owner_user_id', 'qq_owner_user_id', 'registry_url', 'credential_source'):
            val = route.get(key) if route.get(key) is not None else defaults.get(key)
            if val is not None:
                cfg[key] = val
        cfg['profile_channel'] = gid
    if codex_cfg.get('base_instructions_config'):
        cfg['base_instructions_config'] = codex_cfg['base_instructions_config']
        if cfg.get('team_id') and cfg.get('owner_user_id'):
            cfg['base_instructions_owner'] = {'team_id': cfg['team_id'], 'owner_user_id': cfg['owner_user_id']}
    if agy_cfg:
        if agy_cfg.get('executable'):
            cfg['agy_executable'] = str(agy_cfg['executable'])
        agy_env = {**env, **({'HOME': str(agy_cfg['home'])} if agy_cfg.get('home') else {})}
        cfg['harnesses'] = {
            **(cfg.get('harnesses') if isinstance(cfg.get('harnesses'), dict) else {}),
            'codex': {'environment': env, 'model': codex_cfg.get('model'), 'effort': codex_cfg.get('effort')},
            'agy': {'environment': agy_env, 'model': agy_cfg.get('model') or default_agy_model(defaults, route), 'effort': agy_cfg.get('effort')},
        }
        if agent == 'agy':
            cfg['environment'] = agy_env
    cached_dev = str(cfg.get('developer_instructions') or '')
    if not cached_dev or '是工作区 Maestro 之上的附加层' in cached_dev or 'Station Maestro 决策协议' in cached_dev:
        from azimuthd.surfaces.qq.product.context_support.prompt_policy import private_codex_policy
        policy = private_codex_policy(auto_project_assistant_outputs=True)
        cfg['developer_instructions'] = policy.developer_instructions
        if policy.base_instructions is not None:
            cfg['base_instructions'] = policy.base_instructions
    from azimuthd.surfaces.qq.product.policy import native_text
    raw_binding = ((route.get('configuration') or {}).get('bindings') or {}).get(gid, {})
    cfg.update(_resolve_qq_coordinator_fields(route, raw_binding, cfg, include_unset_optional=False))
    reconcile_fallback_harnesses(
        cfg,
        harness=agent,
        explicit_disable=(route.get('fallback_harnesses') == [] or raw_binding.get('fallback_harnesses') == []),
    )
    commentary_projection = bool(
        route.get(
            'commentary_projection',
            raw_binding.get('commentary_projection', True),
        )
    )
    for key in ('managed_capabilities', 'audience_context'):
        if key in route:
            cfg[key] = route[key]
        else:
            cfg.pop(key, None)
    is_semi_public = str(route.get('access') or raw_binding.get('access') or '') == 'semi_public' or cfg.get('access') == 'semi_public'
    sync_binding_config(cfg, {} if is_semi_public else defaults)
    cfg['developer_instructions'] = native_text(
        cfg['developer_instructions'],
        commentary_projection=commentary_projection,
        semi_public=is_semi_public,
    )
    from azimuthd.core.cognition.state.member_cognitive import bind_route
    bind_route(cfg, getattr(store, 'plugin_config', defaults), route, target)
    session = assemble_session(sid, target, str(route['workspace']), agent, native, cfg, existing=existing, state_dir=state_dir)
    session = refresh_model(store, session, new=existing is None)
    if persist:
        from azimuthd.core.custody.inbox.surface_ledger import default_input_mode
        mode = default_input_mode(store, sid) if existing else cfg.get('input_mode', 'steer')
        store.put_session(session, default_mode=mode)
        return store.session(sid), existing
    return session, existing


def build_persistent_qq_session(store, route: dict[str, Any], defaults: dict[str, Any]) -> Session:
    """Materialize or refresh a persistent private QQ session from its route entry."""
    session, _ = _build_persistent_qq_base(store, route, defaults, persist=True)
    return session


def _enrich_qq_session_config(
    core,
    base: Session,
    route: dict[str, Any],
    config,
    root: dict[str, Any],
    *,
    ephemeral: bool,
    source_context: dict[str, Any] | None = None,
    is_subthread: bool = False,
    title: str | None = None,
) -> dict[str, Any]:
    gid = str(route['group_id'])
    binding = config.bindings[gid]
    cfg = dict(base.config)
    for key in ('live_policy_file', 'live_policy_platforms'):
        if key in root:
            cfg[key] = root[key]
    context = source_context or {}
    if ephemeral and not context.get('origin', 'qq').startswith(('source:', 'scheduled')):
        from azimuthd.surfaces.qq.gateway.protocol.identities import signed_message_id
        cfg['reply_to_message_id'] = signed_message_id(context.get('source_message_id'))
    cfg.update(
        native_binding_authority='cortex',
        archive_source=route.get('archive_source') or str(config.db_path),
        sandbox=binding.sandbox_mode,
        group_id=gid,
        access=binding.access,
        activity_disclosure=route.get('activity_disclosure'),
        qqbot_base_url=config.qqbot_base_url,
        bot_qq_id=config.bot_qq_id,
        history_token_budget=config.history_token_budget,
        core_db=str(core.path),
        renderer_url=binding.markdown_service_url or root.get('renderer_url'),
        artifact_dir=str(Path(root['state_dir']) / 'artifacts' / base.session_id.replace('/', '_')),
        member_context_enabled=binding.member_context_enabled,
        cross_group_impressions_dir=str(binding.cross_group_impressions_dir) if binding.cross_group_impressions_dir else None,
        subjects_identity_map_path=str(binding.subjects_identity_map_path) if binding.subjects_identity_map_path else None,
        shared_preferences_path=str(binding.shared_preferences_path) if binding.shared_preferences_path else None,
        qq_context_format=binding.qq_context_format,
        **_resolve_qq_coordinator_fields(route, binding, base.config),
        service_ingress_available=binding.service_ingress is not None,
        service_ingress_url=(f'http://{binding.service_ingress.host}:{binding.service_ingress.port}' if binding.service_ingress else None),
        visible_source_groups=binding.visible_source_groups,
        contextual_social_replies=binding.contextual_social_replies,
        model_list_enabled=binding.model_list_enabled,
        history_source_aliases=binding.history_source_aliases,
        public_approver_ids=sorted(binding.public_approver_ids),
        schedules_enabled=binding.schedules_enabled,
        allow_member_calibration=bool(route.get('allow_member_calibration', getattr(binding, 'allow_member_calibration', False))),
        transfer_limit_bytes=config.public_task_transfer_limit_bytes if binding.is_public else None,
    )
    _sync_policy(cfg, route)
    if 'content_refusal_recovery' not in cfg:
        from azimuthd.core.edge.ports.provider_refusal import normalize_content_refusal_recovery
        if binding.content_refusal_recovery is not None:
            cfg['content_refusal_recovery'] = normalize_content_refusal_recovery(
                binding.content_refusal_recovery, default_enabled=binding.is_public
            )
        elif binding.is_public:
            cfg['content_refusal_recovery'] = normalize_content_refusal_recovery(
                None, default_enabled=True
            )
    cfg.setdefault('context_provider', 'azimuthd.surfaces.qq.product.context:sections')
    cfg.setdefault('context_consumer', 'azimuthd.surfaces.qq.product.context:consumed')
    cfg.update(_resolve_qq_tuning(route, binding, root, base.config))
    # Temporary storage lifetime does not imply a fresh native conversation on
    # every turn. A routed hot follow-up must resume this request's own native.
    cfg['native_session_reuse'] = bool(
        ephemeral
        and (cfg['qq_public_reply_reuse_seconds'] > 0 or cfg['qq_public_unquoted_reuse_seconds'] > 0)
        and not cfg.get('observation')
    )
    from azimuthd.core.edge.ports.paths import resolve_task_executable
    if client := resolve_task_executable(Path(__file__).resolve().parents[5] / 'bin/cortex-task'):
        cfg['native_http_client'] = client
    else:
        cfg.pop('native_http_client', None)
    from azimuthd.core.edge.ports.harness_registry import runtime_credentials
    cfg['providers'] = runtime_credentials().definitions(root)
    for key in ('custom_providers', 'mcp_image_max_bytes', 'voice', 'data_dir', 'state_dir', 'voice_model', 'dreaming_config',
                'voice_local_model', 'voice_timeout', 'deepseek_api_key_file', 'dsh_api_key_file'):
        if key in root:
            cfg.setdefault(key, root[key])
    if (registry := getattr(config, 'preference_learning', None)) and registry.enabled:
        from azimuthd.surfaces.qq.product.configuration import registry_config_for
        cfg.update(registry_config_for(config), profile_channel=gid)
    else:
        # Standalone init provisions preferences without a QQ learning worker.
        for key in ('profile_preferences_file', 'team_id', 'owner_user_id'):
            if root.get(key):
                cfg.setdefault(key, root[key])
    for legacy_key in ('public', 'semi_public', 'trust_tier', '_qq_owner_aliases', 'owner_user_ids'):
        cfg.pop(legacy_key, None)
    from azimuthd.surfaces.qq.product.configuration import authority_registry_for
    cfg.pop('_authority_profile', None)
    if (binding.access != 'public' or cfg.get('allow_member_calibration')) and not cfg.get('profile_preferences_file'):
        if profile := authority_registry_for(core, config):
            cfg['_authority_profile'] = profile

    if not binding.is_public:
        from azimuthd.surfaces.qq.product.native_policy import prepare_private
        from azimuthd.surfaces.qq.product.policy import native_text
        if cfg.get('developer_instructions'):
            cfg['developer_instructions'] = native_text(
                cfg['developer_instructions'],
                commentary_projection=bool(getattr(binding, 'commentary_projection', True)),
                semi_public=bool(binding.is_semi_public),
            )
        prepare_private(cfg)
    cfg.update(
        control_presenter='azimuthd.surfaces.qq.product.commands:present',
        input_parts_retention='source',
        voice_recorder='azimuthd.surfaces.qq.product.voice:record',
        voice_cache_reader='azimuthd.surfaces.qq.product.voice:available',
    )
    if binding.execution_resources:
        import os
        resource = binding.execution_resources
        cfg['environment'] = {
            **cfg.get('environment', {}),
            'PATH': str(resource.analysis_environment / 'bin') + ':' + os.environ.get('PATH', ''),
            'VIRTUAL_ENV': str(resource.analysis_environment),
        }
    cfg.pop('native_project_dir', None)
    if not (binding.is_public or binding.is_semi_public) and route.get('project_dir'):
        cfg['native_project_dir'] = route['project_dir']
    from azimuthd.surfaces.qq.product.native_roots import native_writable_roots
    if binding.is_public:
        from azimuthd.surfaces.qq.product.policy import public_policy
        text, base_instructions = public_policy(
            binding,
            scheduled=(source_context or {}).get('origin') == 'scheduled',
            maestro_enabled=route.get('maestro_enabled', False),
        )
        cfg['developer_instructions'] = text
        if base_instructions is not None:
            cfg['base_instructions'] = base_instructions
    if binding.sandbox_mode == 'workspace-write':
        dirs = [str(p) for p in native_writable_roots(binding)[1:]]
        if cfg.get('native_project_dir'):
            dirs.append(cfg['native_project_dir'])
        cfg['additional_directories'] = list(dict.fromkeys(dirs))
    # Per-group native DSH home keeps one group's session store and image
    # attachments out of every other group's reach; the public policy that
    # seals controller state then also seals this store.
    state_dir = root.get('state_dir') if isinstance(root, dict) else None
    if state_dir:
        dsh_home = str(Path(state_dir) / 'dsh-home' / gid)
        if binding.is_public:
            from azimuthd.core.policy.models.surface_harness import require_private_native_paths
            require_private_native_paths(dsh_home, 'sessions')
            cfg['dsh_home'] = dsh_home
        else:
            cfg.setdefault('dsh_home', dsh_home)
    from azimuthd.surfaces.qq.product.native_policy import execution_capability_config
    cfg.update(execution_capability_config(config, binding, root, route=route, codex_home=cfg.get('codex_home')))
    cfg['qq_shared_views'] = dict(route.get('_cross_group_views', {}))
    cfg.pop('_qq_readonly_views', None)
    if binding.is_public:
        from azimuthd.surfaces.qq.product.group_layout import readonly_view_leaves
        from azimuthd.surfaces.qq.product.native_policy import public_layout
        layout = public_layout(config, binding, route)
        if leaves := readonly_view_leaves(route):
            cfg['_qq_readonly_views'] = {'channel': gid, 'workspace': str(binding.workspace), 'leaves': leaves}
        cfg['public_web_search'] = route.get('public_web_search', True)
        cfg['qq_shared_views'].update(route.get('_shared_views', {}))
    if config.agy:
        from azimuthd.surfaces.qq.product.native_policy import agy_capabilities
        cfg.update(agy_capabilities(config, binding))
        if binding.is_public:
            cfg['agy_readable_directories'] = [
                *cfg.get('agy_readable_directories', ()), *cfg['qq_shared_views'].values()]
            cfg['agy_readonly_overlays'] = [rule.path for rule in layout.rules if rule.mode == 'overlay']
        cfg.update(
            agy_executable=str(config.agy.executable),
            agy_project_id=config.agy.project_id,
            agy_home=str(config.agy.home) if config.agy.home else None,
        )
        env = dict(cfg.get('environment', {}))
        agy_env = {**env, **({'HOME': str(config.agy.home)} if config.agy.home else {})}
        cfg['harnesses'] = {
            **(cfg.get('harnesses') if isinstance(cfg.get('harnesses'), dict) else {}),
            'codex': {'environment': env, 'model': config.codex.model, 'effort': config.codex.effort},
            'agy': {'environment': agy_env, 'model': config.agy.model or default_agy_model(root, route), 'effort': config.agy.effort},
            'dsh': {'environment': env, 'model': cfg.get('dsh_model') or DEFAULT_DSH_MODEL},
        }
        if base.harness == 'agy':
            cfg['environment'] = agy_env
        if config.agy.thinking_summary:
            cfg['thinking_summary'] = config.agy.thinking_summary.model_dump(mode='json')
    sync_binding_config(cfg, root)
    from azimuthd.core.cognition.state.member_cognitive import bind_route
    bind_route(cfg, root, route, base.target)
    if not cfg.get('native_mcp_servers'):
        from azimuthd.surfaces.qq.product.native_policy import configured_mcp_servers
        cfg['native_mcp_servers'] = list(
            configured_mcp_servers(Path(binding.workspace) / '.agents').values())
    if binding.is_public:
        for backend in ('codex', 'agy', 'dsh'):
            setting = cfg.setdefault('harnesses', {}).setdefault(backend, {})
            setting['environment'] = {
                **setting.get('environment', cfg.get('environment', {})),
                'CORTEX_TASK_HTTP_PROXY': 'managed' if backend == 'codex' else 'direct',
            }
        cfg['environment'] = cfg.get('harnesses', {}).get(base.harness, {}).get('environment', cfg.get('environment', {}))
    # Only this host context provider receives its configuration.
    cfg['extensions'] = {name: value for name, value in configured_bindings(root).items()
                         if name in {'qq.context', 'task.published-service'}}
    for field in ('group_behavior', 'workspace_tuning'):
        spec = getattr(config, field)
        cfg.pop(field, None)
        if spec and spec.group_id == gid:
            cfg[field] = spec.model_dump(mode='json')
    if is_subthread:
        _apply_qq_subthread_metadata(cfg, gid, base.target.thread, title=title)
    reconcile_fallback_harnesses(
        cfg,
        harness=base.harness,
        explicit_disable=(route.get('fallback_harnesses') == []),
    )
    return cfg


def build_session(core, route, config, root, *, request_key=None, source_context=None,
                  persist=True, session_id=None, calibration_actor=None):
    from azimuthd.core.custody.inbox.surface_ledger import default_input_mode, earliest_scoped_input_session
    gid = str(route['group_id'])
    binding = config.bindings[gid]
    ephemeral = route.get('session_mode') == 'per_request' or calibration_actor is not None
    if ephemeral and request_key:
        prior_sid = earliest_scoped_input_session(core, request_key, 'qq', gid)
        if prior_sid:
            return core.session(prior_sid)
    converted = session_route(route, config)
    if not ephemeral:
        base = build_persistent_qq_session(core, converted, root)
    else:
        # Inbox source_key, rather than a content digest, is the stable retry
        # identity. A new independent request gets its own native conversation.
        sid = (f'qq:{gid}:calibration:{calibration_actor}' if calibration_actor is not None
               else session_id or ('qq:' + gid + ':req:' + uuid4().hex))
        agent = binding.agent
        selected = config.agy if agent == 'agy' else config.codex
        env = dict(converted['environment'])
        if agent == 'agy' and config.agy and config.agy.home:
            env['HOME'] = str(config.agy.home)
        home = converted['codex'].get('home')
        cfg = {
            'access': binding.access,
            'ephemeral': True,
            'idle_seconds': 0,
            'codex_home': home,
            'environment': env,
            'model': ((root.get('dsh_model') or DEFAULT_DSH_MODEL) if agent == 'dsh'
                      else selected.model or (default_agy_model(root, route) if agent == 'agy' else None)),
            'effort': None if agent == 'dsh' else selected.effort,
            'codex_executable': str(config.codex.executable),
            'preferred_harness': agent,
            'turn_timeout': _qq_turn_timeout(agent, converted),
        }
        base = assemble_session(sid, Target('qq', gid), str(binding.workspace), agent, None, cfg, state_dir=root['state_dir'])
    cfg = _enrich_qq_session_config(
        core,
        base,
        route,
        config,
        root,
        ephemeral=ephemeral,
        source_context=source_context,
    )
    session = replace(base, config=cfg)
    if calibration_actor is not None:
        session = replace(session, config={**cfg, 'calibration_control_only': True})
    if ephemeral and route.get('_model_spec'):
        from azimuthd.core.policy.models.model_roles import as_choice
        from azimuthd.core.policy.models.model_selection import apply_choice, bind_choice
        selected = as_choice(route['_model_spec'], f'route:qq:{gid}')
        if callable(getattr(getattr(core, 'event_route_table', None), 'model', None)):
            session = refresh_model(core, session, new=True)
        else:
            session = apply_choice(bind_choice(session, selected), selected)
    else:
        session = refresh_model(core, session, new=ephemeral)
    from azimuthd.core.edge.ports.harness_registry import runtime_credentials
    session = runtime_credentials().mount_session(session)
    if not persist:
        return session
    mode = cfg.get('input_mode', 'steer')
    if not ephemeral:
        mode = default_input_mode(core, session.session_id, default=mode)
    core.put_session(session, default_mode=mode)
    return core.session(session.session_id)


def build_subthread_session(
    core,
    route: dict[str, Any],
    config,
    root: dict[str, Any] | None,
    thread_id: str,
    *,
    model_choice: dict[str, Any] | None = None,
    clear_model_choice: bool = False,
    title: str | None = None,
    source_context: dict[str, Any] | None = None,
) -> Session:
    """Materialize or refresh a persistent QQ subthread session (`qq:<gid>:s:<tid>`)."""
    gid = str(route['group_id'])
    tid = normalize_qq_thread_id(gid, thread_id)
    if not tid:
        raise ValueError('QQ subthread requires a non-empty thread_id')
    sid = qq_session_key(gid, route, tid)
    if route.get('workspace_generation'):
        parent_sid = qq_session_key(gid, route)
        try:
            core.session(parent_sid)
        except KeyError:
            if config is not None:
                build_session(core, route, config, root or {})
            else:
                build_persistent_qq_session(core, route, root or {})
    target = Target('qq', gid, tid)
    root_cfg = root or {}
    converted = session_route(route, config) if config is not None else route
    base, existing = _build_persistent_qq_base(
        core,
        converted,
        root_cfg,
        sid=sid,
        target=target,
        is_subthread=True,
        title=title,
        persist=False,
    )
    if config is not None:
        cfg = _enrich_qq_session_config(
            core,
            base,
            route,
            config,
            root_cfg,
            ephemeral=False,
            source_context=source_context,
            is_subthread=True,
            title=title,
        )
    else:
        cfg = dict(base.config)
        cfg.setdefault('control_presenter', 'azimuthd.surfaces.qq.product.commands:present')
        _apply_qq_subthread_metadata(cfg, gid, tid, title=title)

    if route.get('workspace_generation'):
        cfg['parent_session_id'] = parent_sid
    if existing is None:
        from azimuthd.core.runtime.sessions.execution_scope import WORK_STATE
        for field in WORK_STATE:
            cfg.pop(field, None)
        fresh = replace(base, native_session_id=None, config=cfg)
        session = refresh_model(core, fresh, new=True, override=model_choice)
    else:
        updated = replace(base, config=cfg)
        table = getattr(core, 'event_route_table', None)
        if clear_model_choice and not callable(getattr(table, 'model', None)):
            from azimuthd.core.policy.models.model_selection import apply_choice, bind_choice
            backend = str(converted.get('agent') or 'codex')
            options = converted.get(backend) or {}
            baseline = {'backend': backend, 'model': options.get('model') or 'default',
                        **({'effort':options['effort']} if options.get('effort') else {}),
                        'source':'compatibility'}
            session = bind_choice(updated, baseline)
            if not core.active_turn(sid):
                session = apply_choice(session, baseline)
        else:
            session = refresh_model(core, updated, override=model_choice, reset=clear_model_choice)

    from azimuthd.core.custody.inbox.surface_ledger import default_input_mode
    mode = session.config.get('input_mode', 'steer')
    core.put_session(session, default_mode=default_input_mode(core, sid, default=mode) if existing else mode)
    return core.session(sid)


def refresh_private_session(
    core,
    session_id: str,
    route: dict[str, Any] | None,
    config,
    root: dict[str, Any] | None,
    *,
    title: str | None = None,
) -> Session:
    if not route:
        return core.session(session_id)
    gid = str(route['group_id'])
    prefix = f'qq:{gid}:s:'
    generation = route.get('workspace_generation')
    suffix = f':g:{generation}' if generation else ''
    if generation and not session_id.endswith(suffix):
        return core.session(session_id)
    logical_id = session_id.removesuffix(suffix) if suffix else session_id
    if not generation and ':g:' in logical_id:
        return core.session(session_id)
    if logical_id.startswith(prefix):
        tid = logical_id.removeprefix(prefix)
        return build_subthread_session(core, route, config, root, tid, title=title)
    if logical_id == f'qq:{gid}':
        if config is not None:
            return build_session(core, route, config, root or {})
        return build_persistent_qq_session(core, route, root or {})
    return core.session(session_id)


def refresh_public_session(
    core,
    session: Session,
    route: dict[str, Any] | None,
    config,
    root: dict[str, Any] | None,
) -> Session:
    if not route or config is None:
        return core.session(session.session_id)
    gid = str(route['group_id'])
    binding = config.bindings[gid]
    cfg = _enrich_qq_session_config(
        core,
        session,
        route,
        config,
        root or {},
        ephemeral=bool(session.config.get('ephemeral', True)),
        source_context={'origin': 'qq'},
    )
    cfg['turn_timeout'] = _qq_turn_timeout(session.harness, session_route(route, config))
    updated = refresh_model(core, replace(session, config=cfg))
    from azimuthd.core.custody.inbox.surface_ledger import default_input_mode
    core.put_session(updated, default_mode=default_input_mode(core, session.session_id, default=cfg.get('input_mode', 'steer')))
    return core.session(session.session_id)


class QQBindings:
    def __init__(self, core, routes, root=None):
        self.core, self.routes, self.root = core, routes, root or routes.defaults
        if callable(getattr(routes, 'model', None)):
            self.core.event_route_table = routes

    def _parsed_config(self, route: dict[str, Any]):
        if route.get('configuration') or route.get('_schema_v3'):
            from azimuthd.surfaces.qq.product.configuration import parse_route
            return parse_route(route, self.root)
        return None

    def resolve(self, target: Target) -> Session | None:
        if target.platform != 'qq':
            return None
        route = resolved_route(self.routes, target.channel)
        if not (route and route.get('scope') == 'private' and route.get('session_mode') == 'persistent'):
            return None
        cfg_obj = self._parsed_config(route)
        if target.thread:
            norm_tid = normalize_qq_thread_id(target.channel, target.thread)
            if not norm_tid:
                if cfg_obj is not None:
                    return build_session(self.core, route, cfg_obj, self.root)
                return build_persistent_qq_session(self.core, route, {**self.routes.defaults, **self.root})
            norm_target = Target('qq', target.channel, norm_tid)
            for existing in (() if route.get('workspace_generation') else self.core.sessions_at(norm_target)):
                if not existing.session_id.startswith(f'qq:{target.channel}:s:'):
                    return existing
            return build_subthread_session(self.core, route, cfg_obj, self.root, norm_tid)
        if cfg_obj is not None:
            return build_session(self.core, route, cfg_obj, self.root)
        return build_persistent_qq_session(self.core, route, {**self.routes.defaults, **self.root})

    def template(self, target: Target) -> Session | None:
        if target.platform != 'qq':
            return None
        route = resolved_route(self.routes, target.channel)
        if not (route and route.get('scope') == 'private' and route.get('session_mode') == 'persistent'):
            return None
        base = self.resolve(Target('qq', target.channel))
        if base is None or base.config.get('access') == 'public':
            return None
        from azimuthd.core.runtime.sessions.execution_scope import WORK_STATE
        cfg = {key: value for key, value in base.config.items() if key not in WORK_STATE}
        return replace(
            base,
            native_session_id=None,
            config={**cfg, 'channel_template': True, 'native_sessions': {}},
        )

    def spawn_session(self, base: Session, target: Target, model: dict[str, Any] | None = None) -> Session:
        route = resolved_route(self.routes, target.channel) if self.routes else None
        if route and route.get('scope') == 'private' and route.get('session_mode') == 'persistent':
            cfg_obj = self._parsed_config(route)
            return build_subthread_session(self.core, route, cfg_obj, self.root, str(target.thread), model_choice=model)
        from azimuthd.core.runtime.sessions.sessions import derive_session
        sid = f'qq:{target.channel}:s:{target.thread}'
        fresh = derive_session(self.core, base, target, model, session_id=sid, reuse_target=True)
        fresh = replace(fresh, config={**fresh.config, 'ephemeral': False, 'session_scope': 'thread'})
        self.core.put_session(fresh, default_mode=fresh.config.get('input_mode', 'steer'))
        return self.core.session(fresh.session_id)

    def catalog(self, query=''):
        from dataclasses import asdict
        return [
            {'session_id': qq_session_key(gid, row), 'target': asdict(Target('qq', gid))}
            for gid, row in self.routes.qq_groups(scope='private').items()
            if query in gid + str(row.get('controller_id', '')) + str(row.get('name', ''))
        ]

    def by_id(self, sid: str) -> Session | None:
        if not sid.startswith('qq:'):
            return None
        rest = sid.removeprefix('qq:')
        route = self.routes.qq_group(rest.split(':', 1)[0])
        if ':g:' in rest or (route or {}).get('workspace_generation'):
            try:
                return self.core.session(sid)
            except KeyError:
                if sid == qq_session_key(rest.split(':', 1)[0], route):
                    return self.resolve(Target('qq', rest.split(':', 1)[0]))
                return None
        if ':s:' in rest:
            gid, tid = rest.split(':s:', 1)
            if gid and tid:
                return self.resolve(Target('qq', gid, tid))
        gid = rest.split(':', 1)[0]
        if sid == 'qq:' + gid:
            return self.resolve(Target('qq', gid))
        try:
            return self.core.session(sid)
        except KeyError:
            return self.resolve(Target('qq', gid))

    def close(self):
        pass


def create_bindings(core, routes, cfg, root):
    return QQBindings(core, routes, root)
