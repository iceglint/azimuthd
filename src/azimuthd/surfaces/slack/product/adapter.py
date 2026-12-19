"""Lazy business hooks for this platform."""
from azimuthd.core.edge.ports.platform_registry import PlatformAdapter
from azimuthd.core.authority.field_policy import field_key
from azimuthd.core.authority.grant import Audience, session_grant
from azimuthd.core.policy.routes.route_view import configured_field_access
from azimuthd.surfaces.slack.product.surface_policy import behavior as surface_policy
from azimuthd.surfaces.slack.product.hot_policy import FIELDS, inspect_target


def onboarding(action, *args):
    from azimuthd.surfaces.slack.product import lifecycle
    callback = getattr(lifecycle, action, None)
    return callback(*args) if callback else None



def up(action, *args):
    from azimuthd.surfaces.slack.product import lifecycle
    callback = getattr(lifecycle, action, None)
    return callback(*args) if callback else None


def doctor(*args):
    from azimuthd.surfaces.slack.product.lifecycle import doctor as inspect
    return inspect(*args)


def context_behavior(action, session, *args):
    from azimuthd.core.cognition.projection.context_rebuild.control import WATERMARKS, managed, quota_exempt, settings_for, threshold
    if action == 'context_exempt':
        return False
    if action == 'human_idle_clock':
        return False
    route = session.config.get('_context_rebuild_route') or {}
    cfg = session.config
    allowed = (not route.get('excluded')
               and not route.get('disabled')
               and cfg.get('context_profile') != 'minimal'
               and route.get('context_profile') != 'minimal'
               and all(configured_field_access(view) == Audience.PRIVATE for view in (cfg, route))
               and not any(cfg.get(key) or route.get(key) for key in ('observation', 'ephemeral'))
               and ('turn_grant' not in cfg or session_grant(session).allows('context_ctl', field_key(session.target)))
               and managed(session))
    automatic = (session.harness == 'agy' and allowed
                 and settings_for(session).get('staircase_enabled', True) is not False)
    if action == 'hint_allowed':
        return automatic if session.harness == 'agy' else allowed
    if action == 'controls':
        return automatic or (session.harness == 'codex' and allowed)
    if action == 'staircase':
        return automatic
    if action == 'watermarks':
        return {**WATERMARKS, 'idle_tokens': 160_000, 'busy_tokens': 200_000,
                'hint_tokens': 120_000, 'lead_handoff_rebuilds': 3, 'lead_handoff_turns': 25,
                'codex_hint_tokens': 200_000, 'codex_terminal_hint_min_tokens': 120_000}
    if action == 'use_reported_model':
        return True
    if action == 'hint_action':
        return 'lead-handoff / phase_cut'
    if action == 'status_fields':
        metric_session, limited = args
        return {
            'quota_exempt': quota_exempt(session),
            'staircase_enabled': automatic,
            'watermark_tokens': limited if automatic else None,
            'hint_tokens': (threshold(metric_session, 'codex_hint_tokens' if session.harness == 'codex'
                                      else 'hint_tokens') if context_behavior('hint_allowed', session) else None),
        }
    if action == 'context_guidance':
        return ('GET /v1/context/status for the current watermarks. After completing a task, POST /v1/context/rebuild with {request_key,mode:"task_close",completed:[...],active:[...]} to schedule the next-turn reset. Use `python -m azimuthd.core.host.lifecycle.handoff_cli lead --help` for a major phase/topic change or a saturated snapshot. Use mode:"epoch" only for an intentional topic reset.')
    if action == 'task_api_options':
        return {
            'public_task_api': False,
            'topic_guidance': True,
            'context_guidance': context_behavior('context_guidance', session),
        }
    return None


def behavior(action, *args):
    if action == 'binding_fallback':
        table, session = args
        if (getattr(table, 'data', {}).get('schema_version') == 3
                and (session.config.get('channel_session_key') or session.config.get('base_instructions_config'))):
            defaults = table.defaults.get('slack') or {}
            return defaults if defaults.get('workspace') else {}
        return None
    if action == 'legacy_installation_owner':
        return args[0].get('owner_user_id')
    if action == 'legacy_import_source':
        from azimuthd.surfaces.slack.product.migration import Source
        return Source()
    if action == 'capability_config':
        root, table, channel, model = args
        import json
        from pathlib import Path
        from azimuthd.surfaces.slack.product.bindings import capability_config, select_channel_agy_home
        from azimuthd.surfaces.slack.product.settings import config_path
        provider = (root.get('providers') or {}).get('slack') or {}
        path = config_path(provider) if provider.get('config_file') or provider.get('legacy_config') else None
        runtime = json.loads(Path(path).read_text()) if path and Path(path).is_file() else {}
        defaults_slack = table.defaults.get('slack') or {}
        channel_route = table.slack_channel(channel) or {}
        policy = table.session_policy('slack', channel)
        runtime.update(defaults_slack)
        runtime.update(table.route('slack', channel) or {})
        agy_home = select_channel_agy_home(table, channel, channel_route, defaults_slack, {**runtime, **policy})
        if agy_home:
            runtime['agy_home'] = agy_home
        else:
            runtime.pop('agy_home', None)
        return capability_config(runtime, policy)
    if action == 'format_channel':
        platform, channel_id, channels = args
        name = channels.get(channel_id, '')
        return f'#{name}({channel_id})' if name else channel_id
    if action == 'continuity_skip':
        session, _box = args
        return not session_grant(session).prompt_profile.private_context
    if action == 'render_context_cards':
        cards, session = args
        owner = session.config.get('owner_user_id')
        if not owner:
            return cards
        from azimuthd.core.authority.identity.actors import identity
        return [{**card, **identity(card.get('actor'), owner, human=True)}
                if card.get('kind') == 'user' and card.get('input_source') == 'user'
                else card for card in cards]
    if action == 'subscription_route':
        table, session = args
        route = table.route(session.target.platform, session.target.channel) or {}
        if not route.get('enabled', True):
            return {'disabled': True}
        return {'access': configured_field_access(route or session.config)}
    if action == 'native_output_anchor':
        return True
    if action == 'context_status_fields':
        automatic, watermark = args
        return {'staircase_enabled': automatic, 'context_watermark_tokens': watermark}
    if action == 'root_cannot_coordinate':
        parent = args[0]
        return not parent.target.thread
    if action == 'thread_announcement':
        session = args[0]
        return bool(session.target.thread and not session.config.get('native_fork_event'))
    if action == 'redirect_superseded_input':
        platform, kind, session = args
        return kind == 'user' and bool(session.config.get('superseded_by'))
    if action == 'subturn_final':
        session, explicit_handled = args
        return (not explicit_handled
                and configured_field_access(session.config) != Audience.PUBLIC
                and not session.config.get('observation')
                and not session.config.get('ephemeral')
                and not session.config.get('companion')
                and not session_grant(session).managed_origin)
    return None


def compile_routes(section, defaults):
    from azimuthd.core.policy.routes.route_view import compile_routes as compile_view, POLICY_FIELDS
    return compile_view(section, defaults, 'slack', collection='channels',
                        policy_fields=(*POLICY_FIELDS, 'channel_audience', 'dreaming_point_reads'),
                        context_fields=('context_profile', 'access', 'observation', 'ephemeral'),
                        explicit_account=True, context_policy=True)


def validate_routes(section):
    from pathlib import Path
    from azimuthd.core.policy.routes.routes import _validate_agy_preference, _validate_generation
    section = dict(section)
    exclusions = section.get('context_rebuild_excluded_channels', [])
    if not isinstance(exclusions, list) or not all(isinstance(channel, str) and channel for channel in exclusions):
        raise ValueError('slack.context_rebuild_excluded_channels must be a list of channel IDs')
    channels = section.get('channels') or {}
    if not isinstance(channels, dict):
        raise ValueError('slack.channels must be an object')
    def _validate_agy_home(entry, label):
        if 'agy_home' in entry and entry['agy_home'] is not None:
            if not isinstance(entry['agy_home'], str) or not Path(entry['agy_home']).is_absolute():
                raise ValueError(f'{label} requires an absolute agy_home')
    default = section.get('default_workspace')
    if isinstance(default, dict):
        _validate_generation(default)
        _validate_agy_preference(default)
        _validate_agy_home(default, 'slack.default_workspace')
    for channel, entry in channels.items():
        if not isinstance(entry, dict) or not entry.get('workspace'):
            raise ValueError(f'slack channel {channel} missing workspace')
        _validate_generation(entry)
        _validate_agy_preference(entry)
        _validate_agy_home(entry, f'slack channel {channel}')
        channels[str(channel)] = dict(entry)
    section['channels'] = channels
    return section


def normalize_routes(section, defaults, root, *, strict, roles):
    from pathlib import Path
    from azimuthd.surfaces.slack.product.settings import turn_timeout_seconds
    section = dict(section)
    section['channels'] = {key: dict(value) for key, value in (section.get('channels') or {}).items()}
    default = section.get('default_workspace')
    inherited = defaults.get('slack')
    inherited = inherited if isinstance(inherited, dict) else {}
    if 'agy_home' in inherited and inherited['agy_home'] is not None:
        if not isinstance(inherited['agy_home'], str) or not Path(inherited['agy_home']).is_absolute():
            raise ValueError('defaults.slack requires an absolute agy_home')
    inherited_home = inherited.get('codex_home')
    for entry in (inherited, default, *section['channels'].values()):
        if isinstance(entry, dict):
            turn_timeout_seconds(entry.get('turn_timeout_seconds'))
    reserved_agy_homes = [Path.home().joinpath(name).resolve() for name in ('.gemini', '.codex', '.config', '.ssh')]
    reserved_agy_homes.extend(Path(name).resolve() for name in ('/etc', '/proc', '/sys', '/dev', '/boot', '/usr', '/root'))
    for shared_source in (inherited, default if isinstance(default, dict) else {},
                          *(entry for entry in section['channels'].values()
                            if configured_field_access({**inherited, **entry}) != 'public')):
        if shared_source.get('agy_home'):
            reserved_agy_homes.append(Path(shared_source['agy_home']).resolve())
    for channel, route in section['channels'].items():
        if not route.get('codex_home') and inherited_home:
            route['codex_home'] = inherited_home
        if configured_field_access({**inherited, **route}) == 'public' and route.get('agy_home'):
            pub_home = Path(route['agy_home']).resolve()
            if pub_home == Path('/') or any(pub_home.is_relative_to(r) or r.is_relative_to(pub_home)
                                            for r in reserved_agy_homes):
                raise ValueError(f'slack public channel {channel} agy_home overlaps a private or host root: {pub_home}')
            reserved_agy_homes.append(pub_home)
    return section


def slack(spec, now):
    from azimuthd.surfaces.slack.product.automation.scheduled_tasks import tick
    health = tick(runtime=spec['runtime'], state=spec.get('state'), now=now, cron=True)
    if not health['scheduler_ready']:
        raise RuntimeError('slack schedule admission failed: '+str(health.get('last_error')))
    job=health.get('latest_job') or {}
    return {k:health[k] for k in ('slot','admission','event_id') if k in health} | {
        'latest':{k:job[k] for k in ('event_id','status','final_delivery') if k in job}}


def bind_root(*args):
    from azimuthd.surfaces.slack.product.forks import bind_root as bind
    return bind(*args)


def bindings(*args, **kwargs):
    from azimuthd.surfaces.slack.product.bindings import SlackBindings
    return SlackBindings(*args, **kwargs)


def prepare_human(parts, meta, audience):
    from azimuthd.im.presentation.audience import Audience, project_human, visibility
    parts, meta, target, source_target, audience_session = audience
    return project_human(parts, meta, Audience(target, source_target, visibility(audience_session)), adapter=ADAPTER)


def project_commentary(text, target, session):
    from azimuthd.im.presentation.audience import Audience, project_text, visibility
    return project_text(text, Audience(target, session.target, visibility(session)), ADAPTER)


def actor_policy(session, actor):
    from azimuthd.surfaces.slack.product.actor_policy import actor_policy as resolve
    return resolve(session, actor)


def owner_id(config):
    from azimuthd.surfaces.slack.product.actor_policy import owner_id as resolve
    return resolve(config)


def admitted_thread_starter(store, target):
    from azimuthd.surfaces.slack.product.actor_policy import admitted_thread_starter as resolve
    return resolve(store, target)


def may_interrupt(store, session, actor, turn_id, *, verified_starter=None):
    from azimuthd.surfaces.slack.product.actor_policy import may_interrupt as resolve
    return resolve(store, session, actor, turn_id, verified_starter=verified_starter)


ADAPTER = PlatformAdapter('slack', onboarding=onboarding, up=up, doctor=doctor, policy=surface_policy, capabilities=frozenset({
                             'threads', 'native_threads', 'channel_thread_fallback', 'pin_c2c_thread',
                             'owner_speaker_boundary', 'collaborator_interrupt_queue',
                             'lead_handoff', 'native_thread_scope', 'private_c2c_push',
                             'interactive_commands', 'isolated_review',
                         }), compile_routes=compile_routes, route_collection='channels',
                         legacy_config_key='slack', validate_routes=validate_routes,
                         normalize_routes=normalize_routes, create_missing_model_route=True,
                         bind_root=bind_root, integration_bindings=bindings,
                         prepare_human=prepare_human,
                         project_commentary=project_commentary,
                         context_behavior=context_behavior, context_policy=context_behavior,
                         behaviors={'legacy_installation_owner': behavior, 'capability_config': behavior, 'format_channel': behavior, 'continuity_skip': behavior,
                                    'legacy_import_source': behavior, 'binding_fallback': behavior,
                                    'render_context_cards': behavior, 'subscription_route': behavior,
                                    'native_output_anchor': behavior, 'thread_announcement': behavior,
                                    'redirect_superseded_input': behavior, 'context_status_fields': behavior,
                                    'root_cannot_coordinate': behavior, 'subturn_final': behavior},
                         actor_policy=actor_policy,
                         owner_id=owner_id,
                         admitted_thread_starter=admitted_thread_starter,
                         may_interrupt=may_interrupt,
                         policy_fields=FIELDS, inspect_target=inspect_target,
                         ticks={'slack.calendar': ('slack', slack)})
