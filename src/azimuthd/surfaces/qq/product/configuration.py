"""Self-contained route configuration and one-time legacy conversion.

Only upgrade_payload reads old config files. Native hosts consume the resulting
route document, hot-reloaded by RouteTable, and never mount a Controller.
"""
from copy import deepcopy
from pathlib import Path
import json
import logging
import math
import os
import sys

_RETIRED_PREFERENCE_KEYS = (
    'feed_enabled',
    'root',
    'feed_root',
    'codex_home',
    'default_group_enabled',
    'group_overrides',
    'shared_registry',
    'glance_group_id',
    'live_since',
    'poll_seconds',
    'model',
    'effort',
)


def _normalize_preference_learning(raw_pref):
    if not isinstance(raw_pref, dict):
        return raw_pref
    cleaned = {k: v for k, v in raw_pref.items() if k not in _RETIRED_PREFERENCE_KEYS}
    shared = raw_pref.get('shared_registry')
    if isinstance(shared, dict):
        if not cleaned.get('qq_owner_user_id') and str(raw_pref.get('owner_user_id', '')).isdigit():
            cleaned['qq_owner_user_id'] = str(raw_pref['owner_user_id'])
        cleaned['registry_file'] = shared['path']
        cleaned['namespace'] = shared['team_id']
        cleaned['owner_user_id'] = shared['owner_user_id']
    return cleaned


def upgrade_payload(document):
    updated=deepcopy(document)
    for gid,route in updated.get('qq',{}).get('groups',{}).items():
        route['group_id']=str(gid)
        if route.get('configuration'):
            if route['configuration'].get('preference_learning'):
                route['configuration']['preference_learning'] = _normalize_preference_learning(
                    route['configuration']['preference_learning']
                )
            continue
        path=route.get('legacy_config_path')
        if not path:
            raise ValueError('QQ route has no configuration source: '+gid)
        raw=json.loads(Path(path).read_text())
        binding=deepcopy(raw['bindings'][gid])
        binding.update(workspace=route['workspace'],agent=route.get('agent',binding.get('agent','codex')))
        if route['scope']=='public':binding['codex_thread_mode']='per_request'
        if route.get('codex_home'):binding['codex_home']=route['codex_home']
        raw['bindings']={gid:binding}
        if raw.get('preference_learning'):
            raw['preference_learning'] = _normalize_preference_learning(raw['preference_learning'])
        route['archive_source']=str(Path(raw['db_path']).resolve())
        route['configuration']=raw
        route['configuration_source']=str(Path(path).resolve())
        route.pop('legacy_config_path',None)
    updated['schema_version']=2
    return updated


def route_turn_timeout(route):
    value = route['turn_timeout_seconds']
    if value is not None and (type(value) not in (int, float) or not math.isfinite(value) or value <= 0):
        raise ValueError('QQ route turn_timeout_seconds must be null or a positive finite number')
    return value


def _native_executable(command):
    """QL config requires an absolute path; leave install-time checks to doctor."""
    import shutil
    return str(Path(command)) if Path(command).is_absolute() else (
        shutil.which(command) or str(Path(sys.executable).parent / command))


def parse_route(route,root):
    from azimuthd.surfaces.qq.product.configs import ControllerConfig
    if 'turn_timeout_seconds' in route:
        route_turn_timeout(route)
    from azimuthd.core.edge.ports.paths import resolve_codex_executable, resolve_agy_executable, resolve_python_executable
    raw=deepcopy(route.get('configuration') or {});gid=str(route['group_id'])
    binding=deepcopy((raw.get('bindings') or {}).get(gid) or {})
    binding.pop('public_owner_model_switch', None)
    binding.pop('channel_model_switch', None)
    from azimuthd.core.capabilities.plugins.extensions import component, hook
    extension = component(root, 'qq.binding')
    if extension:
        binding = hook(extension, 'qq.binding', 'normalize_binding')(binding)
    raw['bindings'] = {gid: binding}
    if route.get('_schema_v3'):
        providers = (root.get('providers') or {}).get('qq') or {}
        for key in ('db_path', 'media_root', 'qqbot_base_url', 'bot_qq_id', 'reliable_intake'):
            if key in route:
                raw[key] = route[key]
        for key in ('group_behavior', 'attachment_storage_mount'):
            if key in route:
                raw[key] = route[key]
        if providers.get('napcat_base_url'):
            raw.setdefault('napcat_base_url', providers['napcat_base_url'])
        elif isinstance(providers.get('local_gateway'), dict):
            raw.setdefault('napcat_base_url', None)
        credential = providers.get('credential_file') or (providers.get('local_gateway') or {}).get('token_file')
        if credential:
            raw.setdefault('qq_gateway_credential_source', credential)
        senders = route.get('authorized_senders') or raw.get('authorized_senders') or providers.get('authorized_senders')
        if not senders:
            senders = [v for v in (providers.get('owner_user_id'), root.get('qq_owner_user_id')) if v]
        if senders:
            raw['authorized_senders'] = senders
        raw.setdefault('reliable_intake', True)
        raw.setdefault('codex', {'executable': _native_executable(resolve_codex_executable(root))})
        primary = (route.get('_model_spec') or {}).get('harness')
        if route.get('agy_home') or primary == 'agy' or route.get('agent') == 'agy':
            raw.setdefault('agy', {'executable': _native_executable(resolve_agy_executable(root)), 'project_id': 'local'})
            if route.get('agy_home'):
                raw['agy']['home'] = route['agy_home']
        if route['scope'] == 'public':
            raw['agy'] = {**raw['agy'], 'home': route['agy_home']}
            raw['codex'].pop('base_instructions_config', None)
        from azimuthd.surfaces.qq.product.configs import GroupBinding
        for key, field in GroupBinding.model_fields.items():
            alias = field.validation_alias if isinstance(field.validation_alias, str) else key
            if alias in route:
                binding[alias] = route[alias]
        binding.setdefault('env_path', str(Path(route['workspace'])/'.venv' if route['scope'] == 'public'
                                           else Path(resolve_python_executable(root)).parent.parent))
        if route['scope'] == 'public' and not Path(binding['env_path']).resolve().is_relative_to(Path(route['workspace']).resolve()):
            binding['env_path'] = str(Path(route['workspace'])/'.venv')
        if not binding.get('agent') and primary in ('codex', 'agy', 'dsh'):
            binding['agent'] = primary
        for key in ('codex', 'agy'):
            if key in raw:
                for field in ('model', 'effort', 'model_provider'):
                    raw[key].pop(field, None)

    legacy_key = root.get('qq_legacy_behavior_key')
    if legacy_key and legacy_key != 'group_behavior' and legacy_key in raw:
        previous = raw.pop(legacy_key)
        if 'group_behavior' in raw and raw['group_behavior'] != previous:
            raise ValueError('conflicting group behavior declarations')
        raw['group_behavior'] = previous
    if raw.get('preference_learning'):
        raw['preference_learning'] = _normalize_preference_learning(raw['preference_learning'])
    raw['bindings']={gid:{**raw['bindings'][gid],'group_id':gid,'workspace':route['workspace'],
                         'agent':raw['bindings'][gid].get('agent', route.get('agent','codex')) if route.get('_schema_v3') else route.get('agent',raw['bindings'][gid].get('agent','codex'))}}
    selected = raw['bindings'][gid]
    from azimuthd.surfaces.qq.product.group_layout import MEMORY_FIELDS
    for field in MEMORY_FIELDS:
        selected[field] = route.get(field)
    if (route.get('_schema_v3') and selected['agent'] in ('codex', 'agy', 'dsh')
            and not any(key in selected for key in ('agent_process_status_reactions',
                        'working_reaction_emoji_id', 'completion_reaction_emoji_id'))):
        selected['agent_process_status_reactions'] = True
    if route.get('_schema_v3') and selected.get('agent_process_status_reactions'):
        selected.setdefault('completion_reaction_emoji_id', 9989)
    access = str(route.get('access') or selected.get('access') or route['scope']).strip().lower()
    selected['access'] = access
    if route['scope'] == 'public' and access == 'semi_public':
        # A semi-public audience on a public host inherits the full public fence.
        selected['access'] = access = 'public'
    if (access == 'public') != (route['scope'] == 'public'):
        raise ValueError('QQ binding access does not match route scope')
    if route['scope'] == 'public':
        selected['codex_thread_mode'] = 'per_request'
    if route.get('codex_home'):raw['bindings'][gid]['codex_home']=route['codex_home']
    port=18186 if route['scope']=='public' else 18185
    raw['internal_base_url']=root.get('qq_'+route['scope']+'_url',f'http://127.0.0.1:{port}')
    raw['internal_port']=port;raw['internal_host']='127.0.0.1';raw['controller_python']=sys.executable
    # Native hosts run this Cortex generation, not a historical per-group source.
    raw['controller_runtime_prefix']=sys.prefix
    raw['controller_source_root']=str(Path(__file__).resolve().parents[4])
    raw['cortex_db']=root.get('db_path') or root.get('db') or str(Path(root['state_dir'])/'core.sqlite3');raw['cortex_media_dir']=str(Path(root['state_dir'])/'inbound-media')
    raw['cortex_artifact_dir']=str(Path(root['state_dir'])/'artifacts')
    raw['cortex_renderer_url']=root.get('renderer_url')
    # Exact existing gateway identities are carried by routes, not recomputed
    # from the legacy DB path or a defensive digest.
    if route.get('reliable_consumer_id'):raw.setdefault('reliable_consumer_ids',{})[gid]=route['reliable_consumer_id']
    if route.get('reliable_consumer_channel'):raw.setdefault('reliable_consumer_channels',{})[gid]=route['reliable_consumer_channel']
    return ControllerConfig.model_validate(raw,context={'native_harness_fallback':True})


def registry_config_for(config):
    return _registry_binding(config.preference_learning.model_dump(mode='json'))


def _registry_binding(spec):
    return {
        'team_id': spec['namespace'],
        'owner_user_id': spec['owner_user_id'],
        **({'qq_owner_user_id': spec['qq_owner_user_id']} if spec.get('qq_owner_user_id') else {}),
        'profile_preferences_file': spec['registry_file'],
        'registry_url': spec.get('registry_url'),
        'credential_source': spec.get('credential_source'),
        'registry_http_timeout': spec.get('registry_http_timeout', 10),
    }


def authority_registry_for(core, config):
    """Resolve the single configured installation registry without user-role inference.

    A registry location is a storage binding, not permission to read/write it.
    The latter is checked by the signed control or prompt consumer.
    """
    if config.preference_learning is not None:
        return registry_config_for(config)
    table = getattr(core, 'event_route_table', None)
    if table is None:
        return None
    from azimuthd.surfaces.qq.product.configs.preference_learning import PreferenceLearningConfig

    candidates = {}
    for entry in table.entries('qq').values():
        if entry.get('access') == 'public':
            continue
        spec = _normalize_preference_learning((entry.get('configuration') or {}).get('preference_learning'))
        if not spec:
            continue
        parsed = PreferenceLearningConfig.model_validate(spec).model_dump(mode='json')
        binding = _registry_binding(parsed)
        # Distinct peers may share one data registry; learner options and
        # actor aliases do not decide the storage identity.
        binding.pop('qq_owner_user_id', None)
        candidates[tuple(binding.items())] = binding
    return next(iter(candidates.values())) if len(candidates) == 1 else None


def session_route(route,config):
    gid=str(route['group_id']);binding=config.bindings[gid]
    env={}
    home=route.get('codex_home') or binding.codex_home or env.get('CODEX_HOME')
    if home:env['CODEX_HOME']=str(home)
    data={**route,'group_id':gid,'legacy_db_path':route.get('archive_source') or str(config.db_path),
          'commentary_projection':binding.commentary_projection,
          'qq_thread_mode':route.get('qq_thread_mode') or binding.qq_thread_mode,
          'coordinator_slack_channel':(
              str(route['coordinator_slack_channel']).strip() or None
              if 'coordinator_slack_channel' in route and route.get('coordinator_slack_channel') is not None
              else (str(binding.coordinator_slack_channel).strip() or None if binding.coordinator_slack_channel else None)
          ),
          'engineering_methodology':route.get('engineering_methodology') or binding.engineering_methodology,
          'progress_box_interval_seconds':(
              route['progress_box_interval_seconds']
              if route.get('progress_box_interval_seconds') is not None
              else binding.progress_box_interval_seconds
          ),
          'progress_box_render_image':(
              bool(route['progress_box_render_image'])
              if route.get('progress_box_render_image') is not None
              else binding.progress_box_render_image
          ),
          'environment':env,'codex':config.codex.model_dump(mode='json'),
          'agy':config.agy.model_dump(mode='json') if config.agy else {},
          'preference_learning':config.preference_learning.model_dump(mode='json') if config.preference_learning else None}
    if home:data['codex']['home']=str(home)
    if config.preference_learning and config.preference_learning.enabled:
        data.update(registry_config_for(config))
    return data


def declared_channel_model_switch(route, gid):
    binding = ((route.get('configuration') or {}).get('bindings') or {}).get(gid) or {}
    for facts in (route, binding):
        for key in ('channel_model_switch', 'public_owner_model_switch'):
            if key in facts:
                value = facts[key]
                if type(value) is not bool:
                    raise ValueError('QQ channel_model_switch must be a boolean')
                return value
    return route.get('preset') == 'az_like'


def normalize_route(gid, entry, defaults, root, *, strict):
    """Resolve QQ policy and paths without opening a legacy configuration file."""
    from azimuthd.core.edge.ports.paths import resolve_state_dir
    entry = deepcopy(entry)
    entry.pop('_cross_group_views', None)
    embedded = entry.get('configuration') or {}
    binding = (embedded.get('bindings') or {}).get(gid, {})
    preset = entry.get('preset')
    if preset is not None and preset != 'az_like':
        raise ValueError(f'unknown QQ preset: {preset}')
    from azimuthd.surfaces.qq.product.route_policy import declared_access, declared_reply_window
    access = declared_access(entry, binding)
    if access not in ('private', 'public', 'semi_public'):
        raise ValueError(f'QQ group {gid} requires access private|semi_public|public')
    scope = 'public' if access == 'public' else 'private'
    if strict and entry.get('scope', scope) != scope:
        raise ValueError(f'QQ group {gid} scope conflicts with access')
    mode = entry.get('session_mode') or ('per_request' if scope == 'public' else 'persistent')
    if mode not in ('persistent', 'per_request') or (strict and scope == 'public' and mode != 'per_request'):
        raise ValueError(f'invalid QQ group {gid} session_mode')
    entry.update(group_id=gid, access=access, scope=scope, session_mode=mode)
    entry['channel_model_switch'] = declared_channel_model_switch(entry, gid)
    entry.pop('public_owner_model_switch', None)
    binding.pop('public_owner_model_switch', None)
    binding.pop('channel_model_switch', None)
    qq_defaults = defaults.get('qq') or {}
    from azimuthd.core.edge.ports.provider_refusal import normalize_content_refusal_recovery
    if entry.get('content_refusal_recovery') is not None:
        entry['content_refusal_recovery'] = normalize_content_refusal_recovery(
            entry['content_refusal_recovery'], default_enabled=(access == 'public')
        )
    elif binding.get('content_refusal_recovery') is not None:
        entry['content_refusal_recovery'] = normalize_content_refusal_recovery(
            binding['content_refusal_recovery'], default_enabled=(access == 'public')
        )
    elif qq_defaults.get('content_refusal_recovery') is not None:
        entry['content_refusal_recovery'] = normalize_content_refusal_recovery(
            qq_defaults['content_refusal_recovery'], default_enabled=(access == 'public')
        )
    elif access == 'public':
        entry['content_refusal_recovery'] = normalize_content_refusal_recovery(
            None, default_enabled=True
        )
    thread_mode = entry.get('qq_thread_mode') or binding.get('qq_thread_mode')
    if not thread_mode:
        thread_mode = (qq_defaults.get('private_thread_mode', 'coordinator')
                       if access == 'private' and mode == 'persistent' else 'routed')
    if thread_mode not in ('coordinator', 'routed', 'direct'):
        raise ValueError('invalid QQ thread mode')
    entry['qq_thread_mode'] = thread_mode
    if 'status_reactions' in entry and (strict or scope == 'public' and preset):
        entry['agent_process_status_reactions'] = entry['status_reactions']
    if preset:
        az_defaults = {
            'subscription_modes': ['at'],
            'qq_public_reply_reuse_seconds': declared_reply_window(entry, binding, az_like=True),
            'qq_public_unquoted_reuse_seconds': 180,
            'qq_public_reuse_max_turns': 6,
            'qq_text_forward_threshold': 450,
            'qq_context_format': 'compact-v1',
            'member_context_enabled': True,
            'native_mentions_enabled': True,
        }
        if scope != 'public':
            az_defaults = {k: v for k, v in az_defaults.items()
                           if not k.startswith(('qq_public_', 'public_'))}
        for key, value in az_defaults.items():
            entry.setdefault(key, binding.get(key, value))
        aliases = {
            'group_schedules': 'schedules_enabled',
            'reply_reuse_seconds': 'qq_public_reply_reuse_seconds',
            'unquoted_reuse_seconds': 'qq_public_unquoted_reuse_seconds',
            'reuse_max_turns': 'qq_public_reuse_max_turns',
            'text_forward_threshold': 'qq_text_forward_threshold',
        }
        for key, target in aliases.items():
            if key in entry:
                entry[target] = entry[key]
        if type(entry.get('active_participation')) is bool:
            entry['active_participation'] = {'enabled': entry['active_participation']}
        entry['model_list_enabled'] = False
    for key in ('workspace', 'codex_home', 'agy_home'):
        if entry.get(key) and not Path(entry[key]).is_absolute():
            raise ValueError(f'QQ group {gid} requires an absolute {key}')
    from azimuthd.surfaces.qq.product.group_layout import resolve_cross_group_memory
    if not strict:
        if not entry.get('workspace'):
            raise ValueError(f'qq group {gid} missing workspace')
        resolve_cross_group_memory(entry, binding, root)
        return entry

    if not gid.isdecimal() or int(gid) <= 0 or '/' in gid:
        raise ValueError('QQ group ID must be positive')
    if entry.get('legacy_config_path') or entry.get('configuration_source'):
        raise ValueError('external QQ configuration requires route migrate-legacy')
    data = Path(root.get('data_dir') or root.get('state_dir') or resolve_state_dir(root)).resolve()
    from azimuthd.surfaces.qq.product.group_layout import canonical_path, execution_layout, resolve_resources
    resolve_resources(entry, qq_defaults, data)
    if 'project_dir' in entry:
        if access != 'private':
            raise ValueError('project_dir is for private QQ groups')
        project = canonical_path(entry['project_dir'])
        if not project.is_dir():
            raise ValueError('QQ project_dir must be an existing project directory')
        entry['project_dir'] = str(project)
    if scope == 'public':
        base = data / 'public' / gid
        if base.resolve() != base:
            raise ValueError(f'public group {gid} isolation directory traverses a symlink')
        for key, name in (('workspace', 'workspace'), ('codex_home', 'codex-home'), ('agy_home', 'agy-home')):
            entry.setdefault(key, str(base / name))
            path = Path(entry[key])
            if '..' in path.parts or path.resolve() != path:
                raise ValueError(f'public group {gid} {key} must not traverse a symlink or ..')
            if path.is_relative_to(data) and not path.is_relative_to(base):
                raise ValueError(f'public group {gid} {key} outside its isolation directory')
        entry['model_list_enabled'] = False
        resolve_cross_group_memory(entry, binding, root)
        execution_layout(entry, entry['workspace'])
    else:
        work_base = Path(defaults.get('workspace_root') or data / 'workspaces').resolve()
        if 'workspace_slug' in entry:
            from azimuthd.surfaces.qq.product.group_routes import workspace_location
            workspace = workspace_location(root, defaults, entry['workspace_slug'])
            if entry.get('workspace', workspace) != workspace:
                raise ValueError('QQ workspace root changed; preserve the existing binding before editing')
            entry['workspace'] = workspace
            entry['_workspace_confined'] = True
        entry.setdefault('workspace', str(work_base / ('qq-' + gid)))
        if entry['workspace'] == str(work_base / ('qq-' + gid)):
            if not Path(entry['workspace']).resolve().is_relative_to(work_base):
                raise ValueError(f'QQ group {gid} inferred workspace escaped defaults.workspace_root')
        resolve_cross_group_memory(entry, binding, root)
    opt = (root.get('providers') or {}).get('qq') or {}
    state = (data / 'public' / gid / 'state') if scope == 'public' else (data / 'qq' / gid)
    entry.setdefault('db_path', embedded.get('db_path') or str(state / 'history.sqlite3'))
    entry.setdefault('archive_source', entry['db_path'])
    entry.setdefault('media_root', embedded.get('media_root') or str(state / 'media'))
    for key, outer in (('qqbot_base_url', 'base_url'), ('bot_qq_id', 'bot_user_id')):
        value = embedded.get(key) or opt.get(outer)
        if value is not None:
            entry.setdefault(key, value)
    entry.setdefault('reliable_consumer_id', (embedded.get('reliable_consumer_ids') or {}).get(gid) or f'qq:{gid}')
    entry.setdefault('reliable_consumer_channel', (embedded.get('reliable_consumer_channels') or {}).get(gid) or gid)
    if scope == 'public':
        # History roots are group-owned even for a shared-service fleet.
        # Legacy explicitly located archives are validated by the existing
        # route topology; new shared-service routes cannot share one DB.
        if entry['public_kind'] == 'shared_service':
            for field in ('db_path', 'archive_source', 'media_root'):
                if not canonical_path(entry[field]).is_relative_to(state):
                    raise ValueError('shared-service group history must stay in its runtime root')
    entry['_schema_v3'] = True
    return entry


def _managed_login(route):
    from azimuthd.core.policy.routes.route_view import account_policy
    primary = account_policy(route.get('account_policy') or {}, purpose='main')
    return bool(route.get('account') or route.get('account_pool')
                or primary.get('account') or primary.get('account_pool'))


def ensure_legacy_public_agy_credential(route):
    """Bootstrap only the legacy group's OAuth link, not its layout or config."""
    if _managed_login(route):
        return
    from azimuthd.core.policy.models.surface_harness import link_credential, require_private_native_paths

    home = Path(route['agy_home'])
    cli = '.gemini/antigravity-cli'
    relative = cli + '/antigravity-oauth-token'
    logger = logging.getLogger(__name__)
    try:
        require_private_native_paths(home, cli)
        # Legacy publicly scoped bindings use the service login as their
        # bootstrap source. The existing public tool/credential fence is unchanged.
        link_credential(Path.home(), home, relative)
        if (home / relative).is_file():
            return
    except (OSError, ValueError, RuntimeError) as exc:
        logger.warning('QQ group %s AGY OAuth bootstrap failed: %s',
                       route['group_id'], type(exc).__name__)
        return
    # A broken or independently managed symlink is not ours to replace.
    logger.warning('QQ group %s AGY OAuth token unavailable after legacy bootstrap', route['group_id'])


def ensure_route_dirs(route):
    """Create runtime-owned directories only when attaching a live QQ route."""
    for field in ('workspace', 'codex_home', 'agy_home', 'media_root', 'db_path'):
        path = route.get(field)
        if path:
            dest = Path(path).parent if field == 'db_path' else Path(path)
            if ((route.get('access') == 'public' and field in ('workspace', 'codex_home', 'agy_home'))
                    or (field == 'workspace' and route.get('_workspace_confined'))):
                if dest.resolve() != dest:
                    raise ValueError('isolated runtime path traverses a symlink')
            dest.mkdir(mode=0o700, parents=True, exist_ok=True)

    if route.get('access') == 'public':
        from azimuthd.surfaces.qq.product.group_layout import execution_layout
        from azimuthd.core.policy.models.surface_harness import (
            codex_credentials, initialize_agy_settings, initialize_mcp, link_credential,
            require_private_native_paths,
        )
        ws = Path(route['workspace'])
        projection = ws / '.cortex'
        if projection.is_symlink():
            raise ValueError('public projection must not be a symlink')
        projection.mkdir(exist_ok=True)
        # Bind an existing, runtime-created instruction file read-only from
        # the first sandbox, even when the operator hasn't written rules yet.
        agents = ws / 'AGENTS.md'
        try:
            fd = os.open(agents, os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW, 0o600)
        except FileExistsError:
            if agents.is_symlink() or not agents.is_file():
                raise ValueError('public AGENTS.md must be a regular file') from None
        else:
            os.close(fd)
        execution_layout(route, ws).bwrap_mounts()
        managed = _managed_login(route)
        # Config is separate from identity/auth. Publish a nonempty valid
        # file atomically before either backend starts its first turn.
        if route.get('codex_home'):
            require_private_native_paths(route['codex_home'], 'sessions', 'archived_sessions', 'history.jsonl')
            if not managed:
                codex_credentials(route['_credential_home'], route['codex_home'])
        if route.get('agy_home'):
            home = Path(route['agy_home'])
            cli = '.gemini/antigravity-cli'
            require_private_native_paths(home, '.gemini/config', cli, f'{cli}/brain')
            initialize_agy_settings(home / cli / 'settings.json')
            if not managed:
                link_credential(route['_credential_home'], route['agy_home'],
                                '.gemini/antigravity-cli/antigravity-oauth-token')
        initialize_mcp(ws / '.agents' / 'mcp_config.json')
        if route.get('agy_home'):
            initialize_mcp(Path(route['agy_home']) / '.gemini/config/mcp_config.json')
