"""Resumable channel setup: validate, create, route, verify, then invite."""
import json
import os
from pathlib import Path
import re
import time

from azimuthd.tools.process.atomic_config import write_json
from azimuthd.tools.process.config_guard import config_lock, require_service_user
from azimuthd.surfaces.slack.product.ops.incident_config_guard import configuration_health
from azimuthd.surfaces.slack.product.ops.reply_modes import register_mode
from azimuthd.surfaces.slack.product.ops.session_policies import policy_for_channel
from azimuthd.surfaces.slack.product.ops.workspace_routes import default_profile, identity, load_routes, profile


def members(api, channel_id):
    result, cursor = set(), None
    while True:
        page = api.call('conversations_members', channel=channel_id, limit=200, cursor=cursor)
        result.update(page.get('members', []))
        cursor = page.get('response_metadata', {}).get('next_cursor')
        if not cursor:
            return result


def _workspace_common_tags(routes, preferences_data, target, *, exclude_channel=None):
    if not preferences_data:
        return []
    profiles = preferences_data.get('profiles', {})
    target_id = identity(target)
    sibling_tag_lists = [
        list(profiles[cid].get('tags', []))
        for cid, route in sorted(routes.items())
        if cid != exclude_channel and identity(route) == target_id and cid in profiles
    ]
    if not sibling_tag_lists:
        return []
    common = set(sibling_tag_lists[0]).intersection(*(set(t) for t in sibling_tag_lists[1:]))
    if not common:
        return []
    return [tag for tag in sibling_tag_lists[0] if tag in common]


def _route_table(cfg):
    """A v3 host registers the channel in Core before inviting its first user."""
    from azimuthd.core.policy.routes.routes import RouteTable
    core_db = cfg.get('cortex_db')
    if not core_db:
        return None
    config = Path(core_db).parent/'config.json'
    if not config.is_file():
        return None
    root = json.loads(config.read_text(encoding='utf-8'))
    path = root.get('routes_file') or root.get('routes_path') or (config.parent/'routes.json')
    path = config.parent / path
    if not path.is_file():
        return None
    table = RouteTable(path, root=root)
    return table if table.data['schema_version'] == 3 else None


def _register_core_channel(table, cid, workspace):
    from azimuthd.core.policy.routes.routes import canonical_document, edit_routes
    def register(raw):
        doc = canonical_document(raw, root=table.root)
        slack = doc['platforms'].setdefault('slack', {}).setdefault('channels', {})
        current = slack.get(cid)
        if current:
            home = current.get('codex_home') or (doc['defaults'].get('slack') or {}).get('codex_home')
            if (current.get('workspace'), home) != identity(workspace):
                from azimuthd.surfaces.slack.product.ops.slack_actions import ActionError
                raise ActionError('existing_channel_workspace_mismatch')
            return doc
        # Do not pin a model value. The first intake and all future new
        # threads resolve the declared platform/global defaults.
        slack[cid] = workspace
        return doc
    edit_routes(table.path, table.root, register)
    table.reload()
    return table.slack_channel(cid, enabled_only=False)


def provision(api, name, workspace_name, private=True, *, workspace=None, codex_home=None, tags=None):
    from azimuthd.surfaces.slack.product.ops.slack_actions import ActionError
    require_service_user(api.control_root)
    name = name.lstrip('#')
    if not re.fullmatch(r'[a-z0-9][a-z0-9_-]{0,79}', name):
        raise ActionError('invalid_channel_name')
    configuration_health(api.cfg, api.control_root)
    import azimuthd.surfaces.slack.product.preference_context as preferences
    initial_preferences = None
    if tags is not None:
        tags = list(dict.fromkeys(tags))
    if api.cfg.get('profile_preferences_file'):
        initial_preferences = preferences.load(api.cfg['profile_preferences_file'], api.cfg)
        if tags is not None:
            unknown_tags = sorted(set(tags) - set(initial_preferences.get('tags', {})))
            if unknown_tags:
                raise ActionError('unknown_preference_tags', tags=unknown_tags)
    routes = load_routes(api.cfg['workspace_routes_file'])['channels']
    known = [default_profile(api.cfg), *routes.values()]
    matches = [p for p in known
               if p['name'].casefold() == workspace_name.casefold()]
    if workspace is not None or codex_home is not None:
        if workspace is None or codex_home is None:
            raise ActionError('workspace_and_codex_home_required')
        target = profile(workspace_name, workspace, codex_home)
        if any(identity(p) != identity(target) for p in matches):
            raise ActionError('workspace_name_conflict', name=workspace_name)
        if matches:
            target = matches[0]
    else:
        if not matches or len({identity(p) for p in matches}) != 1:
            raise ActionError('workspace_name_missing_or_ambiguous', name=workspace_name)
        target = matches[0]
    # Validate new profiles before any external channel creation.
    if any(p['codex_home'] == target['codex_home'] and p['workspace'] != target['workspace']
           for p in known):
        raise ActionError('codex_home_workspace_conflict')
    for path in identity(target):
        if not os.access(path, os.R_OK | os.W_OK | os.X_OK):
            raise ActionError('workspace_not_accessible_as_service_user', path=path)
    api.require('groups:read' if private else 'channels:read',
                'groups:write' if private else 'channels:manage',
                'groups:history' if private else 'channels:history')
    directory = api.control_root / 'provisioning'
    directory.mkdir(exist_ok=True)
    journal = directory / (name + '.json')
    with config_lock(journal):
        state = {'name': name, 'workspace': target, 'private': private, 'ok': False}

        def checkpoint(phase):
            state.update(phase=phase, updated_at=time.time())
            write_json(journal, state)

        try:
            # Always reconcile Slack, including after a previous ambiguous create.
            previous = json.loads(journal.read_text()) if journal.exists() else {}
            if previous.get('channel', {}).get('id'):
                state['channel'] = previous['channel']
                channel = api.resolve(previous['channel']['id'])
                if channel.get('name') != name:
                    raise ActionError('previous_channel_was_renamed', channel=api.summary(channel))
            else:
                channel = next((c for c in api.list() if c['name'] == name), None)
            if channel is not None:
                state['channel'] = api.summary(channel)
            if channel is not None and bool(channel.get('is_private')) != private:
                raise ActionError('channel_privacy_mismatch', channel=api.summary(channel))
            state['created'] = channel is None
            checkpoint('creating' if channel is None else 'reusing')
            if channel is None:
                channel = api.call('conversations_create', name=name, is_private=private)['channel']
            state['channel'] = api.summary(channel)
            checkpoint('channel_known')
            channel = api.resolve(channel['id'])
            if channel.get('is_archived'):
                raise ActionError('is_archived')
            if not channel.get('is_member'):
                if private:
                    raise ActionError('private_channel_requires_invitation')
                api.require('channels:join')
                channel = api.call('conversations_join', channel=channel['id'])['channel']
            # Preserve explicit settings; provisioning is not a policy migration.
            current_routes = load_routes(api.cfg['workspace_routes_file'])['channels']
            if channel['id'] in current_routes and identity(current_routes[channel['id']]) != identity(target):
                raise ActionError('existing_channel_workspace_mismatch')
            policies_path = api.cfg.get('session_policies_file', api.control_root / 'session-policies.json')
            checkpoint('configuring')
            latest_preferences = (
                preferences.load(api.cfg['profile_preferences_file'], api.cfg)
                if api.cfg.get('profile_preferences_file') else initial_preferences
            )
            inherited_tags = _workspace_common_tags(
                current_routes, latest_preferences, target, exclude_channel=channel['id']
            )
            unified = _route_table(api.cfg)
            if unified:
                entry = _register_core_channel(unified, channel['id'], target)
                from azimuthd.surfaces.slack.product.ops.session_policies import DEFAULT_POLICY
                values = {**(unified.defaults.get('slack') or {}), **entry}
                policy = {'scope': values.get('session_scope', 'thread'),
                          **{key: values.get(key, DEFAULT_POLICY[key]) for key in ('rotation','timezone')}}
                mode = values.get('reply_mode', 'all')
            else:
                api.workspace(channel, **target, only_if_unset=True)
                policy = policy_for_channel(channel['id'], policies_path, register=True)
                mode = register_mode(channel['id'], api.cfg.get('reply_modes_file', api.control_root / 'reply-modes-v2.json'))
            preference_profile = preferences.register_profile(
                api.cfg, channel['id'], channel['name'], tags=tags, default_tags=inherited_tags
            )

            def verify_configuration():
                configuration_health(api.cfg, api.control_root)
                if unified:
                    entry = unified.slack_channel(channel['id']) or {}
                    if (entry.get('workspace'), entry.get('codex_home')) != identity(target):
                        raise ActionError('configuration_verification_failed')
                elif (api.workspace(channel)['workspace'] != target
                      or api.session_policy(channel)['policy'] != policy
                      or api.reply_mode(channel)['mode'] != mode):
                    raise ActionError('configuration_verification_failed')
                if api.cfg.get('profile_preferences_file'):
                    current_preferences = preferences.load(api.cfg['profile_preferences_file'], api.cfg)
                    if current_preferences['profiles'].get(channel['id']) != preference_profile:
                        raise ActionError('preference_profile_verification_failed')

            verify_configuration()
            checkpoint('configuration_verified')
            present = members(api, channel['id'])
            owner = api.cfg['owner_user_id']
            if owner not in present:
                checkpoint('inviting')
                api.invite(channel)
                present = members(api, channel['id'])
            if not {owner, api.cfg['bot_user_id']} <= present:
                raise ActionError('membership_verification_failed')
            verify_configuration()
            state.update(ok=True, reply_mode=mode, session_policy=policy,
                         preference_profile=preference_profile,
                         owner_is_member=True, bot_is_member=True,
                         configuration_verified_as_service_user=True,
                         live_message_test_performed=False)
            checkpoint('verified')
            return state
        except Exception as exc:
            state.update(ok=False, failed_phase=state.get('phase', 'preflight'),
                         error=getattr(exc, 'result', {'error': type(exc).__name__}),
                         reconcile_before_retry=True)
            try:
                checkpoint('failed')
            except Exception:
                state['journal_write_failed'] = True
            # Channel ID and completed phases survive partial/uncertain operations.
            return state
