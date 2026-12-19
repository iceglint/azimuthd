"""Scoped Slack channel operations. Credentials never enter CLI arguments/output."""

import sys as _entry_sys
from pathlib import Path as _EntryPath
if __name__=='__main__' and not __package__:
    _entry_sys.path.insert(0,str(_EntryPath(__file__).resolve().parents[5]))
    from azimuthd.core.host.lifecycle.cli_entry import run
    run('azimuthd.surfaces.slack.product.ops.slack_actions')
import argparse
import json
import logging
import re
import sqlite3
import sys
import time
from pathlib import Path
from slack_sdk import WebClient
from slack_sdk.errors import SlackApiError
from azimuthd.surfaces.slack.product.ops.reply_modes import VERSION, DEFAULT_PATH as REPLY_MODES_PATH, load_modes, set_mode, set_default
from azimuthd.surfaces.slack.product.ops.session_policies import DEFAULT_PATH as SESSION_POLICIES_PATH, load_policies, policy_for_channel, set_policy, session_key
from azimuthd.surfaces.slack.product.ops.workspace_routes import profile, default_profile, resolve_workspace, set_workspace, identity
from azimuthd.tools.process.config_guard import ConfigGuardError, require_service_user
from azimuthd.surfaces.slack.product.ops.incident_config_guard import configuration_health

from azimuthd.surfaces.slack.product.runtime_paths import RUNTIME_ROOT
from contextlib import closing
from azimuthd.surfaces.slack.transport.state import connect as source_connect
ROOT = RUNTIME_ROOT


class ActionError(Exception):
    def __init__(self, error, **details):
        self.result = {'ok': False, 'error': error, **details}
        super().__init__(error)


class Channels:
    def __init__(self, web, cfg, scopes, control_root=ROOT):
        self.web, self.cfg, self.scopes = web, cfg, set(scopes)
        self.control_root = Path(control_root)

    def call(self, method, **kwargs):
        if method in {'conversations_create', 'conversations_join', 'conversations_invite',
                      'conversations_setPurpose', 'conversations_setTopic'}:
            require_service_user(self.control_root)
        try:
            result = getattr(self.web, method)(**kwargs)
        except SlackApiError as exc:
            raise ActionError(exc.response.get('error', 'slack_error'),
                              needed=exc.response.get('needed')) from None
        except Exception as exc:
            # Never blindly retry uncertain writes. Reconcile by channel name/ID.
            raise ActionError('outcome_unknown', exception=type(exc).__name__) from None
        if not result.get('ok'):
            raise ActionError(result.get('error', 'unconfirmed_response'))
        return result

    def require(self, *scopes):
        missing = sorted(set(scopes) - self.scopes)
        if missing:
            raise ActionError('missing_scope', needed=missing)

    def list(self, private=None):
        types = []
        if private is not True and 'channels:read' in self.scopes:
            types.append('public_channel')
        if private is not False and 'groups:read' in self.scopes:
            types.append('private_channel')
        if not types:
            raise ActionError('missing_scope', needed=['groups:read' if private else 'channels:read'])
        cursor = None
        while True:
            response = self.call('conversations_list', types=','.join(types),
                                 exclude_archived=True, limit=200, cursor=cursor)
            yield from response.get('channels', [])
            cursor = response.get('response_metadata', {}).get('next_cursor')
            if not cursor:
                break

    def resolve(self, value):
        value = value.strip()
        mention = re.fullmatch(r'<#([CG][A-Z0-9]+)(?:\|[^>]*)?>', value)
        if mention:
            value = mention[1]
        if re.fullmatch(r'[CG][A-Z0-9]+', value):
            return self.call('conversations_info', channel=value)['channel']
        name = value.lstrip('#')
        for channel in self.list():
            if channel['name'] == name:
                return channel
        raise ActionError('channel_not_found', name=name)

    def summary(self, channel):
        return {'id': channel['id'], 'name': channel.get('name'),
                'is_private': channel.get('is_private'),
                'url': f"https://app.slack.com/client/{self.cfg['team_id']}/{channel['id']}"}

    def invite(self, channel, user=None):
        user = user or self.cfg.get('owner_user_id')
        if not user:
            raise ActionError('owner_user_id_required')
        if channel.get('is_archived'):
            raise ActionError('is_archived')
        try:
            self.call('conversations_invite', channel=channel['id'], users=user)
            return {'user_id': user, 'status': 'invited'}
        except ActionError as exc:
            if exc.result['error'] == 'already_in_channel':
                return {'user_id': user, 'status': 'already_member'}
            raise

    def join_and_invite(self, channel, user=None):
        if channel.get('is_archived'):
            raise ActionError('is_archived', channel=self.summary(channel))
        if not channel.get('is_member'):
            if channel.get('is_private'):
                raise ActionError('private_channel_requires_invitation', channel=self.summary(channel))
            self.require('channels:join')
            channel = self.call('conversations_join', channel=channel['id'])['channel']
        try:
            invitation = self.invite(channel, user)
        except ActionError as exc:
            raise ActionError('invitation_failed', channel=self.summary(channel),
                              invitation_error=exc.result) from None
        return {'ok': True, 'channel': self.summary(channel), 'invitation': invitation}

    def ensure(self, name, private=True, user=None):
        require_service_user(self.control_root)
        name = name.lstrip('#')
        if not re.fullmatch(r'[a-z0-9][a-z0-9_-]{0,79}', name):
            raise ActionError('invalid_channel_name')
        self.require('groups:read' if private else 'channels:read')
        # Search both visible types to avoid reusing a channel with wrong privacy.
        existing = next((c for c in self.list() if c['name'] == name), None)
        created = False
        if existing:
            if bool(existing.get('is_private')) != private:
                raise ActionError('channel_privacy_mismatch', channel=self.summary(existing))
            channel = existing
        else:
            self.require('groups:write' if private else 'channels:manage')
            try:
                channel = self.call('conversations_create', name=name, is_private=private)['channel']
                created = True
            except ActionError as exc:
                if exc.result['error'] != 'name_taken':
                    raise
                # Another request may have created it. Resolve; never change privacy.
                channel = self.resolve(name)
                if bool(channel.get('is_private')) != private:
                    raise ActionError('channel_privacy_mismatch', channel=self.summary(channel))
        try:
            result = self.join_and_invite(channel, user)
        except ActionError as exc:
            exc.result['created'] = created
            raise
        result['created'] = created
        return result

    def provision(self, name, workspace_name, private=True, *, workspace=None, codex_home=None, tags=None):
        from azimuthd.surfaces.slack.product.ops.channel_provisioning import provision
        return provision(self, name, workspace_name, private, workspace=workspace, codex_home=codex_home, tags=tags)

    def reply_mode(self, channel=None, mode=None):
        path = self.cfg.get('reply_modes_file', REPLY_MODES_PATH)
        if mode is not None:
            if channel and (channel.get('is_archived') or not channel.get('is_member')):
                raise ActionError('active_channel_membership_required')
            if mode == 'all':
                if channel:
                    self.require('groups:history' if channel.get('is_private') else 'channels:history')
                else:
                    self.require('groups:history', 'channels:history')
            data = set_mode(channel['id'], mode, path) if channel else set_default(mode, path)
        else:
            data = load_modes(path)
        return {'ok': True, 'channel': self.summary(channel) if channel else None,
                'target': 'channel' if channel else 'defaults', 'default': data['default'],
                'mode': data['channels'].get(channel['id'], data['default']) if channel else data['default'],
                'configured': channel['id'] in data['channels'] if channel else True,
                'allowed_user_ids': self.cfg.get('allowed_user_ids', []),
                'saved': mode is not None}

    def session_policy(self, channel=None, *, scope=None, rotation=None, timezone=None):
        path = self.cfg.get('session_policies_file', SESSION_POLICIES_PATH)
        changed = any(value is not None for value in (scope, rotation, timezone))
        if changed and channel and (channel.get('is_archived') or not channel.get('is_member')):
            raise ActionError('active_channel_membership_required')
        channel_id = channel['id'] if channel else None
        if changed:
            policy = set_policy(channel_id, scope=scope, rotation=rotation, timezone=timezone, path=path)
        else:
            policy = (policy_for_channel(channel_id, path) if channel_id
                      else dict(load_policies(path)['defaults']))
        result = {'ok': True, 'policy': policy, 'saved': changed,
                  'target': self.summary(channel) if channel else 'new_channel_defaults'}
        if channel_id:
            result['registered'] = channel_id in load_policies(path)['channels']
            result['main_session_key'] = session_key(self.cfg['team_id'],channel_id,'',policy,time.time())
        return result

    def workspace(self, channel, *, name=None, workspace=None, codex_home=None, only_if_unset=False):
        changed = any(value is not None for value in (name, workspace, codex_home))
        if changed:
            if not all(value is not None for value in (name, workspace, codex_home)):
                raise ActionError('name_workspace_and_codex_home_required')
            if channel.get('is_archived') or not channel.get('is_member'):
                raise ActionError('active_channel_membership_required')
            value = profile(name, workspace, codex_home)
            database = Path(self.cfg.get('state_database', ROOT / 'state.sqlite3'))
            if database.exists():
                with closing(source_connect(database)) as db:
                    prefix = f"{self.cfg['team_id']}:{channel['id']}:"
                    existing = db.execute('select conversation from sessions where conversation>=? and conversation<?', (prefix,prefix+'\uffff')).fetchall()
                    from azimuthd.surfaces.slack.transport.state import tables
                    has_bindings='session_runtimes' in tables(db)
                    bound = db.execute('select workspace,codex_home from session_runtimes where conversation>=? and conversation<?',(prefix,prefix+'\uffff')).fetchall() if has_bindings else []
                    if existing and not bound:bound=[identity(default_profile(self.cfg))]
                    if any(tuple(row)!=identity(value) for row in bound):
                        raise ActionError('channel_already_bound_to_another_workspace')
            set_workspace(self.cfg, channel['id'], value, only_if_unset=only_if_unset)
        value = resolve_workspace(self.cfg, channel['id'])
        return {'ok': True, 'channel': self.summary(channel), 'workspace': value, 'saved': changed}


def connect():
    cfg = json.loads((ROOT / 'config.json').read_text())
    keys = dict(line.split('=', 1) for line in Path(cfg['credential_file']).read_text().splitlines()
                if '=' in line and not line.startswith('#'))
    web = WebClient(token=keys['SLACK_BOT_TOKEN'], timeout=15, retry_handlers=[])
    try:
        identity = web.auth_test()
    except Exception as exc:
        raise ActionError('authentication_failed', exception=type(exc).__name__) from None
    if identity.get('team_id') != cfg['team_id'] or identity.get('user_id') != cfg['bot_user_id']:
        raise ActionError('workspace_or_bot_mismatch')
    headers = {k.lower(): v for k, v in identity.headers.items()}
    scopes = headers.get('x-oauth-scopes', '').split(',')
    api = Channels(web, cfg, scopes)
    api.identity = identity
    return api


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    sub = parser.add_subparsers(dest='command', required=True)
    sub.add_parser('status')
    sub.add_parser('list')
    sub.add_parser('health')
    access = sub.add_parser('public-access')
    access_change = access.add_mutually_exclusive_group()
    access_change.add_argument('--enable', action='store_true')
    access_change.add_argument('--disable', action='store_true')
    access.add_argument('--include-private', action='store_true',
                        help='With --enable, admit verified members of joined private channels too (DM unchanged).')
    provision = sub.add_parser('provision')
    provision.add_argument('--name', required=True)
    provision.add_argument('--workspace-name', required=True)
    provision.add_argument('--workspace', help='Existing absolute directory for a new workspace profile')
    provision.add_argument('--codex-home', help='Existing absolute Codex home, supplied with --workspace')
    provision.add_argument('--tags', nargs='*', help='Explicit profile tags; omit to inherit unanimous workspace tags')
    provision_privacy = provision.add_mutually_exclusive_group()
    provision_privacy.add_argument('--private', action='store_true')
    provision_privacy.add_argument('--public', action='store_true')
    modes = sub.add_parser('reply-mode')
    mode_target = modes.add_mutually_exclusive_group(required=True)
    mode_target.add_argument('--channel')
    mode_target.add_argument('--defaults', action='store_true')
    modes.add_argument('--mode', choices=['mentions', 'all'])
    policy = sub.add_parser('session-policy')
    target = policy.add_mutually_exclusive_group(required=True)
    target.add_argument('--channel')
    target.add_argument('--defaults', action='store_true')
    policy.add_argument('--scope', choices=['channel', 'thread'])
    policy.add_argument('--rotation', choices=['persistent', 'daily'])
    policy.add_argument('--timezone')
    workspace = sub.add_parser('workspace')
    workspace.add_argument('--channel', required=True)
    workspace.add_argument('--name')
    workspace.add_argument('--workspace')
    workspace.add_argument('--codex-home')
    ensure = sub.add_parser('ensure')
    ensure.add_argument('--name', required=True)
    privacy = ensure.add_mutually_exclusive_group()
    privacy.add_argument('--private', action='store_true')
    privacy.add_argument('--public', action='store_true')
    for command in ('join', 'invite', 'info'):
        p = sub.add_parser(command)
        p.add_argument('--channel', required=True)
        if command != 'info':
            p.add_argument('--user')
    ensure.add_argument('--user')
    args = parser.parse_args()
    logging.disable(logging.CRITICAL)
    try:
        if args.command == 'health':
            cfg = json.loads((ROOT / 'config.json').read_text())
            result = configuration_health(cfg, ROOT)
            print(json.dumps(result, ensure_ascii=False))
            return 0
        if args.command == 'public-access':
            from azimuthd.surfaces.slack.product.ops.channel_access import configure
            if args.include_private and not args.enable:
                parser.error('--include-private requires --enable')
            result = configure(ROOT, True if args.enable else False if args.disable else None,
                               include_private=args.include_private)
            with closing(source_connect(ROOT/'state.sqlite3')) as db:
                row = db.execute("select payload from audit where kind='service.connected' order by id desc limit 1").fetchone()
            result['receiver_supports_public_members'] = bool(row and json.loads(row[0]).get('public_channel_members'))
            result['pending_incident_reports'] = len(list((ROOT / 'public-access-pending').glob('*.json')))
            print(json.dumps(result, ensure_ascii=False))
            return 0
        mutating = (args.command in {'ensure', 'provision', 'join', 'invite'}
                    or (args.command == 'reply-mode' and args.mode is not None)
                    or (args.command == 'session-policy' and any(
                        value is not None for value in (args.scope, args.rotation, args.timezone)))
                    or (args.command == 'workspace' and any(
                        value is not None for value in (args.name, args.workspace, args.codex_home))))
        if mutating:
            # Stop before authentication/API writes when invoked through sudo.
            require_service_user(ROOT)
            configuration_health(json.loads((ROOT / 'config.json').read_text()), ROOT)
        api = connect()
        if args.command == 'status':
            required = {'reactions:write', 'channels:manage', 'channels:join', 'channels:read', 'groups:write', 'groups:read', 'channels:history', 'groups:history'}
            result = {'ok': True, 'team_id': api.cfg['team_id'], 'scopes': sorted(api.scopes),
                      'missing_feature_scopes': sorted(required - api.scopes)}
        elif args.command == 'list':
            result = {'ok': True, 'channels': [api.summary(c) for c in api.list()],
                      'visible_types': [t for t, s in [('public', 'channels:read'), ('private', 'groups:read')] if s in api.scopes]}
        elif args.command == 'ensure':
            result = api.ensure(args.name, not args.public, args.user)
        elif args.command == 'provision':
            result = api.provision(args.name, args.workspace_name, not args.public,
                                   workspace=args.workspace, codex_home=args.codex_home, tags=args.tags)
        elif args.command == 'session-policy':
            channel = api.resolve(args.channel) if args.channel else None
            result = api.session_policy(channel, scope=args.scope, rotation=args.rotation, timezone=args.timezone)
            try:
                with closing(source_connect(ROOT/'state.sqlite3')) as db:
                    connected = db.execute("select payload from audit where kind='service.connected' order by id desc limit 1").fetchone()
                    if channel:
                        prefix = f"{api.cfg['team_id']}:{channel['id']}:"
                        rows = db.execute('select conversation,thread_id from sessions where conversation>=? and conversation<? order by conversation limit 20', (prefix,prefix+'\uffff')).fetchall()
                        result['sessions'] = [{'key':key,'session_id':tid} for key,tid in rows]
                        active = db.execute('select thread_id from sessions where conversation=?',(result['main_session_key'],)).fetchone()
                        result['main_session_id'] = active[0] if active else None
                result['receiver_supports_session_policies'] = bool(connected and json.loads(connected[0]).get('session_policies'))
            except sqlite3.Error:
                result['receiver_supports_session_policies'] = None
        else:
            channel = api.resolve(args.channel) if args.channel else None
            if args.command == 'workspace':
                result = api.workspace(channel,name=args.name,workspace=args.workspace,codex_home=args.codex_home)
                try:
                    with closing(source_connect(ROOT/'state.sqlite3')) as db:
                        connected = db.execute("select payload from audit where kind='service.connected' order by id desc limit 1").fetchone()
                    result['receiver_supports_workspace_routing'] = bool(connected and json.loads(connected[0]).get('workspace_routing'))
                    result['receiver_supports_workspace_parallelism'] = bool(connected and json.loads(connected[0]).get('workspace_parallelism'))
                    result['receiver_supports_session_parallelism'] = bool(connected and json.loads(connected[0]).get('session_parallelism'))
                except sqlite3.Error:result['receiver_supports_workspace_routing'] = None
            elif args.command == 'reply-mode':
                result = api.reply_mode(channel, args.mode)
                # Read-only diagnostics; do not instantiate the recovering Ledger.
                try:
                    with closing(source_connect(ROOT/'state.sqlite3')) as db:
                        connected = db.execute("select payload from audit where kind='service.connected' order by id desc limit 1").fetchone()
                        observed = db.execute("select payload from audit where kind='slack.message_observed' and json_extract(payload,'$.channel')=? order by id desc limit 1",(channel['id'],)).fetchone() if channel else None
                    result['receiver_supports_modes'] = bool(connected and json.loads(connected[0]).get('version') == VERSION)
                    result['last_message_event_observed'] = json.loads(observed[0]) if observed else None
                except sqlite3.Error:
                    result['receiver_supports_modes'] = None
            elif args.command == 'join':
                result = api.join_and_invite(channel, args.user)
            elif args.command == 'invite':
                result = {'ok': True, 'channel': api.summary(channel), 'invitation': api.invite(channel, args.user)}
            else:
                result = {'ok': True, 'channel': api.summary(channel), 'is_member': channel.get('is_member')}
    except (ActionError, ConfigGuardError) as exc:
        result = exc.result
    except Exception as exc:
        result = {'ok': False, 'error': type(exc).__name__}
    print(json.dumps(result, ensure_ascii=False))
    return 0 if result.get('ok') else 1


if __name__ == '__main__':
    sys.exit(main())
