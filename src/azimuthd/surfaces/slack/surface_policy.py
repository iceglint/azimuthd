from azimuthd.core.contracts import CortexError
"""Slack-owned thread, routing and native message policies for Surface requests."""
from azimuthd.core.contracts import Target
from azimuthd.core.contracts import Part
from dataclasses import replace
from urllib.parse import urlparse


def behavior(action, *args, **kwargs):
    if action == 'event_display_link':
        return slack_evidence(*args)
    if action == 'show_background_turn_error':
        session, box, error, store = args
        if (error.get('code') == 'turn_timeout' and session.target.thread
                and not session.config.get('public') and not session.config.get('semi_public')
                and store is not None and getattr(box, 'turn_id', None)):
            # This classification selects the recipient's notice, not the
            # runtime wakeup's authority to act for an earlier caller.
            from azimuthd.core.actor_trust import integration_turn_authority
            return integration_turn_authority(store, session, box.turn_id) == 'owner'
        return False
    if action == 'turn_error_summary':
        error, = args
        if error.get('code') == 'turn_timeout':
            if error.get('uncertain'):
                return '本轮达到运行时限，未能确认任务结果，系统没有重放本轮。续接前请先核对已有进度和在途作业。'
            return '本轮达到运行时限，任务未完成。'
    if action == 'handoff_target_guard':
        import re
        if not re.fullmatch(r'[CG][A-Z0-9]+', args[0]['channel']):
            raise ValueError('--to-channel must be a Slack channel ID')
        return True
    if action == 'interactive_user_input':
        return not args[0].startswith('slack-peripheral:slack-schedule:')
    if action == 'fork_root_readback':
        request = args[0]
        return isinstance(request, dict) and bool(request.get('slack_native_fork'))
    if action == 'legacy_route':
        table, channel, enabled_only = args
        entry = table.declared_route('slack', channel)
        if entry is not None:
            return dict(entry) if not enabled_only or entry.get('enabled', True) else None
        return table.route('slack', channel)
    if action == 'route_summary':
        return {'slack_channels': len(args[0].entries('slack'))}
    if action == 'bind_display_root':
        request = args[0]
        return bool(request.get('slack_native_fork') or request.get('platform_bind_root'))
    if action == 'scheduler_selected':
        return 'slack' in args[0]
    if action == 'root_session_id':
        return root_session_id(*args)
    if action == 'target_link':
        return link(*args)
    if action == 'scoped_producer':
        body, configured = args
        if body.surface_option('qq_forward') or body.surface_option('qq_forward_meta') is not None:
            return False
        target = body.target
        import re
        if target.channel != configured.get('slack_channel'):
            return False
        if body.destination == 'new_thread':
            return body.mode == 'display' and target.thread is None
        return bool(not body.title and target.thread and re.fullmatch(r'[0-9]+\.[0-9]{6}', target.thread))
    if action == 'member_stop':
        session, context = args
        return bool(context and context.source_key.startswith('slack:')
                    and (not context.actor or context.actor != session.config.get('owner_user_id')))
    if action == 'verified_starter':
        return args[0].source_context.get('verified_slack_thread_starter')
    if action == 'scheduled_actor':
        return args[0] == 'slack-schedule-service'
    if action == 'ingress_event':
        from azimuthd.im.events import ingress_event
        return ingress_event(*args, thread_scoped=True, **kwargs)
    if action == 'prompt_blocks':
        from .prompt_policy import context_blocks
        return context_blocks(*args)
    if action == 'help_access':
        from azimuthd.im.commands import access
        return access(*args, **kwargs)
    if action == 'help_commands':
        from azimuthd.im.commands import commands
        return commands(*args, group_controls=False)
    if action.startswith('legacy_'):
        from . import legacy_bindings
        callback = getattr(legacy_bindings, action.removeprefix('legacy_'), None)
        return callback(*args, **kwargs) if callback else None
    if action == 'c2c_matches':
        store, source, target, body, matches, scoped = args
        if not matches and not scoped:
            return [session for session in store.sessions_at(Target('slack', target.channel), durable=True)
                    if (body.destination == 'new_thread'
                        or session.config.get('session_scope', 'channel') == 'channel')]
        return matches
    if action == 'c2c_root_policy':
        return {'child': False, 'new_thread': True}
    if action == 'spawn_config':
        source, fresh, target = args
        cfg = source.config
        group = None
        if (source.target.platform == 'qq' and cfg.get('qq_thread_mode') == 'coordinator'
                and str(cfg.get('coordinator_slack_channel') or '').strip() == target.channel):
            group = source.target.channel
        elif (source.target.platform == 'slack' and source.target.channel == target.channel
              and cfg.get('coordinator_slack_worker') and cfg.get('coordinator_qq_group')):
            group = str(cfg['coordinator_qq_group']).strip() or None
        return ({key: value for key, value in {
            'coordinator_qq_group': group, 'coordinator_slack_worker': True,
        }.items() if not fresh.config.get(key)} if group else {})
    if action == 'visible_timer_title_only':
        session, = args
        return bool(session and session.config.get('semi_public') and not session.config.get('public'))
    if action == 'visible_work_parts':
        parts, new_thread, mode, timer, session = args
        if timer and session.config.get('semi_public'):
            return (parts[0],)
        if not new_thread or mode != 'c2c' or len(parts) < 2 or not parts[1].text.startswith('[Verified Cortex inter-agent message'):
            return parts
        root, header, *body = parts
        body = [replace(part, kind='markdown') if part.kind == 'text' else part for part in body]
        source = header.text.partition('\n')[2].removeprefix('Source session: ')
        metadata = '_Cortex 工作派单 · 来源：' + source + '_'
        if body and body[0].kind in {'text', 'markdown'}:
            body[0] = replace(body[0], text=metadata + '\n\n' + body[0].text)
        else:
            body.insert(0, Part('markdown', text=metadata))
        return (root, *body)
    if action == 'child_session_id':
        return args[1]
    if action == 'help_continuation':
        return '在 Slack 线程中回复以继续对话'
    if action == 'format_channel':
        platform, channel, names = args
        name = names.get(channel, '')
        return f'#{name}({channel})' if name else channel
    return None


def root_session_id(base, target):
    binding = base.config.get('channel_session_key') or base.config.get('legacy_session')
    team = base.config.get('team_id') or (binding or '').partition(':')[0]
    if not team and base.session_id.startswith('slack:'):
        team = base.session_id.split(':', 2)[1]
    if not team:
        raise CortexError('slack_team_binding_missing', category='routing')
    return f'slack:{team}:{target.channel}:{target.thread}'


def link(target):
    return f"https://app.slack.com/archives/{target.channel}/p{target.thread.replace('.', '')}"

def slack_evidence(target, source):
    def _line(value):
        return value.strip() if isinstance(value, str) else ''
    label = _line(source.get('label')) or '原对话'
    url = _line(source.get('url'))
    parsed = urlparse(url)
    # Do not expose private cross-channel coordinates in a subscription whose
    # audience cannot be proven to belong to the source.
    if (parsed.scheme == 'https' and parsed.hostname and
            (parsed.hostname == 'slack.com' or parsed.hostname.endswith('.slack.com')) and
            not parsed.username and parsed.path.startswith('/archives/' + target.channel + '/') and
            all(c not in url for c in '<>|\r\n')):
        return '<' + url + '|' + label.replace('>', '').replace('<','').replace('|','') + '>'
    return label if source.get('label') else ''
