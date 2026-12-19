from azimuthd.core.edge.ports.contracts import CortexError
"""Slack-owned thread, routing and native message policies for Surface requests."""
from azimuthd.core.edge.ports.contracts import Target
from azimuthd.core.edge.ports.contracts import Part
from azimuthd.core.authority.grant import Audience
from azimuthd.core.policy.routes.route_view import configured_field_access
from dataclasses import replace
import re
from urllib.parse import urlparse, urlsplit


async def _input_transfer_audience(provider, target):
    """A complete private non-shared membership snapshot, or no proof."""
    if provider is None or not hasattr(provider, 'call'):
        return None
    raw = await provider.call('conversations.info', channel=target.channel)
    info = raw.get('channel') or {}
    if (info.get('id') != target.channel or info.get('is_private') is not True
            or info.get('is_member') is not True or info.get('is_archived')
            or any(info.get(k) for k in ('is_shared', 'is_ext_shared', 'is_org_shared', 'is_mpim', 'is_im'))):
        return None
    cursor, seen, members = None, set(), set()
    while True:
        page = await provider.call('conversations.members', channel=target.channel, limit=200,
                                   **({'cursor': cursor} if cursor else {}))
        users = page.get('members')
        if not isinstance(users, list) or any(not isinstance(u, str) for u in users):
            return None
        members.update(users)
        cursor = (page.get('response_metadata') or {}).get('next_cursor')
        if not cursor:
            return frozenset(members)
        if cursor in seen:
            return None
        seen.add(cursor)

async def _input_transfer_permalink(provider, target, message_id):
    result = await provider.call('chat.getPermalink', channel=target.channel, message_ts=message_id)
    link = result.get('permalink') or ''
    parsed = urlsplit(link)
    if (parsed.scheme != 'https' or parsed.netloc != parsed.hostname
            or not parsed.hostname or not parsed.hostname.endswith('.slack.com')
            or parsed.hostname == 'app.slack.com'
            or parsed.path != f"/archives/{target.channel}/p{message_id.replace('.', '')}"
            or any(c in link for c in '<>|\r\n ')):
        return None
    return link

async def _input_transfer_private_jump(provider, source, jump):
    destination = Target(**jump['destination'])
    actor = jump['user']
    if (source.platform != destination.platform or source.channel == destination.channel
            or not source.thread or not destination.thread):
        return
    link = await _input_transfer_permalink(provider, destination, destination.thread)
    if not link:
        return
    a = await _input_transfer_audience(provider, source)
    b = await _input_transfer_audience(provider, destination)
    if not a or not b or actor not in b or not b <= a:
        return
    await provider.call(
        'chat.postEphemeral', channel=source.channel, thread_ts=source.thread, user=actor,
        text='已移交后台处理',
        blocks=[{'type': 'section', 'text': {
            'type': 'mrkdwn', 'text': f"<{link.replace('&', '&amp;')}|打开目标线程>",
        }}],
        unfurl_links=False, unfurl_media=False,
    )


def valid_thread_address(thread: object) -> bool:
    return isinstance(thread, str) and re.fullmatch(r'[0-9]+\.[0-9]{6}', thread) is not None


def behavior(action, *args, **kwargs):
    if action == 'input_transfer_threaded':
        return True
    if action == 'input_transfer_audience':
        return _input_transfer_audience(*args)
    if action == 'input_transfer_native_id':
        return args[0].get('message_ts')
    if action == 'input_transfer_permalink':
        return _input_transfer_permalink(*args)
    if action == 'input_transfer_private_jump':
        return _input_transfer_private_jump(*args)
    if action == 'approval_reply_after':
        reply, _, wires = args

        def order(ts):
            match = re.fullmatch(r'([0-9]+)\.([0-9]{1,6})', str(ts))
            if not match:
                raise ValueError
            return int(match[1]), int(match[2].ljust(6, '0'))

        try:
            return order(reply) > max(order(message.get('ts')) for wire in wires
                                      for message in (wire.get('messages') or [wire]))
        except ValueError:
            return None
    if action == 'event_display_link':
        return slack_evidence(*args)
    if action == 'show_background_turn_error':
        session, box, error, store = args
        if (error.get('code') == 'turn_timeout' and session.target.thread
                and configured_field_access(session.config) == Audience.PRIVATE
                and store is not None and getattr(box, 'turn_id', None)):
            # A service may have private execution context without authority
            # to turn its background failure into a human-facing message.
            from azimuthd.core.authority.task_authority import grant_for
            try:
                grant = grant_for(store, session, turn_id=box.turn_id)
            except PermissionError:
                return False
            return (grant.audience == Audience.PRIVATE
                    and grant.prompt_profile.private_context
                    and grant.prompt_profile.human_authority)
        return False
    if action == 'turn_error_summary':
        error, = args
        if error.get('code') == 'turn_timeout':
            if error.get('uncertain'):
                return '本轮达到运行时限，未能确认任务结果，系统没有重放本轮。续接前请先核对已有进度和在途作业。'
            return '本轮达到运行时限，任务未完成。'
    if action == 'handoff_target_guard':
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
    if action == 'valid_thread_address':
        return valid_thread_address(*args)
    if action == 'owns_interrupt':
        from azimuthd.surfaces.slack.product.actor_policy import may_interrupt
        return may_interrupt(*args)
    if action == 'verified_starter':
        return args[0].source_context.get('verified_slack_thread_starter')
    if action == 'scheduled_actor':
        return args[0] == 'slack-schedule-service'
    if action == 'ingress_event':
        from azimuthd.im.interaction.events import ingress_event
        return ingress_event(*args, thread_scoped=True, **kwargs)
    if action == 'prompt_blocks':
        from azimuthd.surfaces.slack.product.prompt_policy import context_blocks
        return context_blocks(*args)
    if action == 'help_access':
        from azimuthd.im.interaction.commands import access
        return access(*args, **kwargs)
    if action == 'help_commands':
        from azimuthd.im.interaction.commands import commands
        return commands(*args, group_controls=False)
    if action.startswith('legacy_'):
        from azimuthd.surfaces.slack.product import legacy_bindings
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
        return bool(session and configured_field_access(session.config) == Audience.SEMI_PUBLIC)
    if action == 'visible_work_parts':
        parts, new_thread, mode, timer, session = args
        if timer and configured_field_access(session.config) != Audience.PRIVATE:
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
