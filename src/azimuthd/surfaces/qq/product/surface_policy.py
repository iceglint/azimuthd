"""QQ-owned routing, thread and native message policies for Surface requests."""
from azimuthd.core.edge.ports.contracts import Target


def behavior(action, *args, **kwargs):
    if action == 'input_transfer_native_id':
        return args[0].get('source_message_id')
    if action == 'input_transfer_request':
        session, = args
        return session.session_id.startswith(f'qq:{session.target.channel}:req:')
    if action == 'approval_reply_after':
        from azimuthd.core.edge.ports.contracts import signed_message_id
        reply, sequence, wires = args
        messages = [m for wire in wires for m in (wire.get('messages') or [wire])]
        try:
            # Sequence-based gateways can emit non-monotone signed message IDs.
            # Never compare a group sequence with an ID from a different domain.
            if sequence is not None or any('real_seq' in m for m in messages):
                numbers = [int(signed_message_id(n)) for n in [sequence, *(m.get('real_seq') for m in messages)]]
                return numbers[0] > max(numbers[1:]) if min(numbers) > 0 else None
            return int(signed_message_id(reply)) > max(int(signed_message_id(m.get('message_id'))) for m in messages)
        except ValueError:
            return None
    if action == 'native_admin_input':
        from azimuthd.core.edge.ports.contracts import signed_message_id
        actor, mid = args
        return actor.isascii() and actor.isdigit() and bool(signed_message_id(mid))
    if action == 'resolve_actor_roles':
        async def live(table, route, target, actor, *, surface_provider, context):
            if surface_provider is None and route.get('group_id'):
                from azimuthd.surfaces.qq.product.provider import QQProvider
                surface_provider = QQProvider(None)
                surface_provider.root_config = getattr(table, 'root', {})
            if not hasattr(surface_provider, 'live_member_role'):
                return ()
            role = await surface_provider.live_member_role(route, actor)
            if role is None:
                raise OSError('member_role_unavailable')
            return {'owner': ('group_owner',), 'admin': ('group_admin',)}.get(role, ())
        return live
    if action == 'event_display_link':
        label = args[1].get('label')
        return label if isinstance(label,str) and not any(c in label for c in ('://','<','>')) else ''
    if action == 'channel_model_updated':
        from azimuthd.surfaces.qq.product.bindings import sync_group_dialogues
        return {'group_dialogues': sync_group_dialogues(*args)}
    if action == 'native_quote_prefix':
        from azimuthd.surfaces.qq.product.operations import FORWARD_KEY_PREFIX
        return FORWARD_KEY_PREFIX
    if action == 'scheduled_silence_snapshot':
        return scheduled_silence_snapshot(*args)
    if action == 'scheduled_silence_apply':
        scheduled_silence_apply(*args)
        return True
    if action == 'presentation_meta_config':
        return {'_delivery_qq_forward_meta': args[0]}
    if action == 'archive_only':
        table, group = args
        return table.entries('qq', enabled_only=False).get(str(group), {}).get('archive_only') is True
    if action == 'legacy_groups':
        table, scope, enabled_only = args
        return {key: entry for key, entry in table.entries('qq', enabled_only=enabled_only).items()
                if scope is None or entry.get('scope') == scope}
    if action == 'activity_routes':
        table = args[0]
        return {key: entry for key, entry in table.entries('qq').items()
                if isinstance(entry.get('activity'), dict) and entry['activity'].get('enabled')}
    if action == 'route_summary':
        table = args[0]
        groups = table.entries('qq')
        return {'qq_private_groups': sum(entry.get('scope') == 'private' for entry in groups.values()),
                'qq_public_groups': sum(entry.get('scope') == 'public' for entry in groups.values()),
                'activity_groups': sorted(behavior('activity_routes', table))}
    if action == 'route_explain_fields':
        entry = args[0]
        return {key: entry[key] for key in ('qq_thread_mode',) if key in entry}
    if action == 'scheduler_selected':
        return 'fade' in args[0] or 'recurring' in args[0]
    if action == 'mcp_tools':
        from azimuthd.surfaces.qq.product.task_tools import register
        register(*args)
        return True
    if action == 'send_identity':
        request = args[0] if isinstance(args[0], dict) else {}
        options = request.get('platform_options') or request
        return bool(options.get('qq_forward')), options.get('qq_forward_meta')
    if action == 'active_legacy_send_options':
        return bool(args[0].surface_option('qq_forward') or args[0].surface_option('qq_forward_meta'))
    if action == 'ingress_event':
        from azimuthd.im.interaction.events import ingress_event
        return ingress_event(*args, thread_scoped=False, **kwargs)
    if action == 'coordinator_target':
        return coordinator_slack_target(*args)
    if action == 'coordinator_worker':
        return coordinator_slack_worker(*args)
    if action == 'prompt_blocks':
        from azimuthd.surfaces.qq.product.prompt_policy import context_blocks
        return context_blocks(*args)
    if action == 'help_access':
        from azimuthd.im.interaction.commands import access
        return access(*args, group_controls=True, **kwargs)
    if action == 'help_commands':
        from azimuthd.im.interaction.commands import commands
        return commands(*args, group_controls=True)
    if action == 'error_notice':
        code = args[0]
        notices = {
            'VoiceUnavailable': '抱歉，当前语音识别服务暂不可用，暂时无法处理这条语音消息，请稍后再试或改发文字。',
            'quota_exhausted': '当前模型的服务额度已用尽，请等额度恢复后再试。',
            'transient_capacity': '当前模型服务繁忙，暂时无法处理这条请求，请稍后再试。',
            'capacity_unavailable': '当前模型服务繁忙，暂时无法处理这条请求，请稍后再试。',
            'authentication_required': '抱歉，当前模型服务认证状态异常，暂时无法处理请求，请稍后再试。',
            'turn_timeout': '抱歉，这次处理耗时过长已超时中断，请稍后再试或简化问题。',
            'print_timeout': '抱歉，这次处理耗时过长已超时中断，请稍后再试或简化问题。',
            'turn_incomplete': '抱歉，这次回复在生成过程中意外中断，没能生成完整内容，请稍后再试。',
            'empty_response': '抱歉，这次回复在生成过程中意外中断，没能生成完整内容，请稍后再试。',
        }
        return notices.get(code, '抱歉，刚才处理这条消息时遇到了一点故障，暂时没法完成回复，请稍后再试。')
    if action.startswith('legacy_'):
        from azimuthd.surfaces.qq.product import legacy_bindings
        callback = getattr(legacy_bindings, action.removeprefix('legacy_'), None)
        return callback(*args, **kwargs) if callback else None
    if action == 'c2c_matches':
        store, source, target, body, matches, scoped = args
        if body.destination == 'new_thread':
            if not matches:
                matches = store.sessions_at(Target('qq', target.channel), durable=True)
            matches = [session for session in matches if not session.config.get('access') == 'public']
        return matches
    if action == 'new_thread_error':
        session = args[0]
        return 'new_thread_requires_qq_coordinator' if session.config.get('qq_thread_mode') != 'coordinator' else None
    if action == 'spawn_role':
        source, target = args
        return (source.target.platform == target.platform == 'qq'
                and source.target.channel == target.channel
                and source.config.get('qq_thread_mode') == 'coordinator')
    if action == 'c2c_root_policy':
        store, bindings, source, target = args
        template = getattr(bindings, 'template', None)
        probe = template(Target('qq', target.channel)) if template else None
        if probe is None:
            probe = next(iter(store.sessions_at(Target('qq', target.channel))), None)
        child = False
        if probe and probe.config.get('qq_thread_mode') == 'coordinator':
            same_group = (source.target.platform == 'qq'
                          and source.target.channel == target.channel
                          and source.session_id != f'qq:{target.channel}')
            linked = str(probe.config.get('coordinator_slack_channel') or '').strip()
            slack_child = (source.target.platform == 'slack'
                           and (linked and source.target.channel == linked
                                or str(source.config.get('coordinator_qq_group') or '') == target.channel
                                or str(source.config.get('c2c_parent_session_id') or '') == f'qq:{target.channel}'))
            child = bool(same_group or slack_child)
        return {'child': child, 'new_thread': bool(probe and probe.config.get('access') == 'semi_public' and not child)}
    if action == 'implicit_reply':
        body, parts = args
        from azimuthd.surfaces.qq.product.adapter import is_markdown_image
        return (body.mode == 'display' and body.destination == 'existing'
                and not body.platform_options.get('qq_forward')
                and not all(is_markdown_image(part) for part in parts))
    if action == 'child_session_id':
        target, value = args
        return f'qq:{target.channel}:s:{value}' if value.startswith('c2c-') else value
    if action == 'hide_c2c_push':
        target, session = args
        cfg = session.config if session else {}
        return bool(cfg.get('access') == 'public' or cfg.get('access') == 'semi_public' or cfg.get('hidden_c2c')
                    or cfg.get('qq_thread_mode') == 'coordinator'
                    or str(target.thread or '').startswith('c2c-'))
    if action == 'help_conversation':
        return 'QQ group (private scope means a restricted group, not a direct message)'
    if action == 'help_continuation':
        return '引用已有回复以继续对应对话（须路由允许）'
    return None


def coordinator_slack_target(source, target):
    """The semi-public QQ coordinator's explicit Slack work channel."""
    config = source.config
    channel = str(config.get('coordinator_slack_channel') or '').strip()
    return bool(
        config.get('access') == 'semi_public'
        and source.target.platform == 'qq' and source.target.thread is None
        and config.get('qq_thread_mode') == 'coordinator'
        and channel and target.platform == 'slack' and target.channel == channel
    )

def coordinator_slack_worker(source, worker):
    return bool(
        worker and worker.target.thread
        and coordinator_slack_target(source, worker.target)
        and not worker.config.get('ephemeral')
        and not worker.config.get('native_fork_actor')
        and worker.config.get('coordinator_slack_worker') is True
        and str(worker.config.get('coordinator_qq_group') or '').strip() == source.target.channel
    )


def scheduled_silence_snapshot(db, item, context):
    row = db.execute('''SELECT r.*,b.execution_model FROM qq_scheduled_runs r
        JOIN qq_scheduled_taskbooks b ON b.origin_source=r.origin_source AND b.plan_id=r.plan_id
        AND b.version=r.taskbook_version WHERE r.execution_task_id=? AND r.run_id=?
        AND r.origin_source=?''', (item['item_id'], context.get('scheduled_run_id'), context.get('origin_source'))).fetchone()
    return dict(row) if row else None


def scheduled_silence_apply(db, run):
    db.execute("""UPDATE qq_scheduled_runs SET state='silent',outcome='silent',error_json=NULL
                  WHERE origin_source=? AND run_id=?""", (run['origin_source'], run['run_id']))
