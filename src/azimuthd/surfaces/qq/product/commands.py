"""QQ grammar and result rendering over typed Core ingress controls."""
from __future__ import annotations

import inspect
import json
import re
import time

from azimuthd.core.custody.inbox.surface_control import active_channel_turns, active_or_queued_channel_session, add_input_context_fields, admitted_control_id, input_by_id, input_by_source, set_pending_delivery_options, stoppable_channel_sessions
from azimuthd.core.edge.ports.surface_history import input_session
from azimuthd.core.edge.ports.contracts import CalibrationCommand, HelpCommand, Target, ControlNotice, UpdateCommand, IngressContext, InterruptTurn, ModelCommand, Part, QueueBarrier
from azimuthd.core.host.composition.control_actions import interrupt_worker
from azimuthd.core.policy.models.model_selection import gemini_api_hint, route_backend_label
from azimuthd.core.edge.ports.wire import dumps
from azimuthd.surfaces.qq.product.bindings import DEFAULT_QQ_REPLY_CHAIN_MAX_HOPS, refresh_private_session
from azimuthd.surfaces.qq.gateway.protocol.identities import signed_message_id
from azimuthd.surfaces.qq.product.router import extract_reply_to, lookup_session_by_message_id, resolve_quoted_session

COMMAND = re.compile(r'^/(model|reset|interrupt|stop|queue)(?:\s+(.*))?$', re.S)
SELF_SERVICE = re.compile(r'^(?:[!！](?:h|help|calibrate)|/(?:help|calibrate))(?:\s|$)', re.I)
MODEL_ALIAS = re.compile(r'^[!！](m|model|stop|interrupt)(?:\s+(.*))?$', re.I | re.S)
LOGIN_ALIAS = re.compile(r'^[!！]login(?:\s+(.*))?$', re.I | re.S)
_LEADING_CQ_PREFIX = re.compile(r'^(?:\[CQ:(?:reply|at),[^\]]*\]\s*)+')


def _extract_command_text(event: dict) -> str:
    raw = event.get('text', event.get('content', ''))
    if isinstance(raw, list):
        raw = ''.join(
            str((p.get('data') or p).get('text') or '')
            for p in raw
            if isinstance(p, dict) and p.get('type') == 'text'
        )
    cleaned = _LEADING_CQ_PREFIX.sub('', str(raw or '').strip())
    return cleaned.strip()


def _parse_event_metadata(event: dict) -> dict:
    metadata = event.get('metadata') or {}
    if isinstance(metadata, str):
        try:
            metadata = json.loads(metadata) if metadata.strip() else {}
        except ValueError:
            metadata = {}
    if not isinstance(metadata, dict):
        metadata = {}
    raw_content = event.get('text', event.get('content', ''))
    wire_parts = raw_content if isinstance(raw_content, list) else event.get('parts') or []
    if not metadata.get('parts') and wire_parts:
        metadata = {**metadata, 'parts': wire_parts}
    return metadata


def _attach_control_reply_to(store, session_id: str, item_id: str, cmd_mid: str | None) -> None:
    mid = signed_message_id(cmd_mid)
    if not mid:
        return
    set_pending_delivery_options(store, session_id, 'control:' + str(item_id),
                                 {'reply_to_message_id': mid})


async def receive(ingress, event, *, catalog=None, interrupt=None, force_stop=None):
    from azimuthd.core.host.lifecycle.update.im_commands import parse as update_parse, host_config
    raw = event.get('text', event.get('content', ''))
    if isinstance(raw, list):
        raw = ''.join(str((part.get('data') or {}).get('text') or '') for part in raw
                      if isinstance(part, dict) and part.get('type') == 'text')
    update = update_parse(str(raw or ''))
    text = _extract_command_text(event)
    handled = await _self_service(ingress, event, text, catalog)
    if handled is not None:
        return handled
    alias = MODEL_ALIAS.fullmatch(text)
    if alias:
        alias_cmd = alias.group(1).lower()
        alias_arg = (alias.group(2) or '').strip()
        if alias_cmd in ('stop', 'interrupt'):
            if alias_arg:
                return None
            matched = COMMAND.fullmatch('/' + alias_cmd)
        else:
            matched = COMMAND.fullmatch('/model' + (' ' + alias_arg if alias_arg else ''))
    else:
        matched = COMMAND.fullmatch(text)
    public_calibrate = bool(re.fullmatch(r'[!！/]calibrate(?:\s+.*)?', text, re.I)
                            and ingress.config.bindings[str(ingress.route['group_id'])].is_public)
    login = LOGIN_ALIAS.fullmatch(text)
    if not matched and update is None and not public_calibrate and login is None:
        return None

    operation, argument = (('update', update) if update is not None else ('calibrate', '')
                           if public_calibrate else ('login', (login.group(1) or '').strip()) if login
                           else (matched.group(1), (matched.group(2) or '').strip()))
    gid = str(ingress.route['group_id'])
    binding = ingress.config.bindings[gid]
    sender = str(event.get('sender_id') or '')
    raw_mid = str(event.get('message_id') or event.get('id') or '')
    source = 'qq:' + binding.group_id + ':' + raw_mid
    metadata = _parse_event_metadata(event)
    reply_to_mid = extract_reply_to(event, metadata)

    base_session = ingress.session(source)
    target_session = base_session
    sync_channel_default = False
    extra_interrupt_turns: list[tuple[str, str]] = []

    from azimuthd.core.authority.task_authority import admit_native
    grant = admit_native(ingress.store, base_session, sender, source_ref=source)
    is_model_list = operation == 'model' and argument.lower() == 'list'
    is_model_status = operation == 'model' and argument == ''
    is_model_mutation = (operation == 'model' and not is_model_status and not is_model_list) or operation == 'reset'

    if operation == 'login':
        if not grant.allows('control.login'):
            message = '当前身份未获模型登录管理权限。'
        else:
            from azimuthd.core.custody.outbox import Egress
            from azimuthd.core.policy.models.surface_harness import LoginManager
            if not getattr(ingress, 'login', None):
                ingress.login = LoginManager(ingress.root)
            prior = admitted_control_id(ingress.store, source, ('notice',))
            if prior is not None:
                return prior

            async def completed(run_id, result):
                Egress(ingress.store).send(base_session.session_id, 'login-result:' + run_id,
                                           base_session.target, (Part('text', text=result),))
            message = await ingress.login.handle(base_session.config, argument, actor=sender,
                                                  conversation=base_session.session_id, target=base_session.target,
                                                  notify=completed, grant=grant)
        request = ControlNotice(target=base_session.target, session_id=base_session.session_id, text=message)
    elif operation == 'calibrate':
        request = ControlNotice(target=base_session.target, session_id=base_session.session_id,
                                text='本公开群未开放校准。')
    elif operation == 'update':
        settings = (ingress.root or {}).get('_config_path')
        request = UpdateCommand(target=base_session.target, session_id=base_session.session_id,
                                argument=argument, config_path=host_config(ingress.store, settings))
    elif is_model_list and not binding.model_list_enabled:
        request = ControlNotice(
            target=target_session.target,
            session_id=target_session.session_id,
            text='本群未开放模型列表查询。',
        )
    elif not grant.allows(
        'control.model.read' if is_model_list or is_model_status else
        'control.model' if is_model_mutation else
        'control.queue' if operation == 'queue' else 'control.stop'
    ) and not (is_model_mutation and grant.allows('control.model.channel', f'qq:{gid}')):
        request = ControlNotice(target=target_session.target, session_id=target_session.session_id,
                                text='当前身份无权执行该控制命令。')
    else:
        quoted_session = None
        if reply_to_mid:
            quoted_sid = lookup_session_by_message_id(ingress.store, gid, reply_to_mid)
            if quoted_sid is None and getattr(ingress.config, 'qqbot_base_url', None):
                max_hops = int(base_session.config.get('qq_reply_chain_max_hops') or DEFAULT_QQ_REPLY_CHAIN_MAX_HOPS)
                quoted_sid = await resolve_quoted_session(
                    ingress.store,
                    gid,
                    reply_to_mid,
                    qqbot_base_url=ingress.config.qqbot_base_url,
                    max_hops=max_hops,
                )
            if quoted_sid and (quoted_sid in (f'qq:{gid}', base_session.session_id) or quoted_sid.startswith(f'qq:{gid}:s:')):
                quoted_session = refresh_private_session(
                    ingress.store,
                    quoted_sid,
                    ingress.route,
                    ingress.config,
                    ingress.root,
                )

        if operation in ('model', 'reset'):
            arg = 'reset' if operation == 'reset' else argument
            if quoted_session is not None and quoted_session.session_id != base_session.session_id:
                target_session = quoted_session
            else:
                target_session = base_session
                sync_channel_default = arg not in ('', 'list')
            request = ModelCommand(
                target=target_session.target,
                session_id=target_session.session_id,
                scope='channel' if sync_channel_default else 'session',
                argument=arg,
            )
        elif operation == 'stop':
            return await _receive_force_stop(ingress, event, source, raw_mid,
                                             quoted_session, base_session, force_stop)
        elif operation == 'interrupt':
            if quoted_session is not None:
                target_session = quoted_session
            else:
                active_rows = active_channel_turns(ingress.store, 'qq', gid)
                if active_rows:
                    target_session = refresh_private_session(
                        ingress.store,
                        active_rows[0]['session_id'],
                        ingress.route,
                        ingress.config,
                        ingress.root,
                    )
                    extra_interrupt_turns = [
                        (r['session_id'], r['turn_id'])
                        for r in active_rows[1:]
                        if r['session_id'] != target_session.session_id
                    ]
                else:
                    target_session = base_session
            request = InterruptTurn(
                target=target_session.target,
                session_id=target_session.session_id,
            )
        else:
            if quoted_session is not None:
                target_session = quoted_session
            else:
                busy_sid = active_or_queued_channel_session(ingress.store, 'qq', gid)
                if busy_sid is not None:
                    target_session = refresh_private_session(
                        ingress.store,
                        busy_sid,
                        ingress.route,
                        ingress.config,
                        ingress.root,
                    )
                else:
                    target_session = base_session
            request = QueueBarrier(target=target_session.target, session_id=target_session.session_id)

    # Dependency injection is per call, never a mutable shared catalog override.
    from azimuthd.core.host.composition.ingress import Ingress

    core = Ingress(ingress.store, catalog=catalog, interrupt=interrupt, force_stop=force_stop)
    src_ctx = {'source_message_id': raw_mid}
    if reply_to_mid:
        src_ctx['reply_to_message_id'] = reply_to_mid
    result = await core.submit(
        request,
        ordered=False if sync_channel_default else None,
        context=IngressContext(
            source_key=source,
            actor=str(event.get('sender_id') or ''),
            source_context=src_ctx,
            presenter='azimuthd.surfaces.qq.product.commands:present',
        ),
    )
    if result.state == 'accepted':
        await core.drain(target_session.session_id)

    if extra_interrupt_turns and interrupt is not None:
        for extra_sid, extra_turn_id in extra_interrupt_turns:
            try:
                extra_sess = ingress.store.session(extra_sid)
                res = interrupt(extra_sess, extra_turn_id)
                if inspect.isawaitable(res):
                    await res
            except Exception:
                pass

    _attach_control_reply_to(ingress.store, result.session_id or target_session.session_id, result.item_id, raw_mid)
    return result.item_id


async def _receive_force_stop(ingress, event, source, raw_mid, quoted, base, force_stop):
    """Atomically admit the entire QQ stop fanout before any slow OS operation."""
    from azimuthd.core.host.composition.ingress import Ingress
    core = Ingress(ingress.store, force_stop=force_stop)
    store = ingress.store
    with store.tx():
        original = input_by_source(store, source)
        if original:
            item_ids = json.loads(original['source_context'] or '{}').get('force_stop_batch', [original['item_id']])
        else:
            cutoff = time.time()
            if quoted:
                sessions = [quoted]
            else:
                ids = stoppable_channel_sessions(store, 'qq', str(ingress.route['group_id']))
                sessions = [store.session(sid) for sid in ids] or [base]
            item_ids = []
            for index, sess in enumerate(sessions):
                # No external await occurs here: this Core resolver uses Store
                # bindings only, and ordered admission does not execute a stop.
                accepted = await core.submit(InterruptTurn(target=sess.target, session_id=sess.session_id,
                    force=True, cutoff_ts=cutoff), ordered=True,
                    context=IngressContext(source_key=source if index == 0 else source + ':extra:' + sess.session_id,
                        actor=str(event.get('sender_id') or ''), presenter='azimuthd.surfaces.qq.product.commands:present',
                        source_context={'source_message_id': raw_mid, 'suppress_control_reply': index > 0}))
                item_ids.append(accepted.item_id)
            add_input_context_fields(store, item_ids[0], {'force_stop_batch': item_ids})
    for item_id in item_ids:
        await core.execute_item(input_by_id(store, item_id))
    _attach_control_reply_to(store, input_session(store, item_ids[0]), item_ids[0], raw_mid)
    return item_ids[0]


def present(store, session, result, context):
    from azimuthd.core.policy.models.model_selection import opencode_selector

    def model_name(route):
        name = opencode_selector(route) if route.get('backend') == 'opencode' else str(route.get('model') or '原生默认模型')
        return name + (f"，推理强度 {route['effort']}" if route.get('effort') else '')

    data = result.data
    code = result.code
    is_public = session.config.get('access') == 'public'
    model_list_enabled = session.config.get('model_list_enabled', True)
    if code == 'adapter_reply':
        text = data['text']
    elif code == 'control_forbidden':
        text = '当前会话或发言人没有执行这项控制操作的权限。'
    elif code == 'model_status':
        route = data['current_choice']
        model_label = model_name(route) + '（' + route_backend_label(route) + '）'
        source = {'session':'会话绑定', 'explicit':'显式选择'}.get(route.get('source'), '配置默认')
        if is_public or not model_list_enabled:
            text = f'当前模型：{model_label}，来源：{source}。'
        else:
            text = (
                '当前会话：'
                + model_label + '，来源：' + source
                + '。\n/model list 列表；/model 模型ID 选择；/reset 恢复默认。'
            )
    elif code == 'catalog':
        aliases = data.get('aliases', {})
        def row(name, choice):
            forms = aliases.get(name, ())
            return '- ' + name + '（' + route_backend_label(choice) + '）' + (
                '；简写：' + ' / '.join(forms) if forms else '')
        text = (
            '可选模型：\n'
            + '\n'.join(row(name, choice) for name, choice in data['models'].items())
            + ('\n' + '\n'.join(data['notes']) if data.get('notes') else '')
        )
        if hint := gemini_api_hint(aliases):
            text += '\n' + hint
        text += '\n支持强度后缀，如 `!m 6.3-astra-high` / `!m 6.3a-xh`，以模型支持档位为准。'
    elif code == 'model_updated' and data.get('scope') == 'channel':
        after = data.get('after') or {}
        layer = str(after.get('source') or '')
        origin = '群路由' if layer.startswith('route:') else '平台默认' if layer.startswith('defaults:') else '全局默认'
        scope = ('跟随群设置的对话从下一轮起生效；正在执行的回合和单独指定的模型不变。'
                 if data.get('group_dialogues') else '已有会话不受影响。')
        text = f"新建对话默认：{model_name(after)}（{origin}）；{scope}"
    elif code == 'model_updated':
        text = (
            ('已选择当前会话模型：' + model_name(data['after']) + '。正在执行的回合不变，后续回合采用新选择。')
            if data.get('choice')
            else '已恢复当前会话的默认模型；历史会话保留。'
        )
    elif code == 'unsupported_effort':
        text = '该模型不支持此推理档位。请用 /model list 查看模型。'
    elif code in ('model_unavailable', 'model_ambiguous'):
        if not model_list_enabled:
            text = '模型名称不存在或不唯一，请使用更精确的模型 ID 或简写。'
        else:
            text = '模型名称不存在或不唯一，请用 /model list 查看完整 ID。' + (
                '\n' + '\n'.join(data['matches']) if data.get('matches') else ''
            )
        if data.get('notes'):
            text += '\n' + '\n'.join(data['notes'])
    elif code == 'interrupted':
        text = '已中断当前回合。'
    elif code == 'force_stop_cleanup_unconfirmed':
        text = '任务已中断，但执行进程尚未确认清空；请重试 !stop。'
    elif code == 'cooperative_cancel_requested':
        text = f"已请求 {data['cancel_requests']} 个托管任务收尾，尚未确认退出。"
    elif code == 'force_stopped':
        text = '已强制停止当前任务。'
        if data.get('cancel_requests'):
            text += f"已请求 {data['cancel_requests']} 个托管任务收尾，尚未确认退出。"
    elif code == 'already_idle':
        text = '当前没有正在执行的回合。'
    elif code == 'barrier_passed':
        text = '已设置队列屏障。'
    else:
        text = '命令未执行：' + code
    return (Part('text', text=text),)


async def _self_service(ingress, event, text, catalog):
    from azimuthd.core.capabilities.plugins.plugin_registry import call
    from azimuthd.core.host.composition.ingress import Ingress
    from azimuthd.surfaces.qq.product.bindings import build_session

    gid = str(ingress.route['group_id'])
    sender = str(event.get('sender_id') or '')
    mid = str(event.get('message_id') or event.get('id') or '')
    if not mid or not sender:
        return None
    source = f'qq:{gid}:{mid}'
    target = Target('qq', gid)
    matched = SELF_SERVICE.match(text)
    argument = text[matched.end():].strip() if matched else ''
    head = matched[0].strip()[1:].lower() if matched else ''
    is_help = head in {'h', 'help'}

    # A replayed confirmation still belongs to calibration after it has
    # cleared the speaker's draft. Never feed that reply to ordinary chat.
    prior = admitted_control_id(ingress.store, source, ('calibrate', 'help', 'notice'))
    if prior is not None:
        return prior
    has_draft = (not is_help and bool(call(ingress.route, 'calibration_has_draft',
                                           ingress.store, target, sender, default=False)))
    if not matched:
        if not text or text.startswith(('!', '！', '/')):
            return None
        if not has_draft:
            return None
        parts = _parse_event_metadata(event).get('parts', ())
        if any(not isinstance(p, dict) or p.get('type') not in {'text', 'at', 'reply'} for p in parts):
            return None
    if not is_help:
        from azimuthd.core.authority.task_authority import admit_native
        probe = ingress.session(source, persist=False)
        grant = admit_native(ingress.store, probe, sender, source_ref=source)
        action = (argument.lower() or 'start') if matched else 'reply'
        cancelling = has_draft and bool(call(ingress.route, 'calibration_is_cancel',
                                             action, '' if matched else text, default=False))
        if not cancelling and not (grant.prompt_profile.calibration and grant.allows('calibration', f'qq:{gid}')):
            # A real draft reply remains a control even after authorization
            # was withdrawn; never forward it to the ordinary conversation,
            # and retire the residual draft so subsequent chat is not hijacked.
            notice = '当前身份未获此群校准权限。'
            if has_draft:
                call(ingress.route, 'calibration_retire_draft', ingress.store, target, sender,
                     audience=grant.audience, source_key=source, response=notice, ok=False)
            session = ingress.session(source)
            request = ControlNotice(target=target, session_id=session.session_id,
                                    text=notice)
            core = Ingress(ingress.store, catalog=catalog)
            result = await core.submit(request, context=IngressContext(
                source_key=source, actor=sender,
                source_context={'source_message_id': mid, 'control_reply_to_message_id': signed_message_id(mid)},
                presenter='azimuthd.surfaces.qq.product.commands:present'))
            return result.item_id
    if is_help:
        session = ingress.session(source)
        if session.config.get('access') != 'public':
            reply = extract_reply_to(event, _parse_event_metadata(event))
            sid = lookup_session_by_message_id(ingress.store, gid, reply) if reply else None
            if sid and sid.startswith(f'qq:{gid}:s:'):
                session = refresh_private_session(ingress.store, sid, ingress.route, ingress.config, ingress.root)
        request = HelpCommand(target=target, session_id=session.session_id, topic=argument)
    else:
        # Dedicated group + speaker control queue, independent of quote
        # routing, per-request conversation IDs and long-running chat turns.
        session = build_session(ingress.store, ingress.route, ingress.config, ingress.root,
                                request_key=source, calibration_actor=sender)
        request = CalibrationCommand(target=target, session_id=session.session_id,
                                     action=(argument.lower() or 'start') if matched else 'reply',
                                     text='' if matched else text)
    core = Ingress(ingress.store, catalog=catalog)
    result = await core.submit(request, ordered=not is_help, context=IngressContext(
        source_key=source, actor=sender, source_context={'source_message_id': mid,
                                                       'control_reply_to_message_id': signed_message_id(mid)},
        presenter='azimuthd.surfaces.qq.product.commands:present'))
    return result.item_id
