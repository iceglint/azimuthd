"""Slack command grammar and presentation; all control work is Core-owned."""
import re
from typing import NamedTuple
from azimuthd.core.edge.ports.contracts import Part, IngressContext, ModelCommand, InterruptTurn, ControlNotice, GoalCommand, CalibrationCommand, UpdateCommand, HelpCommand
from azimuthd.core.authority.field_policy import field_key
from azimuthd.core.policy.models.model_selection import gemini_api_hint, route_backend_label
from azimuthd.im.interaction.commands import native_grant
from azimuthd.surfaces.slack.product.models.harness_selection import thread_input, ThreadOptionError
from azimuthd.surfaces.slack.product.model_presentation import shorthand_note, model_not_found

VERSION='2026-11-07-typed-ingress'
_COMMAND=re.compile(r'^!([a-z][a-z0-9_-]*)(?:\s+|$)(.*)',re.I|re.S)
class Command(NamedTuple):
    name:str
    body:str

def parse(text):
    from azimuthd.core.host.lifecycle.update.im_commands import parse as update
    body = update(text)
    if body is not None:return Command('update', body)
    # Support literal /help when the adapter receives it as a message.
    if text.startswith('！'):text='!'+text[1:]
    if re.match(r"^/help(?:\s|$)", text, re.I):text="!" + text[1:]
    match=_COMMAND.fullmatch(text)
    return Command(match[1].lower(),match[2].strip()) if match else None

READY_TEXT='在这里发送任务即可。'


async def receive(ingress,command,*,target,ts,actor,parts=(),references=(),mode=None,source_context=None):
    context=IngressContext(source_key='slack:'+target.channel+':'+ts,actor=actor,
        source_context=source_context or {},presenter='azimuthd.surfaces.slack.product.commands:present')
    core=ingress.core
    session=await core.resolve(target)
    grant = native_grant(ingress.store, session, actor, source_ref=context.source_key)
    field = field_key(target)

    async def deny(text):
        result = await core.submit(ControlNotice(target=target, text=text), context=context)
        return result.item_id

    if command.name == 'update':
        from azimuthd.core.host.lifecycle.update.im_commands import host_config, permitted
        if not permitted(grant, field, command.body):
            return await deny('当前会话或发言人没有执行此更新操作的权限。')
        request = UpdateCommand(target=target, argument=command.body,
                                config_path=host_config(ingress.store, getattr(ingress, 'update_config_path', None)))
    elif command.name in ('h','help'):
        request=HelpCommand(target=target,topic=command.body)
    elif command.name=='login':
        if not grant.allows('control.login', field):
            return await deny('当前会话或发言人没有查看或更新服务器模型登录的权限。')
        # Retried Slack input must reuse the original response, not restart OAuth.
        # The authorization code is consumed here and never becomes model input
        # or a second persistent copy in the Core control payload.
        async with ingress.login_command_lock:
            from azimuthd.core.custody.inbox.surface_ledger import admitted_input_id
            prior=admitted_input_id(ingress.store, session.session_id, context.source_key)
            if prior is not None:return prior
            from azimuthd.core.custody.outbox import Egress
            async def completed(run_id,text):
                Egress(ingress.store).send(session.session_id,'login-result:'+run_id,target,(Part('text',text=text),))
            text=await ingress.login.handle(session.config,command.body,actor=actor,
                conversation=session.session_id,notify=completed,target=target,grant=grant)
            result=await core.submit(ControlNotice(target=target,text=text),context=context)
            return result.item_id
    elif command.name in ('m','model'):
        arg=command.body
        action = 'control.model.read' if arg in ('', 'list') else 'control.model'
        if not grant.allows(action, field):
            if action == 'control.model.read':
                return await deny('当前会话或发言人没有查看模型的权限。')
            return await deny('你没有修改频道默认模型的权限；`!m` 查看，`!m list` 列出可选模型。')
        else:
            opt_err=None
            if arg.startswith('-'):
                try:
                    rem,parsed=thread_input(arg)
                except ThreadOptionError as exc:
                    opt_err=str(exc)
                else:
                    if rem or not parsed:
                        opt_err='用法：`!m` 查看；`!m list` 列表；`!m 模型ID或简写` 设置；`!m reset` 恢复继承。'
                    else:
                        arg=parsed
            if opt_err:
                request=ControlNotice(target=target,text=opt_err)
            elif arg not in ('','list','reset') and re.fullmatch(r'[A-Za-z0-9][A-Za-z0-9._:/-]*',arg) is None:
                request=ControlNotice(target=target,text='用法：`!m` 查看；`!m list` 列表；`!m 模型ID或简写` 设置；`!m reset` 恢复继承。')
            else:request=ModelCommand(target=target,argument=arg,scope='channel')
    elif command.name in ('interrupt','stop'):
        if not grant.allows('control.stop', field):
            if not grant.allows('control.stop_own', field):
                return await deny('你没有在此会话停止任务的权限。')
            from asyncio import to_thread
            from azimuthd.surfaces.slack.product.actor_policy import admitted_thread_starter, may_interrupt
            from azimuthd.surfaces.slack.product.thread_root import fetch_thread_starter
            starter = None
            if (target.thread and not context.source_context.get('is_top_level') and ingress.web is not None
                    and not admitted_thread_starter(ingress.store, target)):
                starter = await to_thread(fetch_thread_starter, ingress.web, target)
                context = IngressContext(source_key=context.source_key, actor=actor, presenter=context.presenter,
                    source_context={**context.source_context, 'verified_slack_thread_starter': starter})
            active = ingress.store.active_turn(session.session_id)
            if not may_interrupt(ingress.store, session, actor, active['turn_id'] if active else None,
                                 verified_starter=starter):
                return await deny('你只能停止自己发起的线程中的自己的任务。')
        request=InterruptTurn(target=target,force=(command.name=='stop'))
    elif command.name == 'calibrate':
        return await calibration(ingress, target, context, command.body.lower() or 'start',
                                 session=session, grant=grant)
    elif command.name=='goal':
        if not grant.allows('control.goal', field):
            return await deny('你没有在此会话控制持续目标的权限。')
        words=command.body.split(None,1)
        request=GoalCommand(target=target,action=words[0].lower() if words else 'enter',text=words[1] if len(words)>1 else '')
    else:return None
    result=await core.submit(request,context=context)
    # Channel default mutations preserve admission order, but need no native turn.
    if result.state=='accepted':
        await core.drain(session.session_id)
    return result.item_id



async def calibration(ingress, target, context, action, text='', *, session=None, grant=None):
    from azimuthd.core.capabilities.plugins.plugin_registry import call
    if session is None:
        session = await ingress.core.resolve(target)
    if grant is None:
        grant = native_grant(ingress.store, session, context.actor, source_ref=context.source_key)
    has_draft = bool(call(session.config, 'calibration_has_draft', ingress.store, target, context.actor, default=False))
    if not has_draft and not call(session.config, 'calibration_allowed', session.config, target, context.actor,
                                  grant=grant, default=False):
        request = ControlNotice(target=target, text='当前会话或发言人未获表达偏好校准权限。')
        result = await ingress.core.submit(request, context=context)
    else:
        result = await ingress.core.submit(CalibrationCommand(target=target, action=action, text=text),
                                           context=context, ordered=True)
    return result.item_id


def label(route,*,with_display=False):
    if route.get('backend') == 'opencode':
        from azimuthd.core.policy.models.model_selection import opencode_selector
        selector = opencode_selector(route)
        return selector + (f"，推理强度 {route['effort']}" if route.get('effort') else '')
    disp=f"，对应 {route['display_name']}" if with_display and route.get('display_name') else ''
    return f"{route.get('model') or '原生默认模型'} ({route_backend_label(route)}{disp})"+(f"，推理强度 {route['effort']}" if route.get('effort') else '') +(f" · 来源：{route['source']}" if route.get('source') else '')


def present(store,session,result,context):
    data=result.data;code=result.code
    if code=='session_ready':
        if not (data.get('item_id') or data.get('has_input')):
            from azimuthd.core.runtime.sessions.thread_runtime import announce
            announce(store,session,suffix=READY_TEXT)
        return ()
    if code=='adapter_reply':text=data['text']
    elif code=='control_forbidden':text='当前会话或发言人没有执行这项控制操作的权限。'
    elif code=='interrupt_forbidden':text='你没有停止此任务的权限。'
    elif code=='goal_status':
        from azimuthd.surfaces.slack.product.automation.thread_goals import describe
        text=describe(data['goal'])
    elif code.startswith('goal_'):
        text={'goal_unavailable':'持续任务只支持独立 Slack thread；请在 thread 中使用 `!goal`。',
            'goal_owner_mismatch':'你没有控制此持续目标的权限。',
            'goal_not_ready':'本 thread 尚未进入 Goal 模式；使用 `!goal` 创建 Canvas 对应项。',
            'goal_start_requires_objective':'请用 `!goal` 进入模式，或输入 `!goal start 具体目标`。'}.get(code,'持续任务命令未执行：'+data.get('detail',code))
    elif code=='model_status':
        text=f"本频道新线程默认：{label(data['before'])}\n当前会话选择：{label(data['current_choice'])}\n仅新建线程跟随修改；运行中的临时故障降级另计。\n`!m list` 查看目录；`!m 模型ID或简写` 设置；`!m reset` 恢复继承。`!model` 等价。"
    elif code=='catalog':
        text='\n'.join(['可选模型（完整 ID / 简写）：',*['- '+label({**route, 'selector': name},with_display=True)+shorthand_note(data.get('aliases',{}).get(name,[])) for name,route in data['models'].items()],*data.get('notes',[]),'用 `!m 模型ID或简写` 设置；支持强度后缀，如 `6.3-astra-high` / `6.3a-xh`；仅以后新建线程采用。'])
        if hint := gemini_api_hint(data.get('aliases', {})):
            text += '\n' + hint
    elif code=='model_updated':
        text=('已恢复继承' if data.get('choice') is None else '已设置')+'本频道的新线程默认模型：\n'+label(data['before'])+' → '+label(data['after'])+'\n仅此后新建线程采用；已有线程和主频道会话不变。'
    elif code in ('model_unavailable','model_ambiguous'):
        text=model_not_found(data.get('requested') or '',data.get('matches',[]),data.get('notes',[]))
    elif code == 'unsupported_effort':text='该模型不支持此推理档位。请用 `!m list` 查看模型。'
    elif code=='interrupted':text='已中断当前回合。'
    elif code=='force_stop_cleanup_unconfirmed':
        text='任务已中断，但执行进程尚未确认清空；请重试 `!stop`。'
    elif code=='cooperative_cancel_requested':
        text=f"已请求 {data['cancel_requests']} 个托管任务收尾，尚未确认退出。"
    elif code=='force_stopped':
        extras=[]
        if data.get('worker_terminated'):extras.append('已终止执行进程')
        if data.get('cancelled_items'):extras.append(f"清理排队输入 {data['cancelled_items']} 条")
        if data.get('cancelled_wakeups'):extras.append(f"取消定时/监听唤醒 {data['cancelled_wakeups']} 项")
        if data.get('goal_paused'):extras.append('已暂停 Goal 自动续跑')
        text='已强制停止当前任务'+(f"（{'，'.join(extras)}）。" if extras else '。')
        if data.get('cancel_requests'):
            text+=f"已请求 {data['cancel_requests']} 个托管任务收尾，尚未确认退出。"
    elif code=='already_idle':
        if (context.source_context or {}).get('is_top_level'):
            from azimuthd.core.custody.inbox.surface_ledger import active_channel_turn_count
            running_threads=active_channel_turn_count(store, session.target.platform, session.target.channel)
            if running_threads:
                text=f'当前消息不在具体 thread 内；本频道有 {running_threads} 个正在运行的子线程，请在目标 thread 内发送 `!stop` 以免误停其他任务。'
            else:
                text='当前没有正在执行的回合。'
        else:
            text='当前没有正在执行的回合。'
    elif code=='barrier_passed':return ()
    else:text='命令未执行：'+code
    return (Part('text',text=text),)
