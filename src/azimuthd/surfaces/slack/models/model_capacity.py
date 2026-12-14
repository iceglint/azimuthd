"""Resume confirmed overloaded turns in place, without replaying their input."""
import asyncio
import json
import time
from azimuthd.core.surface_harness import CAPACITY_CODES, Policy, continuation, error_details
from azimuthd.surfaces.slack.models.model_failover import Route, error_eligible

from azimuthd.surfaces.slack.indicators import enqueue

VERSION = '2026-10-26-model-failover-v4'
WAIT_EMOJI = 'repeat'

# One presentation for the notice and the durable source-message reaction.
# Transport/retry wrappers defer to their structured HTTP cause below.
ERROR_PRESENTATIONS = {
    'rateLimitExceeded': ('vertical_traffic_light', '🚦'),
    'usageLimitExceeded': ('no_entry', '⛔'),
    'sessionBudgetExceeded': ('octagonal_sign', '🛑'),
    **{code: ('construction', '🚧') for code in CAPACITY_CODES},
    'flexUnavailable': ('construction', '🚧'),
    'unauthorized': ('closed_lock_with_key', '🔐'),
    'contextWindowExceeded': ('straight_ruler', '📏'),
    'badRequest': ('jigsaw', '🧩'),
    'cyberPolicy': ('shield', '🛡️'),
    'misalignmentPolicyViolation': ('shield', '🛡️'),
    'tooManyDenials': ('shield', '🛡️'),
    'sandboxError': ('hammer_and_wrench', '🛠️'),
    'threadRollbackFailed': ('leftwards_arrow_with_hook', '↩️'),
    'activeTurnNotSteerable': ('no_entry_sign', '🚫'),
    'internalServerError': ('boom', '💥'),
}


def error_presentation(error):
    if error.code in ERROR_PRESENTATIONS:
        return ERROR_PRESENTATIONS[error.code]
    status = error.http_status
    if status == 429:
        return 'vertical_traffic_light', '🚦'
    if status in (401, 403):
        return 'closed_lock_with_key', '🔐'
    if status in (408, 504):
        return 'stopwatch', '⏱️'
    if status is not None and status >= 500:
        return 'boom', '💥'
    if status is not None and status >= 400:
        return 'jigsaw', '🧩'
    if error.code in {'httpConnectionFailed', 'responseStreamConnectionFailed', 'responseStreamDisconnected'}:
        return 'electric_plug', '🔌'
    if error.code == 'responseTooManyFailedAttempts':
        return 'repeat_one', '🔂'
    return 'question', '❓'


class ModelTurnFailed(RuntimeError):
    def __init__(self, status, error, session_id, turn_id, *, can_resume=True):
        error = error if isinstance(error, dict) else {}
        self.error = error
        code, self.http_status = error_details(error)
        self.capacity = code in CAPACITY_CODES
        self.can_resume = can_resume and status == 'failed' and self.capacity
        self.can_report = can_resume and status == 'failed'
        self.session_id, self.turn_id = session_id, turn_id
        self.code = code
        message = str(error.get('message', ''))[:300]
        super().__init__('model turn ended: ' + str(status) +
                         (': ' + self.code if self.code else '') + (': ' + message if message else ''))


async def report_terminal_failure(ledger, task, error, on_message, retries):
    """Use the existing durable delivery path, without another model request."""
    ledger.audit('model.terminal_failure', {'event_id': task['event_id'],
        'session_id': error.session_id, 'turn_id': error.turn_id,
        'error_code': error.code, 'http_status': error.http_status,
        'continuation_retries': retries, 'version': VERSION})
    if on_message is None:
        return
    cause = '`' + (error.code or 'unknown') + '`'
    if error.http_status is not None:
        cause += '；HTTP ' + str(error.http_status)
    text = error_presentation(error)[1] + ' 任务未完成：模型生成阶段失败（' + cause + '）。'
    if error.code == 'responseTooManyFailedAttempts':
        text += '原生客户端报告已耗尽内部重试，但未提供实际重试次数。'
    text += '适配器未新增自动续做；' if not retries else '适配器已续做 ' + str(retries) + ' 次后停止；'
    if error.http_status == 429:
        text += '当前错误未提供足以区分临时限流与额度限制的信息，不能据此判断额度已用尽或恢复时间。'
    else:
        text += '当前错误未给出可确认的自动恢复条件。'
    text += '原会话和已有工作保留，原请求未重放。稍后可在本线程发送“继续”，从未完成处接着处理。'
    await on_message(json.dumps([task['event_id'], 'model-terminal-failure']), text)


def reaction(ledger, task, waiting, *, failure=None):
    """Use the existing durable reaction outbox, understood by the old receiver."""
    events = [task['event_id']]
    events.extend(r[0] for r in ledger.db.execute(
        "select event_id from steering_inputs where parent_event_id=? and state='accepted'",
        (task['event_id'],)))
    for event in events:
        if not waiting and failure is None:
            enqueue(ledger.db, event, 'running')
        else:
            ledger.db.execute('''insert into task_reactions(event_id,desired) values(?,?)
                on conflict(event_id) do update set desired=excluded.desired,
                synced=case when desired=excluded.desired then synced else 0 end,
                retry_at=case when desired=excluded.desired then retry_at else 0 end''',
                (event, error_presentation(failure)[0] if failure is not None else WAIT_EMOJI))
    ledger.db.commit()


def failure_reaction(ledger, task, error):
    """Run after worker/steering terminal status, which otherwise selects ❌."""
    if isinstance(error, ModelTurnFailed) and error.can_report:
        reaction(ledger, task, False, failure=error)


async def recover(ledger, task, cfg, attempt, on_message, deadline, *, tick=None):
    route = Route(cfg['model'], cfg.get('effort'), cfg.get('codex_home'),
                  cfg.get('model_failover_policy'))
    for warning in route.warnings:
        ledger.audit('model.route_warning', {'event_id': task['event_id'], 'reason': warning})
    if route.enabled:
        return await recover_routed(ledger, task, cfg, attempt, on_message, deadline, route, tick=tick)
    policy = Policy.load(cfg)
    retries, recovery = 0, None
    while True:
        try:
            result = await attempt(recovery)
            if retries:
                ledger.audit('model.capacity_recovered', {'event_id': task['event_id'],
                    'retries': retries, 'version': VERSION})
            return result
        except ModelTurnFailed as exc:
            if not exc.can_resume:
                if exc.can_report:
                    await report_terminal_failure(ledger, task, exc, on_message, retries)
                raise
            delay = policy.delay(retries + 1)
            remaining = deadline - time.monotonic()
            if retries >= policy.max_retries or remaining <= delay:
                reason = 'retry_limit' if retries >= policy.max_retries else 'task_deadline'
                ledger.audit('model.capacity_exhausted', {'event_id': task['event_id'],
                    'session_id': exc.session_id, 'turn_id': exc.turn_id,
                    'error_code': exc.code, 'retries': retries, 'reason': reason, 'version': VERSION})
                if on_message is not None:
                    await on_message(json.dumps([task['event_id'], 'model-capacity', 'exhausted']),
                        error_presentation(exc)[1] + ' 任务仍未完成：模型 `' + cfg['model'] + '` 在生成阶段返回容量不足 '
                        '(`' + exc.code + '`)。基础设施已自动续做重试 ' + str(retries) +
                        ' 次，' + ('现已达到重试次数上限' if reason == 'retry_limit' else '剩余任务时间不足以继续等待') +
                        '。原会话和已完成的工作仍保留；上游没有提供更具体的容量原因。'
                        '可稍后在本会话发送“继续”，从未完成处接着做。')
                raise
            retries += 1
            recovery = exc
            reaction(ledger, task, True)
            ledger.audit('model.capacity_wait', {'event_id': task['event_id'],
                'session_id': exc.session_id, 'turn_id': exc.turn_id,
                'error_code': exc.code, 'retry': retries, 'delay_seconds': delay, 'version': VERSION})
            until = time.monotonic() + delay
            while time.monotonic() < until:
                if tick is not None:
                    await tick()
                await asyncio.sleep(min(.25, max(0, until - time.monotonic())))
            reaction(ledger, task, False)
            ledger.audit('model.capacity_retry', {'event_id': task['event_id'],
                'session_id': exc.session_id, 'previous_turn_id': exc.turn_id,
                'retry': retries, 'version': VERSION})


async def recover_routed(ledger, task, cfg, attempt, on_message, deadline, route, *, tick=None):
    original_model, original_effort = cfg['model'], cfg.get('effort')
    recovery, retries = None, 0
    try:
        notified = False
        while not route.available:
            if not route.order:
                if on_message is not None:
                    await on_message(json.dumps([task['event_id'], 'model-catalog-unavailable']),
                        '🚦 配置模型已从目录移除，当前排序没有可用的后继模型。任务未提交，原会话保留；需要更新模型顺序或默认模型。')
                raise RuntimeError('configured model removed with no available ranked successors')
            if not notified and on_message is not None:
                await on_message(json.dumps([task['event_id'], 'model-cooldown-wait']),
                    '⏳ 当前候选模型均在故障冷却期，等待恢复探测；仍使用本任务原有时间预算。')
                notified = True
            if time.monotonic() >= deadline:
                raise TimeoutError('all candidate models unavailable within task deadline')
            if tick is not None:
                await tick()
            await asyncio.sleep(min(.25, max(.01, route.wait_seconds), max(.01, deadline-time.monotonic())))
            route.refresh()
        if route.model != original_model:
            await route_notice(ledger, task, on_message, original_model, route.model, 'cooldown', 0)
        while True:
            cfg['model'], cfg['effort'] = route.model, route.effort
            if tick is not None:
                await tick()
            if time.monotonic() >= deadline:
                raise TimeoutError('model task deadline reached before failover submission')
            try:
                result = await attempt(recovery)
                route.success({'event_id': task['event_id'], 'final_delivery': 'confirmed'})
                await asyncio.to_thread(route.notify)
                ledger.audit('model.route_success', {'event_id': task['event_id'],
                    'model': route.model, 'preferred_model': original_model,
                    'fallbacks': retries, 'version': VERSION})
                return result
            except ModelTurnFailed as exc:
                previous = route.model
                # can_report means a confirmed failed terminal before any final.
                # Submission/delivery unknown exceptions never enter this branch.
                if not exc.can_report or not error_eligible(exc.error):
                    if exc.can_report:
                        await report_terminal_failure(ledger, task, exc, on_message, retries)
                    raise
                selected = route.failure(exc.error)
                await asyncio.to_thread(route.notify)
                if not selected:
                    await report_terminal_failure(ledger, task, exc, on_message, retries)
                    raise
                retries += 1
                recovery = exc
                reaction(ledger, task, True)
                await route_notice(ledger, task, on_message, previous, route.model,
                                   exc.code or 'model_unavailable', retries)
                reaction(ledger, task, False)
    finally:
        cfg['model'], cfg['effort'] = original_model, original_effort
        route.close()


async def route_notice(ledger, task, on_message, previous, model, reason, count):
    ledger.audit('model.failover', {'event_id': task['event_id'], 'from_model': previous,
        'to_model': model, 'reason': reason, 'fallback_number': count, 'version': VERSION})
    if on_message is not None:
        why = '暂处故障冷却期' if reason == 'cooldown' else '本轮重试后仍不可用'
        await on_message(json.dumps([task['event_id'], 'model-failover', count]),
            '🔀 模型 `' + previous + '` ' + why + '，本任务改用 `' + model +
            '` 继续。原会话、已完成操作与默认模型设置保留。')
