"""Build error details and project notices for an execution worker's loss."""


def loss_error(diag, fallback_detail):
    from azimuthd.core.runtime.sessions.resources import format_bytes_human

    peak_bytes = diag.get('peak_bytes')
    swap_peak_bytes = diag.get('swap_peak_bytes')
    limit_bytes = diag.get('limit_bytes')
    unit_result = diag.get('unit_result')
    if diag.get('oom_killed'):
        peak_str = format_bytes_human(peak_bytes)
        limit_str = format_bytes_human(limit_bytes)
        detail = (
            f'Cortex 会话宿主因内存超限被内核终止（session_oom_killed，峰值 {peak_str} / 上限 {limit_str}）；'
            f'已消费副作用未自动重放。'
        )
        error = {
            'code': 'session_oom_killed',
            'detail': detail,
            'uncertain': True,
            'unit_result': unit_result or 'oom-kill',
            'peak_bytes': peak_bytes,
            'swap_peak_bytes': swap_peak_bytes,
            'limit_bytes': limit_bytes,
        }
    else:
        detail = fallback_detail or 'Execution owner exited; consumed effects are not automatically replayed.'
        error = {'code': 'worker_lost', 'detail': detail, 'uncertain': True}
        for k in ('unit_result', 'exec_main_status', 'peak_bytes', 'limit_bytes'):
            if diag.get(k) is not None:
                error[k] = diag[k]
    return error


def notify(store, session, turn_id, target, error, policy):
    from azimuthd.core.runtime.sessions.resources import notify_parent_c2c_event, should_post_session_notice

    effective_target = target or session.target
    from azimuthd.core.custody.outbox.notices import Notice, notice_projection, project_notice
    notice_text = (
        f'⚠️ {error["detail"]}'
        if error['code'] == 'session_oom_killed'
        else '⚠️ Cortex 执行域异常中断（worker_lost）：当前轮未完成且未自动重放。'
    )
    project_notice(store, Notice('worker_lost', error['code'], turn_id, effective_target,
                                     {'incident': 'turn:' + turn_id}), source_session=session.session_id,
                   key='worker-lost:' + turn_id, summary=notice_text,
                   projection=notice_projection(session, target=effective_target, policy=policy,
                                                default='user_summary' if should_post_session_notice(session)
                                                else 'local_only'))
    parent_summary = (
        f'🚨 [Cortex 子线程异常终止] 子线程 `{session.session_id}` 在轮次 `{turn_id}` 发生 `{error["code"]}` 已中断：'
        f'{error["detail"]}\n'
        f'请核查该子线程状态；若因内存额度不足导致，可先执行 '
        f'`azimuthctl memory request 6g --session {session.session_id} --reason "主线程恢复提额"` 再向其重派或接管任务。'
    )
    notify_parent_c2c_event(
        store,
        session,
        turn_id=turn_id,
        event_kind='child_' + error['code'],
        request_key='parent-worker-lost:' + turn_id,
        text=parent_summary,
    )
