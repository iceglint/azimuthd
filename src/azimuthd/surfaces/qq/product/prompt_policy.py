"""Surface-owned Coordinator context contributions."""
import json
from azimuthd.core.cognition.projection.context import admitted_text
from azimuthd.core.cognition.projection.context_rebuild.control import is_context_exempt, context_controls
from azimuthd.core.cognition.projection.prompts import PromptBlock, _static_metadata


def context_blocks(session, generation, isolated_profile):
    cfg = session.config
    blocks = []
    if not isolated_profile and cfg.get('access') != 'public' and cfg.get('qq_thread_mode') == 'coordinator':
        from azimuthd.core.policy.models.model_roles import role_spec
        worker = role_spec(cfg, 'worker')
        worker_model = f"{worker['harness']}/{worker['model']}"
        slack_ch = str(cfg.get('coordinator_slack_channel') or '').strip()
        if cfg.get('hidden_c2c'):
            parent_sid = str(cfg.get('c2c_parent_session_id') or cfg.get('parent_session_id') or f'qq:{session.target.channel}')
            coord_text = admitted_text('azimuthd.core.cognition.projection.instructions', 'qq-coordinator-worker.md', generation=generation).format(
                channel=session.target.channel,
                parent_session=parent_sid,
                self_session=session.session_id,
                worker_model=worker_model,
            )
            coord_source = 'azimuthd.core.cognition.projection.instructions:qq-coordinator-worker.md'
            coord_reason = 'qq coordinator hidden background subthread protocol'
            coord_cont = f'[QQ Coordinator Background Subthread Protocol unchanged; report results and current key progress/recurring sample highlights via C2C to {parent_sid} and finish with [[cortex:no-reply]].]'
        else:
            if slack_ch:
                dispatch_target_json = json.dumps({'platform': 'slack', 'channel': slack_ch}, separators=(',', ':'))
                dispatch_surface = f'关联 Slack 频道 `{slack_ch}` 的可见工作线程（仅 owner 在 Slack 可见；QQ 群内仍按约 5 分钟推送脱敏进展图盒）'
                dispatch_cmd_suffix = ''
                dispatch_model_rule = (
                    f'**默认不传 `--harness` / `--model`**，直接继承目标 Slack 频道 `{slack_ch}` 的默认工作模型'
                    f'（随频道 `!m` 或全局角色配置生效）。'
                )
                steer_target_hint = f'对应 Slack 工作线程 `{{"platform":"slack","channel":"{slack_ch}","thread":"<thread_ts>"}}`'
                coord_cont = (
                    f'[QQ Coordinator Main Thread Protocol unchanged; delegate heavy work to visible Slack channel {slack_ch} '
                    f'defaulting to the channel model unless owner specifies another model.]'
                )
            else:
                dispatch_target_json = json.dumps({'platform': 'qq', 'channel': session.target.channel}, separators=(',', ':'))
                dispatch_surface = '本群后台静默子线程（每约 5 分钟向群内推送进展图盒）'
                dispatch_cmd_suffix = ''
                dispatch_model_rule = f'**默认派发工作子线程**（工作角色：`{worker_model}`）。'
                steer_target_hint = f'对应同群子线程 `{{"platform":"qq","channel":"{session.target.channel}","thread":"<tid>"}}`'
                coord_cont = '[QQ Coordinator Main Thread Protocol unchanged; delegate heavy work to background subthreads and keep replies concise.]'
            coord_cont += (' For live background progress use GET /v1/subthreads; for a process card '
                           'send those safe milestones once via qq_forward. For QQ configuration use the '
                           'authorized preview → later owner confirmation → apply workflow, never edit files or run an admin CLI.')
            coord_cont += (' Carry the last verified live-task snapshot and readable sample highlights when users repeatedly ask; '
                           'no blind polling; repeated same-task checks may justify a bounded lifecycle-bound timer. '
                           'Cancel it when attention changes.')
            coord_text = admitted_text('azimuthd.core.cognition.projection.instructions', 'qq-coordinator-main.md', generation=generation).format(
                channel=session.target.channel,
                worker_model=worker_model,
                dispatch_target_json=dispatch_target_json,
                dispatch_surface=dispatch_surface,
                dispatch_cmd_suffix=dispatch_cmd_suffix,
                dispatch_model_rule=dispatch_model_rule,
                steer_target_hint=steer_target_hint,
                context_offshore_examples='、深查代码、翻长日志、多轮搜索' if not is_context_exempt(session) else '',
                context_close_guidance=(
                    '   - 阶段过程走进度图盒，勿用 C2C 反复唤醒主线程。封轮素材由 worker 预打包；发多页图优先用 md-render send 一次完成分页和送达确认。\n'
                    '   - 已交付且无本任务待处理事项时，若 Task API 提供上下文重置，用 task_close 记录 1–2 句已交付结论和别的在途任务锚点；不要为普通短问答或尚未结束的任务重置。\n'
                    if context_controls(session) else ''
                ),
            )
            coord_source = 'azimuthd.core.cognition.projection.instructions:qq-coordinator-main.md'
            coord_reason = 'qq coordinator main thread protocol'
        blocks.append(
            PromptBlock(
                id='qq_coordinator_protocol',
                role='user',
                source=coord_source,
                text=coord_text,
                included=True,
                reason=coord_reason,
                metadata=_static_metadata('qq_coordinator_protocol', coord_text),
                variants={'continuation': coord_cont},
            )
        )

    return blocks
