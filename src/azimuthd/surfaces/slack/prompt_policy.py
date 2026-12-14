"""Surface-owned Coordinator context contributions."""
import json
from azimuthd.core.context import admitted_text
from azimuthd.core.context_rebuild.control import is_context_exempt, context_controls
from azimuthd.core.prompts import PromptBlock, _static_metadata


def context_blocks(session, generation, isolated_profile):
    cfg = session.config
    blocks = []
    if (not isolated_profile and not cfg.get('public')
            and cfg.get('coordinator_slack_worker')
            and cfg.get('coordinator_qq_group')):
        qq_gid = str(cfg.get('coordinator_qq_group')).strip()
        from azimuthd.core.model_roles import role_spec
        worker = role_spec(cfg, 'worker')
        worker_model = f"{worker['harness']}/{worker['model']}"
        parent_sid = str(cfg.get('c2c_parent_session_id') or f'qq:{qq_gid}')
        coord_text = admitted_text('azimuthd.core.instructions', 'qq-coordinator-slack-worker.md', generation=generation).format(
            qq_group=qq_gid,
            slack_channel=session.target.channel,
            parent_session=parent_sid,
            self_session=session.session_id,
            worker_model=worker_model,
            worker_progress_guidance=(
                '中间态通过进度图盒同步，不用 C2C 反复唤醒 QQ。封轮时在工作侧预打包可直接发的图文、关键表格与典型样本，给主线程一份短摘要和可直接取用的产物；不让主线程再翻日志或逐页制图。'
                if not is_context_exempt(session) else
                '阶段 C2C 冒泡除当前节点外，顺手带上同任务在途主线最新已核进度、被反复问到的指标，以及手头已有的典型样本要点；区分已核快照和仍缺的数据。'
            ),
        )
        coord_source = 'azimuthd.core.instructions:qq-coordinator-slack-worker.md'
        coord_cont = (
            f'[QQ Coordinator Slack Worker Protocol unchanged; keep full details visible in Slack thread '
            f'and report a sanitized summary with current key progress/recurring sample highlights via C2C to {parent_sid}.]'
        )
        blocks.append(
            PromptBlock(
                id='qq_coordinator_protocol',
                role='user',
                source=coord_source,
                text=coord_text,
                included=True,
                reason='qq coordinator linked slack worker protocol',
                metadata=_static_metadata('qq_coordinator_protocol', coord_text),
                variants={'continuation': coord_cont},
            )
        )

    return blocks
