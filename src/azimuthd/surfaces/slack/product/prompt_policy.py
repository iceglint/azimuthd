"""Surface-owned Coordinator context contributions."""
import json
from azimuthd.core.cognition.projection.context import admitted_text
from azimuthd.core.cognition.projection.context_rebuild.control import is_context_exempt, context_controls
from azimuthd.core.cognition.projection.prompts import PromptBlock, _static_metadata
from azimuthd.core.authority.grant import session_grant


def context_blocks(session, generation, isolated_profile):
    cfg = session.config
    blocks = []
    qq_gid = str(cfg.get('coordinator_qq_group') or '').strip()
    if (not isolated_profile and cfg.get('coordinator_slack_worker') and qq_gid
            and session_grant(session).allows('c2c_send', f'qq:{qq_gid}')):
        from azimuthd.core.policy.models.model_roles import role_spec
        worker = role_spec(cfg, 'worker')
        worker_model = f"{worker['harness']}/{worker['model']}"
        parent_sid = str(cfg.get('c2c_parent_session_id') or f'qq:{qq_gid}')
        coord_text = admitted_text('azimuthd.core.cognition.projection.instructions', 'qq-coordinator-slack-worker.md', generation=generation).format(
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
        coord_source = 'azimuthd.core.cognition.projection.instructions:qq-coordinator-slack-worker.md'
        blocks.append(
            PromptBlock(
                id='qq_coordinator_protocol',
                role='user',
                source=coord_source,
                text=coord_text,
                included=True,
                reason='qq coordinator linked slack worker protocol',
                metadata=_static_metadata('qq_coordinator_protocol', coord_text),
                variants={'continuation': ''},
            )
        )

    return blocks
