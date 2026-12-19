"""Goal/Canvas business policy around the common Harness, never its wire reader.

The existing Goal store and Canvas remain authoritative. All accepted work and
all output are Core-owned; no old receiver Ledger or notification consumer runs.
"""
import json
from pathlib import Path
import time



def runtime(session):
    source=Path(session.config['legacy_source'])
    cfg=json.loads((source.parent/'config.json').read_text())
    return {**cfg,**session.config,'workspace':session.workspace,
        'turn_timeout_seconds':session.config.get('turn_timeout',1800)}


def task_for(session,item):
    return {'event_id':item.source_context.get('event_id') or item.source_id or item.item_id,
        'conversation':session.config.get('channel_session_key',session.config.get('legacy_session')),
        'channel':(item.target or session.target).channel,'reply_thread':(item.target or session.target).thread or '',
        'sender':item.actor,'body':'\n'.join(p.text for p in item.parts if p.kind in ('text','markdown')),
        'message_ts':item.source_context.get('message_ts',''),'created':time.time()}


class GoalPolicy:
    """Slack's existing store, Canvas and reviewer presented to the shared engine."""
    def __init__(self,session):
        from azimuthd.surfaces.slack.product.automation import thread_goals as goals
        from azimuthd.surfaces.slack.product.automation.thread_goal_canvas import ensure_entry, PublicationError
        from azimuthd.surfaces.slack.product.operational_audit import EvidenceBuffer
        self.session=session;self.config=runtime(session)
        self.store=goals.Store(self.config.get('thread_goals_file',goals.DEFAULT_PATH))
        self.command=goals.command;self.describe=goals.describe;self.surface=goals.Canvas
        self.ensure_entry=ensure_entry;self.PublicationError=PublicationError
        self.evidence=EvidenceBuffer;self.review=goals.review
    def task(self,item):return task_for(self.session,item)
    def key(self,task):
        from azimuthd.surfaces.slack.product.automation.thread_goals import task_key
        return task_key(self.config,task)
    def ready(self,row):return bool(row.get('canvas_id'))
    def message(self,code,*,detail=''):
        return {'not_ready':'本 thread 尚未进入 Goal 模式；使用 `!goal` 创建 Canvas 对应项。',
            'missing_objective':'请用 `!goal` 进入模式，或输入 `!goal start 具体目标`。',
            'unavailable':'持续任务只支持独立 Slack thread；请在 thread 中使用 `!goal`。',
            'owner_mismatch':'你没有控制此持续目标的权限。',
            'stale_continuation':'过期的 Canvas 继续请求已取消，未执行工作。',
            'publication_failed':'Goal 模式尚未启用。失败阶段：'+detail+'。已知 ID 保留，再次进入时先核对原结果。',
            'invalid_control':'持续任务命令未执行：'+detail}[code]
    def internal(self,task):return task['event_id'].startswith('goal-canvas-')
