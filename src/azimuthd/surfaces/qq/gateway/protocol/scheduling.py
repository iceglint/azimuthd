from __future__ import annotations

from typing import Any

from azimuthd.core.events.scheduling import ScheduleNotice, ScheduleRecord


def schedule_record_payload(record: ScheduleRecord) -> dict[str, Any]:
    """Render the established QQ MCP/HTTP schedule response field names."""

    return {
        "plan_id": record.plan_id,
        "group_id": record.scope_id,
        "creator_id": record.principal_id,
        "state": record.state,
        "active_version": record.active_version,
        "draft_version": record.draft_version,
        "next_due_at": record.next_due_at,
        "version": record.version,
        "title": record.title,
        "body": record.body,
        "schedule_kind": record.spec.kind,
        "timezone": record.spec.timezone,
        "once_at": record.spec.once_at,
        "local_time": record.spec.local_time,
        "weekday": record.spec.weekday,
        "status": record.taskbook_status,
        "source_task_id": record.source_task_id,
        "source_message_id": record.source_ref,
        "confirmed_task_id": record.confirmed_task_id,
        "confirmed_message_id": record.confirmed_ref,
        "created_at": record.created_at,
        "confirmed_at": record.confirmed_at,
        "summary": record.summary,
        "execution_model": record.execution_model,
        **({"model_choice": record.model_choice} if record.model_choice is not None else {}),
        **({"updated_at": record.updated_at} if record.updated_at is not None else {}),
    }


class QQScheduleAdapter:
    """Render schedule notices; only SourceDomain admits due runs."""

    @staticmethod
    def _render(notice: ScheduleNotice) -> tuple[str, str]:
        if notice.kind == "overlap_skipped":
            return (
                f"定时任务“{notice.title}”本次已跳过：上一次运行仍在排队或执行。后续计划不受影响。",
                "scheduled_overlap_skipped",
            )
        if notice.kind == "restart_failure":
            return (
                f"定时任务“{notice.title}”因 Controller 重启而中断，为避免重复外部操作，本次不会自动重跑；后续周期仍保持启用。",
                "scheduled_restart_failure",
            )
        if notice.kind == "permission_paused":
            return (
                f"定时任务“{notice.title}”已暂停：执行目标或创建者权限当前不可用。",
                "scheduled_permission_paused",
            )
        return (
            f"定时任务“{notice.title}”本次执行失败，未自动重跑。后续周期仍保持启用；如果需要补做，请在群里明确提出。",
            "scheduled_failure",
        )
