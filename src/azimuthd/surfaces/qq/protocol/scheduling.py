from __future__ import annotations

from collections.abc import Mapping
from typing import Any

from azimuthd.surfaces.qq.configs import ControllerConfig
from azimuthd.core.task_trigger import TaskTrigger, TaskTriggerClient, taskbook_message
from azimuthd.core.scheduling import DispatchResult, DueWakeup, ScheduleCaller, ScheduleNotice, ScheduleRecord
from typing import TYPE_CHECKING
if TYPE_CHECKING:
    from azimuthd.surfaces.qq.business_store import BusinessStore

from azimuthd.surfaces.qq.protocol.client import QQClient


def schedule_caller(task: Mapping[str, Any]) -> ScheduleCaller:
    """Translate the QQ task schema at the platform boundary."""

    return ScheduleCaller(
        task_id=str(task["task_id"]),
        scope_id=str(task["group_id"]),
        principal_id=str(task["sender_id"]),
        source_ref=str(task["source_message_id"]),
    )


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
    """QQ notice sink and current-route scheduled-run dispatcher."""

    def __init__(
        self,
        config: ControllerConfig,
        store: BusinessStore,
        qq: QQClient,
        trigger_client: TaskTriggerClient | None = None,
    ) -> None:
        self._config = config
        self._store = store
        self._qq = qq
        self._trigger = trigger_client or TaskTriggerClient(config.internal_base_url)

    async def dispatch(self, wakeup: DueWakeup) -> DispatchResult:
        target = wakeup.target
        binding = self._config.bindings.get(target.scope_id)
        if not (
            binding is not None
            and (not binding.is_public or binding.schedules_enabled)
            and binding.accepts_sender(
                target.principal_id, self._config.authorized_senders
            )
        ):
            return DispatchResult.denied({
                "error_kind": "ScheduledPermissionUnavailable",
                "error": "the scheduled binding or sender permission is unavailable",
            })
        try:
            payload = await self._trigger.fire(TaskTrigger(
                target_group=target.scope_id,
                source="calendar",
                event_id=wakeup.run_id,
                message=taskbook_message(
                    wakeup.body, source_description="此前确认的计划任务书"
                ),
                metadata={
                    "plan_id": wakeup.plan_id,
                    "scheduled_for": wakeup.scheduled_for,
                    "source_ref": target.source_ref,
                },
            ))
        except Exception as exc:
            self._store.event(
                "schedule.trigger_deferred",
                {"error_kind": type(exc).__name__, "error": str(exc)},
                task_id=wakeup.run_id,
                group_id=target.scope_id,
                agent=binding.agent,
            )
            return DispatchResult.deferred()
        task_id = str(payload.get("task_id") or "")
        if not task_id or not self._store.link_scheduled_run_task(wakeup.run_id, task_id):
            return DispatchResult.deferred()
        return DispatchResult.accepted()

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
