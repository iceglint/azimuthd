from __future__ import annotations

from contextlib import nullcontext

import asyncio
import json
from collections.abc import Mapping
from typing import Any, Protocol

from azimuthd.core.events.scheduling.calendar import schedule_from_row, schedule_summary
from azimuthd.core.events.scheduling.clock import run_clock
from azimuthd.core.events.scheduling.models import DispatchResult, DueWakeup, NoticeTarget, ScheduleCaller, ScheduleNotice, ScheduleRecord, ScheduleSpec, ScheduledRun, UNSET_MODEL_CHOICE, model_choice_from_record


class ScheduleRepository(Protocol):
    """Per-call transactional persistence, safe to invoke on an IO thread.

    Connections/transactions belong to each method, not to the asyncio loop.
    Only repository work runs there; dispatch and notices stay on the loop.
    """

    def create_schedule_draft(
        self,
        *,
        caller: ScheduleCaller,
        title: str,
        body: str,
        spec: ScheduleSpec,
        plan_id: str | None = None,
        allow_silent: bool = False,
        model_choice: Mapping[str, Any] | None | Any = UNSET_MODEL_CHOICE,
        now: float | None = None,
    ) -> dict[str, Any]:
        ...

    def activate_schedule(
        self,
        *,
        caller: ScheduleCaller,
        plan_id: str,
        version: int | None = None,
        now: float | None = None,
    ) -> dict[str, Any]:
        ...

    def list_schedules(
        self,
        *,
        caller: ScheduleCaller,
        include_inactive: bool = False,
    ) -> list[dict[str, Any]]:
        ...

    def change_schedule_state(
        self,
        *,
        caller: ScheduleCaller,
        plan_id: str,
        action: str,
        now: float | None = None,
    ) -> dict[str, Any]:
        ...

    def claim_due_wakeups(self, *, now: float | None = None) -> list[DueWakeup]:
        ...

    def queued_scheduled_wakeups(self) -> list[DueWakeup]:
        ...

    def reconcile_scheduled_run_tasks(
        self, *, now: float | None = None,
        restart_notices: list[ScheduleNotice] | None = None,
    ) -> int:
        ...

    def pause_schedule_for_run(
        self,
        run_id: str,
        *,
        error: Any,
        now: float | None = None,
    ) -> bool:
        ...

    def event(
        self,
        event: str,
        raw: Any,
    ) -> None:
        ...


class RunDispatcher(Protocol):
    async def dispatch(self, wakeup: DueWakeup) -> DispatchResult:
        ...


class NoticeSink(Protocol):
    async def send(self, notice: ScheduleNotice) -> None:
        ...


class ScheduleManagement(Protocol):
    def create_draft(
        self,
        *,
        caller: ScheduleCaller,
        title: str,
        body: str,
        spec: ScheduleSpec,
        plan_id: str | None = None,
        allow_silent: bool = False,
        model_choice: Mapping[str, Any] | None | Any = UNSET_MODEL_CHOICE,
        now: float | None = None,
    ) -> ScheduleRecord:
        ...

    def activate(
        self,
        *,
        caller: ScheduleCaller,
        plan_id: str,
        version: int | None = None,
        now: float | None = None,
    ) -> ScheduleRecord:
        ...

    def list(
        self,
        *,
        caller: ScheduleCaller,
        include_inactive: bool = False,
    ) -> list[ScheduleRecord]:
        ...

    def change_state(
        self,
        *,
        caller: ScheduleCaller,
        plan_id: str,
        action: str,
        now: float | None = None,
    ) -> ScheduleRecord:
        ...


class SchedulerLifecycle(Protocol):
    async def start(self) -> None:
        ...

    async def stop(self) -> None:
        ...

    async def tick(self, *, now: float | None = None) -> dict:
        ...


class SchedulingService(ScheduleManagement, Protocol):
    """Combined command surface used by inbound platform adapters."""


class ScheduleCoordinator(ScheduleManagement, SchedulerLifecycle):
    """Owns calendar policy; execution backends belong to the current route."""

    def __init__(
        self,
        repository: ScheduleRepository,
        *,
        dispatcher: RunDispatcher,
        notices: NoticeSink,
        poll_interval_seconds: float,
        work_scope=None,
    ) -> None:
        self._work_scope = work_scope or (lambda: nullcontext(True))
        self._repository = repository
        self._dispatcher = dispatcher
        self._notices = notices
        self._poll_interval_seconds = float(poll_interval_seconds)
        self._loop_task: asyncio.Task[None] | None = None

    @staticmethod
    def _record(row: Mapping[str, Any]) -> ScheduleRecord:
        raw = dict(row)
        spec = schedule_from_row(raw)
        return ScheduleRecord(
            plan_id=str(raw["plan_id"]),
            scope_id=str(raw["group_id"]),
            principal_id=str(raw["creator_id"]),
            state=str(raw["state"]),
            active_version=(
                int(raw["active_version"])
                if raw.get("active_version") is not None
                else None
            ),
            draft_version=(
                int(raw["draft_version"])
                if raw.get("draft_version") is not None
                else None
            ),
            next_due_at=(
                float(raw["next_due_at"])
                if raw.get("next_due_at") is not None
                else None
            ),
            version=int(raw["version"]),
            title=str(raw["title"]),
            body=str(raw["body"]),
            spec=spec,
            taskbook_status=str(raw["status"]),
            source_task_id=str(raw["source_task_id"]),
            source_ref=str(raw["source_message_id"]),
            confirmed_task_id=(
                str(raw["confirmed_task_id"])
                if raw.get("confirmed_task_id") is not None
                else None
            ),
            confirmed_ref=(
                str(raw["confirmed_message_id"])
                if raw.get("confirmed_message_id") is not None
                else None
            ),
            created_at=float(raw["created_at"]),
            confirmed_at=(
                float(raw["confirmed_at"])
                if raw.get("confirmed_at") is not None
                else None
            ),
            updated_at=(
                float(raw["updated_at"]) if raw.get("updated_at") is not None else None
            ),
            summary=schedule_summary(spec),
            execution_model=str(raw.get("execution_model") or "ordinary_visible"),
            model_choice=model_choice_from_record(raw),
        )

    @staticmethod
    def _run(row: Mapping[str, Any]) -> ScheduledRun:
        raw = dict(row)
        return ScheduledRun(
            run_id=str(raw["run_id"]),
            plan_id=str(raw["plan_id"]),
            taskbook_version=int(raw["taskbook_version"]),
            scheduled_for=float(raw["scheduled_for"]),
            state=str(raw["state"]),
            execution_task_id=(
                str(raw["execution_task_id"])
                if raw.get("execution_task_id") is not None
                else None
            ),
            outcome=str(raw["outcome"]) if raw.get("outcome") is not None else None,
            error=(
                json.loads(str(raw["error_json"]))
                if raw.get("error_json") is not None
                else None
            ),
            final_message_id=(
                str(raw["final_message_id"])
                if raw.get("final_message_id") is not None
                else None
            ),
            created_at=float(raw["created_at"]),
            queued_at=(
                float(raw["queued_at"]) if raw.get("queued_at") is not None else None
            ),
            started_at=(
                float(raw["started_at"]) if raw.get("started_at") is not None else None
            ),
            completed_at=(
                float(raw["completed_at"])
                if raw.get("completed_at") is not None
                else None
            ),
            plan_state=str(raw["plan_state"]),
            title=str(raw["title"]),
            body=str(raw["body"]),
            spec=schedule_from_row(raw),
            target=NoticeTarget(
                scope_id=str(raw["group_id"]),
                principal_id=str(raw["creator_id"]),
                source_ref=str(raw["confirmed_message_id"]),
            ),
            execution_model=str(raw.get("execution_model") or "ordinary_visible"),
            model_choice=model_choice_from_record(raw),
        )

    def create_draft(
        self,
        *,
        caller: ScheduleCaller,
        title: str,
        body: str,
        spec: ScheduleSpec,
        plan_id: str | None = None,
        allow_silent: bool = False,
        model_choice: Mapping[str, Any] | None | Any = UNSET_MODEL_CHOICE,
        now: float | None = None,
    ) -> ScheduleRecord:
        return self._record(
            self._repository.create_schedule_draft(
                caller=caller,
                title=title,
                body=body,
                spec=spec,
                plan_id=plan_id,
                allow_silent=allow_silent,
                model_choice=model_choice,
                now=now,
            )
        )

    def activate(
        self,
        *,
        caller: ScheduleCaller,
        plan_id: str,
        version: int | None = None,
        now: float | None = None,
    ) -> ScheduleRecord:
        return self._record(
            self._repository.activate_schedule(
                caller=caller,
                plan_id=plan_id,
                version=version,
                now=now,
            )
        )

    def list(
        self,
        *,
        caller: ScheduleCaller,
        include_inactive: bool = False,
    ) -> list[ScheduleRecord]:
        return [
            self._record(row)
            for row in self._repository.list_schedules(
                caller=caller,
                include_inactive=include_inactive,
            )
        ]

    def change_state(
        self,
        *,
        caller: ScheduleCaller,
        plan_id: str,
        action: str,
        now: float | None = None,
    ) -> ScheduleRecord:
        return self._record(
            self._repository.change_schedule_state(
                caller=caller,
                plan_id=plan_id,
                action=action,
                now=now,
            )
        )

    async def start(self) -> None:
        if self._loop_task is not None:
            return
        self._loop_task = asyncio.create_task(
            self._loop(), name="scheduled-taskbook-wakeup"
        )

    async def _repository_io(self, method, *args, **kwargs):
        """Keep SQLite busy waits off the shared IM loop; drain on cancel.

        Cancelling to_thread cannot stop the native transaction. Do not let
        stop/reconfigure return while that transaction can still mutate state.
        """
        work = asyncio.create_task(asyncio.to_thread(method, *args, **kwargs))
        try:
            return await asyncio.shield(work)
        except asyncio.CancelledError:
            while not work.done():
                try:
                    await asyncio.shield(work)
                except asyncio.CancelledError:
                    continue
                except Exception:
                    break
            if not work.cancelled():
                work.exception()
            raise

    async def stop(self) -> None:
        if self._loop_task is None:
            return
        self._loop_task.cancel()
        try:
            await self._loop_task
        except asyncio.CancelledError:
            pass
        self._loop_task = None

    async def _dispatch(self, wakeup: DueWakeup) -> DispatchResult:
        result = await self._dispatcher.dispatch(wakeup)
        if result.status != "denied":
            return result
        error = dict(
            result.error
            or {
                "error_kind": "ScheduledDispatchDenied",
                "error": "the scheduled execution target is unavailable",
            }
        )
        if (await self._repository_io(self._repository.pause_schedule_for_run, wakeup.run_id, error=error)
                and not hasattr(self._repository,'pending_schedule_notices')):
            await self._notices.send(
                ScheduleNotice(
                    kind="permission_paused",
                    run_id=wakeup.run_id,
                    title=wakeup.title,
                    target=wakeup.target,
                )
            )
        return result

    async def _dispatch_queued(
        self,
        *,
        exclude_run_ids: frozenset[str] = frozenset(),
    ) -> dict:
        outcomes={}
        for wakeup in await self._repository_io(self._repository.queued_scheduled_wakeups):
            if wakeup.run_id in exclude_run_ids:
                continue
            outcomes[wakeup.run_id]=await self._dispatch_status(wakeup)
        return outcomes

    async def _dispatch_status(self,wakeup):
        try:
            return (await self._dispatch(wakeup)).status
        except Exception as exc:
            # A queued run is already durable; defer just that run and keep
            # admitting other due plans and handing off their notices.
            self._repository.event('schedule.dispatch_deferred',{'run_id':wakeup.run_id,
                'error_kind':type(exc).__name__,'error':str(exc)})
            return 'deferred'

    async def _reconcile_runs(self, *, now: float | None = None) -> None:
        notices: list[ScheduleNotice] = []
        await self._repository_io(self._repository.reconcile_scheduled_run_tasks,
            now=now, restart_notices=notices,
        )
        if not hasattr(self._repository,'pending_schedule_notices'):
            for notice in notices:
                await self._notices.send(notice)

    async def _drain_notices(self):
        if not hasattr(self._repository,'pending_schedule_notices'):
            return
        for key,notice in await self._repository_io(self._repository.pending_schedule_notices):
            try:
                await self._notices.send(notice)
                await self._repository_io(self._repository.accept_schedule_notice,key)
            except Exception as exc:
                self._repository.event('schedule.notice_deferred',{'run_id':notice.run_id,
                    'kind':notice.kind,'error_kind':type(exc).__name__})

    async def tick(self, *, now: float | None = None) -> dict:
        with self._work_scope() as admitted:
            if admitted:
                return await self._tick(now=now)
        return {}

    async def _tick(self, *, now: float | None = None) -> dict:
        await self._reconcile_runs(now=now)
        claimed_run_ids: set[str] = set()
        outcomes={}
        for wakeup in await self._repository_io(self._repository.claim_due_wakeups, now=now):
            if wakeup.action == "skip":
                if not hasattr(self._repository,'pending_schedule_notices'):
                    await self._notices.send(
                        ScheduleNotice(
                            kind="overlap_skipped",
                            run_id=wakeup.run_id,
                            title=wakeup.title,
                            target=wakeup.target,
                        )
                    )
                outcomes[wakeup.run_id]='overlap_skipped'
                continue
            outcomes[wakeup.run_id]=await self._dispatch_status(wakeup)
            claimed_run_ids.add(wakeup.run_id)
        outcomes.update(await self._dispatch_queued(exclude_run_ids=frozenset(claimed_run_ids)))
        await self._drain_notices()
        return outcomes

    async def _loop(self) -> None:
        recover = True

        async def tick():
            nonlocal recover
            if recover:
                with self._work_scope() as admitted:
                    if admitted:
                        await self._reconcile_runs()
                        await self._dispatch_queued()
                recover = False
            await self.tick()

        def failed(exc):
            self._repository.event(
                "schedule.loop_failed",
                {"error_kind": type(exc).__name__, "error": str(exc)},
            )

        await run_clock(tick, interval=self._poll_interval_seconds, failed=failed)
