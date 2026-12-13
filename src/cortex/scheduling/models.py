from __future__ import annotations

from dataclasses import dataclass
import json
from typing import Any, Literal, Mapping
from zoneinfo import ZoneInfo


ScheduleKind = Literal["once", "daily", "weekly"]
UNSET_MODEL_CHOICE: Any = object()


def model_choice_from_record(raw: Mapping[str, Any]) -> dict[str, Any] | None:
    encoded = raw.get("model_choice_json")
    if not encoded:
        return None
    value = json.loads(encoded) if isinstance(encoded, str) else dict(encoded)
    return dict(value) if isinstance(value, Mapping) else None


@dataclass(frozen=True)
class ScheduleSpec:
    kind: ScheduleKind
    timezone: str
    once_at: float | None = None
    local_time: str | None = None
    weekday: int | None = None

    @property
    def zone(self) -> ZoneInfo:
        return ZoneInfo(self.timezone)


@dataclass(frozen=True)
class ScheduleCaller:
    """Authenticated scheduling identity, independent of execution backend."""

    task_id: str
    scope_id: str
    principal_id: str
    source_ref: str
    management_scope: Literal["creator", "group"] = "creator"

    def includes(self, scope_id: str, creator_id: str) -> bool:
        """Resolve adapter-supplied management scope, without inventing identity."""
        return str(scope_id) == self.scope_id and (
            self.management_scope == "group" or str(creator_id) == self.principal_id
        )


@dataclass(frozen=True)
class NoticeTarget:
    """Logical destination; the adapter resolves its current execution route."""

    scope_id: str
    principal_id: str
    source_ref: str


@dataclass(frozen=True)
class DueWakeup:
    action: Literal["run", "skip"]
    run_id: str
    plan_id: str
    execution_task_id: str | None
    title: str
    body: str
    scheduled_for: float
    target: NoticeTarget
    execution_model: str = "ordinary_visible"
    model_choice: dict[str, Any] | None = None


@dataclass(frozen=True)
class ScheduleRecord:
    """Typed management result; wire adapters may render legacy field names."""

    plan_id: str
    scope_id: str
    principal_id: str
    state: str
    active_version: int | None
    draft_version: int | None
    next_due_at: float | None
    version: int
    title: str
    body: str
    spec: ScheduleSpec
    taskbook_status: str
    source_task_id: str
    source_ref: str
    confirmed_task_id: str | None
    confirmed_ref: str | None
    created_at: float
    confirmed_at: float | None
    updated_at: float | None
    summary: str
    execution_model: str = "ordinary_visible"
    model_choice: dict[str, Any] | None = None


@dataclass(frozen=True)
class ScheduledRun:
    run_id: str
    plan_id: str
    taskbook_version: int
    scheduled_for: float
    state: str
    execution_task_id: str | None
    outcome: str | None
    error: Any | None
    final_message_id: str | None
    created_at: float
    queued_at: float | None
    started_at: float | None
    completed_at: float | None
    plan_state: str
    title: str
    body: str
    spec: ScheduleSpec
    target: NoticeTarget
    execution_model: str = "ordinary_visible"
    model_choice: dict[str, Any] | None = None


@dataclass(frozen=True)
class ScheduleNotice:
    kind: Literal[
        "overlap_skipped",
        "restart_failure",
        "permission_paused",
        "execution_failed",
    ]
    run_id: str
    title: str
    target: NoticeTarget


@dataclass(frozen=True)
class DispatchResult:
    status: Literal["accepted", "deferred", "denied"]
    error: Mapping[str, Any] | None = None

    @classmethod
    def accepted(cls) -> "DispatchResult":
        return cls("accepted")

    @classmethod
    def deferred(cls) -> "DispatchResult":
        return cls("deferred")

    @classmethod
    def denied(cls, error: Mapping[str, Any]) -> "DispatchResult":
        return cls("denied", dict(error))
