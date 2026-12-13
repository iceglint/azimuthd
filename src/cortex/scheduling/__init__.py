"""Public scheduling subsystem contracts.

Consumers import from this package rather than from its implementation modules.
Calendar calculation, management commands, runtime wakeups, and completion
transitions can therefore evolve independently behind one stable boundary.
"""

from cortex.scheduling.calendar import latest_occurrence, next_occurrence, normalize_schedule, schedule_from_row, schedule_summary
from cortex.scheduling.models import DispatchResult, DueWakeup, NoticeTarget, ScheduleCaller, ScheduleKind, ScheduleNotice, ScheduleRecord, ScheduleSpec, ScheduledRun, UNSET_MODEL_CHOICE
from cortex.scheduling.service import NoticeSink, RunDispatcher, ScheduleCoordinator, ScheduleManagement, SchedulingService, SchedulerLifecycle

__all__ = [
    "DispatchResult",
    "DueWakeup",
    "NoticeSink",
    "NoticeTarget",
    "RunDispatcher",
    "ScheduleCaller",
    "ScheduleCoordinator",
    "ScheduleKind",
    "ScheduleManagement",
    "SchedulingService",
    "ScheduleNotice",
    "ScheduleRecord",
    "ScheduleSpec",
    "ScheduledRun",
    "SchedulerLifecycle",
    "UNSET_MODEL_CHOICE",
    "latest_occurrence",
    "next_occurrence",
    "normalize_schedule",
    "schedule_from_row",
    "schedule_summary",
]
