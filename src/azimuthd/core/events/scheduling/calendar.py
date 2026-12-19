from __future__ import annotations

from datetime import date, datetime, time as clock_time, timedelta, timezone
from typing import Any
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

from azimuthd.core.events.scheduling.models import ScheduleSpec


def _parse_local_time(value: str) -> clock_time:
    raw = str(value or "").strip()
    try:
        parsed = datetime.strptime(raw, "%H:%M").time()
    except ValueError as exc:
        raise ValueError("local_time must use 24-hour HH:MM format") from exc
    return parsed.replace(second=0, microsecond=0)


def _parse_once_at(value: str, zone: ZoneInfo) -> float:
    raw = str(value or "").strip()
    if not raw:
        raise ValueError("once schedules require run_at")
    if raw.endswith("Z"):
        raw = raw[:-1] + "+00:00"
    try:
        parsed = datetime.fromisoformat(raw)
    except ValueError as exc:
        raise ValueError("run_at must be an ISO-8601 date and time") from exc
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=zone)
    return parsed.timestamp()


def normalize_schedule(
    *,
    kind: str,
    timezone_name: str,
    default_timezone: str = "Asia/Shanghai",
    run_at: str = "",
    local_time: str = "",
    weekday: int | None = None,
) -> ScheduleSpec:
    normalized_kind = str(kind or "").strip().lower()
    if normalized_kind not in {"once", "daily", "weekly"}:
        raise ValueError("schedule_kind must be once, daily, or weekly")
    normalized_timezone = str(timezone_name or default_timezone).strip()
    try:
        zone = ZoneInfo(normalized_timezone)
    except ZoneInfoNotFoundError as exc:
        raise ValueError("timezone must be a valid IANA timezone") from exc
    if normalized_kind == "once":
        if local_time or weekday is not None:
            raise ValueError("once schedules accept run_at only")
        return ScheduleSpec(
            kind="once",
            timezone=normalized_timezone,
            once_at=_parse_once_at(run_at, zone),
        )
    if run_at:
        raise ValueError("daily and weekly schedules use local_time instead of run_at")
    parsed_time = _parse_local_time(local_time)
    normalized_time = parsed_time.strftime("%H:%M")
    if normalized_kind == "daily":
        if weekday is not None:
            raise ValueError("daily schedules do not accept weekday")
        return ScheduleSpec(
            kind="daily",
            timezone=normalized_timezone,
            local_time=normalized_time,
        )
    if weekday is None or not 1 <= int(weekday) <= 7:
        raise ValueError("weekly schedules require weekday in 1..7, Monday=1")
    return ScheduleSpec(
        kind="weekly",
        timezone=normalized_timezone,
        local_time=normalized_time,
        weekday=int(weekday),
    )


def schedule_from_row(row: dict[str, Any]) -> ScheduleSpec:
    kind = str(row.get("schedule_kind") or "")
    if kind not in {"once", "daily", "weekly"}:
        raise ValueError("stored schedule kind is invalid")
    return ScheduleSpec(
        kind=kind,  # type: ignore[arg-type]
        timezone=str(row.get("timezone") or "Asia/Shanghai"),
        once_at=(float(row["once_at"]) if row.get("once_at") is not None else None),
        local_time=(
            str(row["local_time"]) if row.get("local_time") is not None else None
        ),
        weekday=(int(row["weekday"]) if row.get("weekday") is not None else None),
    )


def _candidate(local_date: date, spec: ScheduleSpec) -> datetime:
    if spec.local_time is None:
        raise ValueError("recurring schedule is missing local_time")
    requested = datetime.combine(
        local_date,
        _parse_local_time(spec.local_time),
        tzinfo=spec.zone,
    )
    # zoneinfo permits a nonexistent wall time during a DST jump. Round-trip it
    # through UTC so that such a slot deterministically becomes the first real
    # local instant after the gap. Ambiguous times use fold=0.
    return requested.astimezone(timezone.utc).astimezone(spec.zone)


def next_occurrence(spec: ScheduleSpec, *, after: float) -> float | None:
    if spec.kind == "once":
        if spec.once_at is None:
            raise ValueError("once schedule is missing once_at")
        return spec.once_at if spec.once_at > after else None
    local_after = datetime.fromtimestamp(after, spec.zone)
    for offset in range(0, 9):
        candidate_date = local_after.date() + timedelta(days=offset)
        if spec.kind == "weekly" and candidate_date.isoweekday() != spec.weekday:
            continue
        candidate = _candidate(candidate_date, spec)
        if candidate.timestamp() > after:
            return candidate.timestamp()
    raise RuntimeError("failed to calculate the next recurring occurrence")


def latest_occurrence(spec: ScheduleSpec, *, at_or_before: float) -> float | None:
    if spec.kind == "once":
        if spec.once_at is None:
            raise ValueError("once schedule is missing once_at")
        return spec.once_at if spec.once_at <= at_or_before else None
    local_now = datetime.fromtimestamp(at_or_before, spec.zone)
    for offset in range(0, 9):
        candidate_date = local_now.date() - timedelta(days=offset)
        if spec.kind == "weekly" and candidate_date.isoweekday() != spec.weekday:
            continue
        candidate = _candidate(candidate_date, spec)
        if candidate.timestamp() <= at_or_before:
            return candidate.timestamp()
    raise RuntimeError("failed to calculate the latest recurring occurrence")


def schedule_summary(spec: ScheduleSpec) -> str:
    if spec.kind == "once":
        assert spec.once_at is not None
        rendered = datetime.fromtimestamp(spec.once_at, spec.zone).isoformat(
            timespec="minutes"
        )
        return f"一次性：{rendered}（{spec.timezone}）"
    if spec.kind == "daily":
        return f"每天 {spec.local_time}（{spec.timezone}）"
    weekdays = ("周一", "周二", "周三", "周四", "周五", "周六", "周日")
    assert spec.weekday is not None
    return f"每{weekdays[spec.weekday - 1]} {spec.local_time}（{spec.timezone}）"
