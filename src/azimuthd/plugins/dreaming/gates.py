from datetime import datetime, timezone
from azimuthd.core.runtime.sessions.store_queries import task_in_progress


def day(now):
    return datetime.fromtimestamp(now, timezone.utc).date().isoformat()


class IdleQuotaGate:
    def check(self, job, delta, state, now, force=False):
        if not delta.has_changes:
            return "no_delta"
        if job.session_id:
            if task_in_progress(job.core_db or job.path, session_id=job.session_id):
                return "active_turn"
        elif job.target and job.core_db:
            if task_in_progress(job.core_db, target=job.target):
                return "active_turn"
        if not force:
            if (
                "last_start" in state
                and now - state["last_start"] < job.cooldown_seconds
            ):
                return "cooldown"
            today = state.get("runs", 0) if state.get("day") == day(now) else 0
            if job.max_runs_per_day is not None and today >= job.max_runs_per_day:
                return "daily_quota"
        return None
