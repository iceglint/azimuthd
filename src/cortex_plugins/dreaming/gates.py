from datetime import datetime, timezone
from .probes import readonly


def day(now):
    return datetime.fromtimestamp(now, timezone.utc).date().isoformat()


class IdleQuotaGate:
    def check(self, job, delta, state, now, force=False):
        if not delta.has_changes:
            return "no_delta"
        if job.session_id:
            with readonly(job.core_db or job.path) as db:
                if db.execute(
                    "SELECT 1 FROM turns WHERE session_id=? AND state='running'",
                    (job.session_id,),
                ).fetchone():
                    return "active_turn"
        elif job.target and job.core_db:
            with readonly(job.core_db) as db:
                if db.execute(
                    """SELECT 1 FROM turns t JOIN sessions s USING(session_id)
                    WHERE t.state='running' AND json_extract(s.data,'$.target.platform')=?
                    AND json_extract(s.data,'$.target.channel')=?
                    AND json_extract(s.data,'$.target.thread') IS ? LIMIT 1""",
                    tuple(job.target.get(k) for k in ("platform", "channel", "thread")),
                ).fetchone():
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
