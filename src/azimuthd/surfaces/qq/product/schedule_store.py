"""Scheduling transactions extracted from the original repository.

Read views resolve source/history; all writes explicitly address source-qualified
Core entities. Calendar, configured management scope, and overlap semantics are
preserved. Historical agent values are import provenance only, never ownership
or routing criteria.
"""
from __future__ import annotations
from collections.abc import Mapping
from dataclasses import asdict
import secrets
import sqlite3
import time
import json
from typing import Any
from azimuthd.core.policy.models.model_selection import SUPPORTED_HARNESSES
from azimuthd.core.events.scheduling.models import model_choice_from_record
from azimuthd.core.events.scheduling import DueWakeup, NoticeTarget, ScheduleNotice, ScheduleSpec, UNSET_MODEL_CHOICE, latest_occurrence, next_occurrence, schedule_from_row

from azimuthd.surfaces.qq.product.plan_authority import PlanCaller, bound_task, capture, version_grant
from azimuthd.core.storage import turn_grants

def _json(value):return json.dumps(value,ensure_ascii=False,separators=(',',':'))


def _normalize_model_choice_json(value: Any) -> str | None:
    if value is None:
        return None
    if not isinstance(value, Mapping):
        raise ValueError("model_choice must be a mapping or None")
    choice = {k: v for k, v in dict(value).items() if k != "display_name" and v is not None}
    backend = choice.get("backend")
    model = choice.get("model")
    if backend not in SUPPORTED_HARNESSES or not isinstance(model, str) or not model.strip():
        raise ValueError("model_choice requires a supported backend and non-empty model")
    return _json(choice)


class ScheduleStore:
    def persist_schedule_notice(self, db, notice):
        from azimuthd.core.custody.inbox.archive_custody import connection_write_projection
        key=notice.run_id+':'+notice.kind
        connection_write_projection(db, self.origin, 'qq-schedule-notice', key, _json(asdict(notice)))

    def pending_schedule_notices(self):
        from azimuthd.core.custody.inbox.archive_custody import connection_projection_rows
        with self._schedule_connect((), readonly=True) as db:
            rows=connection_projection_rows(db, self.origin, 'qq-schedule-notice', ordered=True)
        result=[]
        for key,data in rows:
            value=json.loads(data)
            value['target']=NoticeTarget(**value['target'])
            result.append((key,ScheduleNotice(**value)))
        return result

    def accept_schedule_notice(self,key):
        from azimuthd.core.custody.inbox.archive_custody import connection_remove_projection
        with self.transaction() as db:
            connection_remove_projection(db, self.origin, 'qq-schedule-notice', key)
    def _owned_schedule(
        self,
        connection: sqlite3.Connection,
        caller: PlanCaller,
        plan_id: str,
    ) -> sqlite3.Row:
        caller.require_current()
        plan = connection.execute(
            "SELECT * FROM scheduled_tasks WHERE plan_id=?", (plan_id,)
        ).fetchone()
        if plan is None:
            raise ValueError("unknown scheduled task")
        if not caller.includes(str(plan["group_id"]), str(plan["creator_id"])):
            raise PermissionError(
                "scheduled task belongs to another creator or scope"
            )
        if (caller.expected_versions is not None
                and (plan['active_version'], plan['draft_version']) != caller.expected_versions):
            raise PermissionError('schedule_continuation_version_changed')
        self._require_covered(connection, caller, plan)
        return plan

    def _require_covered(self, db, caller, plan):
        for version in (plan['active_version'], plan['draft_version']):
            if version is None:
                continue
            book = self.lookup(db, 'scheduled_taskbooks', {'plan_id': plan['plan_id'], 'version': version})
            if not book or not caller.grant.covers(version_grant(
                    caller.core, db, caller.session, self.origin, plan, book)):
                raise PermissionError('schedule_authority_below_bound_version')

    def continuation_caller(self, plan_id, *, group, actor, source_ref):
        """Resume an explicitly configured host-side series, never a caller's plan ID.

        The installed series names an exact plan and its creator. It can only
        copy the authority of an already admitted version, not sign its own
        ambient scheduler identity into a new execution grant.
        """
        from types import SimpleNamespace
        core = SimpleNamespace(path=self.path)
        with self._schedule_connect(readonly=True) as db:
            row = self._schedule_row(db, plan_id)
            if not row or row['group_id'] != group or row['creator_id'] != actor:
                raise PermissionError('schedule_continuation_binding_mismatch')
            task = bound_task(db, self.origin, plan_id, row['version'])
            cap = turn_grants.ceiling(core, task, db=db) if task else None
            if not cap or cap.prompt_profile.actor != f'qq:{actor}':
                raise PermissionError('schedule_continuation_grant_missing')
        return PlanCaller(task_id=task.task_id, scope_id=group, principal_id=actor,
                          source_ref=source_ref, grant=cap, core=core, session=None,
                          expected_versions=(row['active_version'], row['draft_version']))

    def create_schedule_draft(
        self,
        *,
        caller: PlanCaller,
        title: str,
        body: str,
        spec: ScheduleSpec,
        plan_id: str | None = None,
        allow_silent: bool = False,
        model_choice: Mapping[str, Any] | None | Any = UNSET_MODEL_CHOICE,
        now: float | None = None,
    ) -> dict[str, Any]:
        caller.require()
        if (model_choice is not UNSET_MODEL_CHOICE
                and not caller.grant.allows('control.model', caller.field)):
            raise PermissionError('schedule_model_change_denied')
        timestamp = time.time() if now is None else float(now)
        normalized_title = str(title or "").strip()
        normalized_body = str(body or "").strip()
        if not normalized_title:
            raise ValueError("title is required")
        if not normalized_body:
            raise ValueError("taskbook is required")
        explicit_choice_json = (
            None if model_choice is UNSET_MODEL_CHOICE else _normalize_model_choice_json(model_choice)
        )
        with self._connect() as connection:
            connection.execute("BEGIN IMMEDIATE")
            if plan_id:
                plan = self._owned_schedule(connection, caller, plan_id)
                if str(plan["state"]) == "cancelled":
                    raise ValueError("cancelled scheduled tasks cannot be edited")
                self.seed(connection, "scheduled_tasks", {"plan_id": plan_id})
                prior_version = plan["active_version"] or plan["draft_version"]
                prior_choice_json = None
                if prior_version is not None:
                    prior_tb = connection.execute(
                        "SELECT * FROM scheduled_taskbooks WHERE plan_id=? AND version=?",
                        (plan_id, int(prior_version)),
                    ).fetchone()
                    if prior_tb is not None:
                        prior_choice_json = dict(prior_tb).get("model_choice_json")
                effective_choice_json = (
                    prior_choice_json if model_choice is UNSET_MODEL_CHOICE else explicit_choice_json
                )
                version_row = connection.execute(
                    """SELECT COALESCE(MAX(version),0)+1 AS version
                       FROM scheduled_taskbooks WHERE plan_id=?""",
                    (plan_id,),
                ).fetchone()
                version = int(version_row["version"])
                connection.execute(
                    """UPDATE main.qq_scheduled_taskbooks SET status='discarded'
                        WHERE origin_source=qq_origin() AND (plan_id=? AND status='draft')""",
                    (plan_id,),
                )
                connection.execute(
                    """UPDATE main.qq_scheduled_tasks SET draft_version=?,updated_at=?
                        WHERE origin_source=qq_origin() AND (plan_id=?)""",
                    (version, timestamp, plan_id),
                )
            else:
                caller.require_current()
                effective_choice_json = explicit_choice_json
                plan_id = f"qq-plan-{secrets.token_hex(8)}"
                version = 1
                connection.execute(
                    """INSERT INTO main.qq_scheduled_tasks(origin_source,
                           plan_id,group_id,creator_id,agent,state,active_version,
                           draft_version,next_due_at,created_at,updated_at
                       ) VALUES(qq_origin(),?,?,?,?, 'draft',NULL,?,NULL,?,?)""",
                    (
                        plan_id,
                        caller.scope_id,
                        caller.principal_id,
                        "",  # Legacy column, not an execution backend binding.
                        version,
                        timestamp,
                        timestamp,
                    ),
                )
            capture(caller.core, connection, self.origin, plan_id, version,
                    caller.field, caller.grant, caller.source_ref)
            connection.execute(
                """INSERT INTO main.qq_scheduled_taskbooks(origin_source,
                       plan_id,version,title,body,schedule_kind,timezone,once_at,
                       local_time,weekday,status,source_task_id,source_message_id,
                       created_at,execution_model,model_choice_json
                   ) VALUES(qq_origin(),?,?,?,?,?,?,?,?,?,'draft',?,?,?,?,?)""",
                (
                    plan_id,
                    version,
                    normalized_title,
                    normalized_body,
                    spec.kind,
                    spec.timezone,
                    spec.once_at,
                    spec.local_time,
                    spec.weekday,
                    caller.task_id,
                    caller.source_ref,
                    timestamp,
                    "ordinary_silent" if allow_silent else "ordinary_visible",
                    effective_choice_json,
                ),
            )
            row = self._schedule_row(connection, plan_id, version=version, include_plan_timestamps=False)
            connection.commit()
        assert row is not None
        return dict(row)


    @staticmethod
    def _next_due_for_version(
        connection: sqlite3.Connection,
        plan_id: str,
        version: int,
        *,
        after: float,
        draft_only: bool = False,
        past_error: str,
    ) -> float:
        sql = "SELECT * FROM scheduled_taskbooks WHERE plan_id=? AND version=?"
        if draft_only:
            sql += " AND status='draft'"
        taskbook = connection.execute(sql, (plan_id, int(version))).fetchone()
        if taskbook is None:
            raise ValueError("scheduled task draft is unavailable")
        due = next_occurrence(schedule_from_row(dict(taskbook)), after=after)
        if due is None:
            raise ValueError(past_error)
        return due


    def activate_schedule(
        self,
        *,
        caller: PlanCaller,
        plan_id: str,
        version: int | None = None,
        now: float | None = None,
    ) -> dict[str, Any]:
        timestamp = time.time() if now is None else float(now)
        with self._connect() as connection:
            connection.execute("BEGIN IMMEDIATE")
            plan = self._owned_schedule(connection, caller, plan_id)
            draft_version = int(plan["draft_version"] or 0)
            requested_version = int(version or draft_version)
            if requested_version <= 0 or requested_version != draft_version:
                raise ValueError("the requested version is not the current draft")
            due = self._next_due_for_version(
                connection,
                plan_id,
                requested_version,
                after=timestamp,
                draft_only=True,
                past_error="the confirmed one-time schedule is already in the past",
            )
            if bound_task(connection, self.origin, plan_id, requested_version) is None:
                book = self.lookup(connection, 'scheduled_taskbooks', {
                    'plan_id': plan_id, 'version': requested_version})
                cap = version_grant(caller.core, connection, caller.session, self.origin, plan, book)
                capture(caller.core, connection, self.origin, plan_id, requested_version,
                        caller.field, cap, book['source_message_id'])
            active_version = plan["active_version"]
            if active_version is not None:
                connection.execute(
                    """UPDATE main.qq_scheduled_taskbooks SET status='superseded'
                        WHERE origin_source=qq_origin() AND (plan_id=? AND version=? AND status='confirmed')""",
                    (plan_id, int(active_version)),
                )
            connection.execute(
                """UPDATE main.qq_scheduled_taskbooks
                   SET status='confirmed',confirmed_task_id=?,confirmed_message_id=?,
                       confirmed_at=? WHERE origin_source=qq_origin() AND (plan_id=? AND version=?)""",
                (
                    caller.task_id,
                    caller.source_ref,
                    timestamp,
                    plan_id,
                    requested_version,
                ),
            )
            connection.execute(
                """UPDATE main.qq_scheduled_tasks SET state='active',active_version=?,
                       draft_version=NULL,next_due_at=?,updated_at=?  WHERE origin_source=qq_origin() AND (plan_id=?)""",
                (requested_version, due, timestamp, plan_id),
            )
            row = self._schedule_row(
                connection, plan_id, version=requested_version, include_plan_timestamps=False
            )
            connection.commit()
        assert row is not None
        return dict(row)


    @staticmethod
    def _schedule_row(
        connection: sqlite3.Connection,
        plan_id: str,
        *,
        version: int | None = None,
        include_plan_timestamps: bool = True,
    ) -> sqlite3.Row | None:
        extra = ", p.created_at AS plan_created_at, p.updated_at" if include_plan_timestamps else ""
        if version is None:
            return connection.execute(
                f"""SELECT p.plan_id,p.group_id,p.creator_id,p.state,
                           p.active_version,p.draft_version,p.next_due_at{extra},b.*
                    FROM scheduled_tasks AS p
                    JOIN scheduled_taskbooks AS b
                      ON b.plan_id=p.plan_id
                     AND b.version=COALESCE(p.active_version,p.draft_version)
                    WHERE p.plan_id=?""",
                (plan_id,),
            ).fetchone()
        return connection.execute(
            f"""SELECT p.plan_id,p.group_id,p.creator_id,p.state,
                       p.active_version,p.draft_version,p.next_due_at{extra},b.*
                FROM scheduled_tasks AS p
                JOIN scheduled_taskbooks AS b
                  ON b.plan_id=p.plan_id AND b.version=?
                WHERE p.plan_id=?""",
            (int(version), plan_id),
        ).fetchone()


    def get_schedule(self, plan_id: str) -> dict[str, Any] | None:
        with self._connect() as connection:
            row = self._schedule_row(connection, str(plan_id or "").strip())
        return dict(row) if row is not None else None


    def list_schedules(
        self,
        *,
        caller: PlanCaller,
        include_inactive: bool = False,
    ) -> list[dict[str, Any]]:
        caller.require_current()
        with self._schedule_connect(readonly=True) as connection:
            connection.execute('SAVEPOINT visible_schedules')
            try:
                sql = """SELECT * FROM scheduled_tasks WHERE group_id=?"""
                values = [caller.scope_id]
                if caller.management_scope == 'creator':
                    sql += " AND creator_id=?"
                    values.append(caller.principal_id)
                if not include_inactive:
                    sql += " AND state NOT IN ('cancelled','completed')"
                sql += " ORDER BY updated_at DESC,plan_id"
                records = []
                for plan in connection.execute(sql, values):
                    try:
                        self._require_covered(connection, caller, plan)
                    except PermissionError:
                        continue
                    row = self._schedule_row(connection, plan['plan_id'])
                    if row is not None:
                        records.append(dict(row))
                return records
            finally:
                connection.execute('RELEASE visible_schedules')


    def change_schedule_state(
        self,
        *,
        caller: PlanCaller,
        plan_id: str,
        action: str,
        now: float | None = None,
    ) -> dict[str, Any]:
        timestamp = time.time() if now is None else float(now)
        normalized_action = str(action or "").strip().lower()
        if normalized_action not in {"pause", "resume", "cancel"}:
            raise ValueError("action must be pause, resume, or cancel")
        with self._connect() as connection:
            connection.execute("BEGIN IMMEDIATE")
            plan = self._owned_schedule(connection, caller, plan_id)
            state = str(plan["state"])
            if normalized_action == "pause":
                if state != "active":
                    raise ValueError("only an active scheduled task can be paused")
                new_state = "paused"
                next_due = plan["next_due_at"]
            elif normalized_action == "resume":
                if state != "paused":
                    raise ValueError("only a paused scheduled task can be resumed")
                active_version = plan["active_version"]
                if active_version is None:
                    raise ValueError("scheduled task has no confirmed version")
                next_due = self._next_due_for_version(
                    connection,
                    plan_id,
                    int(active_version),
                    after=timestamp,
                    past_error="the one-time scheduled task is already past",
                )
                new_state = "active"
            else:
                if state == "cancelled":
                    raise ValueError("scheduled task is already cancelled")
                new_state = "cancelled"
                next_due = None
                connection.execute(
                    """UPDATE main.qq_scheduled_taskbooks SET status='cancelled'
                        WHERE origin_source=qq_origin() AND (plan_id=? AND status='draft')""",
                    (plan_id,),
                )
            connection.execute(
                """UPDATE main.qq_scheduled_tasks SET state=?,next_due_at=?,updated_at=?
                    WHERE origin_source=qq_origin() AND (plan_id=?)""",
                (new_state, next_due, timestamp, plan_id),
            )
            version = plan["active_version"] or plan["draft_version"]
            row = self._schedule_row(
                connection, plan_id, version=int(version), include_plan_timestamps=False
            )
            connection.commit()
        assert row is not None
        return dict(row)


    def claim_due_wakeups(
        self,
        *,
        now: float | None = None,
    ) -> list[DueWakeup]:
        timestamp = time.time() if now is None else float(now)
        decisions: list[DueWakeup] = []
        due_plans = """SELECT p.*,b.* FROM scheduled_tasks AS p
                   JOIN scheduled_taskbooks AS b
                     ON b.plan_id=p.plan_id AND b.version=p.active_version
                   WHERE p.state='active' AND p.next_due_at IS NOT NULL
                     AND p.next_due_at<=?"""
        if not self.admission_open():
            return []
        with self._schedule_connect(('scheduled_tasks','scheduled_taskbooks'), readonly=True) as reader:
            if not reader.execute(
                "SELECT 1 FROM (" + due_plans + ") LIMIT 1", (timestamp,)
            ).fetchone():
                return []
        with self._schedule_connect() as connection:
            connection.execute("BEGIN IMMEDIATE")
            if not self.admission_open():
                return []
            plans = connection.execute(
                due_plans + " ORDER BY p.next_due_at,p.plan_id",
                (timestamp,),
            ).fetchall()
            for raw in plans:
                row = dict(raw)
                spec = schedule_from_row(row)
                scheduled_for = latest_occurrence(spec, at_or_before=timestamp)
                if scheduled_for is None:
                    continue
                first_due = float(row["next_due_at"])
                if scheduled_for < first_due:
                    scheduled_for = first_due
                run_id = f"{row['plan_id']}-run-{int(scheduled_for)}"
                existing = connection.execute(
                    """SELECT run_id FROM scheduled_runs
                       WHERE plan_id=? AND scheduled_for=?""",
                    (row["plan_id"], scheduled_for),
                ).fetchone()
                following = next_occurrence(spec, after=timestamp)
                next_state = "completed" if following is None else "active"
                if existing is not None:
                    connection.execute(
                        """UPDATE main.qq_scheduled_tasks SET state=?,next_due_at=?,updated_at=?
                            WHERE origin_source=qq_origin() AND (plan_id=?)""",
                        (next_state, following, timestamp, row["plan_id"]),
                    )
                    continue
                overlap = connection.execute(
                    """SELECT run_id FROM scheduled_runs
                       WHERE plan_id=? AND state IN ('queued','running') LIMIT 1""",
                    (row["plan_id"],),
                ).fetchone()
                if overlap is not None:
                    connection.execute(
                        """INSERT INTO main.qq_scheduled_runs(origin_source,
                               run_id,plan_id,taskbook_version,scheduled_for,state,
                               outcome,error_json,created_at,completed_at
                           ) VALUES(qq_origin(),?,?,?,?, 'skipped','overlap',?,?,?)""",
                        (
                            run_id,
                            row["plan_id"],
                            int(row["active_version"]),
                            scheduled_for,
                            _json({"reason": "prior_run_still_active"}),
                            timestamp,
                            timestamp,
                        ),
                    )
                    execution_task_id = None
                    action = "skip"
                    self.persist_schedule_notice(connection,ScheduleNotice(
                        kind='overlap_skipped',run_id=run_id,title=row['title'],
                        target=NoticeTarget(str(row['group_id']),str(row['creator_id']),str(row['confirmed_message_id'])),
                    ))
                else:
                    execution_task_id = None
                    connection.execute(
                        """INSERT INTO main.qq_scheduled_runs(origin_source,
                               run_id,plan_id,taskbook_version,scheduled_for,state,
                               execution_task_id,created_at,queued_at
                           ) VALUES(qq_origin(),?,?,?,?, 'queued',?,?,?)""",
                        (
                            run_id,
                            row["plan_id"],
                            int(row["active_version"]),
                            scheduled_for,
                            execution_task_id,
                            timestamp,
                            timestamp,
                        ),
                    )
                    action = "run"
                connection.execute(
                    """UPDATE main.qq_scheduled_tasks SET state=?,next_due_at=?,updated_at=?
                        WHERE origin_source=qq_origin() AND (plan_id=?)""",
                    (next_state, following, timestamp, row["plan_id"]),
                )
                decisions.append(
                    DueWakeup(
                        action=action,
                        run_id=run_id,
                        plan_id=str(row["plan_id"]),
                        execution_task_id=execution_task_id,
                        title=str(row["title"]),
                        body=str(row["body"]),
                        scheduled_for=scheduled_for,
                        target=NoticeTarget(
                            scope_id=str(row["group_id"]),
                            principal_id=str(row["creator_id"]),
                            source_ref=str(row["confirmed_message_id"]),
                        ),
                        execution_model=str(row["execution_model"]),
                        model_choice=model_choice_from_record(row),
                    )
                )
            connection.commit()
        return decisions


    def queued_scheduled_wakeups(self) -> list[DueWakeup]:
        with self._schedule_connect(readonly=True) as connection:
            rows = connection.execute(
                """SELECT r.*,p.group_id,p.creator_id,
                          b.title,b.body,b.confirmed_message_id,b.execution_model,b.model_choice_json
                   FROM scheduled_runs AS r
                   JOIN scheduled_tasks AS p ON p.plan_id=r.plan_id
                   JOIN scheduled_taskbooks AS b ON b.plan_id=r.plan_id
                     AND b.version=r.taskbook_version
                   WHERE r.state='queued'
                   ORDER BY r.queued_at,r.run_id"""
            ).fetchall()
        return [
            DueWakeup(
                action="run",
                run_id=str(row["run_id"]),
                plan_id=str(row["plan_id"]),
                execution_task_id=(
                    str(row["execution_task_id"])
                    if row["execution_task_id"] is not None else None
                ),
                title=str(row["title"]),
                body=str(row["body"]),
                scheduled_for=float(row["scheduled_for"]),
                target=NoticeTarget(
                    scope_id=str(row["group_id"]),
                    principal_id=str(row["creator_id"]),
                    source_ref=str(row["confirmed_message_id"]),
                ),
                execution_model=str(row["execution_model"]),
                model_choice=model_choice_from_record(dict(row)),
            )
            for row in rows
        ]


    def reconcile_scheduled_run_tasks(
        self, *, now: float | None = None,
        restart_notices: list[ScheduleNotice] | None = None,
    ) -> int:
        timestamp = time.time() if now is None else float(now)
        changed = 0
        notices: list[ScheduleNotice] = []
        # Most source ticks have nothing linked. Avoid building or expanding
        # the historical task/delivery view until a run can actually change.
        with self._schedule_connect(('scheduled_runs',), readonly=True) as db:
            if not db.execute("SELECT 1 FROM scheduled_runs WHERE state IN ('queued','running') "
                              "AND execution_task_id IS NOT NULL LIMIT 1").fetchone():
                return 0
        transitions = """SELECT r.run_id,t.state,t.final_text,t.final_message_id,t.error_json,
                          b.execution_model,b.title,b.confirmed_message_id,
                          p.group_id,p.creator_id
                   FROM scheduled_runs AS r
                   JOIN tasks AS t ON t.task_id=r.execution_task_id
                   JOIN scheduled_tasks AS p ON p.plan_id=r.plan_id
                   JOIN scheduled_taskbooks AS b ON b.plan_id=r.plan_id
                     AND b.version=r.taskbook_version
                   WHERE r.state IN ('queued','running')
                   AND (t.state IN ('completed','failed','interrupted','unknown')
                        OR (r.state='queued' AND t.state='running'))"""
        with self._connect() as connection:
            if not connection.execute("SELECT 1 FROM (" + transitions + ") LIMIT 1").fetchone():
                return 0
            connection.execute("BEGIN IMMEDIATE")
            rows = connection.execute(transitions).fetchall()
            for row in rows:
                task_state = str(row["state"])
                if task_state == "running":
                    cursor = connection.execute(
                        """UPDATE main.qq_scheduled_runs SET state='running',started_at=?
                            WHERE origin_source=qq_origin() AND (run_id=? AND state='queued')""",
                        (timestamp, str(row["run_id"])),
                    )
                elif task_state == "completed":
                    silent = not str(row["final_text"] or "").strip()
                    visible_missing = (
                        silent and str(row["execution_model"]) == "ordinary_visible"
                    )
                    cursor = connection.execute(
                        """UPDATE main.qq_scheduled_runs SET state=?,outcome=?,
                               final_message_id=?,completed_at=?
                            WHERE origin_source=qq_origin() AND (run_id=? AND state IN ('queued','running'))""",
                        (
                            "unknown" if visible_missing else (
                                "silent" if silent else "completed"
                            ),
                            "unknown" if visible_missing else (
                                "silent" if silent else "delivered"
                            ),
                            row["final_message_id"], timestamp, str(row["run_id"]),
                        ),
                    )
                elif task_state in {"failed", "interrupted"}:
                    cursor = connection.execute(
                        """UPDATE main.qq_scheduled_runs SET state='failed',outcome='failed',
                               error_json=?,completed_at=?  WHERE origin_source=qq_origin() AND (run_id=?
                               AND state IN ('queued','running'))""",
                        (row["error_json"], timestamp, str(row["run_id"])),
                    )
                elif task_state == "unknown":
                    cursor = connection.execute(
                        """UPDATE main.qq_scheduled_runs SET state='unknown',outcome='unknown',
                               completed_at=?  WHERE origin_source=qq_origin() AND (run_id=?
                               AND state IN ('queued','running'))""",
                        (timestamp, str(row["run_id"])),
                    )
                else:
                    continue
                changed += cursor.rowcount
                notice_kind = None
                if task_state in {"failed", "interrupted"}:
                    notice_kind = "execution_failed"
                elif (
                    task_state == "unknown"
                    and json.loads(row["error_json"] or "{}").get("error_kind")
                    == "DispatchOutcomeUnknown"
                ):
                    notice_kind = "restart_failure"
                if cursor.rowcount and notice_kind is not None:
                    notice=ScheduleNotice(
                        kind=notice_kind,
                        run_id=str(row["run_id"]),
                        title=str(row["title"]),
                        target=NoticeTarget(
                            scope_id=str(row["group_id"]),
                            principal_id=str(row["creator_id"]),
                            source_ref=str(row["confirmed_message_id"]),
                        ),
                    )
                    notices.append(notice)
                    self.persist_schedule_notice(connection,notice)
            connection.commit()
        # Publish only committed transitions. Terminal runs are excluded on
        # subsequent reconciliation, including after another restart.
        if restart_notices is not None:
            restart_notices.extend(notices)
        return changed
