from contextlib import closing
import sqlite3
import subprocess
import time

from azimuthd.core.host.composition.event_sdk import local_event_client
from azimuthd.plugins.dreaming.digest import DigestPublisher
from azimuthd.plugins.dreaming.dispatcher import AdmissionUnknown, CallableRunner, CortexApiRunner, DryRunRunner, IsolatedPerRunDispatcher
from azimuthd.plugins.dreaming.gates import IdleQuotaGate, day
from azimuthd.plugins.dreaming.probes import Delta, PROBES
from azimuthd.plugins.dreaming.state import AtomicReportAndCursor


class DreamEngine:
    def __init__(self, config, state_dir, *, runner=None, events=None, clock=time.time):
        self.config = config
        self.jobs = {j.id: j for j in config.jobs}
        self.state = AtomicReportAndCursor(state_dir)
        self.runner, self.events, self.clock = runner, events, clock

    def list_jobs(self):
        return [j.model_dump(mode="json") for j in self.jobs.values()]

    def status(self, job_id=None):
        if job_id is None:
            return {key: self.status(key) for key in self.jobs}
        self.jobs[job_id]
        return self.state.read(job_id)

    def _probe(self, job, state, force=False):
        delta = PROBES[job.probe_kind].inspect(job, state.get("cursor", {}))
        reason = IdleQuotaGate().check(job, delta, state, self.clock(), force)
        return delta, reason

    def plan(self, job_id):
        state, job = self.status(job_id), self.jobs[job_id]
        if "pending" in state:
            return {
                "job_id": job_id,
                "reason": "pending",
                "run_id": state["pending"]["run_id"],
            }
        delta, reason = self._probe(job, state)
        return {
            "job_id": job_id,
            "reason": reason,
            "count": len(delta.items),
            "cursor": delta.cursor,
            "instruction": job.prompt,
        }

    def _notify(self, job_id, state):
        if "notice" not in state:
            return
        report = state["notice"]
        publisher = DigestPublisher()
        if self.events:
            publisher.publish(self.events, report)
        else:
            path = self.config.event_db or self.state.root / "events.sqlite3"
            with local_event_client(path, source="dreaming") as events:
                publisher.publish(events, report)
        del state["notice"]
        self.state.save(job_id, state)

    def run(self, job_id, *, dry_run=False, force=False):
        job = self.jobs[job_id]
        with self.state.lock(job_id):
            state = self.state.read(job_id)
            if not dry_run:
                self._notify(job_id, state)
            runner = self.runner or (CortexApiRunner(job, self.state.root) if job.api_url else None)
            if job.probe_kind == 'history_import':
                from azimuthd.core.runtime.sessions.store_queries import import_external_history
                runner = CallableRunner(lambda _: import_external_history(job.path,job.history_source,job.core_db))
            probe_error = None
            pending = state.get("pending")
            if pending:
                if dry_run:
                    return {"status": "pending", "run_id": pending["run_id"]}
                request, start = pending["request"], pending["start"]
                receipt = pending.get("receipt")
                reason = None
            else:
                start = self.clock()
                try:
                    delta, reason = self._probe(job, state, force)
                except (
                    OSError,
                    ValueError,
                    sqlite3.Error,
                    subprocess.SubprocessError,
                ) as exc:
                    if dry_run:
                        raise
                    probe_error = str(exc)
                    delta, reason = Delta(False, state.get("cursor", {}), []), None
                request = IsolatedPerRunDispatcher.request(job, delta)
                if dry_run:
                    return {**DryRunRunner()(request), "reason": reason}
                receipt = None
                if not reason and probe_error is None:
                    if runner is None or isinstance(runner, DryRunRunner):
                        raise ValueError(
                            "configure api_url or a callable runner, or use --dry-run"
                        )
                    state["runs"] = 1 + (
                        state.get("runs", 0) if state.get("day") == day(start) else 0
                    )
                    state.update(
                        day=day(start),
                        last_start=start,
                        pending={
                            "run_id": request["run_id"],
                            "request": request,
                            "dispatch_format": "file",
                            "start": start,
                        },
                    )
                    self.state.save(job_id, state)
            if probe_error is not None:
                result = {"status": "failed", "error": probe_error}
            elif reason:
                result = {"status": "skipped"}
            elif receipt:
                result = runner.settle(receipt)
            elif pending and not isinstance(runner, CortexApiRunner):
                result = {
                    "status": "failed",
                    "error": "local runner interrupted before acknowledgment",
                }
            else:
                try:
                    result = (runner(request, legacy=bool(pending and not pending.get("dispatch_format")))
                              if isinstance(runner, CortexApiRunner) else runner(request))
                except AdmissionUnknown:
                    raise
                except Exception as exc:
                    result = {"status": "failed", "error": str(exc)}
            status, rid = result["status"], request["run_id"]
            if status == "pending":
                state["pending"]["receipt"] = result
                self.state.save(job_id, state)
                return {**result, "run_id": rid}
            before = {
                k: state.get(k, {} if k == "cursor" else None)
                for k in ("cursor", "head")
            }
            report = dict(
                job_id=job_id,
                run_id=rid,
                status=status,
                reason=reason or result.get("error"),
                result=result,
                count=len(request["items"]),
                elapsed_seconds=self.clock() - start,
                snapshot_before=before,
                report_path=str(self.state.path(job_id, rid)),
            )
            report["digest"] = DigestPublisher.format(report)
            self.state.report(job_id, report)
            if status == "completed":
                state.update(cursor=request["cursor"], head=rid)
            state.pop("pending", None)
            state.update(last_run=rid, notice=report)
            self.state.save(job_id, state)
            self._notify(job_id, state)
            return report

    def rollback(self, job_id, run_id=None):
        self.jobs[job_id]
        return self.state.rollback(job_id, run_id)
