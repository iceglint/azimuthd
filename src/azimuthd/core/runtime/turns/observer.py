"""Durable observation results; batching and report text are caller policy."""
from __future__ import annotations

from contextlib import closing
from dataclasses import asdict, dataclass
import json

from azimuthd.core.edge.ports.contracts import Target


@dataclass(frozen=True)
class Observation:
    from_seq: int
    through: int
    changes: tuple[tuple[int, str, str], ...]
    sandbox: str = 'read-only'


class Observer:
    def __init__(self, archive, *, domain, consumer, report_target: Target):
        if not domain or not consumer:
            raise ValueError('stable domain and consumer identifiers required')
        self.archive, self.domain, self.consumer = archive, domain, consumer
        self.report_target = report_target

    def pending(self, *, limit=100):
        with closing(self.archive._connect()) as db, db:
            db.execute('BEGIN')
            row = db.execute('SELECT through FROM observation_state WHERE consumer=?', (self.consumer,)).fetchone()
            after = row[0] if row else 0
            changes = tuple(tuple(row) for row in db.execute("""
                SELECT change_seq,message_id,kind FROM archive_changes
                WHERE change_seq>? ORDER BY change_seq LIMIT ?""", (after, limit)))
            return Observation(after, changes[-1][0], changes) if changes else None

    def record(self, batch: Observation, report: str | None):
        if report is not None and (not report.strip() or report.strip() == '[[cortex:no-reply]]'):
            report = None
        key = 'observe:' + json.dumps([self.domain, self.consumer, batch.through], separators=(',', ':'))
        with self.archive._write() as db:
            exists = db.execute('SELECT delivery_key FROM observation_results WHERE consumer=? AND through=?',
                                (self.consumer, batch.through)).fetchone()
            if exists:
                return exists[0]
            row = db.execute('SELECT through FROM observation_state WHERE consumer=?', (self.consumer,)).fetchone()
            if (row[0] if row else 0) != batch.from_seq or batch.through <= batch.from_seq:
                raise ValueError('observation_cursor_conflict')
            actual = tuple(tuple(row) for row in db.execute("""SELECT change_seq,message_id,kind FROM archive_changes
                            WHERE change_seq>? AND change_seq<=? ORDER BY change_seq""", (batch.from_seq, batch.through)))
            if actual != batch.changes or not actual or actual[-1][0] != batch.through:
                raise ValueError('invalid_observation_batch')
            db.execute('INSERT INTO observation_results VALUES(?,?,?,?,?,?)',
                       (self.consumer, batch.through, report, key,
                        json.dumps(asdict(self.report_target)), int(report is None)))
            db.execute('INSERT OR REPLACE INTO observation_state VALUES(?,?)', (self.consumer, batch.through))
            return key

    async def flush(self, admit):
        """admit must be durable/idempotent by key, e.g. Core's Outbox admission."""
        with closing(self.archive._connect()) as db:
            rows = db.execute('''SELECT delivery_key,report,report_target FROM observation_results
                              WHERE consumer=? AND delivered=0 ORDER BY through''', (self.consumer,)).fetchall()
        for row in rows:
            key = row['delivery_key']
            target = Target(**json.loads(row['report_target']))
            if target != self.report_target:
                raise PermissionError('observation_report_binding_changed')
            await admit(target, row['report'], key)
            with self.archive._write() as db:
                db.execute('UPDATE observation_results SET delivered=1 WHERE delivery_key=?', (key,))


def lock_observer_session(session):
    """Use a dedicated host binding; no shared user executor or writable fallback."""
    from dataclasses import replace
    from azimuthd.core.edge.ports.contracts import CortexError

    from azimuthd.core.edge.ports.harness_registry import turn_policy

    if (not (session.config.get('turn_grant') or {}).get('managed_origin') or not session.config.get('observer_result_consumer')
            or not turn_policy().observer_available(session.harness) or session.config.get('turn_executor')):
        raise CortexError('observer_binding_invalid', category='configuration')
    config = dict(session.config)
    # Codex permission profiles can replace the sandbox from thread/start.
    # Fallthrough is disabled for this binding unless its executor is updated
    # to attest read-only on every alternative.
    for key in ('codex_permission_profile', 'native_fork_event', 'context_consumer'):
        config.pop(key, None)
    config.update(sandbox='read-only', approval_policy='never', observation=True,
                  fallback_harnesses=[], native_mcp_servers=[], tool_reuse_guard=False)
    return replace(session, config=config)
