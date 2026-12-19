"""Health sampling on an independent connection; no busy wait on a probe."""
from contextlib import closing
import os
import sqlite3
import time

from azimuthd.core.runtime.sessions.store import sqlite_busy, without_busy_wait
from azimuthd.core.cognition.projection.incident_projection import PENDING_OUTBOX_FAILURES


def read_health(store, loops, started_at, draining):
    db = store.db
    with without_busy_wait(db):
        deferred = False
        try:
            if started_at and not draining:
                for name, alive in loops.items():
                    if not alive:
                        continue
                    key = 'background:' + name
                    sql = 'SELECT 1 FROM incidents WHERE incident_key=? AND resolved IS NULL AND last_seen<?'
                    if db.execute(sql, (key, started_at)).fetchone():
                        with store.tx():
                            if db.execute(sql, (key, started_at)).fetchone():
                                store.resolved(key, {'functional_check':'background_loop_running',
                                                     'result':'passed','loop':name,'pid':os.getpid()})
            store.reconcile_incidents()
        except sqlite3.OperationalError as exc:
            if not sqlite_busy(exc):
                raise
            deferred = True

        blocking, request, recovering = store.service_incidents(reconcile=False)
        oldest = db.execute("""SELECT MIN(i.created) FROM inbox i
            WHERE i.state IN ('preparing','queued','staged') AND i.turn_id IS NULL AND NOT EXISTS
            (SELECT 1 FROM turns t WHERE t.session_id=i.session_id AND t.state='running')""").fetchone()[0]
        # The generic state/due index can win the planner's cost estimate
        # without ANALYZE, then sort every delivered row. This partial index
        # contains only delivered rows and yields the first match in order.
        last = db.execute("""SELECT delivery_id,updated,target FROM deliveries INDEXED BY deliveries_delivered_updated
            WHERE state='delivered' ORDER BY updated DESC LIMIT 1""").fetchone()
        now = time.time()
        # Report workload as well as loop liveness; incidents from one dead
        # destination do not imply the message API itself is unavailable.
        outbox = {
            row['state']: {'count': row['n'], 'oldest_seconds': round(max(0.0, now-row['oldest']), 1),
                           'due': row['ready']}
            for row in db.execute("""SELECT state,COUNT(*) n,MIN(created) oldest,
                SUM(CASE WHEN state!='sending' AND due<=? THEN 1 ELSE 0 END) ready
                FROM deliveries WHERE state IN ('pending','retrying','delivery_unknown','sending')
                GROUP BY state""", (now,))
        }
        return {'functional_failures':blocking, 'request_failures':request, 'recovering_incidents':recovering,
                'pending_samples':db.execute('SELECT count(*) FROM incident_samples').fetchone()[0],
                'pending_terminal_deliveries':db.execute('SELECT count(*) '+PENDING_OUTBOX_FAILURES).fetchone()[0],
                'outbox_backlog':outbox,
                'waiting_inputs':db.execute("SELECT count(*) FROM inbox INDEXED BY inbox_waiting_created "
                                            "WHERE state IN ('preparing','queued','staged')").fetchone()[0],
                'oldest_waiting_input_seconds':round(max(0.0,time.time()-oldest),1) if oldest is not None else 0.0,
                'last_delivered':dict(last) if last else None,
                'ledger_reconciliation_deferred':deferred}


def read_health_file(path, *args, open_store):
    try:
        with closing(open_store(path, timeout=0)) as store:
            return read_health(store, *args)
    except sqlite3.OperationalError as exc:
        if not sqlite_busy(exc):
            raise
        # WAL recovery may briefly prevent even a read snapshot. Keep live
        # loop status available without reporting unknown ledger counts as zero.
        return {'ledger_unavailable':True, 'functional_failures':[], 'request_failures':[],
                'recovering_incidents':[], 'waiting_inputs':None, 'oldest_waiting_input_seconds':None,
                'pending_terminal_deliveries':None, 'outbox_backlog':None,
                'last_delivered':None}
