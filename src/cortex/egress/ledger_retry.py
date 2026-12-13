"""Outage observation when the incident ledger shares the failed database."""
import asyncio
from functools import partial
import logging
from .retry_observer import RetryObserver
from ..store import sqlite_busy, without_busy_wait

log = logging.getLogger(__name__)


async def retry_sqlite_write(store, operation, *args, **kwargs):
    """Retry one atomic local ledger mutation, never a native call or model run."""
    loop = asyncio.get_running_loop()
    budget = store.db.execute('PRAGMA busy_timeout').fetchone()[0] / 1000
    deadline = loop.time() + budget
    delay = .25
    while True:
        try:
            with without_busy_wait(store.db):
                return operation(*args, **kwargs)
        except Exception as exc:
            remaining = deadline - loop.time()
            if not sqlite_busy(exc) or remaining <= 0:
                raise
        await asyncio.sleep(min(delay, remaining))
        delay = min(delay * 2, 2.)


class LedgerWrites:
    """Pending synchronous ledger effects, never native operations or model runs."""
    def __init__(self, store):
        self.store = store
        self.pending = {}

    def stage(self, key, operation, *args, applied=None, **kwargs):
        # Preserve the first observed intent (not a later limit or message).
        self.pending.setdefault(key, (partial(operation, *args, **kwargs), applied))

    def flush(self, *, defer_busy=False):
        for key, (operation, applied) in tuple(self.pending.items()):
            try:
                with without_busy_wait(self.store.db), self.store.tx():
                    operation()
            except Exception as exc:
                if defer_busy and sqlite_busy(exc):
                    return False
                raise
            # Neither deduplication nor removal precedes a successful commit.
            if applied is not None:
                applied()
            del self.pending[key]
        return True


class LedgerRetryObserver(RetryObserver):
    def __init__(self, store, key, stop, *, label, grace, functional_check):
        self.store, self.key = store, key
        self.functional_check = functional_check
        self.pending = None
        super().__init__(grace, self._record, self._recover, stop, label=label)

    def _record(self, error):
        self.pending = {'code': getattr(error, 'code', type(error).__name__), 'detail': str(error)}
        if name := getattr(error, 'sqlite_errorname', None):
            self.pending['sqlite_errorname'] = name
            self.pending['sqlite_errorcode'] = error.sqlite_errorcode
        if sqlite_busy(error):
            # A sustained episode could not be recorded until the writer
            # released. Preserve that sample even if the same tick recovers.
            self.pending['report_after_recovery'] = True
        self._flush()

    def _flush(self):
        # RetryObserver logs the sustained fault before calling us. Do not
        # block the event loop on the same failed ledger or lose the report.
        if self.pending is not None:
            try:
                with without_busy_wait(self.store.db):
                    self.store.incident(self.key, self.pending)
            except Exception as error:
                if not sqlite_busy(error):
                    raise
            else:
                self.pending = None

    def failed(self, error, *, retryable):
        if self.started is not None and sqlite_busy(self.latest) != sqlite_busy(error):
            # Presentation can alternate between transport and ledger failures.
            # Neither operation inherits the other's elapsed outage time.
            self._reset()
        if self.reported == (type(error).__name__, str(error)):
            self._flush()
        super().failed(error, retryable=retryable)

    def _writer_error(self):
        # A successful read (or a no-op ledger flush) doesn't prove the WAL
        # writer is available. Take and immediately release the actual lock
        # without changing any data or busy-waiting on the event-loop thread.
        db = self.store.db
        try:
            with without_busy_wait(db):
                db.execute('BEGIN IMMEDIATE')
                db.execute('ROLLBACK')
        except Exception as error:
            if not sqlite_busy(error):
                raise
            return error
        self._reset()
        log.info('%s SQLite writer available before escalation', self.label)

    def before_retry(self):
        if self.reported is None and sqlite_busy(self.latest):
            # A retry may enter a slow non-SQLite await instead of reaching
            # another write. Discard the old episode if the writer is back.
            self._writer_error()

    def _report(self):
        if not self.stop.is_set() and self.reported is None and sqlite_busy(self.latest):
            # The grace timer can fire in the middle of an unrelated await.
            # Never publish an old BUSY as a present outage without checking.
            error = self._writer_error()
            if error is None:
                return
            super().failed(error, retryable=True)
        super()._report()

    def _recover(self):
        self._flush()
        if self.pending is None:
            try:
                with without_busy_wait(self.store.db):
                    self.store.resolved(self.key, {'functional_check': self.functional_check, 'result': 'passed'})
            except Exception as error:
                if not sqlite_busy(error):
                    raise


async def run_sqlite_tick_loop(
    store,
    key: str,
    stop: asyncio.Event,
    tick,
    *,
    interval,
    busy_delay: float,
    label: str,
    grace: float,
    functional_check: str,
    wait_for_tick=None,
) -> None:
    """Back off a mixed async tick on BUSY; observe the writer, not the tick's latency."""
    failures = LedgerRetryObserver(
        store, key, stop, label=label, grace=grace, functional_check=functional_check
    )
    try:
        while not stop.is_set():
            delay = interval() if callable(interval) else interval
            busy = False
            try:
                failures.before_retry()
                await tick()
                failures.applied()
            except Exception as exc:
                if not sqlite_busy(exc):
                    raise
                failures.failed(exc, retryable=True)
                delay = busy_delay
                busy = True
            if wait_for_tick is not None and not busy:
                await wait_for_tick(delay)
            else:
                try:
                    await asyncio.wait_for(stop.wait(), delay)
                except TimeoutError:
                    pass
    finally:
        failures.close()
