"""Bounded retry helpers for local SQLite writes, without blocking the event loop."""
import asyncio
from contextlib import contextmanager
import sqlite3


def sqlite_busy(error):
    """Only cross-connection contention, including extended SQLITE_BUSY codes."""
    code = getattr(error, 'sqlite_errorcode', None)
    return isinstance(error, sqlite3.OperationalError) and code is not None and code & 0xff == sqlite3.SQLITE_BUSY


@contextmanager
def without_busy_wait(db):
    """For synchronous operations with an outer async retry, never across await."""
    previous = db.execute('PRAGMA busy_timeout').fetchone()[0]
    if previous:
        db.execute('PRAGMA busy_timeout=0')
    try:
        yield
    finally:
        if previous:
            db.execute(f'PRAGMA busy_timeout={previous}')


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
