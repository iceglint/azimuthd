"""Bounded diagnostic journal with an explicit owning path, independent of IM."""
import json
import logging
import os
from pathlib import Path
import sqlite3
import time
from azimuthd.tools.process.sqlite_maintenance import incremental_vacuum

MAX_ROWS = 50000
MAX_BYTES = 16 * 1024 * 1024
MAX_AGE = 30 * 86400
log = logging.getLogger('cortex')


def _identifier(value):
    return value[:1024] if isinstance(value, str) else None


class Journal:
    def __init__(self, path, *, max_rows=MAX_ROWS,
                 max_bytes=MAX_BYTES, max_age=MAX_AGE, clock=time.time):
        self.path = Path(path)
        if max_rows < 1 or max_bytes < 1 or max_age <= 0:
            raise ValueError('adapter diagnostic budgets must be positive')
        self.max_rows, self.max_bytes, self.max_age = max_rows, max_bytes, max_age
        self.clock = clock
        self.db = None

    def _open(self):
        if self.db is not None:
            return self.db
        self.path.parent.mkdir(parents=True, exist_ok=True)
        if str(self.path) != ':memory:':
            try:
                descriptor = os.open(self.path, os.O_CREAT | os.O_EXCL | os.O_WRONLY, 0o600)
            except FileExistsError:
                pass
            else:
                os.close(descriptor)
        db = sqlite3.connect(self.path, timeout=2)
        try:
            db.execute('pragma auto_vacuum=incremental')
            db.execute('pragma journal_mode=WAL')
            db.execute('pragma wal_autocheckpoint=128')
            db.execute('pragma journal_size_limit=1048576')
            db.executescript('''
                create table if not exists events(
                  id integer primary key, at real not null, kind text not null,
                  event_id text, session_id text, turn_id text,
                  payload text not null, bytes integer not null);
                create index if not exists events_age on events(at,id);
                create index if not exists events_task on events(event_id,id);
                create table if not exists budget(
                  id integer primary key check(id=1), rows integer not null,
                  bytes integer not null, trimmed_at real not null);
                insert or ignore into budget
                  select 1,count(*),coalesce(sum(bytes),0),0 from events;
            ''')
        except BaseException:
            db.close()
            raise
        self.db = db
        return db

    def append(self, kind, payload):
        db = self._open()
        value = dict(payload)
        ids = [_identifier(value.pop(key, None)) for key in ('event_id', 'session_id', 'turn_id')]
        raw = json.dumps(value, ensure_ascii=False, separators=(',', ':'))
        if len(raw.encode()) > 4096:
            raise ValueError('adapter audit projection exceeded record budget')
        cost = len(raw.encode()) + sum(len(x.encode()) for x in ids if x) + len(kind) + 256
        now = self.clock()
        reclaimed = False
        with db:
            db.execute('insert into events(at,kind,event_id,session_id,turn_id,payload,bytes) values(?,?,?,?,?,?,?)',
                       (now, kind, *ids, raw, cost))
            db.execute('update budget set rows=rows+1,bytes=bytes+? where id=1', (cost,))
            rows, size, trimmed = db.execute('select rows,bytes,trimmed_at from budget where id=1').fetchone()
            if now - trimmed >= 3600:
                count, removed = db.execute('select count(*),coalesce(sum(bytes),0) from events where at<?',
                                           (now-self.max_age,)).fetchone()
                db.execute('delete from events where at<?', (now-self.max_age,))
                rows -= count; size -= removed
                reclaimed = bool(count)
                db.execute('update budget set rows=?,bytes=?,trimmed_at=? where id=1', (rows, size, now))
            while rows > self.max_rows or size > self.max_bytes:
                oldest = db.execute('select id,bytes from events order by id limit 1').fetchone()
                db.execute('delete from events where id=?', (oldest[0],))
                rows -= 1; size -= oldest[1]; reclaimed = True
            db.execute('update budget set rows=?,bytes=? where id=1', (rows, size))
        if reclaimed and now - trimmed >= 3600:
            incremental_vacuum(db, max_pages=64)
            db.execute('pragma wal_checkpoint(PASSIVE)')

    def close(self):
        if self.db is not None:
            self.db.close()
            self.db = None
