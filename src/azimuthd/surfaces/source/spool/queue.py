"""Pending wire events only. Delete payload after downstream durable admission."""
import json
from pathlib import Path
import sqlite3
import time
from azimuthd.tools.process.sqlite_maintenance import incremental_vacuum


class PendingInputs:
    def __init__(self, path):
        self.path = Path(path)
        self.db = sqlite3.connect(path, isolation_level=None)
        self.db.row_factory = sqlite3.Row
        # The database is queue custody, not an archive. Free pages can leave
        # the file after an unusually large downstream outage has been drained.
        if not self.db.execute("SELECT 1 FROM sqlite_master WHERE type='table'").fetchone():
            self.db.execute('PRAGMA auto_vacuum=INCREMENTAL')
        self.db.execute('PRAGMA journal_mode=WAL')
        self.db.execute('CREATE TABLE IF NOT EXISTS pending_inputs('
            'position INTEGER PRIMARY KEY AUTOINCREMENT, source TEXT NOT NULL,'
            'event_id TEXT NOT NULL,lane TEXT NOT NULL,payload TEXT NOT NULL,bytes INTEGER NOT NULL,created REAL NOT NULL,'
            'UNIQUE(source,event_id))')
        self.db.execute('CREATE INDEX IF NOT EXISTS pending_source_position ON pending_inputs(source,position)')
        self.db.execute('CREATE INDEX IF NOT EXISTS pending_source_lane ON pending_inputs(source,lane,position)')
        self.db.execute('CREATE TABLE IF NOT EXISTS queue_totals(source TEXT PRIMARY KEY,events INTEGER NOT NULL,bytes INTEGER NOT NULL)')
        self.needs_checkpoint = False
        self.path.chmod(0o600)

    def capture(self, source, event_id, payload, *, lane=''):
        text = json.dumps(payload, ensure_ascii=False)
        size = len(text.encode())
        self.db.execute('BEGIN IMMEDIATE')
        try:
            inserted = self.db.execute('INSERT OR IGNORE INTO pending_inputs(source,event_id,lane,payload,bytes,created) VALUES(?,?,?,?,?,?)',
                (source, event_id, lane, text, size, time.time())).rowcount
            if inserted:
                self.db.execute('INSERT INTO queue_totals VALUES(?,1,?) ON CONFLICT(source) DO UPDATE SET events=events+1,bytes=bytes+excluded.bytes', (source, size))
            self.db.execute('COMMIT')
            self.needs_checkpoint = True
        except BaseException:
            self.db.execute('ROLLBACK')
            raise

    def next(self, source, lane=None):
        row = self.db.execute('SELECT * FROM pending_inputs WHERE source=?' +
            (' AND lane=?' if lane is not None else '') + ' ORDER BY position LIMIT 1',
            (source, lane) if lane is not None else (source,)).fetchone()
        return dict(row) if row else None

    def lanes(self, source):
        return [r[0] for r in self.db.execute('SELECT DISTINCT lane FROM pending_inputs WHERE source=?', (source,))]

    def admitted(self, position):
        self.db.execute('BEGIN IMMEDIATE')
        try:
            row = self.db.execute('SELECT source,bytes FROM pending_inputs WHERE position=?', (position,)).fetchone()
            self.db.execute('DELETE FROM pending_inputs WHERE position=?', (position,))
            if row:
                self.db.execute('UPDATE queue_totals SET events=events-1,bytes=bytes-? WHERE source=?', (row['bytes'], row['source']))
            self.db.execute('COMMIT')
            self.needs_checkpoint = True
        except BaseException:
            self.db.execute('ROLLBACK')
            raise
        incremental_vacuum(self.db)

    def count(self, source):
        return self.stats(source)['events']

    def stats(self, source):
        totals = self.db.execute('SELECT events,bytes FROM queue_totals WHERE source=?', (source,)).fetchone()
        oldest = self.db.execute('SELECT created FROM pending_inputs WHERE source=? ORDER BY position LIMIT 1', (source,)).fetchone()
        return {'events': totals['events'] if totals else 0, 'bytes': totals['bytes'] if totals else 0,
                'oldest_at': oldest['created'] if oldest else None}

    def maintain(self):
        if self.needs_checkpoint and not self.db.execute('SELECT 1 FROM pending_inputs LIMIT 1').fetchone():
            result = self.db.execute('PRAGMA wal_checkpoint(TRUNCATE)').fetchone()
            self.needs_checkpoint = bool(result[0])

    def close(self):
        self.db.close()
