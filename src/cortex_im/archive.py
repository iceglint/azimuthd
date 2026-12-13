"""Silent archive primitives for IM-owned inbound history."""
from __future__ import annotations

from contextlib import closing, contextmanager
from dataclasses import dataclass
import json
import os
from pathlib import Path
import sqlite3


@dataclass(frozen=True)
class ArchiveEvent:
    event_key: str
    message_id: str
    kind: str
    body: str = ''
    asset_id: str = ''
    aliases: tuple[str, ...] = ()


class Archive:
    def __init__(self, path):
        self.path = Path(path).resolve()
        self.path.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
        fd = os.open(self.path, os.O_CREAT | os.O_RDWR, 0o600)
        os.close(fd)
        with closing(self._connect()) as db:
            db.executescript("""
              CREATE TABLE IF NOT EXISTS archive_messages(
                id TEXT PRIMARY KEY, body TEXT NOT NULL, withdrawn INTEGER NOT NULL DEFAULT 0);
              CREATE TABLE IF NOT EXISTS archive_assets(
                id TEXT, message_id TEXT, path TEXT NOT NULL, caption TEXT NOT NULL DEFAULT '',
                PRIMARY KEY(message_id,id), FOREIGN KEY(message_id) REFERENCES archive_messages(id));
              CREATE TABLE IF NOT EXISTS archive_changes(
                change_seq INTEGER PRIMARY KEY, event_key TEXT NOT NULL UNIQUE,
                message_id TEXT NOT NULL, kind TEXT NOT NULL, payload TEXT NOT NULL);
              CREATE TABLE IF NOT EXISTS archive_aliases(
                message_id TEXT NOT NULL, alias TEXT NOT NULL, PRIMARY KEY(message_id,alias));
              CREATE VIRTUAL TABLE IF NOT EXISTS archive_search USING fts5(message_id UNINDEXED, body, tokenize='trigram');
              CREATE TABLE IF NOT EXISTS observation_state(
                consumer TEXT PRIMARY KEY, through INTEGER NOT NULL);
              CREATE TABLE IF NOT EXISTS observation_results(
                consumer TEXT NOT NULL, through INTEGER NOT NULL, report TEXT, delivery_key TEXT NOT NULL UNIQUE,
                report_target TEXT NOT NULL, delivered INTEGER NOT NULL DEFAULT 0, PRIMARY KEY(consumer,through));
            """)

    def _connect(self):
        db = sqlite3.connect(self.path)
        db.row_factory = sqlite3.Row
        db.execute('PRAGMA foreign_keys=ON')
        return db

    @contextmanager
    def _write(self):
        with closing(self._connect()) as db, db:
            db.execute('BEGIN IMMEDIATE')
            yield db

    def append(self, event: ArchiveEvent):
        if not event.event_key or not event.message_id:
            raise ValueError('stable event and message identity required')
        message = event.message_id
        payload = json.dumps([event.body, event.asset_id, event.aliases], ensure_ascii=False)
        with self._write() as db:
            existing = db.execute('SELECT * FROM archive_changes WHERE event_key=?', (event.event_key,)).fetchone()
            if existing:
                if (existing['message_id'], existing['kind'], existing['payload']) != (message, event.kind, payload):
                    raise ValueError('archive_event_key_conflict')
                return existing['change_seq']
            if event.kind in {'message_new', 'message_edit', 'message_withdrawn'}:
                if event.kind == 'message_withdrawn':
                    db.execute("""INSERT INTO archive_messages VALUES(?, '', 1)
                                  ON CONFLICT(id) DO UPDATE SET withdrawn=1""", (message,))
                else:
                    db.execute("""INSERT INTO archive_messages VALUES(?,?,0)
                                  ON CONFLICT(id) DO UPDATE SET body=excluded.body
                                  WHERE withdrawn=0""", (message, event.body))
                    db.execute('DELETE FROM archive_aliases WHERE message_id=?', (message,))
                    db.executemany('INSERT INTO archive_aliases VALUES(?,?)',
                                   [(message, a) for a in dict.fromkeys(event.aliases)])
            elif event.kind == 'asset_ready' and event.asset_id and event.body:
                db.execute("""INSERT INTO archive_assets(id,message_id,path) VALUES(?,?,?)
                              ON CONFLICT(message_id,id) DO UPDATE SET path=excluded.path,
                              caption=CASE WHEN path=excluded.path THEN caption ELSE '' END""",
                           (event.asset_id, message, event.body))
            elif event.kind == 'caption_ready' and event.asset_id:
                if db.execute('UPDATE archive_assets SET caption=? WHERE id=? AND message_id=?',
                              (event.body, event.asset_id, message)).rowcount != 1:
                    raise ValueError('archive_asset_not_ready')
            else:
                raise ValueError('invalid archive event')
            db.execute('DELETE FROM archive_search WHERE message_id=?', (message,))
            db.execute("""INSERT INTO archive_search SELECT id, body || char(10) || coalesce(
                       (SELECT group_concat(caption,char(10)) FROM archive_assets WHERE message_id=id_of_message),'')
                       FROM (SELECT id, id AS id_of_message, body FROM archive_messages WHERE id=? AND withdrawn=0)""",
                       (message,))
            return db.execute("""INSERT INTO archive_changes(event_key,message_id,kind,payload)
                                 VALUES(?,?,?,?)""", (event.event_key, message, event.kind, payload)).lastrowid

    def reader(self):
        return ArchiveReader(self.path)


class ArchiveReader:
    """Only bound data, no cross-domain parameters or sequence numbers."""
    def __init__(self, path):
        self._path = Path(path)

    def _connect(self):
        db = sqlite3.connect(self._path.as_uri()+'?mode=ro', uri=True)
        db.row_factory = sqlite3.Row
        return db

    def search(self, query, *, limit=20):
        query = query.strip()
        if not query or limit < 1:
            return []
        match_sql = 'archive_search MATCH ?' if len(query) >= 3 else 'instr(s.body, ?) > 0'
        parameter = '"' + query.replace('"', '""') + '"' if len(query) >= 3 else query
        with closing(self._connect()) as db:
            return [dict(row) for row in db.execute(f"""
              SELECT id,body FROM archive_messages WHERE withdrawn=0 AND id IN (
                SELECT message_id FROM archive_search s WHERE {match_sql}
                UNION SELECT message_id FROM archive_aliases WHERE alias=?)
              ORDER BY id LIMIT ?""", (parameter, query, limit))]

    def read(self, message_id):
        with closing(self._connect()) as db, db:
            db.execute('BEGIN')
            row = db.execute('SELECT id,body FROM archive_messages WHERE id=? AND withdrawn=0', (message_id,)).fetchone()
            if row is not None:
                assets = db.execute('SELECT id,caption FROM archive_assets WHERE message_id=? ORDER BY id', (message_id,))
                return {**dict(row), 'assets': [dict(a) for a in assets]}
            return None
