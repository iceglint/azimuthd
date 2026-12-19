"""Durable, per-attachment voice results; Inbox remains the work source."""
from __future__ import annotations

from contextlib import closing
from dataclasses import dataclass
from hashlib import blake2s
import json
from pathlib import Path
import sqlite3
import time

from azimuthd.core.storage.inbox import update_native_audio_status
from ..media import file_lock

_SCHEMA = """
CREATE TABLE IF NOT EXISTS voice_archive(
    seq INTEGER PRIMARY KEY AUTOINCREMENT,
    item_id TEXT NOT NULL, part_index INTEGER NOT NULL, path TEXT NOT NULL,
    status TEXT NOT NULL, transcript TEXT NOT NULL DEFAULT '',
    source TEXT NOT NULL DEFAULT 'asr', engine TEXT NOT NULL DEFAULT '',
    error TEXT NOT NULL DEFAULT '', attempts INTEGER NOT NULL DEFAULT 0,
    retry_at REAL NOT NULL DEFAULT 0, updated REAL NOT NULL DEFAULT 0,
    UNIQUE(item_id,part_index))
"""
# Narrow the periodic sweep to retained media. Verify structured parts below.
_MEDIA = """kind='user' AND disposition IS NOT 'event_authority_changed'
            AND (instr(parts,'"audio"')>0 OR coalesce(json_array_length(source_context,'$.audio_files'),0)>0)"""


@dataclass(frozen=True)
class Recording:
    item_id: str
    index: int
    path: str
    ordinal: int
    reference: str = ''
    transport: str = ''

    def lock(self, database):
        # Same inode across worker generations. A crash releases the claim
        # immediately; never expire a healthy long transcription by its age.
        root = Path(database).resolve().parent / '.voice-locks'
        root.mkdir(mode=0o700, exist_ok=True)
        key = blake2s(f'{self.item_id}:{self.index}'.encode(), digest_size=16).hexdigest()
        return file_lock(root / key)


def set_mode(db, mode):
    """Expose loaded responsibility to read-only scheduled consumers."""
    if mode != 'eager' and not installed(db):
        return
    db.execute('CREATE TABLE IF NOT EXISTS voice_archive_mode(mode TEXT PRIMARY KEY)')
    if db.execute('SELECT 1 FROM voice_archive_mode WHERE mode=?', (mode,)).fetchone():
        return
    db.execute('DELETE FROM voice_archive_mode')
    db.execute('INSERT INTO voice_archive_mode VALUES (?)', (mode,))


def install(database):
    with closing(sqlite3.connect(database)) as db, db:
        db.execute(_SCHEMA)
        set_mode(db, 'eager')
        db.execute(f'CREATE INDEX IF NOT EXISTS inbox_voice_sources ON inbox(created DESC) WHERE {_MEDIA}')


def prepared_values(parts, ctx):
    """Read the derived text slot, never a placeholder or the original typed part."""
    for entry in ctx.get('prepared_audio') or ():
        index = entry.get('part_index')
        if not isinstance(index, int) or not 0 <= index < len(parts):
            continue
        part = parts[index]
        if isinstance(part, dict):
            if part.get('kind') != 'text':
                continue
            text = part.get('text')
        else:
            if part.kind != 'text':
                continue
            text = part.text
        text = (text or '').removeprefix('[成功语音转写]\n')
        if entry.get('status', 'ok') == 'ok' and text.strip():
            yield entry.get('ordinal'), text
        elif entry.get('status') == 'no_speech':
            yield entry.get('ordinal'), ''


def recordings(row, *, include_prepared=False):
    parts = json.loads(row['parts'])
    ctx = json.loads(row['source_context'] or '{}')
    if ctx.get('provider_gate'):
        return
    prepared = dict(prepared_values(parts, ctx))
    native = {p['part_index']: p for p in ctx.get('native_audio') or [] if 'part_index' in p}
    refs = ctx.get('audio_files') or []
    audio = [(i, p.get('path') or '') for i, p in enumerate(parts) if p.get('kind') == 'audio']
    # Legacy reference-only inputs use the same synthetic index as QA.
    for ordinal, (index, path) in enumerate(audio or [(i, '') for i in range(len(refs))]):
        if ordinal in prepared and not include_prepared:
            continue
        ref = refs[ordinal].get('id') if ordinal < len(refs) else ''
        entry = native.get(index, {})
        transport = entry.get('transport_path') if entry.get('path') == path else ''
        yield Recording(row['item_id'], index, path, ordinal, ref or '', transport or '')


def latest(db, recording):
    return db.execute('SELECT * FROM voice_archive WHERE item_id=? AND part_index=? AND path=?',
                      (recording.item_id, recording.index, recording.path)).fetchone()


def next_recording(database):
    """Newest input first. An old unready or failed item cannot block others."""
    now = time.time()
    with closing(sqlite3.connect(database)) as db:
        db.row_factory = sqlite3.Row
        rows = db.execute(f"""SELECT item_id,session_id,parts,source_context,state,created
            FROM inbox WHERE {_MEDIA} AND state IN
            ('queued','staged','processing','completed','interrupted','failed','unknown')
            ORDER BY created DESC""")
        for row in rows:
            ctx = json.loads(row['source_context'] or '{}')
            if row['state'] in ('queued','staged','processing') and not ctx.get('native_audio'):
                # Let ordinary foreground selection happen first. Lost submission
                # receipts and stalled workers must still converge independently.
                if row['created'] > now - 30:
                    continue
            for recording in recordings(row):
                result = latest(db, recording)
                if result and (result['status'] in ('ok', 'no_speech') or result['retry_at'] > now):
                    continue
                return recording, row['session_id'], ctx.get('cognitive_audience')


def current(db, recording, *, include_prepared=False):
    row = db.execute(f'SELECT item_id,parts,source_context FROM inbox WHERE item_id=? AND {_MEDIA}',
                     (recording.item_id,)).fetchone()
    if not row:
        return False
    return any((r.index, r.path, r.ordinal) == (recording.index, recording.path, recording.ordinal)
               and (not recording.reference or r.reference == recording.reference)
               for r in recordings(row, include_prepared=include_prepared))


def cached(database, recording):
    with closing(sqlite3.connect(database)) as db:
        db.row_factory = sqlite3.Row
        if not installed(db):
            return None
        return latest(db, recording)


def installed(db):
    return db.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name='voice_archive'").fetchone() is not None


def save(database, recording, status, *, text='', engine='', source='asr', error='', delay=0):
    """Publish a new change sequence in the same transaction as the result."""
    with closing(sqlite3.connect(database)) as db, db:
        db.row_factory = sqlite3.Row
        db.execute('BEGIN IMMEDIATE')
        row = db.execute(f"SELECT item_id,parts,source_context FROM inbox WHERE item_id=? AND {_MEDIA}",
                         (recording.item_id,)).fetchone()
        if not row or not any((r.index, r.path, r.ordinal) == (recording.index, recording.path, recording.ordinal)
                              and (not recording.reference or r.reference == recording.reference)
                              for r in recordings(row, include_prepared=True)):
            return
        db.execute(_SCHEMA)
        previous = latest(db, recording)
        if previous and (previous['status'] == 'ok' or previous['status'] == 'no_speech' and status != 'ok'):
            return
        update_native_audio_status(db, row, recording.index, recording.path, status)
        attempts = 1 + (previous['attempts'] if previous else 0)
        now = time.time()
        db.execute("""INSERT OR REPLACE INTO voice_archive
            (item_id,part_index,path,status,transcript,source,engine,error,attempts,retry_at,updated)
            VALUES (?,?,?,?,?,?,?,?,?,?,?)""",
            (recording.item_id, recording.index, recording.path, status, text, source, engine,
             error, attempts, now + delay if delay else 0, now))
