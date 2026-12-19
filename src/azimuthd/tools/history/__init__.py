"""Local, durable, tool-free conversation history."""
from contextlib import closing, contextmanager
from datetime import datetime, timezone
import fcntl
import json
import os
from pathlib import Path
import sqlite3
import time

from azimuthd.tools.process import local_config
from .terms import index_tokens
from .schema import SCHEMA


def history_path(state=None):
    return Path(state or local_config.data_dir()) / 'history' / 'qa.sqlite3'


def now_ms():
    return time.time_ns() // 1_000_000


def iso(ms):
    return datetime.fromtimestamp(ms / 1000, timezone.utc).isoformat(timespec='milliseconds').replace('+00:00', 'Z')


def ms(value):
    if isinstance(value, str):
        try:
            value = float(value)
        except ValueError:
            date = datetime.fromisoformat(value.replace('Z', '+00:00'))
            return round(date.replace(tzinfo=date.tzinfo or timezone.utc).timestamp() * 1000)
    return round(value * 1000 if abs(value) < 100_000_000_000 else value)


def ro(path):
    db = sqlite3.connect(Path(path).resolve().as_uri() + '?mode=ro', uri=True, timeout=1)
    db.row_factory = sqlite3.Row
    db.execute('PRAGMA query_only=ON')
    return db


@contextmanager
def write_lease(path, *, exclusive=False):
    path = Path(path)
    path.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
    fd = os.open(path.with_name(path.name+'.writer.lock'),
                 os.O_CREAT | os.O_RDWR | os.O_NOFOLLOW, 0o600)
    try:
        fcntl.flock(fd, fcntl.LOCK_EX if exclusive else fcntl.LOCK_SH)
        yield
    finally:
        os.close(fd)


@contextmanager
def writer(path):
    with write_lease(path), _writer(path) as db:
        yield db


@contextmanager
def _writer(path):
    path = Path(path)
    if path.exists():
        with closing(ro(path)) as db:
            if db.execute("SELECT 1 FROM sqlite_master WHERE name='cortex_schema'").fetchone():
                raise ValueError('not a QA database')
    path.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
    fd = os.open(path, os.O_CREAT | os.O_RDWR | os.O_NOFOLLOW, 0o600)
    try:
        os.fchmod(fd, 0o600)
    finally:
        os.close(fd)
    with closing(sqlite3.connect(path, timeout=5, isolation_level=None)) as db:
        db.row_factory = sqlite3.Row
        db.execute('PRAGMA foreign_keys=ON')
        if not db.execute("SELECT 1 FROM sqlite_master WHERE name='meta'").fetchone():
            db.execute('PRAGMA auto_vacuum=INCREMENTAL')
        db.execute('BEGIN IMMEDIATE')
        try:
            if not db.execute("SELECT 1 FROM sqlite_master WHERE name='meta'").fetchone():
                # executescript would commit before the schema statements.
                sql = ''
                for line in SCHEMA.splitlines(keepends=True):
                    sql += line
                    if sqlite3.complete_statement(sql):
                        db.execute(sql)
                        sql = ''
                db.executemany('INSERT INTO meta VALUES(?,?)',
                               [('schema_version', '1'), ('tokenizer_version', '1'),
                                ('created_at_ms', str(now_ms()))])
            if db.execute("SELECT value FROM meta WHERE key='schema_version'").fetchone()[0] != '1':
                raise ValueError('unsupported QA schema')
            db.commit()
        except BaseException:
            db.rollback()
            raise
        db.execute('PRAGMA journal_mode=WAL')
        db.execute('BEGIN IMMEDIATE')
        try:
            yield db
            db.commit()
        except BaseException:
            db.rollback()
            raise


def conversation(db, conv_id, **fields):
    ts = now_ms()
    fields = dict(conv_id=conv_id, created_at=ts, updated_at=ts, **fields)
    # A later restriction may narrow disclosure but a reimport must not widen it.
    updates = ['trust_scope=CASE WHEN conversations.trust_scope=\'restricted\' THEN \'restricted\' ELSE excluded.trust_scope END']
    updates += [f"{k}=coalesce(nullif(excluded.{k},''),conversations.{k})"
                for k in fields if k not in ('conv_id','created_at','trust_scope')]
    db.execute(f"INSERT INTO conversations ({','.join(fields)}) VALUES ({','.join('?' for _ in fields)}) "
               f"ON CONFLICT(conv_id) DO UPDATE SET {','.join(updates)}", tuple(fields.values()))


def index(db, event_id, kind, text, title=''):
    tokens = index_tokens(text)
    db.execute('INSERT INTO qa_fts(rowid,title_tokens,user_tokens,final_tokens,aux_tokens) VALUES(?,?,?,?,?)',
               (event_id, index_tokens(title), tokens if kind == 'user' else '',
                tokens if kind == 'final' else '', tokens if kind in ('c2c', 'display') else ''))


def event(db, conv_id, key, kind, text, event_ts, **fields):
    values = dict(conv_id=conv_id, source_event_key=key, kind=kind, text=text, event_ts=event_ts,
                  event_ts_iso=iso(event_ts), ingested_at=now_ms(), **fields)
    row = db.execute(f"INSERT INTO qa_events ({','.join(values)}) VALUES ({','.join('?' for _ in values)}) "
                     "ON CONFLICT(conv_id,source_event_key) DO NOTHING RETURNING event_id",
                     tuple(values.values())).fetchone()
    if not row:
        return None
    event_id = row[0]
    conv = db.execute('SELECT * FROM conversations WHERE conv_id=?', (conv_id,)).fetchone()
    first_user = kind == 'user' and not db.execute(
        "SELECT 1 FROM qa_events WHERE conv_id=? AND kind='user' AND event_id<? LIMIT 1", (conv_id, event_id)).fetchone()
    index(db, event_id, kind, text, conv['title'] or text[:240] if first_user else '')
    db.execute('''UPDATE conversations SET
        first_event_ts=CASE WHEN first_event_ts=0 THEN :ts ELSE min(first_event_ts,:ts) END,
        last_event_ts=max(last_event_ts,:ts),turn_count=max(turn_count,:turn),
        io_bytes=io_bytes+:size,updated_at=:now,
        title=CASE WHEN title='' AND :first THEN :preview ELSE title END,
        first_user_preview=CASE WHEN :first THEN :preview ELSE first_user_preview END,
        latest_final_preview=CASE WHEN :final AND NOT EXISTS(
            SELECT 1 FROM qa_events WHERE conv_id=:id AND kind='final' AND event_ts>:ts
        ) THEN :preview ELSE latest_final_preview END WHERE conv_id=:id''',
        dict(ts=event_ts, turn=fields.get('turn_no', 0), size=len(text.encode()), now=now_ms(),
             first=first_user, final=kind == 'final', preview=text[:240], id=conv_id))
    return event_id


def fill_voice(path, item_id, part_index, text, *, source='asr', status='ok'):
    """Record a requested transcription, not a new event or an ASR request."""
    if source not in ('asr', 'platform', 'model_note') or status not in ('ok', 'no_speech', 'failed'):
        raise ValueError('invalid transcription source/status')
    if (status == 'ok') != bool(text.strip()):
        raise ValueError('successful transcription requires text; other statuses do not')
    with writer(path) as db:
        row = db.execute("SELECT * FROM qa_events WHERE source_event_key=? AND kind='user'",
                         ('inbox:' + item_id,)).fetchone()
        if row is None:
            return False
        attachments = json.loads(row['attachments_json'])
        part = next((p for p in attachments if p.get('part_index') == part_index and p['kind'] == 'audio'), None)
        if part is None or part.get('transcription') == 'ok':
            return False
        if part.get('transcription') == status:
            return False
        part.update(transcription=status, transcription_origin='manual')
        part.pop('engine', None)
        if text:
            part['transcript'] = text
            part['text_source'] = source
            # This API stays QA-only and appends without reopening Core.
            # Keep the append order until an archive revision repositions it.
            part['manual_append_order'] = max(p.get('manual_append_order', 0) for p in attachments) + 1
        body = '\n\n'.join(filter(None, (row['text'], text)))
        revise_voice(db, row, body, attachments, source if text else row['text_source'], row['input_modality'])
        return True


def revise_voice(db, row, body, attachments, source, modality):
    encoded = json.dumps(attachments, ensure_ascii=False)
    if (body, encoded, source, modality) == (row['text'], row['attachments_json'],
                                            row['text_source'], row['input_modality']):
        return
    revision = db.execute("""SELECT max(
            (SELECT coalesce(max(text_revision),0) FROM qa_events),
            coalesce((SELECT CAST(value AS INTEGER) FROM meta WHERE key='text_revision_floor'),0))+1""").fetchone()[0]
    db.execute('UPDATE qa_events SET text=?,text_source=?,text_revision=?,attachments_json=?,input_modality=? '
               'WHERE event_id=?', (body, source, revision, encoded, modality, row['event_id']))
    if body != row['text']:
        first = db.execute("SELECT min(event_id) FROM qa_events WHERE conv_id=? AND kind='user'",
                           (row['conv_id'],)).fetchone()[0] == row['event_id']
        db.execute("UPDATE conversations SET io_bytes=io_bytes+?,updated_at=?,"
                   "title=CASE WHEN ? AND (title='' OR title=?) THEN ? ELSE title END,"
                   "first_user_preview=CASE WHEN ? THEN ? ELSE first_user_preview END WHERE conv_id=?",
                   (len(body.encode()) - len(row['text'].encode()), now_ms(),
                    first,row['text'][:240],body[:240],first,body[:240], row['conv_id']))
        db.execute('DELETE FROM qa_fts WHERE rowid=?', (row['event_id'],))
        title = db.execute('SELECT title FROM conversations WHERE conv_id=?', (row['conv_id'],)).fetchone()[0]
        index(db, row['event_id'], 'user', body, (title or body[:240]) if first else '')


def copy_snapshot(source, destination):
    """Copy a consistent QA snapshot, including committed WAL frames."""
    import tempfile

    destination = Path(destination)
    destination.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
    with closing(ro(source)) as db:
        # Pin the source snapshot before copying. Otherwise concurrent
        # commits can make the backup repeatedly restart from page one.
        db.execute('BEGIN')
        if db.execute("SELECT value FROM meta WHERE key='schema_version'").fetchone()[0] != '1':
            raise ValueError('unsupported QA schema')
        with tempfile.NamedTemporaryFile(dir=destination.parent, prefix='.qa-snapshot-') as temp:
            with closing(sqlite3.connect(temp.name)) as output:
                db.backup(output)
                output.execute('PRAGMA journal_mode=DELETE')
            os.link(temp.name,destination)  # atomic; never replace an active database
