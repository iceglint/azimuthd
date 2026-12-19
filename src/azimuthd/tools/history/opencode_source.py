"""Read-only OpenCode SQLite session discovery and semantic event projection.

Sources are addressed as ``/path/opencode.db#opencode:ses_...``. The SQLite
file is never opened for writing. A locator is message_id:ordinal, with -1 for
message-level user text. Sequence/ordinal pointers stay stable across appends.
"""
from contextlib import contextmanager
from datetime import datetime, timezone
import json
import os
from pathlib import Path
import sqlite3


def split_source(source):
    database, marker, session = str(source).rpartition('#opencode:')
    if not marker or not session:
        raise ValueError('OpenCode source requires DATABASE#opencode:SESSION_ID')
    return Path(database), session


@contextmanager
def connect(database):
    conn = sqlite3.connect(Path(database).resolve().as_uri() + '?mode=ro', uri=True, timeout=3)
    conn.row_factory = sqlite3.Row
    try:
        conn.execute('PRAGMA query_only=ON')
        conn.execute('BEGIN')
        yield conn
    finally:
        conn.close()


def database_paths(extra=()):
    base = Path(os.environ.get('XDG_DATA_HOME') or Path.home() / '.local/share')
    paths = [base / 'opencode/opencode.db', *extra]
    result = []
    for value in paths:
        path = Path(value).expanduser().resolve()
        if path.is_dir():
            path = path / 'opencode.db'
        if path.is_file() and path not in result:
            result.append(path)
    return result


def sessions(database, session_id=None):
    with connect(database) as conn:
        sql = 'SELECT id,directory,title,time_updated FROM session_v2'
        params = ()
        if session_id:
            sql += ' WHERE id=?'
            params = (session_id,)
        for row in conn.execute(sql, params):
            yield dict(row)


def source_stat(source):
    database, session = split_source(source)
    stat = database.stat()
    with connect(database) as conn:
        row = conn.execute('''SELECT max(stamp) FROM (
          SELECT time_updated stamp FROM session_v2 WHERE id=? UNION ALL
          SELECT max(time_updated) FROM session_message WHERE session_id=? UNION ALL
          SELECT max(time_updated) FROM session_part WHERE session_id=?)''', (session,) * 3).fetchone()
        if row[0] is None:
            raise FileNotFoundError('OpenCode session no longer exists')
        count = conn.execute('SELECT count(*) FROM session_message WHERE session_id=?', (session,)).fetchone()[0]
    return dict(st_dev=stat.st_dev, st_ino=stat.st_ino, st_size=count, st_mtime_ns=int(row[0]) * 1000000)


def exists(source):
    try:
        source_stat(source)
        return True
    except (OSError, sqlite3.Error):
        return False


def iso(value):
    return datetime.fromtimestamp(float(value) / 1000, timezone.utc).isoformat(timespec='milliseconds').replace('+00:00', 'Z')


def records(conn, session, after_seq=0):
    sql = '''SELECT m.id,m.seq,m.type message_type,m.data message_data,m.time_created,
        p.ordinal,p.type part_type,p.data part_data,p.call_id
      FROM session_message m LEFT JOIN session_part p ON p.message_id=m.id
      WHERE m.session_id=? AND m.seq>?
      ORDER BY m.seq,p.ordinal'''
    yield from conn.execute(sql, (session, after_seq))


def can_append(source, previous_seq, previous_updated_ms, previous_count=None):
    """Use the sequence cursor only if no indexed message or part changed."""
    database, session = split_source(source)
    with connect(database) as conn:
        if previous_count is not None:
            count = conn.execute('SELECT count(*) FROM session_message WHERE session_id=? AND seq<=?',
                                 (session, previous_seq)).fetchone()[0]
            if count != previous_count:
                return False
        changed = conn.execute('''SELECT 1 FROM session_message m
          WHERE m.session_id=? AND m.seq<=? AND
            (m.time_updated>=? OR EXISTS (SELECT 1 FROM session_part p
              WHERE p.message_id=m.id AND p.time_updated>=?)) LIMIT 1''',
          (session,previous_seq,previous_updated_ms,previous_updated_ms)).fetchone()
        return changed is None


def decode(row, policy):
    from azimuthd.tools.inspection import cli_projector as projector

    row = dict(row)
    message = json.loads(row['message_data'])
    part = json.loads(row['part_data']) if row.get('part_data') else {}
    ordinal = row.get('ordinal') if row.get('ordinal') is not None else -1
    base = dict(ts=iso(row['time_created']), step_index=str(row['seq']),
                line_no=row['seq'], byte_offset=row['seq'], byte_len=0,
                item_index=ordinal, locator=f"{row['id']}:{ordinal}")
    kind = row['message_type']
    if kind == 'user':
        text = message.get('text') or part.get('text') or ''
        if not text:
            return None
        clean, envelope = projector.parse_input_envelope(text)
        return dict(base, kind='user', entry_type='user', raw_text=text, clean_text=clean, **envelope)
    if kind != 'assistant':
        return None
    if row.get('part_type') == 'text':
        text = part.get('text', '')
        return dict(base, kind='final', entry_type='final', raw_text=text, clean_text=text)
    if row.get('part_type') == 'reasoning' and policy.include_thinking:
        text = part.get('text', '')
        return dict(base, kind='thinking', entry_type='thinking', raw_text=text, clean_text=text)
    if row.get('part_type') == 'tool':
        state = part.get('state') or {}
        name = part.get('tool', 'tool')
        facts = projector.tool_facts(name, state.get('input', {}))
        status = {'completed': 'ok', 'error': 'error'}.get(state.get('status'), 'running')
        output = projector.output_facts(state.get('output', state.get('error', '')), 0)
        output['status'] = status
        return dict(base, kind='tool_activity', entry_type='tool', tool_name=name,
                    call_id=part.get('callID') or row.get('call_id') or '', **facts, **output)
    return None


def scan_events(source, policy, *, after_seq=0, metrics=None):
    database, session = split_source(source)
    metrics = metrics if metrics is not None else {}
    seen_users = set()
    with connect(database) as conn:
        for row in records(conn, session, after_seq):
            event = decode(row, policy)
            if event and event['kind'] == 'user':
                if row['id'] in seen_users:
                    continue
                seen_users.add(row['id'])
            if event:
                metrics['line_no'] = max(metrics.get('line_no', 0), row['seq'])
                yield event
    metrics.setdefault('line_no', after_seq)
    metrics['indexed_offset'] = metrics['line_no']


def read_record(source, locator):
    database, session = split_source(source)
    message, ordinal = locator.rsplit(':', 1)
    with connect(database) as conn:
        row = conn.execute('''SELECT m.id,m.seq,m.type message_type,m.data message_data,m.time_created,
            p.ordinal,p.type part_type,p.data part_data,p.call_id
          FROM session_message m LEFT JOIN session_part p
            ON p.message_id=m.id AND p.ordinal=? WHERE m.session_id=? AND m.id=?''',
                           (int(ordinal), session, message)).fetchone()
        if row is None or int(ordinal) >= 0 and row['ordinal'] is None:
            raise ValueError('OpenCode message/part no longer exists; sync first')
        return dict(row)


def event_at(row, policy):
    return decode(read_record(row['path'], row['locator']), policy)
