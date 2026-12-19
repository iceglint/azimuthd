"""IO contract for explicitly selected history, not live authority."""
from contextlib import closing, nullcontext
from dataclasses import dataclass
import json
import os
from pathlib import Path
import stat

from azimuthd.tools.history import event, ms, ro, writer
from azimuthd.tools.history.import_storage import open_conversation, save_cursor
from azimuthd.tools.inspection.cli_projector import parse_input_envelope


def selected_path(path):
    """Reject links in the selected root and every child, including dangling links."""
    path = Path(path).expanduser().absolute()
    for part in (*reversed(path.parents), path):
        try:
            mode = part.lstat().st_mode
        except FileNotFoundError:
            break
        if stat.S_ISLNK(mode):
            raise ValueError('unsafe source path: symlink')
    return path


def open_binary(path):
    # Traverse with directory descriptors so a checked ancestor cannot be swapped
    # for a link between validation and open.
    path = selected_path(path)
    if not hasattr(os, 'O_NOFOLLOW'):
        return path.open('rb')
    flags = os.O_RDONLY | os.O_NOFOLLOW
    fd = os.open(path.anchor, flags | os.O_DIRECTORY)
    try:
        for part in path.parts[1:-1]:
            child = os.open(part, flags | os.O_DIRECTORY, dir_fd=fd)
            os.close(fd)
            fd = child
        leaf = os.open(path.name, flags | os.O_NONBLOCK, dir_fd=fd)
        if not stat.S_ISREG(os.fstat(leaf).st_mode):
            os.close(leaf)
            raise ValueError('unsafe source: expected a regular file')
        return os.fdopen(leaf, 'rb')
    finally:
        os.close(fd)


@dataclass(frozen=True)
class Message:
    key: str
    kind: str
    text: str
    ts: int
    turn: int
    speaker: str = ''
    asr: bool = False
    timestamp_estimated: bool = False


def timestamp(value):
    try:
        return ms(value) if value else 0
    except (ValueError, TypeError, OverflowError):
        return 0


def user_text(text):
    clean, meta = parse_input_envelope(text, owner_ids=())
    if meta.get('input_source') != 'user' or meta.get('source_ref') or meta.get('input_id'):
        return ''
    return clean


def managed_ids(qa, core, *, connect=None):
    connect = connect or (lambda path: closing(ro(path)))
    result = set()
    if core and core.is_file():
        with connect(core) as db:
            result.update(row[0] for row in db.execute(
                'SELECT DISTINCT native_session_id FROM turns WHERE native_session_id IS NOT NULL'))
            for native, bindings in db.execute(
                    "SELECT json_extract(data,'$.native_session_id'),"
                    "json_extract(data,'$.config.native_sessions') FROM sessions"):
                result.add(native)
                result.update(value for value in json.loads(bindings or '{}').values()
                              if isinstance(value, str))
    if qa and qa.is_file():
        with connect(qa) as db:
            result.update(row[0] for row in db.execute('SELECT native_session_id FROM managed_native_sessions'))
    return result


def store_session(qa, core, source, native, messages, *, coverage=None):
    if not messages:
        return None, 0
    with writer(qa) as db, (closing(ro(core)) if core.is_file() else nullcontext()) as main:
        conv = open_conversation(db, main, source, native)
        if conv is None:
            return None, 0
        if source != 'agy':
            keys = {row[0] for row in db.execute(
                'SELECT source_event_key FROM qa_events WHERE conv_id=?', (conv,))}
            if keys and keys.isdisjoint(f'ext:{row.key}' for row in messages):
                raise ValueError('history source conflict: native conversation has no matching events')
        added = 0
        for row in messages:
            user = row.kind == 'user'
            key = f'ext:{row.key}'
            existing = db.execute(
                'SELECT kind,text,turn_no,actor,input_modality,event_ts FROM qa_events '
                'WHERE conv_id=? AND source_event_key=?', (conv, key)).fetchone()
            modality = ('voice_asr' if row.asr else 'text') if user else ''
            if existing:
                # AGY's rotated index can recover text before provenance/time metadata.
                if tuple(existing)[:3] != (row.kind, row.text, row.turn) or (
                        source != 'agy' and tuple(existing)[3:] != (row.speaker, modality, row.ts)):
                    raise ValueError('history source conflict: the same native event has different content')
                continue
            added += bool(event(db, conv, key, row.kind, row.text, row.ts,
                                turn_no=row.turn, actor=row.speaker, actor_role='owner' if user else 'assistant',
                                is_owner=int(user), input_modality=modality,
                                text_source=('asr' if row.asr else 'typed') if user else '',
                                native_ref='timestamp_unknown_or_estimated' if row.timestamp_estimated else ''))
        save_cursor(db, source, native, '', conv, coverage or {}, added)
    return conv, added
