"""Shared per-conversation import transaction primitives."""
import json

from azimuthd.tools.history import conversation, now_ms
from azimuthd.tools.history.project import remember_native


def open_conversation(db, core, kind, native, **metadata):
    if core is not None:
        remember_native(db, core)
    if db.execute('SELECT 1 FROM managed_native_sessions WHERE native_session_id=?', (native,)).fetchone():
        return None
    conv = f'ext:{kind}:{native}'
    conversation(db, conv, origin='imported_harness', source_kind=kind, trust_scope='owner_private',
                 native_session_id=native, source_locator=f'{kind}:{native}', **metadata)
    return conv


def save_cursor(db, kind, native, locator, conv, cursor, count):
    db.execute("""INSERT INTO import_cursors
      (source_kind,native_session_id,source_path,conv_id,cursor_json,imported_events,updated_at)
      VALUES(?,?,?,?,?,?,?)
      ON CONFLICT(source_kind,native_session_id) DO UPDATE SET source_path=excluded.source_path,
      cursor_json=excluded.cursor_json,imported_events=import_cursors.imported_events+excluded.imported_events,
      updated_at=excluded.updated_at""", (kind, native, locator, conv, json.dumps(cursor), count, now_ms()))
