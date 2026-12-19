"""Signed turn record format shared by Core and read-only native history.

These routines never initialize a key, migrate a database or authorize a caller.
"""
import hmac
import json
import os
from pathlib import Path
import sqlite3
import stat


def key_path(database):
    path = Path(database).resolve()
    return path.with_name(path.name + '.grant-key')


def read_key(path):
    with os.fdopen(os.open(path, os.O_RDONLY | os.O_NOFOLLOW), 'rb') as reader:
        meta = os.fstat(reader.fileno())
        if not stat.S_ISREG(meta.st_mode) or meta.st_mode & 0o077 or meta.st_uid != os.geteuid():
            raise PermissionError('invalid_turn_signing_key')
        key = reader.read(33)
    if len(key) != 32:
        raise PermissionError('invalid_turn_signing_key')
    return key


def digest(key, *values):
    payload = json.dumps(values, sort_keys=True, separators=(',', ':')).encode()
    return hmac.digest(key, payload, 'sha256').hex()


def signature(key, sid, tid, task, raw):
    return digest(key, 'turn', sid, tid, task.task_id, task.revision, task.origin_actor,
                  task.origin_field, task.allowed_target_fields, task.determined_level, raw)


def snapshot(db, sid, tid, *, key, task_type):
    """Read the binding and payload together. Revision zero is a cutover marker."""
    cursor = db.cursor()
    cursor.row_factory = sqlite3.Row
    row = cursor.execute("""SELECT g.*,a.task_id,a.origin_actor,a.origin_field,a.writer_session_id,
        a.determined_level,a.allowed_target_fields_json,a.revision AS current_revision FROM turn_grants g
        JOIN turns t USING(turn_id) JOIN turn_task_authority b USING(turn_id)
        JOIN task_authority a ON a.task_id=b.task_id WHERE t.session_id=? AND t.turn_id=?""", (sid, tid)).fetchone()
    if row is None:
        raise PermissionError('turn_grant_missing')
    if row['revision'] == 0:
        return None
    task = task_type(task_id=row['task_id'], origin_actor=row['origin_actor'], origin_field=row['origin_field'],
                     writer_session_id=row['writer_session_id'], revision=row['current_revision'],
                     determined_level=row['determined_level'],
                     allowed_target_fields=json.loads(row['allowed_target_fields_json'] or 'null'))
    raw = row['grant_json']
    if row['revision'] != task.revision or not hmac.compare_digest(
            row['signature'], signature(key(), sid, tid, task, raw)):
        raise PermissionError('turn_grant_invalid')
    return task, json.loads(raw)


def historical_isolation(db, sid, tid):
    """Locate the account layout of an actual execution, not the latest room policy."""
    from types import SimpleNamespace

    path = db.execute("PRAGMA database_list").fetchone()[2]
    if not path:
        raise PermissionError('turn_grant_missing')
    record = snapshot(db, sid, tid, key=lambda: read_key(key_path(path)), task_type=SimpleNamespace)
    if not record:
        raise PermissionError('turn_grant_missing')
    _, view = record
    return view['fs']['mode'] != 'host_unrestricted' or view['network']['egress_mode'] != 'direct'
