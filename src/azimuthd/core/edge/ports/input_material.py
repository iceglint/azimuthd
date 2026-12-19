"""Atomic input-material update shared by voice workers and Core custody."""
from contextlib import contextmanager
import json
import sqlite3


def record_input_material(database, item_id, transform):
    """Atomically replace an input's material and optional delivery pointer."""
    with _material_writer(database) as db:
        row = db.execute('SELECT parts,source_context FROM inbox WHERE item_id=?', (item_id,)).fetchone()
        if row is None:
            raise ValueError('voice input is unavailable')
        parts, context = json.loads(row['parts']), json.loads(row['source_context'] or '{}')
        changed, pointer = transform(parts, context)
        if not changed:
            return
        db.execute('UPDATE inbox SET parts=?,source_context=? WHERE item_id=?',
                   (json.dumps(parts, ensure_ascii=False), json.dumps(context, ensure_ascii=False), item_id))
        if pointer is not None:
            db.execute('INSERT OR IGNORE INTO imports VALUES(?,?,?,?)', pointer)


@contextmanager
def _material_writer(database, *, timeout=15, immediate=True):
    db = sqlite3.connect(database, timeout=timeout)
    db.row_factory = sqlite3.Row
    try:
        with db:
            if immediate:
                db.execute('BEGIN IMMEDIATE')
            yield db
    finally:
        db.close()
