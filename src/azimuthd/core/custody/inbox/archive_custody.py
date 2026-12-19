"""Pinned read-side compatibility projections for legacy archive adapters.

These are TEMP views over Core custody, not additional ledgers. Adapter code
can project historical vocabulary without binding to Core's storage tables.
"""
_CUSTODY = {
    'inbox': 'item_id,session_id,source_key,kind,mode,parts,state,created,source_context,target,turn_id,error,actor,control,disposition',
    'sessions': 'session_id,data',
    'turns': 'turn_id,state,started,finished,native_session_id,result',
    'imports': 'rowid AS rowid,source,kind,source_id,dest_id',
    'deliveries': 'delivery_id,source_session,request_key,state,parts,target,request,created,updated',
    'delivery_parts': 'rowid AS rowid,delivery_id,state,receipt,ordinal',
}


def install_archive_projections(db):
    for name, columns in _CUSTODY.items():
        db.execute(f'CREATE TEMP VIEW IF NOT EXISTS core_archive_{name} AS SELECT {columns} FROM main.{name}')


def connection_projection_rows(db, source, kind, *, prefix=None, ordered=False):
    query = 'SELECT source_id,dest_id FROM main.imports WHERE source=? AND kind=?'
    args = (source, kind)
    if prefix is not None:
        query += ' AND source_id>=? AND source_id<?'
        args += (prefix, prefix+'\uffff')
    if ordered:
        query += ' ORDER BY rowid'
    return db.execute(query, args).fetchall()


def connection_write_projection(db, source, kind, key, value, *, refresh=False):
    if refresh:
        db.execute('INSERT INTO main.imports VALUES(?,?,?,?) '
                   'ON CONFLICT(source,kind,source_id) DO UPDATE SET dest_id=excluded.dest_id',
                   (source, kind, key, value))
    else:
        db.execute('INSERT OR IGNORE INTO main.imports VALUES(?,?,?,?)', (source, kind, key, value))


def connection_remove_projection(db, source, kind, key):
    db.execute('DELETE FROM main.imports WHERE source=? AND kind=? AND source_id=?', (source, kind, key))


def fail_unstarted_import(db, source, task_id, error):
    db.execute("""UPDATE main.inbox SET state='failed',error=? WHERE state IN ('preparing','queued','staged')
        AND (item_id=? OR item_id IN (SELECT dest_id FROM main.imports WHERE source=? AND kind='input' AND source_id=?))""",
        (error, task_id, source, task_id))


def active_media_references(db):
    return {row[0] for row in db.execute("""SELECT json_extract(p.value,'$.path') FROM main.deliveries d,json_each(d.parts) p
        WHERE d.state!='delivered' AND json_extract(p.value,'$.path') IS NOT NULL
        UNION SELECT json_extract(p.value,'$.path') FROM main.inbox i,json_each(i.parts) p
        WHERE i.state IN ('preparing','queued','staged','processing','unknown')
          AND json_extract(p.value,'$.path') IS NOT NULL""")}


def active_media_reference(db, path):
    return bool(db.execute("""SELECT 1 FROM main.deliveries d,json_each(d.parts) p
        WHERE d.state!='delivered' AND json_extract(p.value,'$.path')=?
        UNION ALL SELECT 1 FROM main.inbox i,json_each(i.parts) p
        WHERE i.state IN ('preparing','queued','staged','processing','unknown') AND json_extract(p.value,'$.path')=? LIMIT 1""",
        (path, path)).fetchone())


def imported_task_transfer(db, source, identity):
    item = db.execute("""SELECT i.parts,i.session_id,i.turn_id FROM main.inbox i LEFT JOIN main.imports m
        ON m.dest_id=i.item_id AND m.source=? AND m.kind IN ('input','live-input')
        WHERE i.item_id=? OR m.source_id=? LIMIT 1""", (source, identity, identity)).fetchone()
    if item is None:
        return None
    outputs = db.execute("""SELECT parts FROM main.deliveries WHERE source_session=?
        AND (json_extract(request,'$.source_turn_id')=? OR request_key=?)""",
        (item['session_id'], item['turn_id'], 'turn:'+str(item['turn_id']))).fetchall()
    return item['parts'], [row[0] for row in outputs]
