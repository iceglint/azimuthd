"""SQLite writes and custody transitions for Inbox rows; callers own transactions."""
import json

from azimuthd.core.edge.ports.contracts import InputItem, Part, Target
from azimuthd.core.edge.ports.legacy_wire import persisted_input_kind


def pending(db, session_id):
    return db.execute("SELECT * FROM inbox WHERE session_id=? AND state IN ('queued','preparing') "
                      "AND turn_id IS NULL ORDER BY created,rowid", (session_id,)).fetchall()


def stage(db, turn_id, box_id, rows, *, initial=False):
    # Initial prompt failure and steer rejection have different replay rules.
    disposition = 'turn_input' if initial else None
    db.executemany("UPDATE inbox SET state='staged',box_id=?,turn_id=?,disposition=?,error=NULL,"
                   "deferred_turn_id=NULL WHERE item_id=?",
                   [(box_id, turn_id, disposition, row['item_id']) for row in rows])


def confirm_consumption(db, turn_id, item_ids):
    consumed = []
    sequence = db.execute(
        'SELECT coalesce(max(consumption_order),0) FROM inbox WHERE turn_id=?',
        (turn_id,)).fetchone()[0]
    for item_id in item_ids:
        updated = db.execute(
            "UPDATE inbox SET state='processing',disposition=NULL,error=NULL,"
            "deferred_turn_id=NULL,consumption_order=? "
            "WHERE item_id=? AND turn_id=? AND state IN ('queued','staged')",
            (sequence + 1, item_id, turn_id))
        if updated.rowcount:
            sequence += 1
            consumed.append(db.execute("SELECT * FROM inbox WHERE item_id=?", (item_id,)).fetchone())
    return consumed


_RETURN = (
    "UPDATE inbox SET state=CASE WHEN mode='passive' THEN 'buffered' ELSE 'queued' END,"
    "box_id=NULL,turn_id=NULL,disposition=NULL,error=NULL,deferred_turn_id=? WHERE turn_id=? ")


def return_unconsumed(db, turn_id):
    db.execute(_RETURN + "AND state IN ('queued','staged')", (turn_id, turn_id))


def return_prompt_suffix(db, turn_id, item_ids):
    return db.executemany(_RETURN + "AND item_id=? AND state='staged' AND disposition='turn_input'",
                          ((turn_id, turn_id, item_id) for item_id in item_ids)).rowcount


def return_rejected_steers(db, turn_id, item_ids):
    # A proven rejection can race a settlement that marked it uncertain.
    return db.executemany(_RETURN + "AND item_id=? AND state IN ('staged','failed','unknown')",
                          ((turn_id, turn_id, item_id) for item_id in item_ids)).rowcount


def return_proven_unsubmitted(db, turn_id, item_ids):
    db.executemany(_RETURN + "AND item_id=? AND state='staged'",
                   ((turn_id, turn_id, item_id) for item_id in item_ids))


def return_after_reconciliation(db, turn_id, item_id):
    # The caller has reconciled native evidence under the same transaction.
    db.execute(_RETURN + "AND item_id=?", (turn_id, turn_id, item_id))


def interrupt_service(db, item_id):
    db.execute("UPDATE inbox SET state='interrupted',disposition='service_authority_changed' "
               "WHERE item_id=? AND state='queued' AND turn_id IS NULL", (item_id,))


def interrupt_sender(db, item_id):
    db.execute("UPDATE inbox SET state='interrupted',disposition='source_inactive' "
               "WHERE item_id=? AND kind='c2c' AND state IN ('queued','buffered') AND turn_id IS NULL", (item_id,))


def revoke_event_input(db, item_id):
    db.execute("UPDATE inbox SET state='interrupted',disposition='event_authority_changed',parts='[]' "
               "WHERE item_id=?", (item_id,))


def update_native_audio_status(db, row, index, path, status):
    """Update only the transport receipt; do not append derived input."""
    context = json.loads(row['source_context'] or '{}')
    for entry in context.get('native_audio') or ():
        if entry.get('part_index') == index and entry.get('path') == path:
            if entry.get('transcription_status') != status:
                entry['transcription_status'] = status
                db.execute('UPDATE inbox SET source_context=? WHERE item_id=?',
                           (json.dumps(context, ensure_ascii=False), row['item_id']))
            break


def buffer_queued(db, item_id, key):
    db.execute("""UPDATE inbox SET mode='passive',state='buffered',
        source_context=json_set(json_remove(source_context,'$.task_authority_id'),
          '$.wake_policy','next_turn','$.coalesce_key',?,'$.buffered_at',strftime('%Y-%m-%dT%H:%M:%fZ','now'))
        WHERE item_id=? AND kind='c2c' AND state='queued' AND turn_id IS NULL""", (key, item_id))


def supersede_buffered(db, session_id, source_session, key):
    db.execute("UPDATE inbox SET state='superseded' WHERE session_id=? AND state='buffered' "
               "AND json_extract(source_context,'$.source_session')=? "
               "AND json_extract(source_context,'$.coalesce_key')=?",
               (session_id, source_session, key))


def supersede_stale_buffered(db, session_id):
    # A returned snapshot may be older than one already consumed.
    db.execute("""UPDATE inbox AS old SET state='superseded'
        WHERE old.session_id=? AND old.state='buffered'
          AND json_extract(old.source_context,'$.coalesce_key') IS NOT NULL
          AND EXISTS(SELECT 1 FROM inbox newer
            WHERE newer.session_id=old.session_id AND newer.mode='passive'
              AND (newer.created,newer.rowid)>(old.created,old.rowid)
              AND json_extract(newer.source_context,'$.source_session')=json_extract(old.source_context,'$.source_session')
              AND json_extract(newer.source_context,'$.coalesce_key')=json_extract(old.source_context,'$.coalesce_key'))""",
               (session_id,))


def read_buffered(db, session_id):
    return db.execute("SELECT * FROM inbox WHERE session_id=? AND state='buffered' "
                      "AND turn_id IS NULL ORDER BY created,rowid", (session_id,)).fetchall()


def input_item(row):
    context = json.loads(row['source_context'] or '{}')
    kind = persisted_input_kind(row['kind'], row['source_key'], row['actor'], context)
    return InputItem(row['item_id'], kind, row['mode'], tuple(Part(**p) for p in json.loads(row['parts'])),
                     Target(**json.loads(row['target'])) if row['target'] else None, row['actor'],
                     json.loads(row['control']) if row['control'] else None, row['source_key'], context)


# A pending prepare, a deferred steer, or a staged steer awaiting an
# acknowledgment blocks younger work. The turn's initial prompt does not.
_STEER_QUEUE = """SELECT * FROM inbox i WHERE i.session_id=? AND
    ((i.turn_id IS NULL AND i.state IN ('queued','preparing'))
    OR (i.turn_id=? AND i.state='staged' AND i.mode='steer' AND EXISTS(
        SELECT 1 FROM inbox p WHERE p.session_id=i.session_id AND p.turn_id=? AND p.state='processing')))
    ORDER BY i.created,i.rowid"""


def steer_queue(db, session_id, turn_id, *, head_only=False):
    # Fetch a stable snapshot before authorization can revoke rows in this list.
    return db.execute(_STEER_QUEUE + (' LIMIT 1' if head_only else ''),
                      (session_id, turn_id, turn_id)).fetchall()
