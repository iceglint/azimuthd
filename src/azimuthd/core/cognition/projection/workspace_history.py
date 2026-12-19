"""Admission provenance for automatic IM history after a workspace cutover."""
from contextlib import closing
from pathlib import Path
import sqlite3


def admitted_message_ids(database, platform, channel, generation, ids):
    """Only messages admitted to this routing generation are automatic context.

    Look up known source IDs via the Inbox index. IM timestamps and wall-clock
    publication are not receipts. Ambiguous re-admissions stay out of context.
    """
    mids = {str(mid) for mid in ids if mid}
    if not mids or not database or not Path(database).is_file():
        return set()
    prefix = f'{platform}:{channel}:'
    allowed = set()
    with closing(sqlite3.connect(Path(database).resolve().as_uri() + '?mode=ro', uri=True)) as db:
        keys = [prefix + mid for mid in sorted(mids)]
        for offset in range(0, len(keys), 400):
            batch = keys[offset:offset + 400]
            marks = ','.join('?' for _ in batch)
            for key, in db.execute(f"""
                SELECT i.source_key
                FROM inbox i JOIN sessions s USING (session_id)
                WHERE i.source_key IN ({marks}) AND i.kind='user'
                  AND json_extract(i.target,'$.platform')=?
                  AND json_extract(i.target,'$.channel')=?
                GROUP BY i.source_key
                HAVING min(coalesce(json_extract(s.data,'$.config.workspace_generation'),0))=?
                   AND max(coalesce(json_extract(s.data,'$.config.workspace_generation'),0))=?
            """, (*batch, platform, str(channel), generation, generation)):
                allowed.add(key.removeprefix(prefix))
    return allowed
