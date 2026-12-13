"""Keep questionnaire messages out of ordinary QQ context projections."""
from contextlib import closing
import json
from pathlib import Path
import sqlite3

from .protocol.identities import extract_receipt_message_ids, signed_message_id


def message_ids(core_db, group_id):
    """Read durable control custody and native output receipts, not text heuristics."""
    gid = str(group_id)
    if not gid.isdecimal() or not core_db or not Path(core_db).is_file():
        return set()
    mids = set()
    # The session namespace is dedicated to QQ calibration, so the indexed
    # prefix is group-local; no group archive scan is necessary.
    sid_filter = f'qq:{gid}:calibration:*'
    with closing(sqlite3.connect(Path(core_db).resolve().as_uri() + '?mode=ro', uri=True)) as db:
        for source_key, in db.execute(
                "SELECT source_key FROM inbox WHERE session_id GLOB ? AND json_extract(control,'$.operation')='calibrate'",
                (sid_filter,)):
            if mid := signed_message_id(source_key.rsplit(':', 1)[-1]):
                mids.add(mid)
        for receipt, in db.execute(
                "SELECT p.receipt FROM deliveries d JOIN delivery_parts p USING (delivery_id) "
                "WHERE d.source_session GLOB ? AND d.request_key GLOB 'control:*'",
                (sid_filter,)):
            mids.update(extract_receipt_message_ids(json.loads(receipt), include_all_keys=True))
    return mids


def hide(snapshot, mids):
    if not mids:
        return snapshot

    def visible(row):
        return not isinstance(row, dict) or signed_message_id(row.get('message_id')) not in mids

    out = dict(snapshot)
    for key in ('recent', 'after_current'):
        if isinstance(out.get(key), list):
            out[key] = [row for row in out[key] if visible(row)]
    reply = out.get('reply')
    if isinstance(reply, dict) and not visible(reply.get('message')):
        out.pop('reply')
    return out
