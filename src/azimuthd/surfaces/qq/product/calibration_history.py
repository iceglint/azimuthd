"""Keep questionnaire messages out of ordinary QQ context projections."""
import json
from pathlib import Path

from azimuthd.core.runtime.sessions.store_queries import control_history_receipts
from azimuthd.surfaces.qq.gateway.protocol.identities import extract_receipt_message_ids, signed_message_id


def message_ids(core_db, group_id):
    """Read durable control custody and native output receipts, not text heuristics."""
    gid = str(group_id)
    if not gid.isdecimal() or not core_db or not Path(core_db).is_file():
        return set()
    mids = set()
    # The session namespace is dedicated to QQ calibration, so the indexed
    # prefix is group-local; no group archive scan is necessary.
    sid_filter = f'qq:{gid}:calibration:*'
    sources, receipts = control_history_receipts(core_db, sid_filter, 'calibrate')
    for source_key in sources:
        if mid := signed_message_id(source_key.rsplit(':', 1)[-1]):
            mids.add(mid)
    for receipt in receipts:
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
