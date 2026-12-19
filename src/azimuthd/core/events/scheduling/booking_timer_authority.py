"""Preserve the ownership fence of existing booking timers (no workload observation)."""

import fcntl
import json
import os
from contextlib import contextmanager
from pathlib import Path
import re

from azimuthd.core.edge.ports import paths


def booking_id_for_key(key):
    matched = re.fullmatch(r'gpu-book(?:-[a-z-]+)?:(bk-[a-zA-Z0-9-]+)(?::[0-9]+)?', key)
    return matched[1] if matched else None


@contextmanager
def booking_timer_owner(row, *, generation=0, producer=False):
    sid = row['session_id']
    # In the producer lane, old booking timers still use their wire key as
    # evidence of booking ownership. A person's identical key is just a label.
    booking_id = booking_id_for_key(row['request_key']) if producer or not row['creator_key'] else None
    if not booking_id:
        yield sid, False
        return
    base = Path(os.environ.get('COLAB_WORKBENCH_STATE_DIR')
                or paths.setting('CORTEX_BOOKING_STATE_DIR', paths.resolve_state_dir() / 'bookings'))
    try:
        lock = (base / 'bookings.lock').open('rb')
    except OSError:
        yield None, True
        return
    with lock:
        try:
            fcntl.flock(lock, fcntl.LOCK_SH | fcntl.LOCK_NB)
        except BlockingIOError:
            yield sid, True  # Retry on next supervisor pass; don't block the event loop.
            return
        try:
            ledger = json.loads((base / 'bookings.json').read_text(encoding='utf-8'))
        except (OSError, ValueError):
            ledger = None
        if not isinstance(ledger, dict) or not isinstance(ledger.get('bookings'), list) or not isinstance(ledger.get('history', []), list):
            yield None, True
            return
        for record in reversed(ledger.get('history', []) + ledger['bookings']):
            if record['booking_id'] != booking_id:
                continue
            if sid in record.get('previous_owner_sessions', ()) and record.get('session_id') != sid:
                yield None, False
                return
            if sid == record.get('session_id') and generation != int(record.get('owner_generation') or 0):
                yield None, False
                return
            break
        yield sid, False
