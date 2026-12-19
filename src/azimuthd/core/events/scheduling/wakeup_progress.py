"""Persist the latest expected state of a Workbench booking wakeup."""
import json
from collections.abc import Callable

from azimuthd.core.events.scheduling.wakeups import _clean_key

DDL = """CREATE TABLE IF NOT EXISTS booking_wakeup_progress(
 session_id TEXT NOT NULL, request_key TEXT NOT NULL,
 revision INTEGER NOT NULL, operation_id TEXT NOT NULL, receipt TEXT NOT NULL,
 PRIMARY KEY(session_id, request_key))"""

# A replay needs only its old identity and state, not another stored copy of the
# input text or of the scheduler/worker state.
_RECEIPT = ('wakeup_id', 'item_id', 'kind', 'state', 'due_at', 'fired_at')


def apply(store, *, session_id: str, request_key: str, revision: int, operation_id: str,
          perform: Callable[[bool], dict], independent: bool = False, producer_task=None,
          kind: str | None = None) -> dict:
    """Apply operations after producer and target authorization.

    `perform(True)` can mutate the corresponding ETA under this transaction.
    An older independent business notification still gets `perform(False)`:
    it may publish/reuse its own event but must not mutate a later ETA.
    """
    key = _clean_key(request_key)
    if not isinstance(operation_id, str):
        raise ValueError('invalid_operation_id')
    operation_id = _clean_key(operation_id, 'operation_id')
    if type(revision) is not int or not 0 < revision <= (1 << 63) - 1:
        raise ValueError('invalid_source_revision')
    receipt = {'session_id': session_id, 'request_key': key}
    with store.tx():
        store.db.execute(DDL)
        current = store.db.execute('''SELECT revision, operation_id, receipt
            FROM booking_wakeup_progress WHERE session_id=? AND request_key=?''',
            (session_id, key)).fetchone()
        saved = json.loads(current['receipt']) if current is not None else None
        if saved is not None and saved.pop('_producer_task', producer_task) != producer_task:
            raise KeyError(key)
        if current is not None and current['revision'] == revision:
            # A cancellation that found no row omitted kind; only timer cancellations
            # can produce that receipt. An event is not a replay of a timer or vice versa.
            if current['operation_id'] != operation_id or (
                    kind is not None and saved.get('kind', 'timer') != kind):
                raise ValueError('request_key_conflict')
            return {**receipt, **saved, 'reused': True}
        if current is not None and current['revision'] > revision:
            if independent:
                return perform(False)
            return {**receipt, 'state': 'superseded', 'reused': True}
        result = perform(True)
        compact = {name: result[name] for name in _RECEIPT if name in result}
        if producer_task is not None:
            compact['_producer_task'] = producer_task
        store.db.execute('''INSERT INTO booking_wakeup_progress VALUES(?,?,?,?,?)
            ON CONFLICT(session_id,request_key) DO UPDATE SET revision=excluded.revision,
            operation_id=excluded.operation_id,receipt=excluded.receipt''',
            (session_id, key, revision, operation_id, json.dumps(compact, separators=(',', ':'))))
        return {**receipt, **result}
