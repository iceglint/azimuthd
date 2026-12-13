"""Resolve a Slack message to the execution that actually consumed or emitted it."""
from dataclasses import dataclass
import json
import re

from cortex.contracts import CortexError, Target


@dataclass(frozen=True)
class ForkPoint:
    session_id: str
    native_id: str
    choice: dict
    input_id: str = ''
    input_ids: tuple[str, ...] = ()
    text: str = ''
    native_turn_id: str = ''
    native_item_id: str = ''


def _point_error(code, *, retryable=False):
    return CortexError(code, category='routing', retryable=retryable)


def _turn_point(store, turn_id, scope, *, input_row=None, output=None, native_output=None):
    turn = store.db.execute('SELECT * FROM turns WHERE turn_id=?', (turn_id,)).fetchone()
    if not turn:
        raise _point_error('fork_turn_unknown')
    session = store.session(turn['session_id'])
    if session.target != scope or (turn['target'] and Target(**json.loads(turn['target'])) != scope):
        raise _point_error('fork_source_scope_mismatch')
    if any(session.config.get(k) for k in ('public', 'observation', 'hidden_c2c', 'execution_base_session')):
        raise _point_error('fork_source_not_authorized')
    recorded = json.loads(turn['context_decision'] or '{}')
    attempts = [a for a in recorded.get('attempts', ()) if a.get('native_id') and a.get('model') and a.get('harness')]
    confirmed = json.loads(input_row['source_context'] or '{}').get('history_native_id') if input_row else None
    if input_row and not confirmed:
        raise _point_error('fork_input_not_confirmed', retryable=turn['state'] == 'running')
    anchor = (native_output or {})
    native_id = confirmed.removeprefix('agy:') if confirmed else anchor.get('native_id') or turn['native_session_id']
    selected = [a for a in attempts if a['native_id'] == native_id]
    if len(selected) != 1:
        raise _point_error('fork_native_route_unconfirmed', retryable=turn['state'] == 'running')
    spec = selected[0]
    choice = {'backend': spec['harness'], 'model': spec['model'],
              **{f: spec[f] for f in ('provider', 'effort') if spec.get(f) is not None}}
    ids = tuple(r[0] for r in store.db.execute(
        "SELECT item_id FROM inbox WHERE turn_id=? AND state IN ('processing','completed') ORDER BY created,rowid",
        (turn_id,),
    ))
    return ForkPoint(session.session_id, native_id, choice, input_row['item_id'] if input_row else '',
                     ids, output or '', str(anchor.get('turn_id') or ''), str(anchor.get('item_id') or ''))


def locate(store, scope, message_ts):
    """No nearest-turn or latest-message fallback; ambiguous records cannot seed a child."""
    key = 'slack:' + scope.channel + ':' + message_ts
    inputs = store.db.execute(
        "SELECT * FROM inbox WHERE source_key=? AND kind='user' AND json_extract(target,'$.thread')=?",
        (key, scope.thread),
    ).fetchall()
    if inputs:
        if len(inputs) != 1:
            raise _point_error('fork_source_message_ambiguous')
        row = inputs[0]
        confirmed = json.loads(row['source_context'] or '{}').get('history_native_id')
        if not row['turn_id'] or (row['state'] not in ('processing', 'completed') and not confirmed):
            raise _point_error('fork_input_not_confirmed', retryable=row['state'] in ('queued', 'staged', 'preparing'))
        return _turn_point(store, row['turn_id'], scope, input_row=row)
    rows = store.db.execute("""
        SELECT d.delivery_id,d.mode,d.state,d.target_item,d.request_key,d.parts,d.request,dp.receipt,dp.ordinal,
            (SELECT count(*) FROM delivery_parts p WHERE p.delivery_id=d.delivery_id) part_count
        FROM deliveries d JOIN delivery_parts dp USING(delivery_id)
        WHERE json_extract(d.target,'$.platform')='slack'
          AND json_extract(d.target,'$.channel')=?
          AND json_extract(d.target,'$.thread')=?
          AND dp.state='delivered'
          AND EXISTS (SELECT 1 FROM json_each(dp.receipt,'$.messages') m
                      WHERE json_extract(m.value,'$.ts')=?)
        """, (scope.channel, scope.thread, message_ts)).fetchall()
    if len(rows) != 1:
        raise _point_error('fork_source_message_unknown' if not rows else 'fork_source_message_ambiguous')
    row = rows[0]
    req = json.loads(row['request'] or '{}')
    parts = json.loads(row['parts'])
    receipts = json.loads(row['receipt']).get('messages', ())
    if row['mode'] == 'c2c':
        # Existing-thread C2C presents provenance then the task body, but
        # admits both together as one input in the receiving session.
        if not (len(parts) == row['part_count'] == 2 and row['ordinal'] == 1
                and len(receipts) == 1 and parts[1]['kind'] in ('markdown','text')
                and parts[0].get('text','').startswith('[Verified Cortex inter-agent message;')):
            raise _point_error('fork_c2c_message_not_complete_body')
        item = store.db.execute(
            "SELECT * FROM inbox WHERE item_id=? AND kind='c2c' AND source_key=?",
            (row['target_item'], 'delivery:' + row['delivery_id']),
        ).fetchone()
        if row['state'] != 'delivered' or not item or not item['turn_id']:
            raise _point_error('fork_input_not_confirmed',
                               retryable=row['state'] not in ('delivered','delivery_failed')
                               or bool(item and item['state'] in ('queued','staged','preparing')))
        if not item['target'] or Target(**json.loads(item['target'])) != scope:
            raise _point_error('fork_source_scope_mismatch')
        return _turn_point(store, item['turn_id'], scope, input_row=item)
    if len(parts) != 1 or row['part_count'] != 1 or len(receipts) != 1 or parts[0]['kind'] not in ('markdown', 'text'):
        raise _point_error('fork_output_message_not_separable')
    key = row['request_key']
    if key.startswith('turn:'):
        turn_id = key.removeprefix('turn:')
    else:
        match = re.fullmatch(r'subturn-final:([^:]+):[^:]+', key)
        if not match:
            raise _point_error('fork_output_is_not_native_assistant')
        turn_id = match[1]
    req = req if isinstance(req, dict) else {}
    return _turn_point(store, turn_id, scope, output=parts[0]['text'], native_output=req.get('native_output'))
