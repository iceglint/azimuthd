"""Ledger operations for re-routing an already consumed native input."""
import json
import time
from dataclasses import asdict

from azimuthd.core.edge.ports.contracts import Target
from azimuthd.core.edge.ports.platform_registry import behavior
from azimuthd.core.edge.ports.wire import dumps, uid


class TransferRejected(ValueError):
    pass


def reject(code):
    raise TransferRejected(code)


def context(row):
    return json.loads(row['source_context'] or '{}')


def original_user(row, session):
    if row['kind'] != 'user' or row['control'] is not None or not row['actor']:
        return False
    ctx = context(row)
    p, c = session.target.platform, session.target.channel
    mid = behavior(p, 'input_transfer_native_id', ctx)
    return (bool(mid) and row['source_key'] == f'{p}:{c}:{mid}'
            and not ctx.get('origin') and not ctx.get('delivery_id') and not ctx.get('source_session')
            and not ctx.get('caller_service') and not ctx.get('task_authority_id') and not ctx.get('system_notice'))

def source_reply_started(store, source, turn_id):
    return (source.config.get('explicit_final_turn_id') == turn_id
            or store.db.execute('SELECT 1 FROM outputs WHERE turn_id=?', (turn_id,)).fetchone()
            or store.db.execute('SELECT 1 FROM deliveries WHERE source_session=? AND request_key=?',
                                (source.session_id, 'turn:' + turn_id)).fetchone())


def root_still_needed(store, source, item_id, turn_id):
    row = store.db.execute("""SELECT 1 FROM inbox JOIN turns USING(turn_id)
        WHERE item_id=? AND inbox.session_id=? AND turn_id=?
          AND inbox.state='processing' AND turns.state='running'""",
        (item_id, source.session_id, turn_id)).fetchone()
    return row is not None and not source_reply_started(store, source, turn_id)


def source_input(store, lease, request):
    """Called both at preflight and under the writer lock. Never select history."""
    sid, tid = lease['session_id'], lease['task_id']
    turn = store.active_turn(sid)
    if not turn or turn['turn_id'] != tid:
        reject('transfer_turn_inactive')
    source = store.session(sid)
    rows = store.db.execute('SELECT * FROM inbox WHERE session_id=? AND turn_id=?', (sid, tid)).fetchall()
    for row in rows:
        prior = context(row).get('transfer')
        if prior and prior['request']['request_key'] == request['request_key']:
            if prior['request'] != request:
                reject('transfer_request_conflict')
            if prior.get('result'):
                return source, row, prior
            selected = [row]
            break
    else:
        selected = [r for r in rows if r['item_id'] == request.get('item_id')] if request.get('item_id') else [
            r for r in rows if original_user(r, source) and r['state'] in ('processing', 'completed')]
    if len(selected) != 1:
        reject('transfer_input_required' if not request.get('item_id') else 'transfer_input_unavailable')
    item = selected[0]
    if context(item).get('handoff_hops'):
        reject('transfer_hop_limit')
    if not original_user(item, source) or item['state'] != 'processing':
        reject('transfer_input_unavailable')
    prior = context(item).get('transfer')
    if prior and prior['request'] != request:
        reject('transfer_request_conflict')
    if source_reply_started(store, source, tid):
        reject('transfer_turn_already_answered')
    return source, item, prior


def destination_available(store, source, target):
    cfg = target.config
    if (target.session_id == source.session_id or cfg.get('compacted') or cfg.get('superseded_by')
            or cfg.get('execution_owner') == 'surface' or cfg.get('observation') or cfg.get('companion')
            or cfg.get('public_admin_worker') or cfg.get('pending_activation')):
        reject('transfer_target_unavailable')
    if behavior(target.target.platform, 'input_transfer_request', target, default=False) and not store.active_turn(target.session_id):
        latest = store.db.execute(
            'SELECT state FROM turns WHERE session_id=? ORDER BY started DESC LIMIT 1',
            (target.session_id,),
        ).fetchone()
        if latest and latest['state'] not in ('running', 'presenting', 'completed'):
            reject('transfer_target_unavailable')
    if target.native_session_id and store.db.execute(
            """SELECT 1 FROM native_leases WHERE harness=? AND native_session_id=?
            AND owner_kind='surface_attach' AND expires>?""",
            (target.harness, target.native_session_id, time.time())).fetchone():
        reject('transfer_target_unavailable')


def birth(store, session):
    rows = store.db.execute('SELECT * FROM inbox WHERE session_id=? AND kind=? ORDER BY created,rowid',
                            (session.session_id, 'user'))
    return next((row['created'] for row in rows
                 if not context(row).get('handoff_hops') and original_user(row, session)), None)


def remember(store, item, value):
    src = {**context(item), 'transfer': value}
    store.db.execute('UPDATE inbox SET source_context=? WHERE item_id=?', (dumps(src), item['item_id']))


def commit(store, item, source, target, request, *, parts, identity, permalink=None):
    """Requires the caller's transaction and freshly verified admission."""
    original = context(item)
    mid = original.get('source_message_id') or original.get('message_ts')
    provenance = {
        'item_id': item['item_id'], 'session_id': source.session_id,
        'message_id': mid, 'timestamp': original.get('message_ts') or original.get('native_event_time') or mid,
        'admitted_at': item['created'],
    }
    if permalink:
        provenance['permalink'] = permalink
    ctx = {
        **identity, 'source_message_id': mid, 'transferred_from': provenance, 'handoff_hops': 1,
        **{k: original[k] for k in ('message_ts', 'team_id', 'input_parts_retention') if k in original},
    }
    target_item = uid()
    if store.db.execute('SELECT 1 FROM inbox WHERE session_id=? AND kind=? AND source_key=?',
                        (target.session_id, 'user', item['source_key'])).fetchone():
        reject('transfer_target_input_exists')
    store.db.execute("""INSERT INTO inbox
        (item_id,session_id,source_key,kind,mode,parts,state,created,target,actor,source_context,author_input)
        VALUES(?,?,?,'user','steer',?,'queued',?,?,?,?,?)""",
        (target_item, target.session_id, item['source_key'], parts, time.time(),
         dumps(asdict(target.target)), item['actor'], dumps(ctx), item['author_input']))
    result = {'state': 'transferred', 'item_id': target_item, 'target_session_id': target.session_id}
    prior = {**(original.get('transfer') or {}), 'request': request, 'result': result}
    updated = store.db.execute("""UPDATE inbox SET state='completed',disposition='transferred',source_context=?
        WHERE item_id=? AND session_id=? AND turn_id=? AND state='processing'""",
        (dumps({**original, 'transfer': prior}), item['item_id'], source.session_id, item['turn_id']))
    if updated.rowcount != 1:
        reject('transfer_source_changed')
    return result


def original_target(row, fallback):
    return Target(**json.loads(row['target'])) if row['target'] else fallback
