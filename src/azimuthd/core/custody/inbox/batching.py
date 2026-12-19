"""FIFO admission boundaries for a new prompt and for a running turn's steers."""
from collections.abc import Callable
from sqlite3 import Row
from dataclasses import asdict, dataclass
import json

from azimuthd.core.authority import task_authority
from azimuthd.core.edge.ports.legacy_wire import persisted_input_kind
from azimuthd.core.storage import task_authority as task_ledger


def candidates(session, pending, *, turn_id=None):
    """Stable partition within the ready lane only. Never reorder another lane."""
    if not session.config.get('alignment_guard') or not pending:
        return pending
    people, background = [], []
    target = asdict(session.target)
    for row in pending:
        if (row['state'] != 'queued' or row['control']
                or (turn_id and row['deferred_turn_id'] == turn_id)
                or (row['target'] and json.loads(row['target']) != target)):
            break
        ctx = json.loads(row['source_context'] or '{}')
        kind = persisted_input_kind(row['kind'], row['source_key'], row['actor'], ctx)
        if kind == 'user' and row['actor'] and not ctx.get('transferred_from'):
            people.append(row)
        elif (kind == 'c2c' or (kind == 'automatic' and ctx.get('wakeup_id'))) and not ctx.get('promote_to_execute'):
            background.append(row)
        else:
            break
    if people and background:
        return people + background + pending[len(people) + len(background):]
    return pending


def trigger_prefix(db, session, pending):
    """Stop at an outstanding prepare/control or a different admitted actor."""
    rows = []
    head_boundary = None
    for row in pending:
        if row['state'] == 'preparing' or row['control']:
            break
        if json.loads(row['source_context'] or '{}').get('promote_to_execute'):
            return rows or [row]
        if (rows and session.config.get('alignment_guard')
                and (row['kind'] != rows[0]['kind'] or row['target'] != rows[0]['target']
                     or row['actor'] != rows[0]['actor'])):
            break
        boundary = (_principal(db, row),
                    (json.loads(row['source_context'] or '{}').get('transferred_from') or {}).get('session_id'))
        if rows and boundary != head_boundary:
            break
        head_boundary = boundary
        rows.append(row)
    return rows


@dataclass(frozen=True)
class SteerBoundary:
    turn_id: str
    default_target: dict
    target: dict
    separates: Callable[[Row], bool] | None

    def accepts(self, row):
        return (row is not None and row['state'] == 'queued' and row['mode'] == 'steer'
                and not row['control'] and not json.loads(row['source_context'] or '{}').get('promote_to_execute')
                and row['deferred_turn_id'] != self.turn_id
                and (json.loads(row['target']) if row['target'] else self.default_target) == self.target
                and (self.separates is None or not self.separates(row)))


def steer_boundary(store, session, turn_id, target):
    """Use the signed turn, including its writer, rather than the trigger's wire kind."""
    db = store.db
    default_target = asdict(session.target)
    task = task_ledger.turn(db, session.session_id, turn_id)
    anchor = None
    if task and task.origin_actor == 'unverified':
        # Unrelated opaque inputs do not acquire a shared identity by
        # virtue of both being unverified. Ignore prepended FYI context.
        anchor = db.execute(
            "SELECT kind,actor,source_key,source_context FROM inbox "
            "WHERE session_id=? AND turn_id=? AND mode!='passive' ORDER BY created,rowid LIMIT 1",
            (session.session_id, turn_id)).fetchone()
    principal = _principal(db, anchor) if anchor is not None else None

    def separates(row):
        return ((anchor is not None and _principal(db, row) != principal)
                or not task_authority.transfer_steer_compatible(store, session, turn_id, row))

    return SteerBoundary(turn_id, default_target, json.loads(target) if target else default_target, separates)


def _principal(db, row):
    """Native IDs partition even private rooms. Continuations use durable task IDs."""
    context = json.loads(row['source_context'] or '{}')
    kind = persisted_input_kind(row['kind'], row['source_key'], row['actor'], context)
    if kind == 'user':
        calibration = (kind, row['actor']) if row['actor'] else None
    elif task := context.get('task_authority_id'):
        calibration = ('task', task)
    else:
        calibration = ((kind, row['actor'], context.get('source_session'), context.get('delivery_id'))
                       if row['actor'] or context.get('source_session') or context.get('delivery_id') else None)
        for field, lookup in (('wakeup_id', task_ledger.wakeup),
                              ('event_subscription', task_ledger.subscription)):
            if context.get(field) and (task := lookup(db, context[field])):
                calibration = ('task', task)
                break
    return calibration
