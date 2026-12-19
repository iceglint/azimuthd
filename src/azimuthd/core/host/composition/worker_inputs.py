"""Transactional handover of Inbox custody to a Core worker."""
from dataclasses import asdict
import json

from azimuthd.core.authority import task_authority
from azimuthd.core.authority.field_policy import require_current_binding
from azimuthd.core.custody.inbox import batching, passive_c2c
from azimuthd.core.edge.ports.contracts import InputBox
from azimuthd.core.edge.ports.wire import dumps, uid
from azimuthd.core.events.bus import settlement
from azimuthd.core.host.lifecycle.update.gate import admission_paused
from azimuthd.core.runtime.turns.task_response import all_user_inputs_transferred
from azimuthd.core.storage import inbox, turn_grants


class WorkerInputs:
    def __init__(self, store):
        self.store = store

    def open_turn(self, session_id):
        store = self.store
        with store.tx():
            if store.has_active_turn(session_id) or admission_paused(store.path):
                return None
            session = store.session(session_id)
            if session.config.get('execution_owner') == 'surface' or store.native_turn_busy(session):
                return None

            pending = passive_c2c.buffer_pending(store, session, inbox.pending(store.db, session_id))
            pending = batching.candidates(session, pending)
            triggers = batching.trigger_prefix(store.db, session, _eligible_inputs(store, pending))
            if not triggers:
                return None
            try:
                require_current_binding(store, session)
            except PermissionError:
                return None
            target = _reply_target(store, session, triggers)
            box_id, turn_id = uid(), uid()
            store.open_worker_turn(session, turn_id, box_id, target)
            if session.config.get('explore_delivery'):
                task = task_authority.incoming_task(store, triggers[0])
                if task:
                    _admit_phase(store, session, triggers[0], task)
                    session = store.session(session_id)
            task_authority.admitted(store, session, turn_id, triggers)
            passive = passive_c2c.buffered(store, session, turn_id)
            store.claim_native_turn(session)

            # Only here do trigger and background context become one ordered
            # execution payload. The persisted InputBox wire format is unchanged.
            rows = [*passive, *triggers]
            inbox.stage(store.db, turn_id, box_id, rows, initial=True)
            return InputBox(box_id, turn_id, session_id, self._execution_items(rows, turn_id))

    def stage_steers(self, turn_id):
        store = self.store
        # Negative hint only; healthy idle polls must not acquire a writer.
        ready = self._steer_candidate(turn_id, head_only=True)
        if ready is None:
            return ()
        with store.tx():
            candidate = self._steer_candidate(turn_id)
            if candidate is None:
                return ()
            turn, queued, boundary = candidate
            rows = []
            for row in _eligible_inputs(store, queued):
                if not boundary.accepts(row):
                    break
                rows.append(row)
            inbox.stage(store.db, turn_id, turn['box_id'], rows)
            return self._execution_items(rows, turn_id)

    def confirm_consumption(self, turn_id, item_ids):
        store = self.store
        with store.tx():
            rows = inbox.confirm_consumption(store.db, turn_id, item_ids)
            if rows:
                session = store.session(rows[0]['session_id'])
                task_authority.advance_steer(store, session, turn_id, rows)
            store._resolve_controls()
            store._resolve_turns()

    def revoke_unstarted_events(self, session_id):
        settlement.revoke_unstarted_events(self.store, session_id)

    def _steer_candidate(self, turn_id, *, head_only=False):
        store = self.store
        db = store.db
        turn = db.execute("SELECT session_id,target,box_id FROM turns WHERE turn_id=? AND state='running'",
                          (turn_id,)).fetchone()
        if turn is None:
            return None
        queued = inbox.steer_queue(db, turn['session_id'], turn_id, head_only=head_only)
        if not queued:
            return None
        session = store.session(turn['session_id'])
        try:
            require_current_binding(store, session)
        except PermissionError:
            return None
        if head_only and session.config.get('alignment_guard'):
            queued = inbox.steer_queue(db, turn['session_id'], turn_id)
        if not head_only:
            pending_count = len(queued)
            queued = passive_c2c.buffer_pending(store, session, queued)
            if len(queued) < pending_count:
                inbox.supersede_stale_buffered(db, turn['session_id'])
        queued = batching.candidates(session, queued, turn_id=turn_id)
        if not queued or all_user_inputs_transferred(db, turn_id):
            return None
        boundary = batching.steer_boundary(store, session, turn_id, turn['target'])
        if head_only:
            head = queued[0]
            # A revoked event needs settlement even if it cannot join this turn.
            # Recheck it under the writer; an authorized FIFO blocker stays put.
            if head['state'] != 'queued' or not (
                    settlement.needs_revocation(store, head)
                    or task_authority.inactive_sender(store, head)
                    or boundary.accepts(head)
                    or (session.config.get('alignment_guard') and head['kind'] == 'c2c'
                        and json.loads(head['source_context'] or '{}').get('report_kind') == 'progress'
                        and passive_c2c.alignment_active(db, session))):
                return None
        return turn, queued, boundary

    def _execution_items(self, rows, turn_id):
        return tuple(settlement.project_input(self.store, inbox.input_item(row), turn_id) for row in rows)


def _eligible_inputs(store, pending):
    """Revoked service work must not roll back the next person's handover."""
    for row in settlement.pending_after_revoking_invalid_events(store, pending):
        if row['state'] == 'queued' and not row['control']:
            if task_authority.inactive_sender(store, row):
                inbox.interrupt_sender(store.db, row['item_id'])
                continue
            task = task_authority.incoming_task(store, row)
            try:
                turn_grants.require_enabled(store, task)
            except PermissionError:
                inbox.interrupt_service(store.db, row['item_id'])
                continue
        yield row


def _admit_phase(store, session, trigger, task):
    """Release this one dispatch constraint only when opening its next turn."""
    from azimuthd.core.events.bus.runs import check_promotion
    from azimuthd.core.runtime.sessions.sessions import promote_phase
    ref = json.loads(trigger['source_context'] or '{}')
    if not ref.get('promote_to_execute'):
        return
    row = store.db.execute("""SELECT request,source_session FROM deliveries
        WHERE delivery_id=? AND target_item=? AND mode='c2c'""",
        (ref['delivery_id'], trigger['item_id'])).fetchone()
    if not row:
        return
    request = json.loads(row[0])
    try:
        check_promotion(store, store.session(row[1]), session, task,
                        request.get('promote_to_execute'), request.get('expected_revision'))
    except (PermissionError, KeyError):
        # A delayed, superseded decision never unlocks execution.
        return
    promote_phase(store, session.session_id, ref['promote_to_execute'])


def _reply_target(store, session, triggers):
    return next((row['target'] for row in reversed(triggers) if row['target']), dumps(asdict(session.target)))
