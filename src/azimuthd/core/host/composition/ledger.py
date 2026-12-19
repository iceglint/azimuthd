"""Bind transactional local events to the one Core SQLite store."""
from azimuthd.core.runtime.sessions import store as _ledger
from azimuthd.core.runtime.sessions.store import (AdmissionLedgerHooks, AuthorityLedgerHooks, EventLedgerHooks, Store as StoreKernel)
from azimuthd.core.events.bus import runs, schema, settlement, subscriptions, transfer
from azimuthd.core.events.bus.native_input import admit
from azimuthd.core.authority.grants import grants
from azimuthd.core.authority.grants.files.media_transport import source_size
from azimuthd.core.authority.task_authority import admit_native, grant_for_task
from azimuthd.core.authority.identity import actors as actor_trust, lead_role
from azimuthd.core.custody.inbox import passive_c2c
from azimuthd.core.host.lifecycle.update import gate
from azimuthd.core.host.composition.worker_inputs import WorkerInputs


def _publish(store, **fact):
    from azimuthd.core.events.bus.routing import publish_local_event
    return publish_local_event(store, **fact)


def _submit(store, sid, key, target, parts, *, parent_alert=False, **kwargs):
    from azimuthd.core.custody.outbox.service import Egress
    if parent_alert:
        from azimuthd.core.authority.task_authority import bind_parent_alert
        request = kwargs['request']
        task = bind_parent_alert(store, sid, key, target, request['target_session'])
        kwargs['request'] = {**request, 'task_authority_id': task.task_id}
    return Egress(store).send(sid, key, target, parts, **kwargs)


def _route(store, **fact):
    from azimuthd.core.events.bus.routing import publish
    return publish(store, **fact)


def _arm_timer(store, session_id, **options):
    from azimuthd.core.events.scheduling.wakeups import arm_wakeup
    return arm_wakeup(store, session_id, **options)


def _cancel_timer(store, session_id, key_or_id):
    from azimuthd.core.events.scheduling.wakeups import cancel_wakeup
    return cancel_wakeup(store, session_id, key_or_id)


_EVENTS = EventLedgerHooks(schema.install, runs.flush, admit, _publish, _route, subscriptions.permits_display,
                           transfer.transfer, settlement.drain, _arm_timer, _cancel_timer, runs.ensure_run, runs.stop_scope)
_AUTHORITY = AuthorityLedgerHooks(grants.install, actor_trust.may_interrupt, lead_role.private_thread_role,
                                  admit_native, grant_for_task, source_size)
_ADMISSION = AdmissionLedgerHooks(passive_c2c.validate_options, passive_c2c.require_target, gate.admission_paused)


def _notice(store, session, kind, code, turn_id, detail, *, policy, default):
    from functools import partial
    from azimuthd.core.custody.outbox.notices import Notice, notice_projection, project_notice

    projection = notice_projection(session, policy=policy, default=default)
    return partial(project_notice, store, Notice(kind, code, turn_id, session.target, detail),
                   source_session=session.session_id, projection=projection)


class Store(StoreKernel):
    def __init__(self, path, *, timeout=15):
        super().__init__(path, events=_EVENTS, authority=_AUTHORITY, admission=_ADMISSION, submit_output=_submit, notice=_notice, timeout=timeout)

    # Historical cortex.store callers keep their callable surface; the
    # SQLite kernel no longer composes business actions through hooks.
    def take_box(self, session_id):
        return WorkerInputs(self).open_turn(session_id)

    def stage_steers(self, turn_id):
        return WorkerInputs(self).stage_steers(turn_id)

    def consumed(self, turn_id, item_ids):
        return WorkerInputs(self).confirm_consumption(turn_id, item_ids)


def __getattr__(name):
    return getattr(_ledger, name)
