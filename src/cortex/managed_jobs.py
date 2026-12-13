"""Task jobs share WakeupSupervisor; the model never names a destination."""
from contextlib import contextmanager
from dataclasses import asdict, dataclass
import json
import math

from .contracts import Target
from .live_policy import OriginLease
from .managed_actions import ManagedOperation, managed
from .platform_registry import activate
from .wakeups import arm_wakeup, cancel_wakeup, list_wakeups


@dataclass(frozen=True)
class JobBinding:
    session_id: str
    target: Target


def _destination(store, source):
    try:
        adapter = activate(source.target.platform)
        binding = adapter.job_binding(store, source) if adapter and adapter.job_binding else None
        if isinstance(binding, JobBinding):
            session = store.session(binding.session_id)
            if (session.target == binding.target and session.config.get('managed_origin') == 'scheduled'
                    and managed(session) and not session.config.get('public')
                    and not session.config.get('superseded_by')):
                return binding
    except KeyError:
        pass
    raise PermissionError('task_capability_denied')


def _scope(source, subject):
    return [source.session_id, asdict(source.target), subject]


def _view(row):
    if not row:
        return None
    return {k: row[k] for k in ('wakeup_id', 'state', 'due_at', 'fired_at')} | {
        'key': row['runtime_state']['managed_job']['key']}


def _shape(fields, required):
    return {'type': 'object', 'properties': fields, 'required': required, 'additionalProperties': False}


def job_operations(store, source):
    def create(ctx, payload):
        binding = _destination(store, store.session(source.session_id))
        due = {k: payload[k] for k in ('delay_seconds', 'due_at') if k in payload}
        if len(due) != 1 or not all(math.isfinite(v) for v in due.values()):
            raise ValueError('specify one finite timer')
        scope = _scope(source, ctx.identity.subject)
        key = payload['key']
        spec = dict(due, message=payload['message'])
        request_key = 'managed-job:' + json.dumps([source.session_id, ctx.identity.subject, key],
                                                  ensure_ascii=False, separators=(',', ':'))
        old = store.db.execute('SELECT runtime_state FROM wakeups WHERE session_id=? AND request_key=?',
                               (binding.session_id, request_key)).fetchone()
        if old and (job := json.loads(old[0]).get('managed_job')) and job['requested'] != spec:
            raise ValueError('request_key_conflict')
        row = arm_wakeup(store, binding.session_id, request_key=request_key, kind='timer', spec=spec,
                         replace_existing=False, idempotency_token='managed-job')
        if not row['reused']:
            row['runtime_state']['managed_job'] = {
                'binding': asdict(binding), 'scope': scope, 'origin': ctx.identity.encode(),
                'requested': spec, 'key': key}
            store.db.execute('UPDATE wakeups SET runtime_state=? WHERE wakeup_id=?',
                             (json.dumps(row['runtime_state'], ensure_ascii=False), row['wakeup_id']))
        if row['runtime_state'].get('managed_job', {}).get('scope') != scope:
            raise PermissionError('task_capability_denied')
        return _view(row)

    def list_jobs(ctx, payload):
        binding = _destination(store, store.session(source.session_id))
        scope = _scope(source, ctx.identity.subject)
        # Apply the scope before the limit so independent members cannot
        # displace one another's jobs in the result.
        rows = list_wakeups(store, binding.session_id, active_only=payload.get('active_only', False),
                            limit=payload.get('limit', 100), managed_scope=scope)
        return {'jobs': [_view(row) for row in rows]}

    def cancel(ctx, payload):
        binding = _destination(store, store.session(source.session_id))
        row = store.db.execute('SELECT runtime_state FROM wakeups WHERE session_id=? AND wakeup_id=?',
                               (binding.session_id, payload['wakeup_id'])).fetchone()
        if not row or json.loads(row[0]).get('managed_job', {}).get('scope') != _scope(source, ctx.identity.subject):
            raise PermissionError('task_capability_denied')
        return _view(cancel_wakeup(store, binding.session_id, payload['wakeup_id']))

    text = {'type': 'string', 'minLength': 1}
    return {
        'job.create': ManagedOperation('job.create', create, input_schema=_shape({
            'key': text, 'message': text, 'delay_seconds': {'type': 'number', 'exclusiveMinimum': 0},
            'due_at': {'type': 'number'}}, ['key', 'message'])),
        'job.list': ManagedOperation('job.list', list_jobs, readonly=True, input_schema=_shape({
            'active_only': {'type': 'boolean'}, 'limit': {'type': 'integer', 'minimum': 1}}, [])),
        'job.cancel': ManagedOperation('job.cancel', cancel, input_schema=_shape({'wakeup_id': text}, ['wakeup_id'])),
    }


@contextmanager
def authorize_due_job(store, policy, job, sid):
    if job is None:
        yield
        return
    if policy is None:
        raise PermissionError('task_policy_unavailable')
    try:
        source = store.session(job['scope'][0])
        binding = _destination(store, source)
    except KeyError:
        raise PermissionError('task_capability_denied') from None
    origin = OriginLease(**job['origin'])
    if (asdict(binding) != job['binding'] or binding.session_id != sid
            or _scope(source, origin.subject) != job['scope']
            or 'job.create' not in source.config.get('managed_capabilities', {}).get(origin.turn_origin, ())):
        raise PermissionError('task_capability_denied')
    with policy.commit(origin, 'job.create', target=source.target):
        yield
