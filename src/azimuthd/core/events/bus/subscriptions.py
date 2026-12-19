"""Domain-scoped subscriptions; selectors are interests, not read grants."""
from dataclasses import replace
import json
import math
import time

from azimuthd.core.authority.grant import Audience
from azimuthd.core.runtime.sessions.sessions import current_session
from azimuthd.core.edge.ports.contracts import Target
from azimuthd.core.edge.ports.wire import dumps, uid
from azimuthd.core.events.ownership import allows, audience, capture, manages, renew
from azimuthd.core.storage.task_authority import get, subscription


def domain(target):
    return target.platform, target.channel


def dispatch_edge_allowed(store, task, parent, child=None, parent_run=None, child_run=None, *,
                          grant=None, claim_task_id=None):
    """Recheck current authority; the stored claim identifies the original dispatch only."""
    from azimuthd.core.events.bus.runs import dispatch_task, run_task

    grant = grant if grant is not None else renew(store, parent, task)
    if not allows(grant, 'events.barrier', parent):
        return False
    if child is None:
        return parent_run is None and child_run is None
    if (child.config.get('companion') or child.config.get('observation')
            or not allows(grant, 'events.barrier', child)
            or not allows(renew(store, child, task), 'events.barrier', child)):
        return False
    if parent_run is None and child_run is None:
        return True
    if not parent_run or not child_run:
        return False
    dispatched = dispatch_task(store, parent.session_id, parent_run, child.session_id, child_run, successors=True)
    active = run_task(store, child.session_id, child_run)
    return bool(dispatched and dispatched.task_id == (claim_task_id or task.task_id)
                and (active is None or active.task_id == dispatched.task_id))


def routes(store, sub):
    try:
        manager = current_session(store, sub['manager'])
        target = current_session(store, sub['session_id'])
    except KeyError:
        return None
    if sub['manager_public'] and audience(manager) != Audience.PUBLIC:
        # Captured public facts must never become private callback data on a route edit.
        manager = replace(manager, config={**manager.config, 'access': Audience.PUBLIC})
    if domain(manager.target) != (sub['platform'], sub['channel']):
        return None
    if audience(manager) == Audience.PUBLIC and target.session_id != manager.session_id:
        return None
    if target.config.get('compacted') or target.config.get('companion'):
        return None
    return manager, target


def fact_view(sub, event, manager, target, *, private_callback=False):
    """Read authority and target disclosure are independent of selector matching."""
    if (event['type'] == 'dream.memory.changed' or
            (event['type'] == 'mission.milestone' and event['source'] == 'run_progress')) and sub['mode'] != 'surface_display':
        return None
    # A semi-public worker may present its answers to the group even when QQ
    # suppresses the native C2C push. Only project independently safe facts at
    # this presentation boundary; do not restrict the semi-public task's other
    # existing operations as if it were a public task.
    if private_callback and 'mode' in sub.keys() and sub['mode'] == 'surface_display':
        return None
    if not private_callback and (audience(manager) == Audience.PUBLIC or audience(target) != Audience.PRIVATE):
        scope = Target(**json.loads(event['scope'])) if event['scope'] else None
        if not scope or not event['public_payload']:
            return None
        for session in (manager, target):
            if (audience(session) == Audience.PUBLIC or session is target) and domain(session.target) != domain(scope):
                return None
        data = json.loads(event['public_payload'])
        subject = (event['subject'] if event['source'] == 'run_progress' and event['type'] == 'mission.milestone'
                   else data.get('subject'))
        if sub['subject'] is not None and subject != sub['subject']:
            return None
        return {'type': event['type'], 'payload': data}
    return {k: event[k] for k in ('source', 'event_id', 'type', 'subject')} | {
        'payload': {k:v for k,v in json.loads(event['payload']).items()
                    if not (event['type'] == 'session.settled' and k == '_final_delivery')},
        'occurred_at': event['occurred']}


def record(row, *, public=False, store=None):
    value = {k: row[k] for k in ('id', 'session_id', 'type', 'source', 'subject', 'mode', 'busy',
                                'cooldown', 'coalesce', 'expires', 'mutex', 'state', 'created', 'updated', 'revision')}
    value.update({k:row[k] for k in ('wait_mode','combinator','remaining_count','run_id','claim_generation')})
    value.update(filters=json.loads(row['filters']), once=bool(row['once_only']))
    if row['barrier'] and not public and store is not None:
        value.update(fail_fast=bool(row['fail_fast']), fail_types=json.loads(row['fail_types_json']),
                     timeout_at=row['timeout_at'], wait_key=row['wait_key'])
        value['members'] = [
            {**{k: m[k] for k in ('source', 'subject', 'state') if m[k] is not None},
             'key': m['member_key'], 'types': json.loads(m['type_list_json']),
             'filters': json.loads(m['filters_json'])}
            for m in store.db.execute('SELECT * FROM event_subscription_members WHERE subscription_id=? ORDER BY rowid',
                                      (row['id'],))
        ]
    if row['mode'] == 'surface_display':
        value['sink'] = 'surface_display'
    if public:
        # An opaque selector created by another full-authority caller in this
        # domain is not evidence that this caller may read the corresponding fact.
        value.pop('subject')
        value.pop('filters')
        value.pop('source')
    return value


def _manageable(store, row, manager, caller, *, grant=None, enforce_creator, edit=False):
    if (not row or (row['platform'], row['channel']) != domain(manager.target)
            or row['mode'] == 'dream_internal'):
        return False
    if audience(manager) == Audience.PUBLIC and (row['manager'] != manager.session_id
                                                or row['session_id'] != manager.session_id):
        return False
    creator = subscription(store.db, row['id'])
    if row['barrier'] and row['manager'] != manager.session_id:
        return False
    if not enforce_creator:
        return True
    bound = routes(store, row)
    action = 'events.barrier' if row['barrier'] else 'events.subscribe'
    return bool(grant and bound and all(allows(grant, action, s) for s in bound)
                and manages(store, manager, caller, creator, grant=grant, edit=edit))


def list_subscriptions(store, manager, subscription_id=None, *, caller_task=None, grant=None,
                       enforce_creator=False):
    query = "SELECT * FROM event_subscriptions WHERE platform=? AND channel=? AND mode!='dream_internal'"
    params = domain(manager.target)
    query += ' AND (barrier=0 OR manager=?)'
    params += (manager.session_id,)
    if audience(manager) == Audience.PUBLIC:
        query += ' AND manager=? AND session_id=?'
        params += (manager.session_id, manager.session_id)
    if subscription_id is not None:
        query += ' AND id=?'
        params += (subscription_id,)
    records = []
    for row in store.db.execute(query + ' ORDER BY created,id', params):
        if _manageable(store, row, manager, caller_task, grant=grant, enforce_creator=enforce_creator):
            records.append(record(row, store=store, public=bool(audience(manager) == Audience.PUBLIC
                                                               and not row['manager_public'])))
    return records


def _options(spec):
    if not isinstance(spec, dict):
        raise ValueError('invalid_subscription')
    known = {'session_id','type','source','subject','filters','mode','sink','busy','cooldown','coalesce','once','expires','mutex'}
    if spec.keys() - known:
        raise ValueError('unknown_subscription_field')

    def string(key, optional=True):
        val = spec.get(key)
        if val is None and optional:
            return None
        if not isinstance(val, str) or not val.strip():
            raise ValueError('invalid_' + key)
        return val.strip()

    def number(key, default=None):
        val = spec.get(key, default)
        if val is None and default is None:
            return None
        if type(val) not in (int, float) or not math.isfinite(val) or val < 0:
            raise ValueError('invalid_' + key)
        return val

    mode, busy, coalesce = (spec.get('mode', 'queue'), spec.get('busy', 'queue'), spec.get('coalesce', 'drop'))
    if spec.get('sink') == 'surface_display':
        mode = 'surface_display'
    elif 'sink' in spec:
        raise ValueError('invalid_subscription_sink')
    if mode == 'surface_display' and 'coalesce' not in spec:
        coalesce = 'merge'
    if mode not in ('queue', 'steer','surface_display') or busy not in ('queue', 'drop', 'skip') or coalesce not in ('drop', 'merge', 'replace'):
        raise ValueError('invalid_subscription_delivery_policy')
    filters = spec.get('filters', {})
    once = spec.get('once', False)
    if not isinstance(filters, dict) or type(once) is not bool:
        raise ValueError('invalid_subscription_filter_or_once')
    json.dumps(filters, allow_nan=False)
    return (string('type', False), string('source'), string('subject'), dumps(filters), mode, busy,
            number('cooldown', 0), coalesce, int(once), number('expires'), string('mutex'))


def change(store, manager, target, spec, *, subscription_id=None, sync=None, task_turn=None,
           task_authority_id=None, grant=None, enforce_creator=False):
    from azimuthd.core.events.bus.barrier import normalize, setup, head, replay_matches, wait_digest
    from azimuthd.core.storage.task_authority import bind_subscription
    opts,members,fields=normalize(spec,target.session_id)
    key = spec.get('wait_key') if not sync else None
    if key is not None and (subscription_id is not None or not isinstance(key, str) or not key.strip()
                            or fields['wait_mode'] != 'blocking' or manager.session_id != target.session_id):
        raise ValueError('invalid_wait_key_or_target')
    values = _options(opts)
    platform, channel = domain(manager.target)
    public = int(audience(manager) == Audience.PUBLIC)
    now = time.time()
    with store.tx():
        caller = get(store.db, task_authority_id) if task_authority_id else None
        action = 'events.barrier' if fields['barrier'] else 'events.subscribe'
        if enforce_creator and (not caller or not grant or not all(allows(grant, action, s) for s in (manager, target))):
            raise PermissionError('subscription_not_allowed')
        prior = head(store, subscription_id) if subscription_id is not None else None
        if subscription_id is not None and (
                not _manageable(store, prior, manager, caller, grant=grant, enforce_creator=enforce_creator, edit=True)
                or prior['wait_key']):
            raise KeyError(subscription_id)
        if not routes(store, dict(manager=prior['manager'] if prior else manager.session_id,
                                  manager_public=prior['manager_public'] if prior else public,
                                  session_id=target.session_id, platform=platform, channel=channel)):
            raise PermissionError('subscription_target_not_found')
        run = None
        if audience(manager) == Audience.SEMI_PUBLIC and fields['barrier']:
            from azimuthd.core.storage.task_authority import turn
            authority = turn(store.db, manager.session_id, task_turn) if task_turn else caller
            active_run = store.db.execute("""SELECT run_id FROM event_runs
                WHERE session_id=? AND finished IS NULL""", (manager.session_id,)).fetchone()
            for types, _, subject, filters in members.values():
                if not any(typ.startswith('session.') for typ in types):
                    continue
                child_run = filters.get('run_id')
                row = store.db.execute('SELECT session_id FROM event_runs WHERE run_id=?',
                                       (child_run,)).fetchone() if child_run else None
                try:
                    child = current_session(store, row[0]) if row else None
                except KeyError:
                    child = None
                if (target.session_id != manager.session_id or not child or not active_run
                        or subject not in (None, child.session_id)
                        or not dispatch_edge_allowed(store, authority, manager, child, active_run[0], child_run,
                                                     grant=grant)):
                    raise PermissionError('event_dispatch_edge_not_found')
        if key is not None:
            fields['selector_digest'] = wait_digest(fields['selector_digest'], values)
            from azimuthd.core.events.bus.runs import ensure_run
            if task_turn:
                turn = store.db.execute('SELECT run_id FROM turns WHERE turn_id=? AND session_id=?',
                                        (task_turn, target.session_id)).fetchone()
                if not turn or not turn['run_id']:
                    raise ValueError('invalid_wait_key_or_target')
                run = turn['run_id']
            else:
                run = ensure_run(store, target.session_id)
            old = store.db.execute('SELECT * FROM event_subscriptions WHERE manager=? AND run_id=? AND wait_key=?',
                                   (manager.session_id, run, key)).fetchone()
            if old:
                if (not replay_matches(old, spec, target.session_id, values) or old['claim_mode'] != 'async'
                        or claim_task(store, old) != task_authority_id):
                    raise ValueError('request_key_conflict')
                return record(old, store=store) | {'replayed': True,
                                                   'settled_immediately': old['state'] == 'completed'}
            if not store.db.execute('SELECT 1 FROM event_runs WHERE run_id=? AND finished IS NULL', (run,)).fetchone():
                raise ValueError('invalid_wait_key_or_target')
        if subscription_id is None:
            subscription_id = uid()
            store.db.execute('''INSERT INTO event_subscriptions(
                id,platform,channel,manager,manager_public,session_id,type,source,subject,filters,mode,busy,cooldown,
                coalesce,once_only,expires,mutex,created,updated,state)
                VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,'active')''',
                (subscription_id, platform, channel, manager.session_id, public, target.session_id, *values, now, now))
            captured = (task_authority_id if grant is None and (key or sync or opts.get('once'))
                        else capture(store, task_authority_id, grant))
            bind_subscription(store.db, subscription_id, captured)
            if key or sync:
                store.db.execute('UPDATE event_subscriptions SET claim_task_id=? WHERE id=?',
                                 (task_authority_id, subscription_id))
        else:
            store.db.execute('''UPDATE event_subscriptions SET session_id=?,type=?,source=?,subject=?,
                filters=?,mode=?,busy=?,cooldown=?,coalesce=?,once_only=?,expires=?,mutex=?,updated=?,
                state='active',revision=revision+1,last_admitted=NULL WHERE id=?''',
                (target.session_id, *values, now, subscription_id))
            store.db.execute("UPDATE event_matches SET state='superseded',due=NULL,ancestry=NULL "
                             "WHERE subscription=? AND state='pending'", (subscription_id,))
        setup(store,subscription_id,members,fields,sync,key=key,run=run)
        row=head(store,subscription_id)
        value=record(row,store=store)
        if row['barrier']:
            value['settled_immediately']=row['state'] in ('completed','ready')
        return value


def claim_task(store, row):
    return row['claim_task_id'] or subscription(store.db, row['id'])


def cancel(store, manager, subscription_id, *, task_authority_id=None, grant=None, enforce_creator=False):
    with store.tx():
        row = store.db.execute('SELECT * FROM event_subscriptions WHERE id=?', (subscription_id,)).fetchone()
        caller = get(store.db, task_authority_id) if task_authority_id else None
        if not _manageable(store, row, manager, caller, grant=grant, enforce_creator=enforce_creator):
            raise KeyError(subscription_id)
        store.db.execute("UPDATE event_subscriptions SET state='cancelled',updated=? WHERE id=?",
                         (time.time(), subscription_id))
        store.db.execute("UPDATE event_matches SET state='cancelled',due=NULL,ancestry=NULL "
                         "WHERE subscription=? AND state IN ('pending','claimed','held')", (subscription_id,))
    return {'id': subscription_id, 'state': 'cancelled'}


def permits_display(store, guard, target, source_session_id):
    """Re-check the original subscription and its audience before a native write."""
    sub = store.db.execute('SELECT * FROM event_subscriptions WHERE id=?', (guard['id'],)).fetchone()
    bound = routes(store, sub) if sub and sub['revision'] == guard['revision'] else None
    return bool(bound and sub['state'] in ('active','completed')
                and bound[1].target == target and bound[1].session_id == source_session_id
                and (guard['projected'] or all(audience(session) == Audience.PRIVATE for session in bound)))
