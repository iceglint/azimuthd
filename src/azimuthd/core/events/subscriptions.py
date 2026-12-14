"""Domain-scoped subscriptions; selectors are interests, not read grants."""
from dataclasses import replace
import json
import math
import time

from ..contracts import Target
from ..store import dumps, uid


def domain(target):
    return target.platform, target.channel


def current_session(store, sid):
    session = store.session(sid)
    table = getattr(store, 'event_route_table', None)
    if table is None:
        return session
    from ..platform_registry import behavior
    policy = behavior(session.target.platform, 'subscription_route', table, session, default={}) or {}
    if policy.get('disabled'):
        raise KeyError(sid)
    if policy.get('public'):
        session = replace(session, config={**session.config, 'public': True})
    elif policy.get('semi_public'):
        session = replace(session, config={**session.config, 'semi_public': True})
    return session


def routes(store, sub):
    try:
        manager = current_session(store, sub['manager'])
        target = current_session(store, sub['session_id'])
    except KeyError:
        return None
    if sub['manager_public'] and not manager.config.get('public'):
        manager = replace(manager, config={**manager.config, 'public': True})
    if domain(manager.target) != (sub['platform'], sub['channel']):
        return None
    if manager.config.get('public') and domain(manager.target) != domain(target.target):
        return None
    if manager.config.get('public') and target.session_id != manager.session_id:
        return None
    if target.config.get('compacted') or target.config.get('companion'):
        return None
    return manager, target


def fact_view(sub, event, manager, target):
    """Read authority and target disclosure are independent of selector matching."""
    # A semi-public worker may present its answers to the group even when QQ
    # suppresses the native C2C push. Only project independently safe facts at
    # this presentation boundary; do not restrict the semi-public task's other
    # existing operations as if it were a public task.
    if manager.config.get('public') or target.config.get('public') or target.config.get('semi_public'):
        scope = Target(**json.loads(event['scope'])) if event['scope'] else None
        if not scope or not event['public_payload']:
            return None
        for session in (manager, target):
            if (session.config.get('public') or (session is target and target.config.get('semi_public'))) and domain(session.target) != domain(scope):
                return None
        data = json.loads(event['public_payload'])
        if sub['subject'] is not None and data.get('subject') != sub['subject']:
            return None
        return {'type': event['type'], 'payload': data}
    return {k: event[k] for k in ('source', 'event_id', 'type', 'subject')} | {
        'payload': json.loads(event['payload']), 'occurred_at': event['occurred']}


def record(row, *, public=False):
    value = {k: row[k] for k in ('id', 'session_id', 'type', 'source', 'subject', 'mode', 'busy',
                                'cooldown', 'coalesce', 'expires', 'mutex', 'state', 'created', 'updated', 'revision')}
    value.update(filters=json.loads(row['filters']), once=bool(row['once_only']))
    if row['mode'] == 'surface_display':
        value['sink'] = 'surface_display'
    if public:
        # An opaque selector created by another full-authority caller in this
        # domain is not evidence that this caller may read the corresponding fact.
        value.pop('subject')
        value.pop('filters')
        value.pop('source')
    return value


def list_subscriptions(store, manager, subscription_id=None):
    query = 'SELECT * FROM event_subscriptions WHERE platform=? AND channel=?'
    params = domain(manager.target)
    if manager.config.get('public'):
        query += ' AND manager=? AND session_id=?'
        params += (manager.session_id, manager.session_id)
    if subscription_id is not None:
        query += ' AND id=?'
        params += (subscription_id,)
    records = []
    for row in store.db.execute(query + ' ORDER BY created,id', params):
        records.append(record(row, public=bool(manager.config.get('public') and not row['manager_public'])))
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


def change(store, manager, target, spec, *, subscription_id=None):
    values = _options(spec)
    platform, channel = domain(manager.target)
    public = int(bool(manager.config.get('public')))
    now = time.time()
    with store.tx():
        if not routes(store, dict(manager=manager.session_id, manager_public=public, session_id=target.session_id,
                                  platform=platform, channel=channel)):
            raise PermissionError('subscription_target_not_found')
        if subscription_id is None:
            subscription_id = uid()
            store.db.execute('''INSERT INTO event_subscriptions(
                id,platform,channel,manager,manager_public,session_id,type,source,subject,filters,mode,busy,cooldown,
                coalesce,once_only,expires,mutex,created,updated,state)
                VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,'active')''',
                (subscription_id, platform, channel, manager.session_id, public, target.session_id, *values, now, now))
        else:
            scope = ' AND manager=? AND session_id=?' if public else ''
            params = (manager.session_id, manager.session_id) if public else ()
            n = store.db.execute('''UPDATE event_subscriptions SET manager=?,manager_public=?,session_id=?,type=?,source=?,subject=?,
                filters=?,mode=?,busy=?,cooldown=?,coalesce=?,once_only=?,expires=?,mutex=?,updated=?,
                state='active',revision=revision+1,last_admitted=NULL WHERE platform=? AND channel=? AND id=?''' + scope,
                (manager.session_id, public, target.session_id, *values, now, platform, channel, subscription_id, *params)).rowcount
            if not n:
                raise KeyError(subscription_id)
            store.db.execute("UPDATE event_matches SET state='superseded',due=NULL,ancestry=NULL "
                             "WHERE subscription=? AND state='pending'", (subscription_id,))
        return record(store.db.execute('SELECT * FROM event_subscriptions WHERE id=?', (subscription_id,)).fetchone())


def cancel(store, manager, subscription_id):
    with store.tx():
        where = (subscription_id, *domain(manager.target))
        scope = ''
        if manager.config.get('public'):
            scope = ' AND manager=? AND session_id=?'
            where += (manager.session_id, manager.session_id)
        n = store.db.execute("UPDATE event_subscriptions SET state='cancelled',updated=? "
                             'WHERE id=? AND platform=? AND channel=?' + scope, (time.time(), *where)).rowcount
        if not n:
            raise KeyError(subscription_id)
        store.db.execute("UPDATE event_matches SET state='cancelled',due=NULL,ancestry=NULL "
                         "WHERE subscription=? AND state='pending'", (subscription_id,))
    return {'id': subscription_id, 'state': 'cancelled'}
