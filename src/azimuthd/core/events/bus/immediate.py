"""A confirmed domain transition replaces an ETA without impersonating a timer."""
import json
import time

from azimuthd.core.authority.field_policy import field_key
from azimuthd.core.edge.ports.contracts import Part
from azimuthd.core.edge.ports.wire import uid
from azimuthd.core.events.scheduling.wakeups import (
    PROVENANCE_HEADER, _clean_input_mode, _clean_key, cancel_wakeup, wakeup_by_key,
)
from azimuthd.core.events.bus import InboxInput, publish
from azimuthd.core.events.ownership import capture


def admit(store, session, *, request_key, generation, spec, event, replace, modify_existing=True,
          task_authority_id=None, authorize_existing=None, grant=None):
    key = _clean_key(request_key)
    generation = _clean_key(generation, 'idempotency_token')
    if generation != event['event_id']:
        raise ValueError('event_generation_must_match_event_id')
    message = spec.get('message')
    if not isinstance(message, str) or not message.strip():
        raise ValueError('event_message_required')
    if spec.keys() - {'message', 'input_mode', 'cancel_on_user_turn'} or spec.get('cancel_on_user_turn'):
        raise ValueError('invalid_immediate_event_spec')
    message = message.strip()
    mode = _clean_input_mode(spec.get('input_mode'))
    now = time.time()
    norm = {'message': message, 'input_mode': mode, 'cancel_on_user_turn': False}
    with store.tx():
        from azimuthd.core.storage.task_authority import get
        task = get(store.db, task_authority_id)
        field = field_key(session.target)
        if grant is not None and (task is None or not grant.allows_wakeup(field, 'event', key)
                                  or not grant.allows('events.publish', field)):
            raise PermissionError('wakeup_not_allowed')
        old = wakeup_by_key(store, session, key, task)
        if old is not None and authorize_existing is not None and not authorize_existing(old):
            raise KeyError(key)
        previous = store.db.execute('SELECT * FROM event_immediate_wakeups WHERE source=? AND event_id=?',
                                    (event['source'], event['event_id'])).fetchone()
        if previous is not None:
            if (previous['session_id'], previous['request_key']) != (session.session_id, key):
                raise ValueError('request_key_conflict')
            publish(store, **event)
            return _record(previous, norm, reused=True)
        adopted = None
        task_authority_id = capture(store, task_authority_id, grant)
        if old is not None and modify_existing:
            old_spec = json.loads(old['spec'])
            if old['state'] == 'armed':
                if not replace or old['kind'] != 'timer':
                    raise ValueError('request_key_conflict')
                cancel_wakeup(store, session.session_id, old['wakeup_id'], reason='immediate_event_replaced_eta')
            elif old['kind'] == 'timer' and old['state'] == 'fired' and (
                    old_spec.get('message') == message and old_spec.get('input_mode', 'queue') == mode):
                # An old timer that actually admitted this same notification may
                # already have been consumed. Adopt it at most once; an ETA
                # notice and a later promotion sharing a key are distinct.
                prior_adoption = store.db.execute('SELECT 1 FROM event_immediate_wakeups WHERE wakeup_id=?',
                                                  (old['wakeup_id'],)).fetchone()
                if not prior_adoption:
                    adopted = store.db.execute("SELECT item_id FROM inbox WHERE session_id=? "
                                               "AND kind IN ('c2c','automatic') AND source_key=? ORDER BY rowid LIMIT 1",
                                               (session.session_id, 'wakeup:timer:' + old['wakeup_id'])).fetchone()
        wakeup_id = old['wakeup_id'] if adopted else uid()
        item = InboxInput(session_id=session.session_id, source_key='wakeup:event:' + wakeup_id,
                          parts=(Part('text', text=f'{PROVENANCE_HEADER}\n[Wakeup kind: event | key: {key}]\n{message}'),),
                          target=session.target, kind='automatic', mode=mode, actor='cortex:wakeup',
                          source_context=dict(system_notice='wakeup_event', wakeup_id=wakeup_id, request_key=key,
                                              event_direct_private=True, task_authority_id=task_authority_id))
        result = publish(store, **event, existing_item_id=adopted['item_id'] if adopted else None,
                         direct=() if adopted else item)
        row = dict(session_id=session.session_id, request_key=key, generation=generation,
                   source=event['source'], event_id=event['event_id'], wakeup_id=wakeup_id,
                   item_id=result['item_id'], created=now)
        store.db.execute('''INSERT INTO event_immediate_wakeups(session_id,request_key,generation,source,event_id,
            wakeup_id,item_id,created) VALUES(:session_id,:request_key,:generation,:source,:event_id,:wakeup_id,:item_id,:created)''', row)
        return _record(row, norm, reused=False)


def _record(row, spec, *, reused):
    when = row['created']
    return {**{key: row[key] for key in ('session_id', 'request_key', 'wakeup_id', 'item_id')},
            'runtime_state': {'idempotency_token': row['generation']},
            'kind': 'event', 'state': 'fired', 'spec': spec, 'created_at': when, 'updated_at': when, 'reused': reused,
            'due_at': when, 'fired_at': when}
