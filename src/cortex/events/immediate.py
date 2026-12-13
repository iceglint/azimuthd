"""A confirmed domain transition replaces an ETA without impersonating a timer."""
import json
import time

from ..contracts import Part
from ..store import uid
from ..wakeups import PROVENANCE_HEADER, _clean_input_mode, _clean_key, cancel_wakeup
from . import InboxInput, publish


def admit(store, session, *, request_key, generation, spec, event, replace, modify_existing=True):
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
        previous = store.db.execute('SELECT * FROM event_immediate_wakeups WHERE source=? AND event_id=?',
                                    (event['source'], event['event_id'])).fetchone()
        if previous is not None:
            if (previous['session_id'], previous['request_key']) != (session.session_id, key):
                raise ValueError('request_key_conflict')
            publish(store, **event)
            return _record(previous, norm, reused=True)
        old = store.db.execute('SELECT * FROM wakeups WHERE session_id=? AND request_key=?',
                               (session.session_id, key)).fetchone()
        adopted = None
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
                                              event_direct_private=True))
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
