"""Durable Slack lead handoff; the Outbox owns the native thread receipt."""
from collections import defaultdict
from dataclasses import asdict
import json
import time

from .contracts import CortexError, Part, Target
from .store import dumps


class LeadRouteBusy(CortexError):
    """Expected flow control while a handoff drains old-address sends."""
    def __init__(self, code):
        super().__init__(code, category='routing', retryable=True)


def link(target):
    from .platform_registry import behavior
    result = behavior(target.platform, 'target_link', target)
    if result is None:
        raise CortexError('surface_handoff_unsupported', category='routing')
    return result


def root_session_id(base, target):
    from .platform_registry import behavior
    result = behavior(base.target.platform, 'root_session_id', base, target)
    if result is None:
        raise CortexError('surface_handoff_unsupported', category='routing')
    return result


def successor(store, session):
    from .context_rebuild.control import settings_for
    limit = int(settings_for(session).get('superseded_chain_max_hops', 8))
    visited = {session.session_id}
    current = session
    for _ in range(max(0, limit)):
        edge = current.config.get('superseded_by')
        if not edge:
            return current
        sid = edge['session_id']
        if sid in visited:
            raise CortexError('superseded_chain_cycle', category='routing')
        visited.add(sid)
        current = store.session(sid)
    if current.config.get('superseded_by'):
        raise CortexError('superseded_chain_too_long', category='routing')
    return current


def existing_delivery(store, source_session, request_key, *, stage=None):
    row = store.db.execute(
        "SELECT delivery_id,request FROM deliveries WHERE source_session=? AND request_key=?",
        (source_session, 'lead-handoff:' + request_key),
    ).fetchone()
    if row is None:
        return None
    saved = json.loads(row['request'] or '{}')
    if not saved.get('lead_handoff') or saved.get('stage') != stage:
        raise CortexError('request_key_conflict', category='routing')
    return row['delivery_id']


def enqueue(store, source, target, request_key, title, brief, *, template, choice,
            channel_binding=False, source_turn_id=None, caller_service=None, stage=None):
    from .egress.service import Egress
    key = 'lead-handoff:' + request_key
    with store.tx():
        source = store.session(source.session_id)
        old = existing_delivery(store, source.session_id, request_key, stage=stage)
        if old is not None:
            return old
        if source.config.get('superseded_by'):
            raise CortexError('already_superseded', link(successor(store, source).target), category='routing')
        if store.db.execute(
            """SELECT 1 FROM deliveries WHERE source_session=?
               AND json_extract(request,'$.lead_handoff')=1
               AND (state NOT IN ('delivery_failed','resolved','delivered')
                    OR json_extract(request,'$.thread_bound')=1)""",
            (source.session_id,),
        ).fetchone():
            raise CortexError('lead_handoff_pending', category='routing')
        binding = ({'channel_binding': {'target': asdict(template.target), 'workspace': template.workspace}}
                   if channel_binding else {'template_session': template.session_id})
        return Egress(store).send(source.session_id, key, target,
                                  (Part('markdown', text=brief),), mode='c2c',
                                  request={'destination': 'new_thread', 'title': title, 'lead_handoff': True,
                                           'source_turn_id': source_turn_id, 'caller_service': caller_service, 'stage': stage,
                                           **binding, 'model_choice': choice})


def commit(store, old_sid, new_sid, target, request_key):
    """Called in the opening Inbox transaction, after Slack confirms the brief."""
    from .egress.service import Egress
    old = store.session(old_sid)
    fresh = store.session(new_sid)
    if old_sid == new_sid or fresh.config.get('superseded_by') or old.config.get('superseded_by'):
        raise CortexError('lead_handoff_binding_conflict', category='routing')
    # Every C2C acquires its display destination in this same SQLite write
    # domain. A send holding the old address must finish display *and* Inbox
    # admission before the cut; queued/staged old callbacks must be consumed
    # on the old side rather than silently split from their display copies.
    if (store.db.execute("""SELECT 1 FROM deliveries
             WHERE json_extract(request,'$.lead_route_pinned')=?
               AND state IN ('sending','pending','retrying','delivery_unknown') LIMIT 1""", (old_sid,)).fetchone()
            or store.db.execute("""SELECT 1 FROM inbox WHERE session_id=? AND kind='c2c'
               AND coalesce(actor,'')!='cortex:wakeup' AND state IN ('queued','staged') LIMIT 1""", (old_sid,)).fetchone()):
        raise LeadRouteBusy('lead_handoff_draining_c2c')
    from .actor_trust import merge, session_lineage
    from .grants import transfer_writer
    lineage = merge(session_lineage(store, new_sid), session_lineage(store, old_sid))
    store.db.execute('UPDATE sessions SET trust_lineage=? WHERE session_id=?', (lineage, new_sid))
    if lineage == 'owner':
        transfer_writer(store, old_sid, new_sid)
    now = time.time()
    route = {'session_id': new_sid, 'channel': target.channel, 'thread_ts': target.thread, 'url': link(target)}
    # Walk backwards from the retiring lead, including ancestors from before
    # path compression. Read reverse edges once, not one table scan per hop.
    predecessors = defaultdict(list)
    for sid, next_sid in store.db.execute("""SELECT session_id,
        json_extract(data,'$.config.superseded_by.session_id') AS next_sid
        FROM sessions WHERE next_sid IS NOT NULL"""):
        predecessors[next_sid].append(sid)
    visited = {old_sid}
    stack = [old_sid]
    while stack:
        for sid in predecessors.get(stack.pop(), ()):
            if sid not in visited:
                visited.add(sid)
                stack.append(sid)
    visited.remove(old_sid)
    # Retain the original retirement timestamp and request of earlier leads.
    route_json = dumps(route)
    store.db.executemany("""UPDATE sessions SET data=json_set(data,'$.config.superseded_by',
                              json_patch(json_extract(data,'$.config.superseded_by'),json(?)))
                              WHERE session_id=?""", ((route_json, sid) for sid in visited))
    edge = {**route, 'at': now, 'request_key': request_key}
    store.db.execute("UPDATE sessions SET data=json_set(data,'$.config.superseded_by',json(?)) WHERE session_id=?",
                     (dumps(edge), old_sid))
    store.db.execute("""UPDATE sessions SET data=json_set(data,'$.config.c2c_parent_session_id',?)
                        WHERE json_extract(data,'$.config.c2c_parent_session_id')=? AND session_id!=?""",
                     (new_sid, old_sid, new_sid))
    store.db.execute("""UPDATE wakeups SET session_id=?,updated_at=?
                        WHERE session_id=? AND state='armed'""", (new_sid, now, old_sid))
    store.db.execute("""UPDATE inbox SET session_id=?,target=?,deferred_turn_id=NULL
                        WHERE session_id=? AND state='buffered'""",
                     (new_sid, dumps(asdict(target)), old_sid))
    # Preserve pending automatic wakeups. C2C is drained above because it
    # already has a native display address; human messages are not replayed.
    store.db.execute("""UPDATE inbox SET session_id=?,target=?,deferred_turn_id=NULL
                        WHERE session_id=? AND state='queued' AND
                        (kind IN ('automatic','wakeup') OR (kind='c2c' AND actor='cortex:wakeup'))""",
                     (new_sid, dumps(asdict(target)), old_sid))
    Egress(store).send(old_sid, 'lead-handoff-guide:' + request_key, old.target,
                       (Part('markdown', text=guidance(target)),))


def guidance(target):
    return f'本线程已接棒至[新主导帖]({link(target)})，请前往新帖继续。'


def pin_delivery(store, delivery, current, target_session):
    """Select and durably pin Slack display and Inbox to the same lead."""
    request = json.loads(delivery.get('request') or 'null')
    if isinstance(request, list):
        request = {'original_parts': request, 'lead_unstructured_input': True}
    request = dict(request or {})
    pinned = request.get('lead_route_pinned')
    if pinned:
        bound = store.session(pinned)
        if bound.config.get('superseded_by') and not delivery['target_item']:
            raise CortexError('lead_c2c_retired_after_failed_delivery', category='routing')
        return delivery
    new = successor(store, target_session)
    if new.session_id != target_session.session_id and any(
            row['state']=='delivered' or row['receipt'].get('message_id') for row in delivery['receipts']):
        raise CortexError('lead_c2c_retired_after_failed_delivery', category='routing')
    if store.db.execute("""SELECT 1 FROM deliveries WHERE source_session=?
            AND json_extract(request,'$.lead_handoff')=1 AND state IN ('sending','retrying')
            AND json_extract(error,'$.code')='lead_handoff_draining_c2c' LIMIT 1""",
            (new.session_id,)).fetchone():
        raise LeadRouteBusy('lead_c2c_waiting_for_handoff')
    original = request.get('requested_target') or asdict(current)
    request.update(requested_target=original, target_session=new.session_id, lead_route_pinned=new.session_id)
    redirected = new.session_id != target_session.session_id
    if redirected:
        request['lead_forwarded_from'] = link(current)
    store.db.execute('UPDATE deliveries SET target=?,request=?,version=version+1 WHERE delivery_id=?',
                     (dumps(asdict(new.target if redirected else current)), dumps(request), delivery['delivery_id']))
    return store.delivery(delivery['delivery_id'])


def redirect_input(store, old, source_key):
    """A human reply stays on its native thread without an Inbox wake."""
    from .egress.service import Egress
    new = successor(store, old)
    if new.session_id == old.session_id:
        return None
    key = 'lead-handoff-human:' + source_key
    prior = store.db.execute('SELECT delivery_id FROM deliveries WHERE source_session=? AND request_key=?',
                             (old.session_id, key)).fetchone()
    if prior:
        return prior[0]
    return Egress(store).send(old.session_id, key, old.target,
                              (Part('markdown', text=guidance(new.target)),))


def retired_session(store, target):
    row = store.db.execute("""SELECT session_id FROM sessions
        WHERE json_extract(data,'$.target.platform')=?
          AND json_extract(data,'$.target.channel')=?
          AND json_extract(data,'$.target.thread')=?
          AND json_extract(data,'$.config.superseded_by') IS NOT NULL""",
        (target.platform, target.channel, target.thread)).fetchone()
    return store.session(row[0]) if row else None
