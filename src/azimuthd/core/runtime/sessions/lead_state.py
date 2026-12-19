"""Durable Slack lead handoff; the Outbox owns the native thread receipt."""
from collections import defaultdict
from dataclasses import asdict, dataclass
import json
import time
from typing import Any, Literal

from azimuthd.core.edge.ports.contracts import CortexError, Part
from azimuthd.core.edge.ports.wire import dumps
from azimuthd.core.runtime.sessions.sessions import historical_leads, successor


class LeadRouteBusy(CortexError):
    """Expected flow control while a handoff drains old-address sends."""
    def __init__(self, code):
        super().__init__(code, category='routing', retryable=True)


def link(target):
    from azimuthd.core.edge.ports.platform_registry import behavior
    result = behavior(target.platform, 'target_link', target)
    if result is None:
        raise CortexError('surface_handoff_unsupported', category='routing')
    return result


def root_session_id(base, target):
    from azimuthd.core.edge.ports.platform_registry import behavior
    result = behavior(base.target.platform, 'root_session_id', base, target)
    if result is None:
        raise CortexError('surface_handoff_unsupported', category='routing')
    return result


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


def commit(store, old_sid, new_sid, target, request_key, *, send):
    """Called in the opening Inbox transaction, after Slack confirms the brief."""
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
    if store.db.execute("""SELECT 1 FROM inbox WHERE session_id=? AND actor='cortex:event'
            AND state IN ('staged','processing') LIMIT 1""",(old_sid,)).fetchone():
        raise LeadRouteBusy('lead_handoff_draining_c2c')
    store.transfer_lead_authority(old_sid, new_sid)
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
    table = getattr(store, 'event_route_table', None)
    if store.private_lead_role(fresh, table):
        store.db.execute("UPDATE sessions SET session_role='lead' WHERE session_id=?", (new_sid,))
    if store.private_lead_role(old, table):
        store.db.execute("UPDATE sessions SET session_role='lead' WHERE session_id=? AND session_role IS NULL", (old_sid,))
    store.db.execute("""UPDATE sessions SET data=json_set(data,'$.config.c2c_parent_session_id',?)
                        WHERE json_extract(data,'$.config.c2c_parent_session_id')=? AND session_id!=?""",
                     (new_sid, old_sid, new_sid))
    store.db.execute("""UPDATE wakeups SET session_id=?,updated_at=?
                        WHERE session_id=? AND state='armed'""", (new_sid, now, old_sid))
    store.db.execute("""UPDATE inbox SET session_id=?,target=?,deferred_turn_id=NULL
                        WHERE session_id=? AND state='buffered'""",
                     (new_sid, dumps(asdict(target)), old_sid))
    store.transfer_event_obligations(old_sid,new_sid)
    # Preserve pending automatic wakeups. C2C is drained above because it
    # already has a native display address; human messages are not replayed.
    store.db.execute("""UPDATE inbox SET session_id=?,target=?,deferred_turn_id=NULL
                        WHERE session_id=? AND state='queued' AND
                        (kind IN ('automatic','wakeup') OR (kind='c2c' AND actor='cortex:wakeup'))""",
                     (new_sid, dumps(asdict(target)), old_sid))
    send(old_sid, 'lead-handoff-guide:' + request_key, old.target,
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


@dataclass(frozen=True)
class RebindFailedPinResult:
    status: Literal["unchanged", "rebound"]
    delivery: dict[str, Any]
    previous_target_session: str | None = None
    new_target_session: str | None = None


def rebind_failed_pin(store, delivery) -> RebindFailedPinResult:
    """Move an unspent C2C pin, inside the retry transaction, without minting a new send."""
    if delivery['mode'] != 'c2c':
        return RebindFailedPinResult('unchanged', delivery)
    request = json.loads(delivery['request'] or 'null')
    pinned = request.get('lead_route_pinned') if isinstance(request, dict) else None
    if not pinned:
        return RebindFailedPinResult('unchanged', delivery)
    previous = store.session(pinned)
    if not previous.config.get('superseded_by'):
        return RebindFailedPinResult('unchanged', delivery)

    from azimuthd.core.edge.ports.managed_transport import has_native_receipt

    error = delivery.get('error') or {}
    first = error.get('first_failure') or {}
    uncertain = any(e.get('uncertain') or e.get('prior_unknown_write') or e.get('readback_only')
                    or e.get('uncertain_deadline') is not None for e in (error, first))
    legacy_first_attempt = (delivery['attempts'] == error.get('attempt') == 1
                            and error.get('definite_prewrite_failure') is True
                            and error.get('operation') == 'send')
    zero_external = error.get('definite_zero_external_effect') is True or legacy_first_attempt
    receipt = any(
        part['state'] == 'delivered' or has_native_receipt(part['receipt'])
        or any(part['receipt'].get(k) for k in ('messages', 'image_pages'))
        for part in delivery['receipts']
    )
    if (delivery['state'] != 'delivery_failed' or delivery['target_item']
            or receipt or uncertain or not zero_external):
        raise CortexError('lead_c2c_retired_after_failed_delivery',
                          'The retired Lead pin cannot move without proof of zero native writes.',
                          category='routing')
    current = successor(store, previous)
    request.update(target_session=current.session_id, lead_route_pinned=current.session_id)
    # A redirect made before this retry already has the caller's original Lead.
    if not request.get('lead_forwarded_from'):
        request['lead_forwarded_from'] = link(previous.target)
    store.db.execute("""UPDATE deliveries SET target=?,request=?,version=version+1
                        WHERE delivery_id=?""",
                     (dumps(asdict(current.target)), dumps(request), delivery['delivery_id']))
    return RebindFailedPinResult('rebound', store.delivery(delivery['delivery_id']),
                                 pinned, current.session_id)


def redirect_input(store, old, source_key, *, send):
    """A human reply stays on its native thread without an Inbox wake."""
    new = successor(store, old)
    if new.session_id == old.session_id:
        return None
    key = 'lead-handoff-human:' + source_key
    prior = store.db.execute('SELECT delivery_id FROM deliveries WHERE source_session=? AND request_key=?',
                             (old.session_id, key)).fetchone()
    if prior:
        return prior[0]
    return send(old.session_id, key, old.target,
                              (Part('markdown', text=guidance(new.target)),))


def retired_session(store, target):
    row = store.db.execute("""SELECT session_id FROM sessions
        WHERE json_extract(data,'$.target.platform')=?
          AND json_extract(data,'$.target.channel')=?
          AND json_extract(data,'$.target.thread')=?
          AND json_extract(data,'$.config.superseded_by') IS NOT NULL""",
        (target.platform, target.channel, target.thread)).fetchone()
    return store.session(row[0]) if row else None
