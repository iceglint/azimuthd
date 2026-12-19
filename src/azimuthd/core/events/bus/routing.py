from dataclasses import asdict, dataclass
import json
import math
import time
from typing import Any

from azimuthd.core.edge.ports.contracts import AuthorInput, Part, Target
from azimuthd.core.edge.ports.wire import dumps, uid
from azimuthd.core.events.bus.subscriptions import domain, fact_view, routes
from azimuthd.core.authority.grant import Audience
from azimuthd.core.events.ownership import allows, audience, renew


@dataclass(frozen=True, kw_only=True)
class InboxInput:
    session_id: str
    source_key: str
    parts: tuple[Part, ...]
    kind: str = 'user'
    mode: str | None = None
    preparing: bool = False
    target: Target | None = None
    actor: str | None = None
    control: dict | None = None
    source_context: dict | None = None
    author_input: AuthorInput | None = None

    def admit(self, store):
        return store.ingest(self.session_id, self.source_key, self.parts, kind=self.kind, mode=self.mode,
                            preparing=self.preparing, target=self.target, actor=self.actor, control=self.control,
                            source_context=self.source_context, author_input=self.author_input)


def _encode(value):
    if not isinstance(value, dict):
        raise ValueError('event_payload_must_be_object')
    return json.dumps(value, ensure_ascii=False, separators=(',', ':'), sort_keys=True, allow_nan=False)


def publish(store, *, source: str, event_id: str, type: str, subject: str, payload: dict[str, Any],
            occurred_at: float | None = None, scope: Target | None = None,
            public_payload: dict | None = None, retry_until: float | None = None,
            direct: InboxInput | tuple[InboxInput, ...] = (), existing_item_id: str | None = None,
            terminal=None, retain_until=None, waitpoint_id=None, run_id=None, owner_sid=None,
            _ancestry=(), _captured_at=None, _subscribers=None):
    """Publish atomically. Replays return original Inbox identities, never rematch."""
    # Unscoped milestones have no project. The non-null storage value is
    # outside the set of valid (nonempty) subscription selectors.
    unscoped = source == 'run_progress' and type == 'mission.milestone' and subject == ''
    if not all(isinstance(s, str) and s.strip() for s in (source, event_id, type)) or (
            not unscoped and not (isinstance(subject, str) and subject.strip())):
        raise ValueError('invalid_event_identity')
    for val in (occurred_at, retry_until):
        if val is not None and (not isinstance(val, (int, float)) or not math.isfinite(val)):
            raise ValueError('invalid_event_time')
    if public_payload is not None and scope is None:
        raise ValueError('public_fact_requires_scope')
    encoded, projection = _encode(payload), _encode(public_payload) if public_payload is not None else None
    direct = (direct,) if isinstance(direct, InboxInput) else tuple(direct)
    now = time.time()
    from azimuthd.core.events.bus.barrier import advance, terminal_type
    import hashlib
    terminal = terminal_type(type) if terminal is None else terminal
    digest = hashlib.sha256(_encode(dict(payload=payload, owner=owner_sid, point=waitpoint_id, run=run_id)).encode()).hexdigest()
    if terminal:
        retain_until = retain_until if retain_until is not None else now + 86400
        retry_until = retry_until if retry_until is not None else retain_until
    with store.tx():
        old = store.db.execute('SELECT * FROM events WHERE source=? AND event_id=?', (source, event_id)).fetchone()
        if old is not None:
            if (terminal or old['terminal'] or waitpoint_id) and old['digest'] != digest:
                raise ValueError('event_identity_conflict')
            if old['type'] != type or old['subject'] != subject:
                raise ValueError('event_identity_conflict')
            ids = json.loads(old['primary_items'])
            if existing_item_id is not None and existing_item_id not in ids:
                raise ValueError("event_identity_conflict")
            for requested in direct:
                row = store.db.execute("SELECT item_id FROM inbox WHERE session_id=? AND kind=? AND source_key=?",
                                       (requested.session_id, requested.kind, requested.source_key)).fetchone()
                if not row or row[0] not in ids:
                    raise ValueError("event_identity_conflict")
            return _receipt(store, source, event_id, ids, True)
        ids = [i.admit(store) for i in direct]
        if existing_item_id:
            ids.insert(0, existing_item_id)
        ids = list(dict.fromkeys(ids))
        primary = {}
        for item_id in ids:
            row = store.db.execute('SELECT session_id FROM inbox WHERE item_id=?', (item_id,)).fetchone()
            if row is None:
                raise ValueError('existing_inbox_item_not_found')
            primary.setdefault(row['session_id'], item_id)
        cap = now if _captured_at is None else _captured_at
        row = dict(source=source, event_id=event_id, type=type, subject=subject, payload=encoded,
                   public_payload=projection, scope=dumps(asdict(scope)) if scope else None,
                   occurred=now if occurred_at is None else occurred_at, accepted=cap,
                   retry_until=retry_until, primary_items=dumps(ids), terminal=int(terminal), retain_until=retain_until,
                   run_id=run_id, waitpoint_id=waitpoint_id, owner_sid=owner_sid, digest=digest)
        store.db.execute('''INSERT INTO events(source,event_id,type,subject,payload,public_payload,scope,occurred,
            accepted,retry_until,primary_items,terminal,retain_until,waitpoint_id,run_id,owner_sid,digest) VALUES(:source,:event_id,:type,:subject,:payload,:public_payload,:scope,
            :occurred,:accepted,:retry_until,:primary_items,:terminal,:retain_until,:waitpoint_id,:run_id,:owner_sid,:digest)''', row)
        if source == 'cortex.cancel' and type == 'cancel.requested':
            store.db.execute("INSERT INTO event_matches(source,event_id,subscription,revision,state) VALUES(?,?,'@cancel',1,'control_pending')",
                             (source,event_id))
            return _receipt(store, source, event_id, ids, False)
        from azimuthd.core.events.bus.settlement import capture_dream
        capture_dream(store,row)
        from azimuthd.core.capabilities.plugins.plugin_registry import callbacks
        for receive in callbacks(getattr(store, 'plugin_config', None), 'event'):
            receive(getattr(store, 'plugin_config', {}), store, dict(row))
        advance(store, row, _ancestry, None if terminal else _subscribers)
        matches = store.db.execute("""SELECT * FROM event_subscriptions WHERE state='active' AND barrier=0 AND mode!='dream_internal' AND type=?
            AND (source IS NULL OR source=?) AND (subject IS NULL OR subject=?)
            AND (expires IS NULL OR expires>?) ORDER BY created,id""",
            (type, source, subject, cap)).fetchall()
        for sub in matches:
            if sub['id'] in _ancestry or (_subscribers is not None and _subscribers.get(sub['id']) != sub['revision']):
                continue
            latest = store.db.execute('SELECT state FROM event_subscriptions WHERE id=?', (sub['id'],)).fetchone()[0]
            if latest != 'active':
                continue
            _match(store, row, sub, now, primary.get(sub['session_id']), _ancestry)
        _compact(store, source, event_id)
        return _receipt(store, source, event_id, ids, False)


def publish_local_event(store, *, source, type, subject, payload, event_id=None):
    """Publish a durable fact; reuse an event_id when retrying the same fact."""
    return publish(
        store,
        source=source,
        type=type,
        subject=subject,
        payload=payload,
        event_id=event_id or uid(),
    )


def _receipt(store, source, event_id, ids, replayed):
    return dict(source=source, event_id=event_id, item_id=ids[0] if ids else None, item_ids=ids, replayed=replayed,
                matches=[dict(r) for r in store.db.execute('SELECT subscription,state,item_id FROM event_matches '
                         'WHERE source=? AND event_id=? ORDER BY subscription', (source, event_id))])


def _binding(store, sub, event):
    bound = routes(store, sub)
    if bound is None:
        return None
    manager, target = bound
    from azimuthd.core.events.bus.barrier import readable, subscription_task
    from azimuthd.core.events.bus.points import bound_fact
    task = subscription_task(store, sub)
    if task and not all(allows(renew(store, s, task), 'events.subscribe', s) for s in bound):
        return None
    if not readable(store, event, bound, task=task):
        return None
    view = fact_view(sub, event, manager, target, private_callback=bound_fact(store, event, bound, task))
    if view is None:
        return None
    filters = json.loads(sub['filters'])
    if not all(k in view['payload'] and _encode({'v': v}) == _encode({'v': view['payload'][k]})
               for k, v in filters.items()):
        return None
    return target, view


def _match(store, event, sub, now, primary, ancestry):
    binding = _binding(store, sub, event)
    if binding is None:
        return
    state, item, due = _deliver(store, sub, event, *binding, now, primary, ancestry)
    store.db.execute('''INSERT INTO event_matches(source,event_id,subscription,revision,state,item_id,due,ancestry)
                       VALUES(?,?,?,?,?,?,?,?)''',
                     (event['source'], event['event_id'], sub['id'], sub['revision'], state, item, due,
                      dumps(ancestry) if state == 'pending' else None))
    if item and state in ('admitted', 'reused', 'display_queued'):
        _accepted(store, sub, now)


def _accepted(store, sub, now):
    store.db.execute("UPDATE event_subscriptions SET last_admitted=?,state=? WHERE id=?",
                     (now, 'completed' if sub['once_only'] else 'active', sub['id']))
    if sub['mutex'] is not None:
        from azimuthd.core.events.bus.barrier import subscription_task
        from azimuthd.core.events.ownership import same_creator
        bound = routes(store, sub)
        creator = subscription_task(store, sub)
        for other in store.db.execute("""SELECT * FROM event_subscriptions WHERE platform=? AND channel=?
                AND mutex=? AND id<>? AND state='active' AND barrier=0 AND mode!='dream_internal'""",
                (sub['platform'], sub['channel'], sub['mutex'], sub['id'])).fetchall():
            original = subscription_task(store, other)
            legacy = (creator is None and original is None and other['manager'] == sub['manager']
                      and bound and audience(bound[0]) == Audience.PRIVATE)
            if bound and (legacy or same_creator(store, bound[0], creator, original)):
                store.db.execute("UPDATE event_subscriptions SET state='cancelled',updated=? WHERE id=?",
                                 (now, other['id']))
                store.db.execute("""UPDATE event_matches SET state='cancelled',due=NULL,ancestry=NULL
                    WHERE subscription=? AND state='pending'""", (other['id'],))
    if sub['once_only']:
        store.db.execute("UPDATE event_matches SET state='cancelled',due=NULL,ancestry=NULL "
                         "WHERE subscription=? AND state='pending'", (sub['id'],))


def _queued_item(store, sub):
    return store.db.execute("""SELECT i.* FROM event_matches m JOIN inbox i ON i.item_id=m.item_id
        WHERE m.subscription=? AND m.revision=? AND i.state='queued' AND i.turn_id IS NULL
        AND i.actor='cortex:event' AND json_extract(i.source_context,'$.event_subscription')=?
        ORDER BY i.created DESC LIMIT 1""", (sub['id'], sub['revision'], sub['id'])).fetchone()


def _render(facts):
    return dumps(facts) if len(facts) != 1 else dumps(facts[0])


def _deliver(store, sub, event, target, view, now, primary, ancestry):
    if primary and sub['mode'] != 'surface_display':
        # The native input is already entitled to this exact thread. Do not
        # overwrite its Parts, authority, or original steer/queue semantics.
        return 'reused', primary, None
    sid = target.session_id
    cooldown_end = (sub['last_admitted'] or 0) + sub['cooldown']
    ancestry = sorted(set(ancestry) | {sub['id']})
    guard = {
        'event_subscription': sub['id'], 'event_revision': sub['revision'],
        'event_ancestry': ancestry, 'system_notice': 'event_subscription',
        'event_guard': {'manager': sub['manager'], 'manager_public': sub['manager_public'], 'session_id': sid,
                        'platform': sub['platform'], 'channel': sub['channel'],
                        'projected': event.get('projected', 'source' not in view) if isinstance(event, dict)
                        else 'source' not in view, 'scope': event['scope'],
                        'target': asdict(target.target)},
    }
    from azimuthd.core.storage.task_authority import subscription
    if task_id := subscription(store.db, sub['id']):
        guard['task_authority_id'] = task_id
    if sub['barrier']:
        guard['event_result_mode'] = event['result_mode']
    # Only replace/merge a queued item created by this subscription, not a
    # shared legacy Inbox item, a claimed worker input, or another revision.
    if sub['mode'] != 'surface_display' and sub['coalesce'] != 'drop':
        pending = _queued_item(store, sub)
        if pending is not None and json.loads(pending['source_context'])['event_guard'] == guard['event_guard']:
            old_context = json.loads(pending['source_context'])
            previous = json.loads(json.loads(pending['parts'])[0]['text'])
            facts = ([previous] if isinstance(previous, dict) else previous) if sub['coalesce'] == 'merge' else []
            facts.append(view)
            guard['event_ancestry'] = sorted(set(ancestry) | set(old_context['event_ancestry']))
            store.db.execute('UPDATE inbox SET parts=?,source_context=? WHERE item_id=?',
                             (dumps([asdict(Part('text', text=_render(facts)))]), dumps(guard), pending['item_id']))
            return ('merged' if sub['coalesce'] == 'merge' else 'replaced'), pending['item_id'], None
    if now < cooldown_end:
        if sub['coalesce'] == 'drop':
            return 'cooldown', None, None
        return 'pending', None, cooldown_end
    if sub['busy'] != 'queue':
        running = store.db.execute("SELECT 1 FROM turns WHERE session_id=? AND state IN ('running','presenting')", (sid,)).fetchone()
        pending = sub['busy'] == 'drop' and store.db.execute("SELECT 1 FROM inbox WHERE session_id=? "
                   "AND state IN ('preparing','queued','staged','processing') LIMIT 1", (sid,)).fetchone()
        if running or pending:
            return ('busy_drop' if sub['busy'] == 'drop' else 'busy_skip'), None, None
    key = 'event:' + dumps([event['source'], event['event_id'], sub['id']])
    if sub['mode'] == 'surface_display':
        return _surface_display(store, sub, target, view, key)
    item = store.ingest(sid, key, (Part('text', text=_render([view])),), kind='automatic', mode=sub['mode'],
                        target=target.target, actor='cortex:event', source_context=guard)
    return 'admitted', item, None


def _surface_display(store, sub, target, view, key):
    from azimuthd.core.events.bus.display import LOW, render
    from azimuthd.core.custody.outbox.service import Egress
    from azimuthd.core.edge.ports.platform_registry import behavior

    projection = 'source' not in view
    guard = {'id': sub['id'], 'revision': sub['revision'], 'projected': projection}
    previous = None
    if sub['coalesce'] != 'drop':
        previous = store.db.execute("""SELECT delivery_id,request FROM deliveries WHERE source_session=?
            AND state='pending' AND attempts=0 AND prepared=0 AND target=?
            AND json_extract(request,'$.event_display.id')=?
            AND json_extract(request,'$.event_display.revision')=?
            AND json_extract(request,'$.event_display.projected')=?
            ORDER BY created DESC LIMIT 1""", (target.session_id,dumps(asdict(target.target)),
                sub['id'],sub['revision'],int(projection))).fetchone()
    facts = []
    low = view['payload'].get('significance') in LOW
    if previous and (sub['coalesce'] == 'merge' or low):
        facts.extend(json.loads(previous['request']).get('event_display_facts') or [])
    if low and not previous:
        # Count quiet changes durably without creating a human notification.
        # Keep projected/private counts separate if visibility changes.
        return ('display_quiet_public' if projection else 'display_quiet_private'),None,None
    quiet = 'display_quiet_public' if projection else 'display_quiet_private'
    counted = store.db.execute("""UPDATE event_matches SET state='display_counted'
        WHERE subscription=? AND revision=? AND state=?""",
        (sub['id'],sub['revision'],quiet)).rowcount
    if counted:
        facts.append({'quiet_count':counted})
    facts.append(view)
    text = render(facts, evidence_link=lambda ref: behavior(target.target.platform,'event_display_link',
                                                           target.target,ref,default=ref.get('label','')))
    request = {'event_display':guard,'event_display_facts':facts,'system_notice':'event_surface_display'}
    part = Part('text', text=text)
    if previous:
        # The worker may only claim after this publish transaction commits.
        store.db.execute("UPDATE deliveries SET parts=?,request=?,version=version+1 WHERE delivery_id=?",
                         (dumps([asdict(part)]),dumps(request),previous['delivery_id']))
        return 'display_merged',previous['delivery_id'],None
    item = Egress(store).send(target.session_id,key,target.target,(part,),request=request)
    return 'display_queued',item,None


def _compact(store, source, event_id):
    store.db.execute("UPDATE events AS e SET payload=NULL,public_payload=NULL,scope=NULL WHERE source=? AND event_id=? AND " + COLLECT,
                     (source,event_id,time.time()))


COLLECT = """NOT (e.terminal=1 AND e.retain_until>?) AND NOT EXISTS(
 SELECT 1 FROM event_matches m LEFT JOIN inbox i ON i.item_id=m.item_id
 WHERE m.source=e.source AND m.event_id=e.event_id AND
 (m.state IN ('pending','claimed','held','control_pending','dream_pending') OR i.state IN ('preparing','queued','staged','processing','unknown')))
 AND NOT EXISTS(SELECT 1 FROM event_waitpoints p WHERE p.waitpoint_id=e.waitpoint_id
                AND p.state='open' AND e.type IN ('job.registration','external_task.registration'))
 AND NOT EXISTS(SELECT 1 FROM event_subscription_members b JOIN event_subscriptions s ON s.id=b.subscription_id
 WHERE b.matched_source=e.source AND b.matched_event_id=e.event_id AND s.state IN ('active','ready','held'))"""
