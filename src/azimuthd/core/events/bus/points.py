"""Scoped callback capabilities and service receipts use the same CAS."""

from dataclasses import asdict
import hashlib
import hmac
import json
import math
import secrets
import time

from pydantic import BaseModel, ConfigDict

from azimuthd.core.authority.grant import Audience
from azimuthd.core.edge.ports.wire import dumps, uid
from azimuthd.core.events.bus.barrier import JOBS, readable
from azimuthd.core.events.bus.routing import publish, _encode
from azimuthd.core.events.bus.subscriptions import current_session, change
from azimuthd.core.events.ownership import allows, audience, capture, manages, renew, same_creator
from azimuthd.core.storage.task_authority import get


class WaitpointCreate(BaseModel):
    model_config = ConfigDict(extra="forbid")
    kind: str
    subject: str
    allowed_publisher: str | None = None
    monitor_instance: dict | None = None
    expires_at: float | None = None
    copy_parent: bool = False


def digest(value):
    return hashlib.sha256(value.encode()).hexdigest()


def point_access(store, session, task, *, grant=None):
    return allows(grant if grant is not None else renew(store, session, task),
                  'events.waitpoint', session)


def point_task_ref(row):
    scope = row['audience_scope'] or ''
    return scope.removeprefix('task:') if scope.startswith('task:') else None


def bound_fact(store, event, bound, task, *, grant=None):
    """Private callback facts may advance only their captured ordinary wait."""
    if not bound or not event['waitpoint_id'] or event['source'] != 'waitpoint:' + event['waitpoint_id']:
        return False
    point = store.db.execute('SELECT * FROM event_waitpoints WHERE waitpoint_id=?',
                             (event['waitpoint_id'],)).fetchone()
    if not point or point['kind'] not in ('job', 'decision', 'external_task'):
        return False
    sid = point['owner_session_id']
    route = point['owner_route_id']
    if event['owner_sid'] != sid or any(s.session_id != sid or dumps(asdict(s.target)) != route for s in bound):
        return False
    ref = point_task_ref(point)
    original = get(store.db, ref)
    target = bound[1]
    if ref is None:
        return task is None and audience(target) == Audience.PRIVATE  # Direct host-local callback.
    return (point_access(store, target, original)
            and point_access(store, target, task, grant=grant)
            and same_creator(store, target, task, original))


def create(
    store,
    owner,
    *,
    kind,
    subject,
    allowed_publisher=None,
    monitor_instance=None,
    expires_at=None,
    copy_parent=False,
    task_authority_id=None,
    callback_hash=None,
    external=False,
    grant=None,
):
    task = get(store.db, task_authority_id) if task_authority_id else None
    if ((grant is not None or task_authority_id is not None) and
            (task is None or not point_access(store, owner, task, grant=grant))):
        raise PermissionError
    if (kind not in (("external_task",) if external else ("job", "decision"))
            or not isinstance(subject, str) or not subject.strip()):
        raise ValueError("invalid_waitpoint")
    if allowed_publisher is not None and (not isinstance(allowed_publisher, str) or not allowed_publisher):
        raise ValueError("invalid_publisher")
    if expires_at is not None and (
        type(expires_at) not in (int, float) or not math.isfinite(expires_at) or expires_at <= time.time()
    ):
        raise ValueError("invalid_expiry")
    if monitor_instance is not None:
        from azimuthd.core.events.bus.job_monitor import validate

        validate(monitor_instance)
        if kind != "job":
            raise ValueError("invalid_monitor")
    token = secrets.token_urlsafe(32)
    key = uid()
    with store.tx():
        captured = capture(store, task_authority_id, grant) if grant is not None else task_authority_id
        store.db.execute(
            """INSERT INTO event_waitpoints(waitpoint_id,owner_session_id,owner_route_id,audience_scope,kind,
            subject,allowed_publisher,token_hash,state,monitor_instance_json,created_at,expires_at,copy_parent)
            VALUES(?,?,?,?,?,?,?,?,'open',?,?,?,?)""",
            (
                key,
                owner.session_id,
                dumps(asdict(owner.target)),
                "task:" + captured if captured is not None else "host-local",
                kind,
                subject,
                allowed_publisher,
                ("external:" + digest(token)) if external else (callback_hash or digest(token)),
                _encode(monitor_instance) if monitor_instance else None,
                time.time(),
                expires_at,
                int(bool(copy_parent) and grant is not None and grant.prompt_profile.human_authority),
            ),
        )
        response = dict(waitpoint_id=key, callback_token=token)
        if kind == "decision":
            response["subscription_id"] = change(
                store,
                owner,
                owner,
                    dict(type="decision.resolved", source="waitpoint:" + key, subject=subject,
                         waitpoint_id=key, timeout_at=expires_at),
                task_authority_id=captured,
            )["id"]
        return response


def compact(payload):
    data = payload.copy()
    for k in ("stdout_tail", "stderr_tail"):
        if k in data:
            data[k] = str(data[k]).encode()[-1500:].decode(errors="ignore")
    if "activity.log" in _encode(data):
        raise ValueError("activity_log_not_allowed")
    return data


def resolve(
    store,
    key,
    *,
    event_id,
    type,
    subject,
    payload,
    monitor_instance=None,
    token=None,
    publisher=None,
    occurred_at=None,
    lost=False,
    recovered=False,
    external=False,
):
    with store.tx():
        db = store.db
        p = db.execute("SELECT * FROM event_waitpoints WHERE waitpoint_id=?", (key,)).fetchone()
        if not p or (p["kind"] == "external_task") != external or not (
            lost or recovered
            or token
            and hmac.compare_digest(p["token_hash"], ("external:" if external else "") + digest(token))
            or publisher
            and publisher == p["allowed_publisher"]
        ):
            raise KeyError(key)
        if subject != p["subject"] or p["monitor_instance_json"] != (
            _encode(monitor_instance) if monitor_instance is not None else None
        ):
            raise KeyError(key)
        types = (("external_task.completed", "external_task.failed", "external_task.cancelled") if external
                 else JOBS + ("job.anomaly",) if p["kind"] == "job" else ("decision.resolved",))
        if type not in types:
            raise ValueError("invalid_waitpoint_type")
        if type == "job.publisher_lost" and not lost:
            raise ValueError("requires_verified_exit")
        if type == "job.anomaly" and not payload.get("confirmed"):
            raise ValueError("unconfirmed_anomaly")
        canonical = digest(
            _encode(
                dict(
                    event_id=event_id,
                    type=type,
                    subject=subject,
                    payload=payload,
                    monitor_instance=monitor_instance,
                    occurred_at=occurred_at,
                )
            )
        )
        source = "waitpoint:" + key
        receipt = dict(source=source, event_id=event_id, waitpoint_id=key)
        owner = current_session(store, p["owner_session_id"])
        ref = point_task_ref(p)
        original = get(db, ref)
        if not ref and external:
            bound = db.execute("SELECT payload FROM events WHERE waitpoint_id=? AND source='cortex.external'",
                               (key,)).fetchone()
            ref = json.loads(bound[0]).get('_task_authority_id') if bound and bound[0] else None
            original = get(db, ref)
        if (dumps(asdict(owner.target)) != p["owner_route_id"]
                or (ref and not point_access(store, owner, original))
                or (not ref and (external or audience(owner) != Audience.PRIVATE))):
            raise KeyError(key)
        if p["state"] == "resolved":
            if canonical != p["canonical_digest"]:
                raise ValueError("event_identity_conflict")
            return receipt
        now = time.time()
        if p["state"] != "open" or p["expires_at"] is not None and p["expires_at"] <= now:
            raise KeyError(key)
        if (
            type != "job.anomaly"
            and not db.execute(
                """UPDATE event_waitpoints SET state='resolved',terminal_event_id=?,
            canonical_digest=?,resolved_at=? WHERE waitpoint_id=? AND state='open'""",
                (event_id, canonical, now, key),
            ).rowcount
        ):
            raise ValueError("event_identity_conflict")
        data = compact(payload) if p["kind"] == "job" else payload
        publish(
            store,
            source=source,
            event_id=event_id,
            type=type,
            subject=subject,
            payload=data,
            waitpoint_id=key,
            owner_sid=owner.session_id,
            occurred_at=occurred_at,
        )
        if type in JOBS:
            db.execute("""UPDATE event_matches SET state='consumed' WHERE subscription='@cancel' AND EXISTS(
                SELECT 1 FROM events e WHERE e.source=event_matches.source AND e.event_id=event_matches.event_id
                AND e.waitpoint_id=?)""", (key,))
        if p["copy_parent"] and type == "decision.resolved":
            copy_decision(store, owner, key, data)
        return receipt


def copy_decision(store, owner, key, data):
    from azimuthd.core.custody.inbox.passive_c2c import require_target
    from azimuthd.core.edge.ports.contracts import Part

    sid = owner.config.get("c2c_parent_session_id")
    if not sid:
        return
    parent = current_session(store, sid)

    # Only the original automatic subscription can attest to the opening turn.
    sub = store.db.execute(
        """SELECT id,revision,state FROM event_subscriptions
        WHERE manager=? AND session_id=? AND type='decision.resolved'
          AND json_extract(filters,'$.waitpoint_id')=? ORDER BY rowid LIMIT 1""",
        (owner.session_id, owner.session_id, key),
    ).fetchone()
    if not sub or sub["revision"] != 1 or sub["state"] != "completed":
        return
    from azimuthd.core.storage.task_authority import get, subscription
    task_id = subscription(store.db, sub["id"])
    task = get(store.db, task_id)
    grant = renew(store, owner, task)
    if not renew(store, parent, task).prompt_profile.human_authority:
        return
    try:
        require_target(parent, grant)
    except ValueError:
        return
    try:
        store.submit_output(
            owner.session_id, "decision:" + key, parent.target,
            (Part("text", text=dumps(dict(type="decision.resolved", payload=data))),),
            mode="c2c",
            request=dict(wake="next_turn", display=False, target_session=sid, task_authority_id=task_id),
        )
    except PermissionError:
        return  # Revoking the optional copy does not revoke the resolved point.


def health(store, owner, *, caller_task=None, grant=None, enforce_creator=False):
    sid = owner.session_id
    if enforce_creator and (grant is None or not allows(grant, 'events.health', owner)):
        raise PermissionError
    from azimuthd.core.events.ownership import manages
    from azimuthd.core.storage.task_authority import subscription
    active = [
        dict(r)
        for r in store.db.execute(
            """SELECT id,type,subject,remaining_count,timeout_at,run_id,state
      FROM event_subscriptions WHERE manager=? AND session_id=? AND wait_mode='blocking'
      AND state IN ('active','ready','held')""",
            (sid, sid),
        ) if not enforce_creator or manages(store, owner, caller_task, subscription(store.db, r['id']), grant=grant)
    ]
    stats = [
        dict(r)
        for r in store.db.execute(
            """SELECT e.source,e.type,count(DISTINCT t.turn_id) AS turns,
      count(DISTINCT CASE WHEN t.suspected_false_positive THEN t.turn_id END) AS suspected_false_positive
      FROM turns t JOIN inbox i ON i.turn_id=t.turn_id JOIN event_matches m ON m.item_id=i.item_id
      JOIN events e ON e.source=m.source AND e.event_id=m.event_id JOIN event_subscriptions s ON s.id=m.subscription
      WHERE t.session_id=? AND s.manager=? AND i.actor='cortex:event' AND (e.owner_sid IS NULL OR e.owner_sid=?)
      AND (?=0 OR EXISTS (SELECT 1 FROM subscription_task_authority l JOIN task_authority a USING(task_id)
                         WHERE l.subscription_id=s.id AND (a.task_id=? OR
                            (a.origin_actor=? AND ?=1))))
      GROUP BY e.source,e.type""",
            (sid, sid, sid, enforce_creator, caller_task.task_id if caller_task else None,
             caller_task.origin_actor if caller_task else None, bool(caller_task and caller_task.source_message_refs)),
        )
    ]
    return dict(blocking=active, stats=stats)


def read_ref(store, owner, source, event_id, *, reader_turn=None, grant=None):
    from azimuthd.core.events.bus.subscriptions import _manageable, fact_view
    from azimuthd.core.storage.task_authority import turn

    task = turn(store.db, owner.session_id, reader_turn) if reader_turn else None
    event = store.db.execute(
        "SELECT * FROM events WHERE source=? AND event_id=?", (source, event_id)
    ).fetchone()
    if (
        not event
        or (
            event["terminal"]
            and event["retain_until"] <= time.time()
            and not store.db.execute(
                """SELECT 1 FROM event_matches m JOIN event_subscriptions s ON m.subscription=s.id
        LEFT JOIN inbox i ON i.item_id=m.item_id WHERE m.source=? AND m.event_id=? AND s.manager=?
        AND (m.state IN ('claimed','held') OR i.state IN ('queued','processing','staged'))""",
                (source, event_id, owner.session_id),
            ).fetchone()
        )
        or not event["payload"]
        or not readable(store, event, (owner, owner), task=task, grant=grant)
    ):
        raise KeyError(event_id)
    if (
        not event["owner_sid"]
        and not any(_manageable(store, sub, owner, task, grant=grant, enforce_creator=grant is not None)
                    for sub in store.db.execute(
            """SELECT s.* FROM event_matches m JOIN event_subscriptions s
        ON s.id=m.subscription WHERE m.source=? AND m.event_id=? AND s.manager=? AND s.session_id=?
        AND m.state NOT IN ('authority_changed','cancelled','superseded')""",
            (source, event_id, owner.session_id, owner.session_id),
        ))
    ):
        raise KeyError(event_id)
    view = fact_view({"subject": None}, event, owner, owner,
                     private_callback=bound_fact(store, event, (owner, owner), task, grant=grant))
    if not view:
        raise KeyError(event_id)
    from azimuthd.core.events.bus.runs import project_answer
    projected = project_answer(store, event, (owner, owner), view, reader_turn=reader_turn,
                               reader_grant=grant, full=True)
    if event['type'] == 'session.settled' and json.loads(event['payload']).get('_final_delivery') and 'answer' not in projected['payload']:
        raise KeyError(event_id)
    return projected


def open_external(store, owner, descriptor, *, task_authority_id=None, grant=None):
    """Keep protocol metadata in a pinned fact; old monitors see no instance."""
    if not point_access(store, owner, get(store.db, task_authority_id), grant=grant):
        raise PermissionError
    allowed = {'protocol','version','task_id','tenant','peer','context_id','expires_at'}
    if descriptor.keys() - allowed or not {'protocol','version','task_id','tenant','peer','expires_at'} <= descriptor.keys():
        raise ValueError('invalid_external_descriptor')
    protocol = descriptor['protocol']
    if not isinstance(protocol,str) or descriptor['version'] not in {'a2a': ('1.0','0.3'),
                                     'mcp': ('2026-07-28','2025-11-25')}.get(protocol,()):
        raise ValueError('unsupported_external_version')
    if any(not isinstance(descriptor.get(k),str) or not descriptor[k] or len(descriptor[k]) > 256
           for k in ('peer','task_id','tenant')):
        raise ValueError('invalid_external_task_binding')
    if protocol == 'mcp' and 'context_id' in descriptor:
        raise ValueError('mcp_context_id_not_supported')
    if 'context_id' in descriptor and (not isinstance(descriptor['context_id'],str) or len(descriptor['context_id']) > 256):
        raise ValueError('invalid_external_task_binding')
    if descriptor['expires_at'] is None:
        raise ValueError('external_task_requires_expiry')
    with store.tx():
        subject = 'external-task:' + uid()
        point = create(store,owner,kind='external_task',subject=subject,external=True,
                       expires_at=descriptor['expires_at'], task_authority_id=task_authority_id, grant=grant)
        publish(store, source='cortex.external', event_id=point['waitpoint_id'], type='external_task.registration',
                subject=subject, payload={**descriptor, "_task_authority_id": task_authority_id}, owner_sid=owner.session_id,
                waitpoint_id=point['waitpoint_id'], terminal=True)
        return point | {'subject':subject,'source':'waitpoint:'+point['waitpoint_id']}


def external_descriptor(store, key, token, protocol, tenant, peer):
    row = store.db.execute("""SELECT p.*,e.payload FROM event_waitpoints p JOIN events e USING(waitpoint_id)
        WHERE p.waitpoint_id=? AND p.kind='external_task' AND e.source='cortex.external'""", (key,)).fetchone()
    if not row or not row['payload'] or not token or not hmac.compare_digest(row['token_hash'], 'external:' + digest(token)):
        raise KeyError(key)
    owner = current_session(store,row['owner_session_id'])
    if row['owner_route_id'] != dumps(asdict(owner.target)) or row['expires_at'] <= time.time():
        raise KeyError(key)
    spec = json.loads(row['payload'])
    original_ref = spec.pop("_task_authority_id", None)
    if not point_access(store, owner, get(store.db, point_task_ref(row) or original_ref)):
        raise KeyError(key)
    if (spec['protocol'],spec['tenant'],spec['peer']) != (protocol,tenant,peer):
        raise KeyError(key)
    return row['subject'], spec
