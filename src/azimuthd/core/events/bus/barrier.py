"""Indexed, single-use selectors. Only the final transition materializes the result."""

import hashlib
import json
import math
import time

from azimuthd.core.edge.ports.wire import dumps
from azimuthd.core.events.bus.subscriptions import routes, fact_view, current_session
from azimuthd.core.authority.grant import Audience
from azimuthd.core.events.ownership import allows, audience, renew

JOBS = ("job.completed", "job.failed", "job.cancelled", "job.publisher_lost")
TERMINALS = JOBS + (
    "decision.resolved",
    "external_task.completed", "external_task.failed", "external_task.cancelled",
    "session.settled",
    "session.failed",
    "session.turn.completed",
    "session.turn.failed",
)
EXTRA = {
    "wait_mode",
    "combinator",
    "members",
    "fail_fast",
    "fail_types",
    "auto_cancel_rest",
    "timeout_at",
    "wait_key",
    "run_id",
    "types",
    "waitpoint_id",
}


def terminal_type(typ):
    return typ in TERMINALS


def _projected_edge(store, event, bound, task, parent_run, *, claim_task_id=None):
    if (not bound or not parent_run or not task or not event["owner_sid"]
            or not event["type"].startswith("session.") or not event["terminal"]):
        return False
    manager, target = bound
    if manager.session_id != target.session_id or audience(target) != Audience.SEMI_PUBLIC:
        return False
    from azimuthd.core.events.bus.subscriptions import dispatch_edge_allowed
    try:
        child = current_session(store, event["owner_sid"])
        return dispatch_edge_allowed(store, task, manager, child, parent_run, event["run_id"],
                                     claim_task_id=claim_task_id)
    except KeyError:
        return False


def readable(store, event, bound, *, task=None, parent_run=None, grant=None, claim_task_id=None):
    if not bound:
        return False
    owner = event["owner_sid"]
    if not owner and "type" not in event.keys():
        return True  # Each real member is authorized below, not the empty envelope.
    if event['waitpoint_id'] and event['source'] == 'waitpoint:' + event['waitpoint_id']:
        from azimuthd.core.events.bus.points import bound_fact
        return bound_fact(store, event, bound, task, grant=grant)
    manager, target = bound
    projected = audience(manager) == Audience.PUBLIC or audience(target) != Audience.PRIVATE
    def permits(action, session):
        return allows(grant if grant is not None else renew(store, session, task), action, session)

    if (task is not None or grant is not None) and not all(permits('read', s) for s in bound):
        return False
    if not owner:
        return True
    if parent_run and _projected_edge(store, event, bound, task, parent_run, claim_task_id=claim_task_id):
        return True
    try:
        source = current_session(store, owner)
    except KeyError:
        return False
    progress = event["type"] == "mission.milestone" and event["source"] == "run_progress"
    scope = json.loads(event["scope"]) if event["scope"] else {}
    if (progress and projected and event["public_payload"]
            and all((s.target.platform, s.target.channel) == (scope.get("platform"), scope.get("channel"))
                    for s in (*bound, source))):
        return True
    allowed = {owner}
    if event["type"].startswith("session.") or progress:
        allowed.add(source.config.get("c2c_parent_session_id"))
    return all(
        s.session_id in allowed and audience(s) == Audience.PRIVATE
        for s in (*bound, source)
    ) and (task is None and grant is None or permits('events.tree', source))


def subscription_task(store, sub):
    from azimuthd.core.storage.task_authority import get, subscription
    key = subscription(store.db, sub["id"])
    return get(store.db, key) if key else None


LEGACY_FAILURES = ["job.failed", "session.failed", "session.turn.failed"]
DEFAULT_FAILURES = [*LEGACY_FAILURES, "job.cancelled", "job.publisher_lost",
                    "external_task.failed", "external_task.cancelled"]


def failure_digest(fields):
    return hashlib.sha256(json.dumps(fields, sort_keys=True, allow_nan=False).encode()).hexdigest()


def wait_digest(digest, options):
    return hashlib.sha256(dumps([digest, options]).encode()).hexdigest() if options is not None else digest


def replay_matches(row, spec, sid, options=None):
    _, members, fields = normalize(spec, sid)
    stored = json.loads(row["fail_types_json"])
    if sorted(set(stored)) != json.loads(fields["fail_types_json"]):
        return False
    if row["selector_digest"] == wait_digest(fields["selector_digest"], options):
        return True
    # Old rows fingerprinted the supplied list, or the old default even
    # when their persisted effective policy was expanded.
    for legacy in (stored, LEGACY_FAILURES):
        raw = [sid, members, fields["combinator"], fields["wait_mode"], legacy,
               bool(fields["fail_fast"]), fields["timeout_at"], bool(fields["auto_cancel_rest"])]
        if row["selector_digest"] == wait_digest(failure_digest(raw), options):
            return True
    return False


def normalize(spec, sid):
    if not isinstance(spec, dict):
        raise ValueError("invalid_subscription")
    members = spec.get(
        "members",
        [
            {
                k: v
                for k, v in spec.items()
                if k in ("type", "types", "source", "subject", "filters", "run_id", "waitpoint_id")
            }
        ],
    )
    combo = spec.get("combinator", "one")
    if (
        not isinstance(members, list)
        or not members
        or combo not in ("one", "any", "all")
        or combo == "one"
        and len(members) != 1
    ):
        raise ValueError("invalid_members")
    out = {}
    for i, m in enumerate(members):
        if not isinstance(m, dict) or m.keys() - {
            "key",
            "type",
            "types",
            "subject",
            "source",
            "filters",
            "run_id",
            "waitpoint_id",
        }:
            raise ValueError("invalid_member")
        types = m.get("types", [m.get("type")])
        key = m.get("key", str(i))
        if (
            not isinstance(types, list)
            or not types
            or not all(isinstance(t, str) and t.strip() for t in types)
            or not isinstance(key, str)
            or key in out
        ):
            raise ValueError("invalid_member_types_or_key")
        filters = m.get("filters", {})
        if not isinstance(filters, dict) or any(
            not isinstance(m[k], str) or not m[k]
            for k in ("source", "subject", "run_id", "waitpoint_id")
            if k in m
        ):
            raise ValueError("invalid_member_selector")
        filters = {**filters, **{k: m[k] for k in ("run_id", "waitpoint_id") if k in m}}
        out[key] = (types, m.get("source"), m.get("subject"), filters)
    first = next(iter(out.values()))
    opts = {k: v for k, v in spec.items() if k not in EXTRA}
    opts.update(type=first[0][0], source=first[1], subject=first[2], filters=first[3])
    barrier = bool(EXTRA.intersection(spec) or terminal_type(opts["type"]))
    wait = spec.get("wait_mode", "blocking" if barrier else "standing")
    if wait not in ("blocking", "standing") or any(
        type(spec.get(k, False)) != bool for k in ("fail_fast", "auto_cancel_rest")
    ):
        raise ValueError("invalid_wait_policy")
    if barrier:
        if (
            opts.get("sink")
            or opts.get("mode") == "surface_display"
            or opts.get("busy", "queue") != "queue"
            or opts.get("cooldown")
        ):
            raise ValueError("wait_requires_reliable_queue")
        opts["once"] = True
    deadline = spec.get("timeout_at")
    if deadline is not None and (type(deadline) not in (float, int) or not math.isfinite(deadline)):
        raise ValueError("invalid_timeout")
    fail = spec.get("fail_types", DEFAULT_FAILURES)
    if not isinstance(fail, list) or not all(isinstance(t, str) for t in fail):
        raise ValueError("invalid_fail_types")
    fail = sorted(set(fail))
    digest = failure_digest([sid, out, combo, wait, fail, spec.get("fail_fast", False),
                             deadline, spec.get("auto_cancel_rest", True)])
    return (
        opts,
        out,
        dict(
            barrier=int(barrier),
            wait_mode=wait,
            combinator=combo,
            fail_fast=int(spec.get("fail_fast", False)),
            auto_cancel_rest=int(spec.get("auto_cancel_rest", True)),
            fail_types_json=dumps(fail),
            remaining_count=len(out),
            timeout_at=deadline,
            selector_digest=digest,
        ),
    )


def setup(store, subid, members, fields, sync, *, key=None, run=None):
    from azimuthd.core.events.bus.runs import ensure_run

    db = store.db
    sid = db.execute("SELECT session_id FROM event_subscriptions WHERE id=?", (subid,)).fetchone()[0]
    fields.update(
        run_id=(run or ensure_run(store, sid)) if fields["wait_mode"] == "blocking" else None,
        claim_mode="sync_wait" if sync else "async",
        claim_generation=int(bool(sync)),
        wait_key=sync or key,
        result_json=None,
    )
    db.execute(
        "UPDATE event_subscriptions SET " + ",".join(k + "=?" for k in fields) + " WHERE id=?",
        (*fields.values(), subid),
    )
    db.execute("DELETE FROM event_subscription_members WHERE subscription_id=?", (subid,))
    db.executemany(
        """INSERT INTO event_subscription_members(subscription_id,member_key,type_list_json,source,subject,filters_json,state)
               VALUES(?,?,?,?,?,?,'pending')""",
        [(subid, k, dumps(t), src, obj, dumps(f)) for k, (t, src, obj, f) in members.items()],
    )
    if not fields["barrier"]:
        return
    for key, (types, src, obj, f) in members.items():
        sub = head(store, subid)
        if sub["state"] != "active":
            break
        m = db.execute(
            "SELECT * FROM event_subscription_members WHERE subscription_id=? AND member_key=?", (subid, key)
        ).fetchone()
        for event in db.execute(
            """SELECT * FROM events WHERE terminal=1 AND retain_until>?
            AND type IN (SELECT value FROM json_each(?))"""
            + (" AND subject=?" if obj else "")
            + (" AND source=?" if src else "")
            + " ORDER BY accepted DESC",
            (time.time(), dumps(types), *filter(None, (obj, src))),
        ):
            if hit(store, sub, m, event):
                break
    if fields["timeout_at"] is not None and fields["timeout_at"] <= time.time():
        finish(store, head(store, subid), "timeout")


def head(store, key):
    return store.db.execute("SELECT * FROM event_subscriptions WHERE id=?", (key,)).fetchone()


def advance(store, event, ancestry, snapshot):
    for subject in (event["subject"], None):
        for m in store.db.execute(
            """SELECT m.* FROM event_subscription_members m INDEXED BY member_lookup
            JOIN event_subscriptions s ON s.id=m.subscription_id WHERE m.state='pending' AND m.subject IS ?
            AND (m.source IS NULL OR m.source=?) AND s.barrier=1 AND s.state='active'
            AND ? IN (SELECT value FROM json_each(m.type_list_json))""",
            (subject, event["source"], event["type"]),
        ).fetchall():
            sub = head(store, m["subscription_id"])
            if sub["id"] in ancestry or snapshot is not None and snapshot.get(sub["id"]) != sub["revision"]:
                continue
            hit(store, sub, m, event)


def view_for(store, sub, m, event, *, include_summary=True):
    bound = routes(store, sub)
    task = subscription_task(store, sub)
    if task and not all(allows(renew(store, s, task), 'events.barrier', s) for s in bound or ()):
        return None
    edge = dict(claim_task_id=sub["claim_task_id"])
    if not event or not event["payload"] or not readable(
            store, event, bound, task=task, parent_run=sub["run_id"], **edge):
        return None
    projected = _projected_edge(store, event, bound, task, sub["run_id"], **edge)
    if projected:
        view = {"type": event["type"], "payload": {"run_id": event["run_id"]}, "projected": True}
    else:
        from azimuthd.core.events.bus.points import bound_fact
        view = fact_view(m, event, *bound, private_callback=bound_fact(store, event, bound, task))
    if not view:
        return None
    for key, val in json.loads(m["filters_json"]).items():
        if key in ("run_id", "waitpoint_id"):
            if key not in event.keys() or event[key] != val or (not projected and "source" not in view):
                return None
        elif key not in view["payload"] or dumps(view["payload"][key]) != dumps(val):
            return None
    if include_summary:
        from azimuthd.core.events.bus.runs import project_answer
        view = project_answer(store, event, bound, view, reader_task=subscription_task(store, sub))
    return view


def hit(store, sub, m, event):
    if sub["state"] != "active" or sub["expires"] is not None and sub["expires"] <= time.time():
        return False
    if sub["timeout_at"] is not None and time.time() >= sub["timeout_at"]:
        finish(store, sub, "timeout")
        return False
    view = view_for(store, sub, m, event, include_summary=False)
    if not view:
        if not routes(store, sub):
            quarantine(store, sub)
        return False
    db = store.db
    if not db.execute(
        """UPDATE event_subscription_members SET state='settled',matched_source=?,matched_event_id=?,
        matched_payload_json=?,settled_at=? WHERE subscription_id=? AND member_key=? AND state='pending'""",
        (event["source"], event["event_id"], dumps(view), time.time(), sub["id"], m["member_key"]),
    ).rowcount:
        return False
    db.execute("UPDATE event_subscriptions SET remaining_count=remaining_count-1 WHERE id=?", (sub["id"],))
    db.execute(
        """INSERT OR IGNORE INTO event_matches(source,event_id,subscription,revision,state)
               VALUES(?,?,?,?,'claimed')""",
        (event["source"], event["event_id"], sub["id"], sub["revision"]),
    )
    fast = sub["fail_fast"] and event["type"] in json.loads(sub["fail_types_json"])
    if sub["remaining_count"] == 1 or sub["combinator"] == "any" or fast:
        finish(store, sub, "fail_fast" if fast else sub["combinator"])
    return True


def result(store, sub, mode, *, include_summary=True):
    settled = []
    pending = []
    bound = routes(store, sub)
    task = subscription_task(store, sub)
    if (not bound or task and not all(allows(renew(store, s, task), 'events.barrier', s) for s in bound)
            or not readable(store, {"owner_sid": None}, bound, task=task)):
        return None
    for m in store.db.execute(
        "SELECT * FROM event_subscription_members WHERE subscription_id=? ORDER BY rowid", (sub["id"],)
    ):
        if m["state"] != "settled":
            pending.append(m["member_key"])
            continue
        event = store.db.execute(
            "SELECT * FROM events WHERE source=? AND event_id=?", (m["matched_source"], m["matched_event_id"])
        ).fetchone()
        view = view_for(store, sub, m, event, include_summary=include_summary)
        if not view:
            return None
        settled.append(dict(key=m["member_key"], **view))
    return dict(mode=mode, settled=settled, pending=pending)


def quarantine(store, sub):
    db = store.db
    db.execute("UPDATE event_subscriptions SET state='quarantined',result_json=NULL WHERE id=?", (sub["id"],))
    db.execute(
        "UPDATE event_subscription_members SET matched_payload_json=NULL WHERE subscription_id=?",
        (sub["id"],),
    )
    db.execute(
        "UPDATE event_matches SET state='authority_changed',due=NULL WHERE subscription=?", (sub["id"],)
    )
    db.execute("INSERT INTO event_quarantine VALUES(?,'authority_changed',?)", (sub["id"], time.time()))


def finish(store, sub, mode):
    from azimuthd.core.events.bus.routing import _deliver

    if sub["state"] not in ("active", "held", "ready"):
        return
    db = store.db
    data = result(store, sub, mode, include_summary=False)
    if not data:
        quarantine(store, sub)
        return
    if (sub['state'] == 'active' and sub['auto_cancel_rest'] and mode in ('any','fail_fast')
            and sub['session_id'] == sub['manager']):
        from azimuthd.core.events.bus.runs import cancel_owned
        cancel_owned(store, sub['session_id'], sub['run_id'], 'race_won' if mode == 'any' else mode,
                     sub_id=sub['id'])
    if sub["auto_cancel_rest"] or mode == "timeout":
        db.execute(
            "UPDATE event_subscription_members SET state='cancelled' WHERE subscription_id=? AND state='pending'",
            (sub["id"],),
        )
    item = None
    state = "completed"
    if sub["claim_mode"] == "sync_wait":
        state = "ready"
    elif mode == "one" and data["settled"][0]["type"] == "session.settled":
        fact = data["settled"][0]
        sent = db.execute(
            """SELECT i.item_id,d.state FROM deliveries d LEFT JOIN inbox i ON i.item_id=d.target_item
            AND i.session_id=? AND i.kind='c2c' AND i.mode!='passive'
            WHERE d.mode='c2c' AND d.event_run_id=? AND json_extract(d.request,'$.target_session')=?
            AND coalesce(json_extract(d.request,'$.wake'),'now')='now' ORDER BY i.item_id IS NOT NULL DESC,
            d.state IN ('pending','sending','retrying') DESC LIMIT 1""",
            (sub["session_id"], fact["payload"]["run_id"], sub["session_id"]),
        ).fetchone()
        if sent:
            item = sent[0]
            if not item and sent[1] in ("pending", "sending", "retrying"):
                state = "held"
    if state == "completed" and not item:
        target = routes(store, sub)[1]
        view = data["settled"][0] if mode == "one" else data
        ev = dict(
            source="barrier", event_id=sub["id"] + ":" + str(sub["revision"]), scope=None, result_mode=mode
        )
        shared = audience(target) != Audience.PRIVATE
        # An empty timeout has no child facts to project, only the scoped
        # deadline and the subscriber's own pending member keys.
        empty_timeout = shared and mode == "timeout" and not data["settled"]
        ev["projected"] = bool(empty_timeout or any(
            f.get("projected") or "source" not in f for f in data["settled"]))
        if shared or any("source" not in f for f in data["settled"]):
            from dataclasses import asdict

            ev["scope"] = dumps(asdict(target.target))
        _, item, _ = _deliver(store, sub, ev, target, view, time.time(), None, ())
    if state == "completed":
        db.execute(
            "UPDATE event_subscription_members SET matched_payload_json=NULL WHERE subscription_id=?",
            (sub["id"],),
        )
        db.execute(
            """UPDATE wakeups SET state='fired',updated_at=?,fired_at=? WHERE session_id=? AND state='armed'
            AND json_extract(runtime_state,'$.event_subscription')=?""",
            (time.time(), time.time(), sub["session_id"], sub["id"]),
        )
    db.execute(
        "UPDATE event_matches SET state=?,item_id=? WHERE subscription=? AND revision=?",
        ("admitted" if item else "held" if state == "held" else "claimed", item, sub["id"], sub["revision"]),
    )
    db.execute(
        "UPDATE event_subscriptions SET state=?,result_json=?,last_admitted=? WHERE id=?",
        (state, dumps(data) if state != "completed" else None, time.time(), sub["id"]),
    )


def release_held(store, sid):
    for sub in store.db.execute(
        """SELECT * FROM event_subscriptions WHERE state='held' AND subject=?""", (sid,)
    ).fetchall():
        finish(store, sub, "one")


def deadlines(store, now):
    if store.db.execute(
        "SELECT 1 FROM event_waitpoints WHERE state='open' AND expires_at<=? LIMIT 1", (now,)
    ).fetchone():
        with store.tx():
            store.db.execute(
                "UPDATE event_waitpoints SET state='expired' WHERE state='open' AND expires_at<=?", (now,)
            )
    query = "SELECT id FROM event_subscriptions WHERE state='active' AND timeout_at<=?"
    if store.db.execute(query, (now,)).fetchone():
        with store.tx():
            for (key,) in store.db.execute(query, (now,)).fetchall():
                finish(store, head(store, key), "timeout")
