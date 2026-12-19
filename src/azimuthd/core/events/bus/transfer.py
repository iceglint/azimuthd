"""Move live obligations only after re-checking the successor's projections."""

from dataclasses import asdict
import json

from azimuthd.core.edge.ports.contracts import Part
from azimuthd.core.edge.ports.wire import dumps
from azimuthd.core.events.bus.barrier import head, result, quarantine, finish, view_for
from azimuthd.core.events.bus.routing import _binding, _render
from azimuthd.core.events.bus.runs import ensure_run
from azimuthd.core.events.bus.subscriptions import routes, current_session


def transfer(store, old, new):
    db = store.db
    destination = current_session(store, new)
    route = dumps(asdict(destination.target))
    db.execute(
        """UPDATE event_waitpoints SET owner_session_id=?,owner_route_id=?
        WHERE owner_session_id=? AND state IN ('open','resolved')""",
        (new, route, old),
    )
    db.execute("UPDATE events SET owner_sid=? WHERE owner_sid=? AND waitpoint_id IS NOT NULL", (new, old))
    for prior in db.execute(
        """SELECT * FROM event_subscriptions s WHERE (manager=? OR session_id=?)
        AND (state IN ('active','ready','held') OR EXISTS(SELECT 1 FROM inbox i
        WHERE i.session_id=s.session_id AND i.actor='cortex:event' AND i.state='queued'
        AND json_extract(i.source_context,'$.event_subscription')=s.id))""",
        (old, old),
    ).fetchall():
        key = prior["id"]
        if prior["manager"] == old:
            db.execute(
                "UPDATE event_subscriptions SET manager=?,platform=?,channel=? WHERE id=?",
                (new, destination.target.platform, destination.target.channel, key),
            )
        if prior["session_id"] == old:
            run = (
                ensure_run(store, new)
                if prior["wait_mode"] == "blocking" and prior["state"] != "completed"
                else None
            )
            db.execute(
                """UPDATE event_subscriptions SET session_id=?,run_id=?,claim_generation=claim_generation+1,
                claim_mode='async' WHERE id=?""",
                (new, run, key),
            )
        sub = head(store, key)
        bound = routes(store, sub)
        inputs = db.execute(
            """SELECT * FROM inbox WHERE session_id=? AND state='queued' AND actor='cortex:event'
            AND json_extract(source_context,'$.event_subscription')=?""",
            (prior["session_id"], key),
        ).fetchall()
        safe = bool(bound)
        data = None
        if safe and sub["barrier"]:
            mode = json.loads(sub["result_json"])["mode"] if sub["result_json"] else sub["combinator"]
            # An empty timeout has no event_matches. The queued item owns its mode.
            if inputs:
                mode = json.loads(inputs[0]["source_context"]).get("event_result_mode", mode)
            data = result(store, sub, mode)
            safe = bool(data)
            if safe:
                for fact in data["settled"]:
                    db.execute(
                        "UPDATE event_subscription_members SET matched_payload_json=? WHERE subscription_id=? AND member_key=?",
                        (dumps({k: v for k, v in fact.items() if k != "key"}), key, fact["key"]),
                    )
        for row in inputs:
            ctx = json.loads(row["source_context"])
            if ctx.get("event_revision", sub["revision"]) != sub["revision"]:
                db.execute(
                    "UPDATE inbox SET state='interrupted',parts='[]',disposition='event_revision_changed' WHERE item_id=?",
                    (row["item_id"],),
                )
                db.execute(
                    "INSERT INTO event_quarantine VALUES(?,'revision_changed',?)", (key, row["created"])
                )
                continue
            facts = []
            scope = None
            if data:
                facts = [data["settled"][0] if mode == "one" and data["settled"] else data]
                scope = route if any("source" not in f for f in data["settled"]) else None
            else:
                for event in db.execute(
                    """SELECT e.* FROM events e JOIN event_matches m USING(source,event_id)
                        WHERE m.item_id=? AND m.subscription=? ORDER BY e.accepted""",
                    (row["item_id"], key),
                ):
                    binding = _binding(store, sub, event) if event["payload"] else None
                    if not binding:
                        safe = False
                        break
                    scope = event["scope"]
                    facts.append(binding[1])
                if sub["coalesce"] == "replace":
                    facts = facts[-1:]
            if not safe or not facts:
                safe = False
                db.execute(
                    "UPDATE inbox SET state='interrupted',parts='[]',disposition='event_authority_changed' WHERE item_id=?",
                    (row["item_id"],),
                )
                continue
            target = bound[1].target
            ctx["event_guard"] = dict(
                manager=sub["manager"],
                manager_public=sub["manager_public"],
                session_id=sub["session_id"],
                platform=sub["platform"],
                channel=sub["channel"],
                target=asdict(target),
                scope=scope,
                projected="source" not in facts[0],
            )
            db.execute(
                """UPDATE inbox SET session_id=?,target=?,parts=?,source_context=?,deferred_turn_id=NULL
                WHERE item_id=?""",
                (
                    sub["session_id"],
                    dumps(asdict(target)),
                    dumps([asdict(Part("text", text=_render(facts)))]),
                    dumps(ctx),
                    row["item_id"],
                ),
            )
        if not safe:
            quarantine(store, sub)
        elif sub["state"] == "ready":
            finish(store, sub, mode)
