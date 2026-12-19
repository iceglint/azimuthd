"""The actual ASGI -> SQLite -> clock -> worker boundary for frozen grants."""
from dataclasses import replace
import json
import time

import httpx
import pytest

from azimuthd.core.authority.grant import Audience, DefaultPersonalCompiler, SendLimit
from azimuthd.core.authority.task_authority import grant_for
from azimuthd.core.custody.outbox import Delivery
from azimuthd.core.edge.ports.contracts import Target
from azimuthd.core.events.bus.points import point_task_ref
from azimuthd.core.events.scheduling.wakeups import WakeupSupervisor
from azimuthd.core.host.composition.message_app import create_app
from azimuthd.core.storage.task_authority import wakeup
from event_support import bus, done
from im_protocol_fixture import wire
from task_api_fixture import slack_task_host
from test_event_resource_ownership import POINTS, TIMERS, V1, client, native, tier
from test_wakeup_new_thread import Wire


async def test_semipublic_periodic_preserves_body_and_rechecks_current_authority(bus):
    tier(bus, "semi_public")
    opening, headers = native(bus, "U1", "periodic-owner")
    async with client(bus) as api:
        initial = await api.post(POINTS, headers=headers, json={"kind": "job", "subject": "work"})
        assert initial.status_code == 200, initial.text
        point = initial.json()["waitpoint_id"]
        health = await api.get(V1 + "events/health", headers=headers)
        assert health.status_code == 200, health.text
        body = "Compare the new checkpoint with the previous evaluation."
        armed = await api.post(TIMERS, headers=headers, json={"kind": "timer", "request_key": "check",
            "spec": {"delay_seconds": 180, "interval_seconds": 180, "max_fires": 2,
                     "until_waitpoint_id": point, "message": body}})
        assert armed.status_code == 201, armed.text
        timer = armed.json()
    done(bus, opening)
    assert await WakeupSupervisor(bus).once(now=timer["due_at"] + 1) == 1
    resumed = bus.take_box("p")
    assert resumed.items[0].parts[0].text.splitlines()[-1] == body
    grant = grant_for(bus, bus.session("p"), turn_id=resumed.turn_id)
    assert grant.audience == Audience.SEMI_PUBLIC and grant.allows("host_ops", "slack:C1")
    done(bus, resumed.turn_id)
    session = bus.session("p")
    bus.put_session(replace(session, config={**session.config, "access": "public"}))
    assert await WakeupSupervisor(bus).once(now=timer["due_at"] + 200) == 1
    assert bus.take_box("p") is None
    state = bus.db.execute("SELECT state,runtime_state FROM wakeups WHERE wakeup_id=?",
                           (timer["wakeup_id"],)).fetchone()
    assert state["state"] == "cancelled"
    assert json.loads(state["runtime_state"])["cancel_reason"] == "wakeup_authority_changed"


async def test_later_promotion_does_not_elevate_armed_timer(bus):
    tier(bus, "semi_public")
    turn, headers = native(bus, "U2", "ordinary-create")
    assert not grant_for(bus, bus.session("p"), turn_id=turn).allows("host_ops", "slack:C1")
    async with client(bus) as api:
        armed = await api.post(TIMERS, headers=headers, json={"kind": "timer", "request_key": "same-actor",
            "spec": {"delay_seconds": 300, "message": "retained input"}})
        assert armed.status_code == 201, armed.text
        timer = armed.json()
    ref = wakeup(bus.db, timer["wakeup_id"])
    done(bus, turn)

    # Change the configured identity mapping after the creator's lease ended.
    bus.plugin_config = {**bus.plugin_config, "slack_owner_user_id": "U2"}
    assert await WakeupSupervisor(bus).once(now=timer["due_at"] + 1) == 1
    automatic = bus.take_box("p")
    assert automatic.items[0].source_context["task_authority_id"] == ref
    assert automatic.items[0].parts[0].text.splitlines()[-1] == "retained input"
    grant = grant_for(bus, bus.session("p"), turn_id=automatic.turn_id)
    assert grant.prompt_profile.actor == "slack:U2"
    assert grant.allows("wakeups", "slack:C1") and not grant.allows("host_ops", "slack:C1")


async def test_semipublic_external_waitpoint_proves_creator_and_active_grant(bus):
    tier(bus, "semi_public")
    opening, headers = native(bus, "U1", "external")
    async with client(bus) as api:
        created = await api.post(POINTS + "/external", headers=headers,
                                 json={"protocol": "a2a", "version": "1.0", "task_id": "remote",
                                       "peer": "peer", "tenant": "team", "expires_at": time.time() + 600})
        assert created.status_code == 201, created.text
        point = created.json()
    from azimuthd.core.events.bus.points import external_descriptor
    bound = bus.db.execute("SELECT * FROM event_waitpoints WHERE waitpoint_id=?",
                           (point["waitpoint_id"],)).fetchone()
    assert point_task_ref(bound)
    assert external_descriptor(bus, point["waitpoint_id"], point["callback_token"], "a2a", "team", "peer")[1][
        "task_id"] == "remote"
    done(bus, opening)
    session = bus.session("p")
    bus.put_session(replace(session, config={**session.config, "access": "public"}))
    with pytest.raises(KeyError):
        external_descriptor(bus, point["waitpoint_id"], point["callback_token"], "a2a", "team", "peer")


async def test_timed_new_thread_uses_frozen_grant_after_native_lease_ends(bus, tmp_path):
    tier(bus, "semi_public")
    source = bus.session("p")
    bus.put_session(replace(source, session_id="base", target=Target("slack", "C1")))
    opening, headers = native(bus, "U1", "schedule-thread")
    (tmp_path / "startup.md").write_text("Retained analysis", encoding="utf-8")
    wire = Wire()
    delivery = Delivery(bus, {"slack": wire})
    app = create_app(bus, delivery, run_delivery=False, service_config=bus.plugin_config)
    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://isolated") as api:
        armed = await api.post(TIMERS, headers=headers, json={"kind": "timer", "request_key": "new",
            "spec": {"destination": "new_thread", "delay_seconds": 300, "title": "Check the output",
                     "brief_path": "startup.md",
                     "message": "Use the retained analysis as input.", "source_turn_id": "forged",
                     "c2c_provenance": "owner"}})
        assert armed.status_code == 201, armed.text
    timer = armed.json()
    assert "source_turn_id" not in timer["spec"] and "c2c_provenance" not in timer["spec"]
    captured = wakeup(bus.db, timer["wakeup_id"])
    done(bus, opening)
    await WakeupSupervisor(bus).once(now=timer["due_at"] + 1)
    row = bus.db.execute("SELECT state,runtime_state FROM wakeups WHERE wakeup_id=?", (timer["wakeup_id"],)).fetchone()
    assert row["state"] == "fired", dict(row)
    delivery_id = json.loads(row["runtime_state"])["delivery_id"]
    assert await delivery.once()
    delivered = bus.delivery(delivery_id)
    assert delivered["state"] == "delivered", delivered["error"]
    assert json.loads(delivered["request"])["task_authority_id"] == captured
    recipient = bus.db.execute("SELECT session_id FROM inbox WHERE item_id=?", (delivered["target_item"],)).fetchone()[0]
    resumed = bus.take_box(recipient)
    assert "Use the retained analysis as input." in resumed.items[0].parts[-1].text
    assert grant_for(bus, bus.session(recipient), turn_id=resumed.turn_id).allows("host_ops", "slack:C1")
    async with client(bus) as api:
        brief = await api.get(TIMERS + "/origin/brief",
                              headers={"X-Azimuth-Task": bus.issue_lease(recipient, resumed.turn_id)})
        assert brief.status_code == 200 and brief.json()["document"] == "Retained analysis", brief.text


async def test_service_fact_uses_registered_identity_without_path_allowlist(bus):
    bus.plugin_config = {"slack_owner_user_id": "U1", "services": {"custom-feed": {
        "credential": "example-secret", "events": {"artifact.updated": {"scope": {"platform": "slack", "channel": "C1"}}},
    }}}
    headers = {"X-Azimuth-Service": "example-secret"}
    async with client(bus) as api:
        event = {"type": "artifact.updated", "event_id": "first", "subject": "artifact", "payload": {}}
        result = await api.post(V1 + "events", headers=headers, json=event)
        assert result.status_code == 202, result.text
        assert result.json()["source"] == "custom-feed"
        bus.plugin_config["services"]["custom-feed"]["enabled"] = False
        blocked = await api.post(V1 + "events", headers=headers, json={**event, "event_id": "second"})
        assert blocked.status_code in (401, 403), blocked.text
        assert bus.db.execute("SELECT event_id FROM events WHERE source='custom-feed'").fetchall()[0][0] == "first"
        assert bus.db.execute("SELECT count(*) FROM events WHERE source='custom-feed'").fetchone()[0] == 1


class MutableSendPolicy(DefaultPersonalCompiler):
    limits = None

    def compile(self, principal, field, audience, context):
        grant = super().compile(principal, field, audience, context)
        return replace(grant, send_limits=self.limits)


async def test_plain_timer_preserves_its_send_ceiling_and_rejects_non_text_input(bus):
    policy = bus.policy_compiler = MutableSendPolicy()
    limits = (SendLimit("slack:C1", "c2c", "thread", "notify:"),)
    policy.limits = limits
    opening, headers = native(bus, "U1", "arm-constrained")
    bus.plugin_config["services"] = {"clock-producer": {"credential": "fixture"}}
    base = {"kind": "timer", "request_key": "clock:checkpoint",
            "spec": {"delay_seconds": 300, "message": "保留合法续办正文"}}
    async with client(bus) as api:
        denied = await api.post(TIMERS, headers={"X-Azimuth-Service": "fixture"},
            json={**base, "session_id": "p", "spec": {**base["spec"], "brief_path": "not-read.md"}})
        assert denied.status_code == 403 and denied.json()["detail"]["code"] == "message_capability_denied", denied.text
        assert not bus.db.execute("SELECT 1 FROM sessions WHERE session_id='companion:clock-producer'").fetchone()
        for patch in ({"brief_path": "not-read.md"}, {"files": ["not-read.md"]},
                      {"workspace": "/not-used"}, {"message": {"kind": "file"}}):
            bad = await api.post(TIMERS, headers=headers, json={**base, "spec": {**base["spec"], **patch}})
            assert bad.status_code == 403 and bad.json()["detail"]["code"] == "message_capability_denied", bad.text
        assert not bus.db.execute("SELECT 1 FROM wakeups").fetchone()
        armed = await api.post(TIMERS, headers=headers, json=base)
        assert armed.status_code == 201, armed.text
    done(bus, opening)
    policy.limits = None  # A later policy relaxation cannot widen an already armed task.
    await WakeupSupervisor(bus).once(now=armed.json()["due_at"] + 1)
    resumed = bus.take_box("p")
    assert resumed.items[0].parts[0].text.splitlines()[-1] == base["spec"]["message"]
    renewed = grant_for(bus, bus.session("p"), turn_id=resumed.turn_id)
    assert renewed.send_limits == limits
    assert renewed.allows_text_send("slack:C1", "c2c", "thread", "notify:ok")
    assert not renewed.allows_text_send("slack:C1", "c2c", "thread", "other:key")


async def test_delayed_new_thread_is_rechecked_when_current_grant_becomes_send_limited(bus):
    policy = bus.policy_compiler = MutableSendPolicy()
    source = bus.session("p")
    bus.put_session(replace(source, session_id="base", target=Target("slack", "C1")))
    opening, headers = native(bus, "U1", "arm-before-narrowing")
    wire = Wire()
    delivery = Delivery(bus, {"slack": wire})
    app = create_app(bus, delivery, run_delivery=False, service_config=bus.plugin_config)
    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://isolated") as api:
        armed = await api.post(TIMERS, headers=headers, json={"kind": "timer", "request_key": "notify:new",
            "spec": {"destination": "new_thread", "delay_seconds": 300, "message": "Run the old plan."}})
        assert armed.status_code == 201, armed.text
    done(bus, opening)
    policy.limits = (SendLimit("slack:C1", "c2c", "new_thread", "notify:"),)
    await WakeupSupervisor(bus).once(now=armed.json()["due_at"] + 1)
    row = bus.db.execute("SELECT state,runtime_state FROM wakeups").fetchone()
    assert row["state"] == "cancelled" and json.loads(row["runtime_state"])["cancel_reason"] == "wakeup_authority_changed"
    assert not bus.db.execute("SELECT 1 FROM deliveries").fetchone()


@pytest.mark.parametrize("narrowed", [True, False], ids=["narrowed-queues", "equal-steers"])
async def test_periodic_tick_does_not_steer_into_an_older_broader_turn(bus, narrowed):
    policy = bus.policy_compiler = MutableSendPolicy()
    opening, headers = native(bus, "U1", "arm-periodic-steer")
    async with client(bus) as api:
        point = await api.post(POINTS, headers=headers, json={"kind": "job", "subject": "bound"})
        assert point.status_code == 200, point.text
        armed = await api.post(TIMERS, headers=headers, json={"kind": "timer", "request_key": "clock:progress",
            "spec": {"delay_seconds": 180, "interval_seconds": 180, "max_fires": 2, "input_mode": "steer",
                     "until_waitpoint_id": point.json()["waitpoint_id"], "message": "Check progress."}})
        assert armed.status_code == 201, armed.text
    done(bus, opening)
    due = armed.json()["due_at"]
    supervisor = WakeupSupervisor(bus)
    await supervisor.once(now=due + 1)
    first = bus.take_box("p")
    assert "[periodic 1/2]" in first.items[0].parts[0].text
    assert grant_for(bus, bus.session("p"), turn_id=first.turn_id).send_limits is None
    bus.consumed(first.turn_id, [item.item_id for item in first.items])
    limits = (SendLimit("slack:C1", "c2c", "thread", "notify:"),)
    if narrowed:
        policy.limits = limits
    await supervisor.once(now=due + 182)
    staged = bus.stage_steers(first.turn_id)
    if narrowed:
        assert not staged
        done(bus, first.turn_id)
        second = bus.take_box("p")
        assert "[periodic 2/2]" in second.items[0].parts[0].text
        assert grant_for(bus, bus.session("p"), turn_id=second.turn_id).send_limits == limits
    else:
        (second,) = staged
        assert "[periodic 2/2]" in second.parts[0].text
        assert grant_for(bus, bus.session("p"), turn_id=first.turn_id).send_limits is None


BOOKING_PREFIXES = (
    "gpu-book:", "gpu-book-overrun:", "gpu-book-expiry:", "gpu-book-reclaim:",
    "colab-patrol:", "gpu-book-warn:", "gpu-book-auto-extend:",
)
BOOKING_HEADERS = {"X-Azimuth-Service": "booking-fixture-secret"}
BOOKING_FIELD = "local:colab-booking"


def registered_booking(bus):
    bus.put_session(replace(bus.session("p"), target=Target("local", "colab-booking")))
    rules = [{"field": BOOKING_FIELD, "kind": kind, "key_prefix": prefix}
             for prefix in BOOKING_PREFIXES for kind in ("timer", "event")]
    policy = {"allowed_actions": ["wakeups", "cross_session", "events.publish", "status", "c2c_send"],
              "target_fields": [BOOKING_FIELD, "slack:C2"],
              "send_limits": [{"field": "slack:C2", "mode": "c2c", "address": "thread", "key_prefix": "colab-patrol:"}],
              "wakeup_limits": rules}
    bus.plugin_config = {"services": {"booking-fixture": {
        "credential": BOOKING_HEADERS["X-Azimuth-Service"], "delegate": "automation:booking-fixture",
        "revisioned_wakeups": True, "events": {"booking.changed": {"via": ["wakeup"]}},
    }}, "authority_policy": {"subjects": {"automation:booking-fixture": policy}}}
    return policy, rules


def booking_wakeup(kind, key, token, *, sid="p", revision=1, **extra):
    spec = {"message": f"{kind} {key}"}
    if kind == "timer":
        spec["delay_seconds"] = 300
    else:
        extra["event"] = {"type": "booking.changed", "event_id": token, "subject": "booking", "payload": {}}
    return {"kind": kind, "session_id": sid, "request_key": key, "source_revision": revision,
            "idempotency_token": token, "spec": spec, **extra}


async def test_registered_booking_wakeups_respect_both_kinds_and_actual_fields(bus):
    policy, rules = registered_booking(bus)
    bus.put_session(replace(bus.session("p"), session_id="wrong-field", target=Target("slack", "C2", "p")))
    async with client(bus) as api:
        async def post(kind, key, token, **options):
            return await api.post(TIMERS, headers=BOOKING_HEADERS, json=booking_wakeup(kind, key, token, **options))

        for kind in ("timer", "event"):
            for key, sid in (("other:x", "p"), ("gpu-book:", "p"), (" gpu-book:x", "p"),
                             ("gpu-book:legit", "wrong-field")):
                bad = await post(kind, key, "denied", sid=sid)
                assert bad.status_code == 403 and bad.json()["detail"]["code"] == "wakeup_not_allowed", bad.text
        invalid_cancel = await api.delete(TIMERS + "/other:x", headers=BOOKING_HEADERS,
                                          params={"session_id": "p", "source_revision": 1, "operation_id": "cancel"})
        assert invalid_cancel.status_code == 403, invalid_cancel.text
        assert bus.db.execute("SELECT 1 FROM sessions WHERE session_id='companion:booking-fixture'").fetchone() is None
        assert bus.db.execute("SELECT 1 FROM wakeups").fetchone() is None
        assert bus.db.execute("SELECT 1 FROM events WHERE source='booking-fixture'").fetchone() is None
        assert bus.db.execute("SELECT 1 FROM sqlite_master WHERE name='booking_wakeup_progress'").fetchone() is None

        armed, posted = {}, {}
        for index, prefix in enumerate(BOOKING_PREFIXES):
            armed_response = await post("timer", prefix + "eta", f"eta-{index}")
            assert armed_response.status_code == 201, armed_response.text
            armed[prefix] = armed_response.json()
            event_response = await post("event", prefix + "changed", f"changed-{index}")
            assert event_response.status_code == 201, event_response.text
            posted[prefix] = event_response.json()
        assert (await post("event", "gpu-book:changed", "changed-0")).json()["reused"]
        assert (await post("timer", "gpu-book:eta", "eta-0")).json()["reused"]
        replaced = await post("timer", "gpu-book:eta", "replaced", revision=2,
                              replace_wakeup_id=armed["gpu-book:"]["wakeup_id"])
        assert replaced.status_code == 201, replaced.text
        assert replaced.json()["wakeup_id"] != armed["gpu-book:"]["wakeup_id"]
        armed["gpu-book:"] = replaced.json()

        # The new policy keeps one timer namespace, and permits the other namespace only
        # as an event. Neither an ID lookup nor a revision receipt can bypass that split.
        policy["wakeup_limits"] = [rule for rule in rules if (rule["kind"], rule["key_prefix"]) in {
            ("timer", "gpu-book:"), ("event", "gpu-book-overrun:")}]
        old = armed["gpu-book-overrun:"]
        for params in ({"session_id": "p"}, {"session_id": "p", "wakeup_id": old["wakeup_id"]}):
            result = await api.get(TIMERS, headers=BOOKING_HEADERS, params=params)
            assert result.status_code == 200, result.text
            found = [row["wakeup_id"] for row in result.json()["wakeups"]]
            assert found == ([] if "wakeup_id" in params else [armed["gpu-book:"]["wakeup_id"]])
        for bad in (await post("timer", "gpu-book-overrun:eta", "eta-1"),
                    await post("event", "gpu-book:changed", "changed-0"),
                    await api.delete(TIMERS + "/gpu-book-overrun:eta", headers=BOOKING_HEADERS,
                                     params={"session_id": "p", "source_revision": 2, "operation_id": "cancel"})):
            assert bad.status_code == 403, bad.text
        bad_replace = await post("event", "gpu-book-overrun:eta", "would-replace", revision=2)
        assert bad_replace.status_code == 404, bad_replace.text
        wrong_kind_replay = await post("timer", "gpu-book:changed", "changed-0")
        assert wrong_kind_replay.status_code == 409, wrong_kind_replay.text
        assert bus.db.execute("SELECT state FROM wakeups WHERE wakeup_id=?", (old["wakeup_id"],)).fetchone()[0] == "armed"
        assert bus.db.execute("SELECT count(*) FROM booking_wakeup_progress").fetchone()[0] == 14
        assert bus.db.execute("SELECT count(*) FROM events WHERE source='booking-fixture'").fetchone()[0] == 7

        keep = armed["gpu-book:"]
        cancelled = await api.delete(TIMERS + "/gpu-book:eta", headers=BOOKING_HEADERS,
                                     params={"session_id": "p", "source_revision": 3, "operation_id": "legal-cancel"})
        assert cancelled.status_code == 200 and cancelled.json()["state"] == "cancelled", cancelled.text
        assert bus.db.execute("SELECT state FROM wakeups WHERE wakeup_id=?", (keep["wakeup_id"],)).fetchone()[0] == "cancelled"

    # Policy changed after all seven events were published. Keep the immutable fact,
    # but only the still-authorized queued event may start a worker.
    box = bus.take_box("p")
    assert [item.item_id for item in box.items] == [posted["gpu-book-overrun:"]["item_id"]]
    bus.consumed(box.turn_id, [item.item_id for item in box.items])
    done(bus, box.turn_id)
    assert bus.take_box("p") is None
    discarded = bus.db.execute("SELECT disposition,parts FROM inbox WHERE item_id=?",
                               (posted["gpu-book:"]["item_id"],)).fetchone()
    assert tuple(discarded) == ("event_authority_changed", "[]")
    assert bus.db.execute("SELECT count(*) FROM events WHERE source='booking-fixture'").fetchone()[0] == 7


async def test_timer_wakeup_shape_is_frozen_at_creation_and_rechecked_at_due_and_handoff(bus):
    policy, _ = registered_booking(bus)
    async with client(bus) as api:
        created = {}
        for name in ("kept", "due-revoked", "queue-revoked"):
            response = await api.post(TIMERS, headers=BOOKING_HEADERS,
                json=booking_wakeup("timer", "gpu-book:" + name, name))
            assert response.status_code == 201, response.text
            created[name] = response.json()
        armed = created["kept"]
        queued = created["queue-revoked"]
        revoked = created["due-revoked"]
        policy["wakeup_limits"] = [
            {"field": BOOKING_FIELD, "kind": "timer", "key_prefix": "gpu-book:ke"},
            {"field": BOOKING_FIELD, "kind": "timer", "key_prefix": "gpu-book:queue-"},
        ]
        await WakeupSupervisor(bus).once(now=max(row["due_at"] for row in created.values()) + 1)
        invalid = bus.db.execute("SELECT state,runtime_state FROM wakeups WHERE wakeup_id=?",
                                 (revoked["wakeup_id"],)).fetchone()
        assert invalid["state"] == "cancelled"
        assert json.loads(invalid["runtime_state"])["cancel_reason"] == "wakeup_authority_changed"
        assert not bus.db.execute("SELECT 1 FROM inbox WHERE source_key=?",
                                  ("wakeup:timer:" + revoked["wakeup_id"],)).fetchone()
        policy["wakeup_limits"] = [policy["wakeup_limits"][0]]
        box = bus.take_box("p")
        assert [item.source_context["wakeup_id"] for item in box.items] == [armed["wakeup_id"]]
        bus.consumed(box.turn_id, [item.item_id for item in box.items])
        done(bus, box.turn_id)
        assert bus.take_box("p") is None
        invalid = bus.db.execute("SELECT disposition,parts FROM inbox WHERE source_key=?",
                                 ("wakeup:timer:" + queued["wakeup_id"],)).fetchone()
        assert tuple(invalid) == ("event_authority_changed", "[]")

        # A fresh activation under a relaxed policy cannot exceed its signed rule.
        saved = await api.post(TIMERS, headers=BOOKING_HEADERS,
            json=booking_wakeup("timer", "gpu-book:keep-before-promotion", "frozen"))
        assert saved.status_code == 201, saved.text
        policy["wakeup_limits"] = None
        await WakeupSupervisor(bus).once(now=saved.json()["due_at"] + 1)
        promoted = bus.take_box("p")
        grant = grant_for(bus, bus.session("p"), turn_id=promoted.turn_id)
        assert grant.allows_wakeup(BOOKING_FIELD, "timer", "gpu-book:keep-another")
        assert not grant.allows_wakeup(BOOKING_FIELD, "timer", "gpu-book:elsewhere")
        assert not grant.allows_wakeup(BOOKING_FIELD, "event", "gpu-book:keep-another")


async def test_periodic_child_run_is_private_to_its_creator_in_a_shared_thread(
        slack_task_host, wire, tmp_path):
    channels = {
        "C1": {"workspace": str(tmp_path), "access": "semi_public",
               "exposure": {"allowed_c2c_fields": ["slack:CWORK"]}},
        "CWORK": {"workspace": str(tmp_path), "access": "private"},
    }
    async with slack_task_host(wire[0], channels=channels) as host:
        store = host.store
        parent = await host.receive("C1", "18.000001", "Start a child run.")

        def consume(sid):
            box = store.take_box(sid)
            store.consumed(box.turn_id, [item.item_id for item in box.items])
            return box

        creator = consume(parent.session_id)
        async with host.client(parent, creator.turn_id) as api:
            sent = await api.post("/v1/send", json={
                "request_key": "launch", "mode": "c2c", "completion": "events",
                "destination": "new_thread", "target": {"platform": "slack", "channel": "CWORK"},
                "parts": [{"kind": "text", "text": "Collect the results."}],
            })
            assert sent.status_code == 202, sent.text
            while await host.delivery.once():
                pass
            result = (await api.get("/v1/status/" + sent.json()["delivery_id"])).json()
            assert result["state"] == "delivered" and result["run_id"]
        child = consume(result["child_session_id"])
        done(store, creator.turn_id)

        def periodic(run):
            return {"kind": "timer", "request_key": "follow-up",
                    "spec": {"delay_seconds": 180, "interval_seconds": 180, "max_fires": 2,
                             "until_run_id": run, "message": "Check the results."}}

        await host.receive_native("C1", "18.000002", "Another speaker.", actor="U2", thread="18.000001")
        member = consume(parent.session_id)
        async with host.client(parent, member.turn_id) as api:
            refused = await api.post("/v1/wakeups", json=periodic(result["run_id"]))
            missing = await api.post("/v1/wakeups", json=periodic("0" * 32))
            assert refused.status_code == missing.status_code == 422, refused.text
            assert refused.json() == missing.json() and "bound_target_unavailable" in refused.text
            assert not store.db.execute("SELECT 1 FROM wakeups").fetchone()
        done(store, member.turn_id)

        await host.receive_native("C1", "18.000003", "Follow up.", actor="U1", thread="18.000001")
        again = consume(parent.session_id)
        async with host.client(parent, again.turn_id) as api:
            armed = await api.post("/v1/wakeups", json=periodic(result["run_id"]))
            assert armed.status_code == 201, armed.text
            timer = armed.json()
        done(store, again.turn_id)
        clock = WakeupSupervisor(store)
        assert await clock.once(now=timer["due_at"] + 1) == 1
        tick = consume(parent.session_id)
        assert tick.items[0].parts[0].text.splitlines()[-1] == "Check the results."
        done(store, tick.turn_id)
        done(store, child.turn_id)
        while await host.delivery.once():
            pass
        store.settle_due_events()
        assert await clock.once(now=timer["due_at"] + 200) == 1
        row = store.db.execute("SELECT state,runtime_state FROM wakeups WHERE wakeup_id=?",
                               (timer["wakeup_id"],)).fetchone()
        assert row["state"] == "cancelled"
        assert json.loads(row["runtime_state"])["cancel_reason"] == "bound_event_finished"
        assert store.db.execute("SELECT COUNT(*) FROM inbox WHERE json_extract(source_context,'$.wakeup_id')=?",
                                (timer["wakeup_id"],)).fetchone()[0] == 1


async def test_shared_barrier_ignores_other_runs_and_rechecks_child_authority_at_handoff(
        slack_task_host, wire, tmp_path):
    """Use real dispatches, a frozen subscription, and the automatic Inbox boundary."""
    from azimuthd.core.custody.outbox import Egress
    from azimuthd.core.edge.ports.contracts import Part, TurnResult

    router, lab = tmp_path / "router", tmp_path / "lab"
    for path in (router, lab):
        path.mkdir()
    channels = {
        "C1": {"workspace": str(router), "access": "semi_public", "sandbox": "workspace-write",
               "exposure": {"allowed_c2c_fields": ["slack:CWORK"]}},
        "CWORK": {"workspace": str(lab), "access": "private"},
    }
    async with slack_task_host(wire[0], channels=channels) as host:
        store = host.store
        parent = await host.receive("C1", "18.000001", "Join the authorized child run.")
        opening = store.take_box(parent.session_id)
        store.consumed(opening.turn_id, [item.item_id for item in opening.items])
        async with host.client(parent, opening.turn_id) as api:
            async def dispatch(key):
                response = await api.post("/v1/send", json={
                    "request_key": key, "mode": "c2c", "completion": "events", "destination": "new_thread",
                    "target": {"platform": "slack", "channel": "CWORK"},
                    "parts": [{"kind": "text", "text": key}],
                })
                assert response.status_code == 202, response.text
                while await host.delivery.once():
                    pass
                row = (await api.get("/v1/status/" + response.json()["delivery_id"])).json()
                assert row["state"] == "delivered" and row["run_id"], row
                return row

            expected = await dispatch("expected child")
            other = await dispatch("unrelated child")
            assert expected["run_id"] != other["run_id"]
            selector = {"types": ["session.settled", "session.failed"], "source": "cortex",
                        "subject": expected["child_session_id"], "run_id": expected["run_id"]}
            wrong = await api.post("/v1/subscriptions", json={
                "wait_key": "wrong run", "members": [{**selector, "run_id": other["run_id"]}]})
            assert wrong.status_code == 404, wrong.text
            supplied = await api.post("/v1/subscriptions", json={
                "wait_key": "caller claim", "members": [selector], "claim_task_id": "untrusted"})
            assert supplied.status_code == 422, supplied.text
            accepted = await api.post("/v1/subscriptions", json={
                "wait_key": "expected run", "combinator": "all", "members": [selector]})
            assert accepted.status_code == 201, accepted.text
        sub_id = accepted.json()["id"]
        frozen = store.db.execute("""SELECT s.claim_task_id, a.task_id AS frozen_task
            FROM event_subscriptions s JOIN subscription_task_authority a ON a.subscription_id=s.id
            WHERE s.id=?""", (sub_id,)).fetchone()
        dispatched = json.loads(store.delivery(expected["delivery_id"])["request"])["task_authority_id"]
        assert frozen["claim_task_id"] == dispatched != frozen["frozen_task"]
        Egress(store).finish(opening.turn_id, TurnResult(disposition="no_reply"))

        async def complete(row):
            sid = row["child_session_id"]
            box = store.take_box(sid)
            assert store.active_turn(sid)["run_id"] == row["run_id"]
            store.consumed(box.turn_id, [item.item_id for item in box.items])
            Egress(store).finish(box.turn_id, TurnResult((Part("text", text="child-only evidence"),)))
            while await host.delivery.once():
                pass
            store.settle_due_events()

        def subscription_state():
            return tuple(store.db.execute("SELECT state,remaining_count FROM event_subscriptions WHERE id=?",
                                          (sub_id,)).fetchone())

        await complete(other)
        assert subscription_state() == ("active", 1)
        assert store.take_box(parent.session_id) is None
        await complete(expected)
        assert subscription_state() == ("completed", 0)
        queued, = store.db.execute("""SELECT item_id,parts FROM inbox WHERE state='queued'
            AND session_id=? AND json_extract(source_context,'$.event_subscription')=?""",
                                   (parent.session_id, sub_id)).fetchall()
        outcome = json.loads(json.loads(queued["parts"])[0]["text"])
        assert outcome == {"mode": "all", "pending": [], "settled": [
            {"key": "0", "type": "session.settled", "payload": {"run_id": expected["run_id"]}, "projected": True}
        ]}

        child = store.session(expected["child_session_id"])
        store.put_session(replace(child, config={**child.config, "access": "public"}))
        assert store.take_box(parent.session_id) is None
        ended = store.db.execute("SELECT state,disposition,parts FROM inbox WHERE item_id=?",
                                 (queued["item_id"],)).fetchone()
        assert tuple(ended) == ("interrupted", "event_authority_changed", "[]")
