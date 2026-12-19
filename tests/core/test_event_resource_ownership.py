"""Native turn -> task API -> resource state -> automatic turn."""
from dataclasses import replace
import json

import httpx
import pytest

from event_support import bus, done
from azimuthd.core.authority.task_authority import grant_for
from azimuthd.core.custody.outbox import Delivery
from azimuthd.core.custody.outbox.lead_handoff import commit
from azimuthd.core.edge.ports.contracts import Part
from azimuthd.core.events.bus.routing import publish
from azimuthd.core.events.scheduling.wakeups import WakeupSupervisor
from azimuthd.core.host.composition.message_app import create_app
from azimuthd.core.storage import task_authority as ledger

V1 = "/cortex/v1/"
SUBS, TIMERS, POINTS = (V1 + name for name in ("subscriptions", "wakeups", "waitpoints"))


def native(store, actor, key, sid="p"):
    store.plugin_config = {**getattr(store, "plugin_config", {}), "slack_owner_user_id": "U1"}
    role = "owner" if actor == "U1" else "collaborator"
    item = store.ingest(sid, key, (Part("text", text=key),), actor=actor,
                        source_context={"actor_role": role})
    box = store.take_box(sid)
    store.consumed(box.turn_id, [item])
    task = ledger.turn(store.db, sid, box.turn_id)
    assert task.origin_actor == f"slack:{actor}"
    return box.turn_id, {"X-Azimuth-Task": store.issue_lease(sid, box.turn_id)}


def client(store):
    app = create_app(store, Delivery(store, {}), run_delivery=False, service_config=store.plugin_config)
    return httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://isolated")


def tier(store, value):
    for sid in ("p", "other", "new"):
        cfg = store.session(sid).config
        store.put_session(replace(store.session(sid), config={**cfg, "access": value}))


@pytest.mark.parametrize("first,second", [("U1", "U2"), ("U2", "U3")])
async def test_resources_follow_creator_not_session_or_channel(bus, first, second):
    tier(bus, "semi_public")
    t1, a = native(bus, first, "create")
    timer = dict(kind="timer", request_key="keep", idempotency_token="once",
                 spec=dict(delay_seconds=300, message="captured body"))
    selector = dict(type="reaction.added", subject="captured selector")
    async with client(bus) as api:
        armed = await api.post(TIMERS, headers=a, json=timer)
        assert armed.status_code == 201, armed.text
        wid = armed.json()["wakeup_id"]
        created = await api.post(SUBS, headers=a, json=selector)
        assert created.status_code == 201, created.text
        sub = created.json()["id"]
        creator_ref = ledger.subscription(bus.db, sub)
        timer_ref = ledger.wakeup(bus.db, wid)
        done(bus, t1)
        t2, b = native(bus, second, "other-human")
        assert not grant_for(bus, bus.session("p"), turn_id=t2).manages("slack:C1")
        for params in ({}, {"wakeup_id": wid}):
            assert (await api.get(TIMERS, headers=b, params=params)).json()["wakeups"] == []
        assert (await api.delete(TIMERS + "/" + wid, headers=b)).status_code == 404
        assert (await api.delete(TIMERS + "/keep", headers=b)).status_code == 404
        second_timer = {**timer, "spec": {**timer["spec"], "message": "second speaker body"}}
        admitted = await api.post(TIMERS, headers=b, json=second_timer)
        assert admitted.status_code == 201, admitted.text
        own_id = admitted.json()["wakeup_id"]
        second_ref = ledger.wakeup(bus.db, own_id)
        assert own_id != wid and not admitted.json()["reused"]
        retried = await api.post(TIMERS, headers=b, json=second_timer)
        assert retried.json()["reused"] and retried.json()["wakeup_id"] == own_id
        assert [row["wakeup_id"] for row in (await api.get(TIMERS, headers=b)).json()["wakeups"]] == [own_id]
        changed = await api.post(TIMERS, headers=b, json={**second_timer, "idempotency_token": "new"})
        assert changed.status_code == 201 and changed.json()["wakeup_id"] != own_id
        own_id = changed.json()["wakeup_id"]
        assert ledger.wakeup(bus.db, own_id) == second_ref
        assert (await api.get(SUBS, headers=b)).json()["subscriptions"] == []
        assert (await api.get(SUBS + "/" + sub, headers=b)).status_code == 404
        assert (await api.put(SUBS + "/" + sub, headers=b, json=selector)).status_code == 404
        assert (await api.delete(SUBS + "/" + sub, headers=b)).status_code == 404
        _, b_other = native(bus, second, "same-channel-different-thread", sid="other")
        assert (await api.get(SUBS, headers=b_other)).json()["subscriptions"] == []
        assert (await api.delete(SUBS + "/" + sub, headers=b_other)).status_code == 404
        assert bus.db.execute("SELECT state FROM wakeups WHERE wakeup_id=?", (wid,)).fetchone()[0] == "armed"
        assert bus.db.execute("SELECT revision,state FROM event_subscriptions WHERE id=?", (sub,)).fetchone()[:] == (1, "active")
        done(bus, t2)

        if first != "U1":
            owner_turn, owner = native(bus, "U1", "manage-without-resigning")
            updated = await api.put(SUBS + "/" + sub, headers=owner, json={**selector, "subject": "owner edit"})
            assert updated.status_code == 200, updated.text
            assert ledger.subscription(bus.db, sub) == creator_ref
            owner_timer = {**timer, "spec": {**timer["spec"], "message": "owner body"}}
            added = await api.post(TIMERS, headers=owner, json=owner_timer)
            assert added.status_code == 201 and added.json()["wakeup_id"] not in {wid, own_id}
            owner_id = added.json()["wakeup_id"]
            own_cancel = await api.delete(TIMERS + "/keep", headers=owner)
            assert own_cancel.status_code == 200 and own_cancel.json()["wakeup_id"] == owner_id
            edit = {**timer, "replace_wakeup_id": wid, "idempotency_token": "owner-edit"}
            replaced = await api.post(TIMERS, headers=owner, json=edit)
            assert replaced.status_code == 201, replaced.text
            wid = replaced.json()["wakeup_id"]
            assert ledger.wakeup(bus.db, wid) == timer_ref
            retry = await api.post(TIMERS, headers=owner, json=edit)
            assert retry.json()["reused"] and retry.json()["wakeup_id"] == wid
            assert (await api.delete(TIMERS + "/keep", headers=owner)).json()["wakeup_id"] == owner_id
            done(bus, owner_turn)

        t3, a_again = native(bus, first, "new-task")
        assert ledger.turn(bus.db, "p", t3).task_id != ledger.turn(bus.db, "p", t1).task_id
        assert (await api.get(SUBS + "/" + sub, headers=a_again)).status_code == 200
        assert (await api.delete(SUBS + "/" + sub, headers=a_again)).status_code == 200
        watches = (await api.get(TIMERS, headers=a_again, params={"wakeup_id": wid})).json()["wakeups"]
        assert [w["spec"]["message"] for w in watches] == ["captured body"]
        if first != "U1":
            assert (await api.get(TIMERS, headers=a_again, params={"wakeup_id": own_id})).json()["wakeups"] == []
            assert (await api.delete(TIMERS + "/" + own_id, headers=a_again)).status_code == 404
        done(bus, t3)

    assert await WakeupSupervisor(bus).once(now=watches[0]["due_at"] + 5) == 2
    observed = {}
    for _ in range(2):
        turn = bus.take_box("p")
        assert len(turn.items) == 1
        observed[turn.items[0].source_context["wakeup_id"]] = (
            ledger.turn(bus.db, "p", turn.turn_id).task_id, turn.items[0].parts[0].text.splitlines()[-1])
        bus.consumed(turn.turn_id, [item.item_id for item in turn.items])
        done(bus, turn.turn_id)
    assert observed == {wid: (timer_ref, "captured body"), own_id: (second_ref, "second speaker body")}


@pytest.mark.parametrize("kind", ["decision", "job"])
async def test_owner_waitpoint_authentication_and_actual_semipublic_wake(bus, kind):
    tier(bus, "semi_public")
    opening, owner = native(bus, "U1", "open")
    task = ledger.turn(bus.db, "p", opening)
    opening_grant = grant_for(bus, bus.session("p"), turn_id=opening)
    bus.plugin_config["services"] = {
        name: {"credential": name, "events": {f"{kind}.{'resolved' if kind == 'decision' else 'completed'}": {}}}
        for name in ("approved", "other-service")
    }
    async with client(bus) as api:
        created = await api.post(POINTS, headers=owner, json=dict(kind=kind, subject="answer", allowed_publisher="approved"))
        assert created.status_code == 200, created.text
        point = created.json()["waitpoint_id"]
        source = "waitpoint:" + point
        typ = "decision.resolved" if kind == "decision" else "job.completed"
        if kind == "job":
            watched = await api.post(SUBS, headers=owner, json=dict(type=typ, waitpoint_id=point))
            assert watched.status_code == 201, watched.text
        done(bus, opening)
        other, member = native(bus, "U2", "changed-speaker")
        assert (await api.post(POINTS, headers=member, json=dict(kind=kind, subject="answer"))).status_code == 403
        _, other_thread = native(bus, "U1", "other-thread", sid="other")
        # Knowing a point identifier and matching subject is not authority to
        # receive its callback in another thread, even for the same Owner.
        assert (await api.post(SUBS, headers=other_thread, json=dict(type=typ, waitpoint_id=point))).status_code == 201
        callback = dict(event_id="done", type=typ, subject="answer", payload={"answer": "callback-body"})
        bad = await api.post(POINTS + f"/{point}/resolve", headers={"X-Callback-Token": "invalid"}, json=callback)
        assert bad.status_code == 404
        bad = await api.post(POINTS + f"/{point}/resolve",
                             headers={"X-Callback-Token": created.json()["callback_token"]},
                             json={**callback, "subject": "different"})
        assert bad.status_code == 404
        emission = {**callback, "waitpoint_id": point}
        assert (await api.post(V1 + "events", headers={"X-Azimuth-Service": "other-service"},
                               json=emission)).status_code == 404
        good = await api.post(V1 + "events", headers={"X-Azimuth-Service": "approved"}, json=emission)
        assert good.status_code == 200, good.text
        assert not bus.db.execute("SELECT 1 FROM inbox WHERE session_id='other' AND actor='cortex:event'").fetchone()
        args = {"source": source, "event_id": "done"}
        for wrong in (member, other_thread):
            assert (await api.get(V1 + "events/read_ref", headers=wrong, params=args)).status_code == 404
        assert not bus.stage_steers(other)
        done(bus, other)
        resumed = bus.take_box("p")
        assert ledger.turn(bus.db, "p", resumed.turn_id).origin_actor == task.origin_actor
        assert grant_for(bus, bus.session("p"), turn_id=resumed.turn_id) == opening_grant
        assert json.loads(resumed.items[0].parts[0].text)["payload"] == callback["payload"]


async def test_handoff_keeps_creation_refs_and_resolves_original_callback(bus):
    tier(bus, "semi_public")
    member_turn, member = native(bus, "U2", "member-schedule")
    async with client(bus) as api:
        timer = (await api.post(TIMERS, headers=member, json=dict(kind="timer", request_key="member",
                 spec=dict(delay_seconds=300, message="member timer")))).json()
        sub = (await api.post(SUBS, headers=member, json=dict(type="reaction.added", subject="member sub"))).json()
        cref = ledger.subscription(bus.db, sub["id"])
        assert cref and ledger.get(bus.db, cref).origin_actor == "slack:U2"
        done(bus, member_turn)
        owner_turn, owner = native(bus, "U1", "creator-of-decision")
        point = (await api.post(POINTS, headers=owner, json=dict(kind="decision", subject="bound"))).json()
        original = ledger.turn(bus.db, "p", owner_turn)
        done(bus, owner_turn)
        with bus.tx():
            commit(bus, "p", "new", bus.session("new").target, "test-handoff")
        new_member_turn, new_member = native(bus, "U2", "member-successor", sid="new")
        assert (await api.get(SUBS + "/" + sub["id"], headers=new_member)).status_code == 200
        assert ledger.subscription(bus.db, sub["id"]) == cref
        retry = await api.post(TIMERS, headers=new_member, json=dict(kind="timer", request_key="member",
                               replace=False, spec=dict(delay_seconds=300, message="member timer")))
        assert retry.json()["reused"] and retry.json()["wakeup_id"] == timer["wakeup_id"]
        cancelled = await api.delete(TIMERS + "/member", headers=new_member)
        assert cancelled.status_code == 200 and cancelled.json()["wakeup_id"] == timer["wakeup_id"]
        settled = await api.post(POINTS + "/" + point["waitpoint_id"] + "/resolve",
                                 headers={"X-Callback-Token": point["callback_token"]},
                                 json=dict(event_id="ok", type="decision.resolved", subject="bound", payload={"ok": True}))
        assert settled.status_code == 200, settled.text
        assert bus.db.execute("SELECT count(*) FROM inbox WHERE session_id='new' AND actor='cortex:event'").fetchone()[0] == 1
        assert ledger.get(bus.db, original.task_id) == replace(original, writer_session_id="new")
        done(bus, new_member_turn)
        resumed = bus.take_box("new")
        from azimuthd.core.events.bus.points import point_task_ref
        bound = bus.db.execute("SELECT * FROM event_waitpoints WHERE waitpoint_id=?",
                               (point["waitpoint_id"],)).fetchone()
        resumed_task = ledger.turn(bus.db, "new", resumed.turn_id)
        assert resumed_task.task_id == point_task_ref(bound)
        assert resumed_task.origin_actor == original.origin_actor
        assert json.loads(resumed.items[0].parts[0].text)["payload"] == {"ok": True}


async def test_v23_timer_upgrade_preserves_creator_and_key_retry(tmp_path):
    import time
    from contextlib import closing
    from azimuthd.core.authority.model import TaskAuthority
    from azimuthd.core.edge.ports.contracts import Session, Target
    from azimuthd.core.events.ownership import capture
    from azimuthd.core.host.composition.ledger import Store

    class OldStore(Store):
        schema_version = 23

    db = tmp_path / "v23.sqlite3"
    with closing(OldStore(db)) as old:
        old.put_session(Session("p", Target("slack", "C1", "p"), str(tmp_path),
                                config={"access": "semi_public", "owner_user_id": "U1"}))
        due = time.time() + 300
        with old.tx():
            old.db.execute("""INSERT INTO wakeups(wakeup_id,session_id,request_key,kind,state,spec,runtime_state,
                due_at,created_at,updated_at) VALUES('legacy','p','same','timer','armed',?,?,?,1,1)""",
                (json.dumps({"delay_seconds": 300, "message": "old"}),
                 json.dumps({"idempotency_token": "same-op"}), due))
            signer = ledger.create(old.db, TaskAuthority("original-task", "slack:U2", "slack:C1", "p",
                                                        source_message_refs=("legacy-signer",)))
            creator = capture(old, signer.task_id)
            ledger.bind_wakeup(old.db, "legacy", creator)

    with closing(Store(db)) as store:
        assert not store.db.execute("PRAGMA foreign_key_check").fetchall()
        assert ledger.wakeup(store.db, "legacy") == creator
        turn, headers = native(store, "U3", "independent-after-upgrade")
        timer = dict(kind="timer", request_key="same", idempotency_token="same-op",
                     spec=dict(delay_seconds=300, message="another creator"))
        async with client(store) as api:
            new = await api.post(TIMERS, headers=headers, json=timer)
            assert new.status_code == 201 and new.json()["wakeup_id"] != "legacy"
            done(store, turn)
            turn, headers = native(store, "U2", "retry-after-upgrade")
            replay = await api.post(TIMERS, headers=headers, json=timer)
            assert replay.status_code == 201 and replay.json()["reused"]
            assert replay.json()["wakeup_id"] == "legacy" and replay.json()["due_at"] == due
            assert [row["wakeup_id"] for row in (await api.get(TIMERS, headers=headers)).json()["wakeups"]] == ["legacy"]
            done(store, turn)

    with closing(Store(db)) as reopened:
        assert reopened._has_schema_version(24)
        assert reopened._has_schema_version(25)
        assert ledger.wakeup(reopened.db, "legacy") == creator
        assert not reopened.db.execute("PRAGMA foreign_key_check").fetchall()


def test_managed_job_consumer_uses_its_own_key_lane(bus, monkeypatch):
    from types import SimpleNamespace
    from azimuthd.core.events.scheduling import managed_jobs
    from azimuthd.core.events.scheduling.wakeups import arm_wakeup
    from azimuthd.core.policy.routes.live_policy import OriginLease
    from azimuthd.core.storage.turn_grants import sign

    scheduled, source = bus.session("p"), bus.session("c")
    bus.put_session(replace(scheduled, config={**scheduled.config, "managed_origin": "scheduled",
                                               "managed_capabilities": {}}))
    binding = managed_jobs.JobBinding("p", scheduled.target)
    monkeypatch.setattr(managed_jobs, "activate", lambda platform: SimpleNamespace(job_binding=lambda *_: binding))
    operations = managed_jobs.job_operations(bus, source)
    identity = OriginLease("owner", "slack", "C1", "U1", ("job.create", "job.list", "job.cancel"))
    job_turn, _ = native(bus, "U1", "managed-timer", sid="c")
    with bus.tx():
        original = grant_for(bus, source, turn_id=job_turn)
        field_actions = dict(original.field_actions)
        field_actions["slack:C1"] = field_actions.get("slack:C1", original.allowed_actions) | set(identity.capabilities)
        signed = replace(original, allowed_actions=original.allowed_actions | set(identity.capabilities),
                         field_actions=field_actions)
        sign(bus, "c", job_turn, ledger.turn(bus.db, "c", job_turn), signed)
    ctx = SimpleNamespace(identity=identity, turn_id=job_turn)
    turn, _ = native(bus, "U1", "normal-timer")
    request_key = 'managed-job:["c","U1","key"]'
    plain = arm_wakeup(bus, "p", request_key=request_key, kind="timer",
                       spec={"message": "ordinary timer", "delay_seconds": 60},
                       task_authority_id=ledger.turn(bus.db, "p", turn).task_id, authorize_existing=lambda row: True)
    payload = {"message": "managed job", "key": "key", "delay_seconds": 60}
    with bus.tx():
        job = operations["job.create"].handler(ctx, payload)
        assert job["wakeup_id"] != plain["wakeup_id"]
        assert operations["job.create"].handler(ctx, payload) == job
        with pytest.raises(ValueError, match="request_key_conflict"):
            operations["job.create"].handler(ctx, {**payload, "message": "different job"})
        assert operations["job.list"].handler(ctx, {}) == {"jobs": [job]}
        assert operations["job.cancel"].handler(ctx, {"wakeup_id": job["wakeup_id"]})["state"] == "cancelled"
    assert bus.db.execute("SELECT state FROM wakeups WHERE wakeup_id=?", (plain["wakeup_id"],)).fetchone()[0] == "armed"


@pytest.mark.parametrize("legacy_input", [False, True])
async def test_queued_event_revokes_only_its_own_subscription_revision(bus, legacy_input):
    tier(bus, "semi_public")
    manager, owner = native(bus, "U1", "watch-before-update")
    typ = "reaction.added"

    def emit(key, subject=None):
        subject = subject or key
        event = publish(bus, source="native", event_id=key, type=typ, subject=subject,
                        payload={}, public_payload={"subject": subject}, scope=bus.session("p").target)
        return event["matches"][0]["item_id"]

    async with client(bus) as api:
        created = await api.post(SUBS, headers=owner, json={"type": typ, "subject": "old"})
        assert created.status_code == 201, created.text
        sub = SUBS + "/" + created.json()["id"]
        old_item = emit("old")
        if legacy_input:
            bus.db.execute("""UPDATE inbox SET source_context=json_remove(source_context,'$.event_revision')
                WHERE item_id=?""", (old_item,))
        updated = await api.put(sub, headers=owner, json={"type": typ, "subject": "new"})
        assert updated.status_code == 200 and updated.json()["revision"] == 2, updated.text
        done(bus, manager)

        assert bus.take_box("p") is None
        assert bus.db.execute("SELECT disposition FROM inbox WHERE item_id=?", (old_item,)).fetchone()[0] == (
            "event_authority_changed")
        assert bus.db.execute("SELECT state FROM event_matches WHERE item_id=?", (old_item,)).fetchone()[0] == (
            "authority_changed")
        assert bus.db.execute("SELECT revision,state FROM event_subscriptions WHERE id=?", (created.json()["id"],)
                              ).fetchone()[:] == (2, "active")

        new_item = emit("new")
        delivered = bus.take_box("p")
        assert [item.item_id for item in delivered.items] == [new_item]
        assert json.loads(delivered.items[0].parts[0].text)["payload"] == {"subject": "new"}
        bus.consumed(delivered.turn_id, [item.item_id for item in delivered.items])
        done(bus, delivered.turn_id)

        # A real route change invalidates the current guard, not the revision.
        current_item = emit("new-current", "new")
        old_session = bus.session("p")
        bus.put_session(replace(old_session, target=replace(old_session.target, channel="changed")))
        assert bus.take_box("p") is None
        assert bus.db.execute("SELECT state FROM event_matches WHERE item_id=?", (current_item,)).fetchone()[0] == (
            "authority_changed")
        assert bus.db.execute("SELECT revision,state FROM event_subscriptions WHERE id=?", (created.json()["id"],)
                              ).fetchone()[:] == (2, "paused")


async def test_mutex_excludes_other_creators_in_same_channel(bus):
    tier(bus, "semi_public")
    owner_turn, owner = native(bus, "U1", "owner-watch")
    async with client(bus) as api:
        def watch(subject):
            return dict(type="reaction.added", subject=subject, mutex="routine")
        o = (await api.post(SUBS, headers=owner, json=watch("owner"))).json()["id"]
        done(bus, owner_turn)
        _, member = native(bus, "U2", "member-watch")
        a = (await api.post(SUBS, headers=member, json=watch("first"))).json()["id"]
        b = (await api.post(SUBS, headers=member, json=watch("second"))).json()["id"]
        result = publish(bus, source="native", event_id="addition", type="reaction.added",
                         subject="first", payload={}, public_payload={"subject": "first"},
                         scope=bus.session("p").target)
        assert [match["subscription"] for match in result["matches"]] == [a]
        rows = dict(bus.db.execute("SELECT id,state FROM event_subscriptions"))
        assert (rows[o], rows[a], rows[b]) == ("active", "active", "cancelled")
