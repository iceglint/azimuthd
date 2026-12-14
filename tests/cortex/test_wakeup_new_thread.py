"""Verify timer admission, frozen authority and actual new-thread Inbox routing."""
from dataclasses import replace
from datetime import datetime, timezone
import json

import httpx
import pytest

from cortex import cli
from cortex.api import create_app
from cortex.contracts import Part, Session, Target
from cortex.egress import Delivery, Egress
from cortex.lead_handoff import commit
from cortex.store import Store
from cortex.wakeups import PROVENANCE_HEADER, WakeupSupervisor, parse_timer_at, parse_timer_delay


URI = "/cortex/v1/wakeups"


class Wire:
    def __init__(self):
        self.sent = {}

    def conversation_target(self, target, receipt):
        return replace(target, thread=receipt["message_id"])

    async def send(self, target, part, key, receipt, checkpoint):
        assert key not in self.sent
        self.sent[key] = (target, part)
        return {"message_id": "200.000001", "confirmed": True}

    async def inspect(self, target, part, key, receipt):
        return {"message_id": "200.000001", "confirmed": True} if key in self.sent else None


def seed(store, sid, *, kind="user", role="owner"):
    actor = "owner" if role == "owner" else "other"
    ctx = {"actor_role": role} if kind == "user" else {"c2c_provenance": role}
    store.ingest(sid, "request", (Part("text", text="Schedule a follow-up"),),
                 kind=kind, actor=actor, source_context=ctx)
    box = store.take_box(sid)
    return store.issue_lease(sid, box.turn_id), box.turn_id


def setup(tmp_path, *, platform="slack", source_config=None, base_config=None, role="owner", kind="user", authorize=None):
    store = Store(tmp_path / "core.db")
    opts = {"owner_user_id": "owner", "qq_owner_user_id": "owner"}
    source = Session("origin", Target(platform, "room", "100.000001"), str(tmp_path),
                     config={**opts, **(source_config or {})})
    base = replace(source, session_id="base", target=Target(platform, "room"), config={**opts, **(base_config or {})})
    store.put_session(source)
    store.put_session(base)
    token, tid = seed(store, source.session_id, role=role, kind=kind)
    wire = Wire()
    delivery = Delivery(store, {"slack": wire, "qq": Wire(), "cli": Wire()})
    app = create_app(store, delivery, run_delivery=False, authorize=authorize)
    client = httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://test",
                               headers={"X-Cortex-Task": token})
    return store, delivery, client, tid, wire


def timer(key="follow-up", **spec):
    return {"request_key": key, "idempotency_token": f"once:{key}", "kind": "timer",
            "spec": {"delay_seconds": "1h30m", "destination": "new_thread", "message": "Verify only this run.",
                     **spec}}


@pytest.mark.parametrize(("raw", "seconds"), [
    ("30m", 1800), ("24h", 86400), ("48h", 172800), ("2d", 172800),
    ("1h30m", 5400), ("300", 300), ("1.5", 1.5),
])
def test_duration(raw, seconds):
    assert parse_timer_delay(raw) == seconds


@pytest.mark.parametrize("raw", ["10j", "", "0", "-1", "nan", "inf", "12m junk", True])
def test_invalid_duration(raw):
    with pytest.raises(ValueError):
        parse_timer_delay(raw)


def test_at_parsing_and_cli(monkeypatch):
    import urllib.request

    utc = datetime(2037, 1, 1, 12, tzinfo=timezone.utc).timestamp()
    assert parse_timer_at("2037-01-01T12:00:00") == utc
    assert parse_timer_at("2037-01-01T20:00:00+08:00") == utc
    with pytest.raises(ValueError):
        parse_timer_at("bad")
    got = []

    class Opener:
        class Response:
            def __enter__(self):
                return self
            def __exit__(self, *args):
                pass
            def read(self):
                return b'{"state":"armed"}'

        def open(self, req, timeout):
            got.append(json.loads(req.data))
            return self.Response()

    monkeypatch.setattr(urllib.request, "build_opener", lambda *args: Opener())
    cli.main(["watch", "timer", "--token", "unused", "--at", "2037-01-01T20:00:00+08:00",
              "--new-thread", "--channel", "slack:room", "--brief-path", "notes.md", "--effort", "low", "-m", "test"])
    assert got[0]["spec"] == {"due_at": utc, "destination": "new_thread", "brief_path": "notes.md",
                              "message": "test", "cancel_on_user_turn": False, "input_mode": "queue",
                              "target": {"platform": "slack", "channel": "room"}, "effort": "low"}
    for args in (["--delay", "48h", "--at", "2037-01-01"], ["--at", "2001-01-01"]):
        with pytest.raises(SystemExit, match="2"):
            cli.main(["watch", "timer", "--token", "unused", "-m", "test", *args])
    assert len(got) == 1


@pytest.mark.asyncio
@pytest.mark.parametrize(("kind", "role", "source_config", "expected"), [
    ("user", "owner", {}, "owner"),
    ("c2c", "owner", {}, "owner"),
    ("c2c", "collaborator", {}, "collaborator"),
    ("c2c", "unverified", {}, "collaborator"),
    ("user", "owner", {"semi_public": True}, "collaborator"),
])
async def test_new_thread_outbox_and_recipient(tmp_path, kind, role, source_config, expected):
    store, delivery, client, tid, wire = setup(tmp_path, kind=kind, role=role, source_config=source_config)
    brief = tmp_path / "startup.md"
    brief.write_text("CONTENT NOT COPIED INTO OUTBOX")
    spec = timer(title="Recheck\n\toutput", brief_path="startup.md", model="role:default",
                 c2c_provenance="owner", source_turn_id="forged", caller_service="forged")
    async with client:
        response = await client.post(URI, json=spec)
        assert response.status_code == 201, response.text
        armed = response.json()
        assert armed["spec"]["source_turn_id"] == tid
        assert armed["spec"]["caller_service"] is None
        assert armed["spec"]["c2c_provenance"] == expected
        assert armed["spec"]["title"] == "Recheck output"
        assert not store.db.execute("SELECT 1 FROM deliveries").fetchone()
        # Expiry must not depend on a current lease or live turn metadata.
        store.db.execute("DELETE FROM leases")
        store.db.execute("DELETE FROM inbox")
        with pytest.raises(RuntimeError):
            # Failure after inserting Outbox must roll back both tables.
            original = Egress.send

            def broken(self, *args, **kwargs):
                original(self, *args, **kwargs)
                raise RuntimeError("interrupted after Outbox write")

            with pytest.MonkeyPatch.context() as mp:
                mp.setattr(Egress, "send", broken)
                WakeupSupervisor(store)._evaluate_thread_timer(armed["wakeup_id"], armed["due_at"])
        assert not store.db.execute("SELECT 1 FROM deliveries").fetchone()
        assert store.db.execute("SELECT state FROM wakeups").fetchone()[0] == "armed"
        supervisor = WakeupSupervisor(store)
        assert await supervisor.once(now=armed["due_at"]) == 1
        assert await supervisor.once(now=armed["due_at"] + 1) == 0
        wake = store.db.execute("SELECT state,runtime_state FROM wakeups").fetchone()
        assert wake["state"] == "fired"
        did = json.loads(wake["runtime_state"])["delivery_id"]
        assert not store.db.execute("SELECT 1 FROM inbox").fetchone()
        out = store.delivery(did)
        req = json.loads(out["request"])
        assert out["mode"] == "c2c"
        assert req["destination"] == "new_thread" and req["model_choice"]
        assert req["brief_path"] == str(brief) and req["c2c_provenance"] == expected
        assert req["source_turn_id"] == tid and req["caller_service"] is None
        assert await delivery.once()
        out = store.delivery(did)
        assert out["state"] == "delivered", out.get("error")
        assert len(wire.sent) == 2
        root, body = wire.sent.values()
        assert root[0] == Target("slack", "room") and root[1].text == "Recheck output"
        assert body[0].thread == "200.000001"
        row = store.db.execute("SELECT * FROM inbox").fetchone()
        inbox = store.input_item(row)
        assert inbox.kind == "c2c" and row["session_id"] != "origin"
        assert inbox.source_context["c2c_provenance"] == expected
        assert PROVENANCE_HEADER in inbox.parts[-1].text
        assert f"Startup doc: {brief}" in inbox.parts[-1].text
        assert "CONTENT NOT COPIED INTO OUTBOX" not in inbox.parts[-1].text
        assert "Verify only this run." in inbox.parts[-1].text


@pytest.mark.asyncio
async def test_public_source_and_unauthorized_cross_channel(tmp_path):
    def authorizer(_context, target, operation):
        return operation != "c2c" or target.channel == "room"

    store, _, client, _, _ = setup(tmp_path, authorize=authorizer)
    async with client:
        r = await client.post(URI, json=timer(target={"platform": "slack", "channel": "other"}))
        assert r.status_code == 403 and r.json()["detail"]["code"] == "task_context_access"
        store.put_session(replace(store.session("origin"), config={"public": True}))
        assert (await client.post(URI, json=timer())).status_code == 403


@pytest.mark.asyncio
async def test_path_safety_and_timer_conflicts(tmp_path):
    store, delivery, client, _, wire = setup(tmp_path)
    outside = tmp_path.parent / f"{tmp_path.name}.private"
    outside.write_text("Outside")
    (tmp_path / "escape.md").symlink_to(outside)
    doc = tmp_path / "safe.md"
    doc.write_text("Inside")
    async with client:
        for fields, error in [
            ({"brief_path": str(outside)}, "brief_path_outside_workspace"),
            ({"brief_path": "escape.md"}, "brief_path_outside_workspace"),
            ({"brief_path": "child/../safe.md"}, "brief_path_outside_workspace"),
            ({"destination": "existing", "model": "role:default"}, "timer_fields_require_new_thread"),
            ({"destination": "existing", "effort": "low"}, "timer_fields_require_new_thread"),
            ({"interval_seconds": 180, "max_fires": 2}, "periodic_timer_requires_existing_destination"),
            ({"check_cmd": "false"}, "timer_check_cmd_unsupported"),
            ({"harness": "invalid"}, "invalid_harness"),
            ({"due_at": "2001-01-01", "delay_seconds": None}, "timer_due_must_be_future"),
            ({"target": {"platform":"slack", "channel":"room", "thread":"old"}}, "new_thread_requires_channel_target"),
        ]:
            r = await client.post(URI, json=timer(**fields))
            assert r.status_code == 422 and r.json()["detail"]["code"] == error, r.text
        other_root = tmp_path / "another-workspace"
        other_root.mkdir()
        store.put_session(replace(store.session("base"), workspace=str(other_root)))
        rejected = await client.post(URI, json=timer(brief_path="safe.md"))
        assert rejected.status_code == 422
        store.put_session(replace(store.session("base"), workspace=str(tmp_path)))
        first = (await client.post(URI, json=timer(brief_path="safe.md"))).json()
        retry = (await client.post(URI, json=timer(brief_path="safe.md"))).json()
        assert retry["reused"] and first["wakeup_id"] == retry["wakeup_id"]
        doc.unlink()
        doc.symlink_to(outside)
        await WakeupSupervisor(store).once(now=first["due_at"])
        assert await delivery.once()
        out = store.delivery(store.db.execute("SELECT delivery_id FROM deliveries").fetchone()[0])
        assert out["error"]["code"] == "brief_path_unavailable"
        assert not wire.sent and not store.db.execute("SELECT 1 FROM wakeup_origins").fetchone()


@pytest.mark.asyncio
@pytest.mark.parametrize(("platform", "base_config", "code"), [
    ("cli", {}, "unsupported_new_thread_target"),
    ("qq", {}, "new_thread_requires_qq_coordinator"),
    ("slack", {"public": True}, "public_wakeup_target"),
])
async def test_unsupported_targets(tmp_path, platform, base_config, code):
    _, _, client, _, _ = setup(tmp_path, platform=platform, base_config=base_config)
    async with client:
        r = await client.post(URI, json=timer())
        assert r.status_code in (403, 422) and r.json()["detail"]["code"] == code


@pytest.mark.asyncio
async def test_qq_coordinator_hidden_thread(tmp_path):
    config = {"qq_thread_mode": "coordinator", "semi_public": True}
    store, delivery, client, _, _ = setup(tmp_path, platform="qq", source_config=config, base_config=config)
    async with client:
        r = await client.post(URI, json=timer())
        assert r.status_code == 201, r.text
        await WakeupSupervisor(store).once(now=r.json()["due_at"])
        await delivery.once()
        assert not delivery.providers["qq"].sent
        inbox = store.db.execute("SELECT * FROM inbox WHERE session_id!='origin'").fetchone()
        assert inbox and store.session(inbox["session_id"]).target.thread.startswith("c2c-")
        assert store.input_item(inbox).source_context["c2c_provenance"] == "collaborator"


@pytest.mark.asyncio
async def test_lead_handoff_moves_fire_and_cancel(tmp_path):
    store, _, client, _, _ = setup(tmp_path)
    async with client:
        fire = (await client.post(URI, json=timer())).json()
        await client.post(URI, json=timer("cancel"))
        await client.post(URI, json=timer("cancel-on-user", cancel_on_user_turn=True))
        old = store.session("origin")
        fresh = replace(old, session_id="new-lead", target=replace(old.target, thread="101.000001"))
        store.put_session(fresh)
        with store.tx():
            commit(store, old.session_id, fresh.session_id, fresh.target, "lead-cut")
        r = await client.delete(f"{URI}/cancel", params={"session_id": old.session_id})
        assert r.status_code == 200 and r.json()["state"] == "cancelled", r.text
        # Only the migrated timer that opted into user cancellation is removed.
        store.ingest(fresh.session_id, "human", (Part("text", text="follow up now"),), kind="user")
        due = store.db.execute("SELECT max(due_at) FROM wakeups").fetchone()[0]
        await WakeupSupervisor(store).once(now=due)
        rows = {row["request_key"]: row["state"] for row in store.db.execute("SELECT * FROM wakeups")}
        assert rows == {"follow-up": "fired", "cancel": "cancelled", "cancel-on-user": "cancelled"}
        out = store.db.execute("SELECT source_session,target,request FROM deliveries WHERE request_key LIKE 'wakeup-timer:%'").fetchall()
        assert len(out) == 1 and out[0]["source_session"] == fresh.session_id
        assert json.loads(out[0]["target"]) == fire["spec"]["target"]
        assert json.loads(out[0]["request"])["c2c_provenance"] == "owner"
        assert not store.db.execute("SELECT 1 FROM inbox WHERE kind!='user'").fetchone()


@pytest.mark.asyncio
async def test_scoped_companion_freezes_service_identity_and_checks_send_scope(tmp_path):
    store, delivery, original, _, _ = setup(tmp_path)
    await original.aclose()
    config = {"services": {"follow-up": {
        "credential": "local-test-service",
        "default_target": {"platform": "slack", "channel": "room"},
        "workspace": str(tmp_path),
        "operations": ["POST /cortex/v1/wakeups", "POST /cortex/v1/send"],
        "restricted_c2c": {"request_key_prefix": "check:", "channels": ["room"]},
    }}}
    app = create_app(store, delivery, run_delivery=False, service_config=config)
    transport = httpx.ASGITransport(app=app, client=("127.0.0.1", 50000))
    async with httpx.AsyncClient(transport=transport, base_url="http://test",
                                 headers={"X-Cortex-Service": "local-test-service"}) as client:
        r = await client.post(URI, json={**timer(), "session_id": "origin"})
        assert r.status_code == 403 and r.json()["detail"]["code"] == "restricted_service_c2c_forbidden"
        r = await client.post(URI, json={**timer("check:review"), "session_id": "origin"})
        assert r.status_code == 201, r.text
        armed = r.json()
        assert armed["spec"]["c2c_provenance"] == "service"
        assert armed["spec"]["caller_service"] == "follow-up"
        await WakeupSupervisor(store).once(now=armed["due_at"])
        request = json.loads(store.db.execute("SELECT request FROM deliveries").fetchone()[0])
        assert request["c2c_provenance"] == "service" and request["caller_service"] == "follow-up"


@pytest.mark.asyncio
async def test_core_timer_allows_brief_in_both_nested_roots(tmp_path):
    store, delivery, client, _, _ = setup(tmp_path)
    nested = tmp_path / "nested"
    nested.mkdir()
    store.put_session(replace(store.session("base"), workspace=str(nested)))
    doc = nested / "doc.md"
    doc.write_text("shared", encoding="utf-8")
    async with client:
        rejected = await client.post(URI, json=timer(brief_path=str(doc), same_workspace=True))
        assert rejected.status_code == 422
        assert rejected.json()["detail"]["code"] == "target_workspace_mismatch"
        accepted = await client.post(URI, json=timer(brief_path=str(doc)))
        assert accepted.status_code == 201
        await WakeupSupervisor(store).once(now=accepted.json()["due_at"])
        await delivery.once()
        row = store.db.execute("SELECT recipient_session, brief FROM wakeup_origins").fetchone()
        assert row["recipient_session"] != "origin" and row["brief"] == "shared"
        # Neither the sender nor a session looking up the worker as a third
        # party can read the brief through this route.
        assert (await client.get(URI + "/origin/brief")).status_code == 404
        lookup = await client.get(URI, params={"session_id": row["recipient_session"]})
        assert lookup.status_code == 200 and "origin_wakeup" not in lookup.json()


@pytest.mark.asyncio
async def test_atomic_replacement_rejects_fired_or_different_id(tmp_path):
    store, _, client, _, _ = setup(tmp_path)
    async with client:
        first = (await client.post(URI, json=timer())).json()
        update = {**timer(delay_seconds="2d"), "idempotency_token": "new-operation", "replace": True}
        rejected = await client.post(URI, json={**update, "replace_wakeup_id": "mismatched"})
        assert rejected.status_code == 422 and rejected.json()["detail"]["code"] == "wakeup_replacement_conflict"
        await WakeupSupervisor(store).once(now=first["due_at"])
        rejected = await client.post(URI, json={**update, "replace_wakeup_id": first["wakeup_id"]})
        assert rejected.status_code == 422
        assert store.db.execute("SELECT state FROM wakeups").fetchone()[0] == "fired"
        assert store.db.execute("SELECT count(*) FROM deliveries").fetchone()[0] == 1


def test_origin_snapshot_schema_upgrades_existing_core_database(tmp_path):
    db = tmp_path / "old.sqlite"
    with_old = Store(db)
    with_old.put_session(Session("old", Target("slack", "room"), str(tmp_path)))
    with_old.db.execute("DROP TABLE wakeup_origins")
    from test_wave0_compat import remove_d2_schema
    remove_d2_schema(with_old.db)
    with_old.db.execute("DELETE FROM cortex_schema WHERE version > 10")
    with_old.db.execute("INSERT OR IGNORE INTO cortex_schema VALUES(10)")
    with_old.close()
    upgraded = Store(db)
    try:
        assert upgraded.session("old").workspace == str(tmp_path)
        assert upgraded.db.execute("SELECT * FROM wakeup_origins").fetchall() == []
        assert upgraded.db.execute("SELECT max(version) FROM cortex_schema").fetchone()[0] == Store.schema_version
    finally:
        upgraded.close()
