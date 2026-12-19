from contextlib import closing
from dataclasses import replace
import json
import time

import httpx
import pytest

from azimuthd.core.authority.model import FieldPolicy, TaskAuthority
from azimuthd.core.authority.task_authority import grant_for, grant_for_task, set_plan
from azimuthd.core.custody.outbox import Delivery, Egress
from azimuthd.core.edge.ports.contracts import Part, Session, Target
from azimuthd.core.host.composition.ledger import Store
from azimuthd.core.host.composition.message_app import create_app
from azimuthd.core.storage import task_authority as ledger

PARTS = (Part("text", text="work"),)


def native(store, session, actor, key):
    return store.ingest(session.session_id, key, PARTS, actor=actor,
                        source_context={"source_message_id": key}, target=session.target)


def add(store, path, sid, channel="A", **cfg):
    if not getattr(store, "plugin_config", None):
        store.plugin_config = {"authority_policy": {"aliases": {"slack:U1": "owner"}}}
    session = Session(sid, Target("slack", channel, sid), str(path), config=cfg)
    store.put_session(session)
    return session


def test_domain_matrix_and_readable_target_catalog():
    cfg = {"platforms": {"qq": {"groups": {
        "source": {"access": "semi_public", "authorized_senders": ["worker", "other"],
                   "actor_roles": {"worker": ["team-admin"]}},
        "target": {}, "other": {"tags": ["other-work"]},
    }}}}
    policy = FieldPolicy.from_runtime_config(cfg, {"aliases": {"slack:U1": "owner"},
                         "rules": [{"user": "qq:other", "field": "tag:other-work", "level": "read"},
                                   {"user": "qq:worker", "field": "qq:target", "level": "admin"}]})
    assert policy.resolve_level("slack:U1", "qq:other") == "full"
    assert policy.resolve_level("qq:worker", "qq:source") == "member"
    assert policy.resolve_level("qq:worker", "qq:target") == "admin"
    assert policy.visible_fields("qq:worker") == {"qq:source", "qq:target"}
    assert policy.visible_fields("qq:other") == {"qq:source", "qq:other"}
    task = TaskAuthority("root", "qq:worker", "qq:source", "root", determined_level="member",
                         allowed_target_fields=["qq:target"])
    assert TaskAuthority.from_dict(task.to_dict()) == task
    session = Session("root", Target("qq", "source"), ".", config={"access": "semi_public"})
    grant = grant_for_task(None, session, task, policy=policy)
    assert grant.manages("qq:target")
    assert not grant.allows_target("qq:other")
    assert not grant.allows_target("qq:source")


def test_single_writer_native_steer_and_handoff(tmp_path):
    with closing(Store(":memory:")) as store:
        lead = add(store, tmp_path, "lead", owner_user_id="U1")
        child = add(store, tmp_path, "child", owner_user_id="U1")
        native(store, lead, "U1", "1")
        box = store.take_box("lead")
        authority = ledger.turn(store.db, "lead", box.turn_id)
        assert authority.revision == 1 and authority.determined_level == "full"
        with pytest.raises(PermissionError, match="task_authority_readonly"):
            ledger.revise(store.db, authority.task_id, child.session_id, expected_revision=1,
                          actor=authority.origin_actor, message_ref="2", maximum_level="full")
        native(store, lead, "U1", "2")
        steers = store.stage_steers(box.turn_id)
        assert len(steers) == 1
        assert ledger.get(store.db, authority.task_id).revision == 1
        store.consumed(box.turn_id, [steers[0].item_id])
        assert ledger.get(store.db, authority.task_id).revision == 2
        with store.tx():
            store.transfer_lead_authority("lead", "child")
        assert ledger.get(store.db, authority.task_id).writer_session_id == "child"


class Surface:
    async def send(self, dest, part, key, receipt, checkpoint):
        return {"confirmed": True, "message_id": "123.000001"}

    async def inspect(self, target, part, key, receipt):
        return receipt


@pytest.mark.asyncio
@pytest.mark.parametrize("tier", ["private", "semi_public", "public"])
async def test_ledger_intent_only_follows_verified_private_owner_handoff(tmp_path, tier):
    from azimuthd.core.authority.task_authority import prompt_facts
    from azimuthd.core.policy.routes.routes import RouteTable

    with closing(Store(":memory:")) as store:
        store.plugin_config = {"slack_owner_user_id": "U1"}
        root = add(store, tmp_path, "lead", owner_user_id="U1")
        child = add(store, tmp_path, "child", channel="B", owner_user_id="U1")
        routes = tmp_path / "routes.json"
        doc = {"platforms": {"slack": {"channels": {
            "A": {"workspace": str(tmp_path)}, "B": {"workspace": str(tmp_path)}}}}}
        routes.write_text(json.dumps(doc))
        store.event_route_table = RouteTable(routes, store=store)
        private_path = tmp_path / "private.txt"
        body = f"进行原任务标记：热度是否12？ {private_path}"
        store.ingest(root.session_id, "slack:A:1.1", (Part("text", text=body),),
                     actor="U1", target=root.target, source_context={"message_ts": "1.1"})
        source_turn = store.take_box(root.session_id).turn_id
        task = ledger.turn(store.db, root.session_id, source_turn)
        assert task.intent_summary == "进行原任务标记：热度是否12？ [redacted-path]"
        out = Delivery(store, {"slack": Surface()})
        did = Egress(store).send("lead", "child", child.target, PARTS, mode="c2c",
                                request={"source_turn_id": source_turn, "intent_summary": "not-the-ledger"})
        await out.once()
        assert store.delivery(did)["state"] == "delivered"
        # Recheck at consumption, not merely at send time: a route may have
        # changed audience while an already-admitted delivery was waiting.
        doc['platforms']['slack']['channels']['B']['access'] = tier
        routes.write_text(json.dumps(doc))
        turn = store.take_box("child").turn_id
        _, facts, _ = prompt_facts(store, child, turn)
        client = httpx.AsyncClient(transport=httpx.ASGITransport(app=create_app(store, out, run_delivery=False)),
                                   base_url="http://test")
        async with client:
            reply = await client.get("/v1/task-authority",
                                     headers={"X-Azimuth-Task": store.issue_lease("child", turn)})
        assert "not-the-ledger" not in facts + reply.text
        assert ("原任务标记" in facts) == (tier == "private")
        assert str(private_path) not in facts + reply.text
        if tier == "private":
            assert reply.json()["intent_summary"] == task.intent_summary
        else:
            assert reply.status_code in (200, 404)
            assert "原任务标记" not in reply.text


@pytest.mark.asyncio
async def test_delivery_then_watch_and_waitpoint_keep_root(tmp_path):
    with closing(Store(":memory:")) as store:
        lead = add(store, tmp_path, "lead", owner_user_id="U1")
        child = add(store, tmp_path, "child", owner_user_id="U1")
        native(store, lead, "U1", "1")
        box = store.take_box("lead")
        task = ledger.turn(store.db, "lead", box.turn_id)
        outbox = Delivery(store, {"slack": Surface()})
        did = Egress(store).send("lead", "child", child.target, PARTS, mode="c2c",
                                 request={"source_turn_id": box.turn_id})
        assert json.loads(store.delivery(did)["request"])["task_authority_id"] == task.task_id
        await outbox.once()
        assert store.delivery(did)["state"] == "delivered"
        child_box = store.take_box("child")
        assert ledger.turn(store.db, "child", child_box.turn_id) == task
        app = create_app(store, outbox, run_delivery=False)
        headers = {"X-Azimuth-Task": store.issue_lease("child", child_box.turn_id)}
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://test") as http:
            timer = await http.post("/cortex/v1/wakeups", headers=headers, json={
                "request_key": "later", "kind": "timer", "spec": {"due_at": time.time() + 120, "message": "tick"},
            })
            assert timer.status_code == 201, timer.text
            point = await http.post("/cortex/v1/waitpoints", headers=headers, json={"kind": "decision", "subject": "choice"})
            assert point.status_code == 200, point.text
        from azimuthd.core.storage.turn_grants import ceiling
        observer = ledger.get(store.db, ledger.subscription(store.db, point.json()["subscription_id"]))
        assert observer.task_id != task.task_id
        assert observer == replace(task, task_id=observer.task_id, writer_session_id=observer.task_id)
        assert ceiling(store, observer) == grant_for(store, child, turn_id=child_box.turn_id)
        wakeup_id = store.db.execute("SELECT wakeup_id FROM wakeups WHERE request_key='later'").fetchone()[0]
        captured = ledger.get(store.db, ledger.wakeup(store.db, wakeup_id))
        assert captured.task_id != task.task_id and captured.writer_session_id == captured.task_id
        assert captured.origin_actor == task.origin_actor


@pytest.mark.parametrize("legacy", [None, {}, {"caller_service": "other"}])
@pytest.mark.asyncio
async def test_http_cross_field_denial_and_authenticated_service(tmp_path, legacy):
    from azimuthd.core.authority.task_authority import bind_service

    with closing(Store(":memory:")) as store:
        sid = "companion:sample"
        if legacy is not None:
            old = Session(sid, Target("slack", "OLD", None), str(tmp_path), "agy", "native",
                          config={"preferred_harness": "agy", **legacy})
            store.put_session(old, default_mode="interrupt")
            with pytest.raises(PermissionError, match="invalid_service_authority"):
                bind_service(store, sid, "sample")
        lead = add(store, tmp_path, "lead", "A", access="semi_public", authorized_senders=["U2"])
        add(store, tmp_path, "dest", "B")
        store.plugin_config = {"authority_policy": {"fields": {"slack:B": {}}}}
        native(store, lead, "U2", "1")
        box = store.take_box("lead")
        delivery = Delivery(store, {"slack": Surface()})
        cfg = {**store.plugin_config, "services": {"sample": {"credential": "local-credential", "default_target": {
            "platform": "slack", "channel": "A", "thread": "lead"}}}}
        app = create_app(store, delivery, run_delivery=False, service_config=cfg)
        headers = {"X-Azimuth-Task": store.issue_lease("lead", box.turn_id)}
        body = {"request_key": "post", "mode": "c2c",
                "target": {"platform": "slack", "channel": "B", "thread": "dest"},
                "parts": [{"kind": "text", "text": "go"}]}
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://test") as http:
            denied = await http.post("/cortex/v1/send", headers=headers, json=body)
            assert denied.status_code == 403 and denied.json()["detail"]["code"] == "task_context_access"
            assert not store.db.execute("SELECT 1 FROM deliveries").fetchone()
            forged = await http.post("/cortex/v1/send", headers=headers, json={**body, "task_authority_id": "fake"})
            assert forged.status_code == 422
            fake = await http.post("/cortex/v1/send", headers={"X-Azimuth-Service": "bad"}, json=body)
            assert fake.status_code == 401, fake.text
            if legacy is not None:
                assert store.session(sid) == old
            real = await http.post("/cortex/v1/send", headers={"X-Azimuth-Service": "local-credential"}, json=body)
            assert real.status_code == 202, real.text
        if legacy is not None:
            assert store.session(sid) == replace(old, config={
                **old.config, "caller_service": "sample", "companion": True, "execution_base_session": sid})
            assert store.db.execute("SELECT default_mode FROM sessions WHERE session_id=?", (sid,)).fetchone()[0] == "interrupt"
        request = json.loads(store.delivery(real.json()["delivery_id"])["request"])
        assert ledger.get(store.db, request["task_authority_id"]).origin_actor == "service:sample"


@pytest.mark.asyncio
async def test_router_can_set_plan_once_per_native_input(tmp_path):
    with closing(Store(":memory:")) as store:
        store.plugin_config = {"slack_owner_user_id": "U1"}
        root = add(store, tmp_path, "lead", owner_user_id="U1")
        child = add(store, tmp_path, "child", owner_user_id="U1")
        native(store, root, "U1", "1")
        box = store.take_box("lead")
        delivery = Delivery(store, {"slack": Surface()})
        Egress(store).send("lead", "child", child.target, PARTS, mode="c2c",
                           request={"source_turn_id": box.turn_id})
        await delivery.once()
        work = store.take_box("child")
        app = create_app(store, delivery, run_delivery=False)
        owner = {"X-Azimuth-Task": store.issue_lease("lead", box.turn_id)}
        worker = {"X-Azimuth-Task": store.issue_lease("child", work.turn_id)}
        payload = {"expected_revision": 1, "allowed_target_fields": ["slack:A"], "intent_summary": "Handle A only"}
        url = "/cortex/v1/task-authority"
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://test") as http:
            denied = await http.post(url, headers=worker, json=payload)
            assert denied.status_code == 403 and denied.json()["detail"]["code"] == "task_authority_readonly"
            invalid = await http.post(url, headers=owner, json={**payload, "determined_level": "read"})
            assert invalid.status_code == 422
            unchanged = (await http.get(url, headers=owner)).json()
            assert unchanged["revision"] == 1 and unchanged["determined_level"] == "full"
            assert unchanged["allowed_target_fields"] is None
            revised = await http.post(url, headers=owner, json=payload)
            assert revised.status_code == 200 and revised.json()["revision"] == 2
            view = await http.get(url, headers=worker)
            assert view.json() == {**revised.json(), "session_id": "child", "turn_id": work.turn_id}
            assert (await http.post(url, headers=owner, json=payload)).status_code == 409
            same_input = await http.post(url, headers=owner, json={**payload, "expected_revision": 2})
            assert same_input.status_code == 403


@pytest.mark.asyncio
async def test_named_route_groups_do_not_publish_service_admin(tmp_path):
    from types import SimpleNamespace
    from fastapi import FastAPI
    with closing(Store(":memory:")) as store:
        add(store, tmp_path, "lead")
        main = create_app(store, Delivery(store, {}), run_delivery=False)
        app = FastAPI()
        app.state.exposure = SimpleNamespace(api_surfaces={"self_chat"}, allowed_c2c_fields=None)
        main.state.api_route_registrars["self_chat"](app)
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://test") as http:
            assert (await http.get("/cortex/v1/service/deliveries")).status_code == 404
            assert (await http.post("/cortex/v1/send", json={
                "mode": "c2c", "request_key": "not-mounted", "parts": [{"kind": "text", "text": "work"}],
            })).status_code == 404


@pytest.mark.parametrize("operation,paths,code,status", [
    pytest.param("send", ["slack:A"], "task_context_access", 403, id="send-target-outside-surface"),
    pytest.param("timer", ["slack:A"], "task_capability_denied", 403, id="timer-target-outside-surface"),
    pytest.param("timer", [], "task_capability_denied", 403, id="timer-c2c-surface-absent"),
])
@pytest.mark.asyncio
async def test_scoped_c2c_refusals_do_not_enqueue(tmp_path, operation, paths, code, status):
    """A member unable to act in B cannot send there now or schedule it for later."""
    from azimuthd.core.exposure.profile import profile_from_grant
    from azimuthd.core.authority.field_policy import runtime_policy

    with closing(Store(":memory:")) as store:
        source = add(store, tmp_path, "lead", access="semi_public", authorized_senders=["U2"],
                     exposure={"allowed_c2c_fields": paths})
        dest = add(store, tmp_path, "dest", "B", owner_user_id="U1")
        native(store, source, "U2", "1")
        box = store.take_box(source.session_id)
        task = ledger.turn(store.db, source.session_id, box.turn_id)
        assert not runtime_policy(store, session=source).allows(task.origin_actor, "slack:B", "member")
        headers = {"X-Azimuth-Task": store.issue_lease(source.session_id, box.turn_id)}
        outbox = Delivery(store, {"slack": Surface()})
        main = create_app(store, outbox, run_delivery=False)
        app = main.state.build_scoped_app(profile_from_grant(grant_for(store, source, turn_id=box.turn_id)))
        target = {"platform": "slack", "channel": "B"}
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://test") as http:
            if operation == "send":
                response = await http.post("/cortex/v1/send", headers=headers, json={
                    "request_key": "blocked", "mode": "c2c", "parts": [{"kind": "text", "text": "work"}],
                    "target": {**target, "thread": dest.target.thread},
                })
            else:
                response = await http.post("/cortex/v1/wakeups", headers=headers, json={
                    "request_key": "blocked", "kind": "timer",
                    "spec": {"destination": "new_thread", "message": "work",
                             "delay_seconds": 120, "target": target},
                })
            assert response.status_code == status, response.text
            detail = response.json()["detail"]
            assert detail["code"] == code
            assert not grant_for(store, source, context=store.lease(headers["X-Azimuth-Task"])).allows(
                "c2c_send", "slack:B")
        assert store.db.execute("SELECT count(*) FROM deliveries").fetchone()[0] == 0
        assert store.db.execute("SELECT count(*) FROM wakeups").fetchone()[0] == 0
        assert not await outbox.once()
        assert store.take_box(dest.session_id) is None


@pytest.mark.asyncio
async def test_independent_native_tasks_do_not_rewrite_scheduled_authority(tmp_path):
    from azimuthd.core.events.scheduling.wakeups import WakeupSupervisor

    with closing(Store(tmp_path / 'scheduled.sqlite3')) as store:
        store.plugin_config = {'slack_owner_user_id': 'U1'}
        lead = add(store, tmp_path, "lead", owner_user_id="U1")
        native(store, lead, "U1", "original")
        first = store.take_box(lead.session_id)
        original = ledger.turn(store.db, lead.session_id, first.turn_id)
        ctx = store.lease(store.issue_lease("lead", first.turn_id))
        original = set_plan(store, ctx, 1, {"allowed_target_fields": ["slack:A"]})
        app = create_app(store, Delivery(store, {"slack": Surface()}), run_delivery=False)
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://test") as http:
            response = await http.post("/v1/wakeups", headers={"X-Azimuth-Task": ctx["token"]}, json={
                "request_key": "frozen", "kind": "timer", "spec": {"message": "later", "delay_seconds": 120}})
            assert response.status_code == 201, response.text
            wake = response.json()
        store.fail_turn(first.turn_id, {'code': 'finished'})
        native(store, lead, "U1", "independent")
        second = store.take_box(lead.session_id)
        fresh = ledger.turn(store.db, lead.session_id, second.turn_id)
        assert fresh.task_id != original.task_id and fresh.allowed_target_fields is None
        ctx = store.lease(store.issue_lease("lead", second.turn_id))
        set_plan(store, ctx, 1, {"allowed_target_fields": []})
        store.fail_turn(second.turn_id, {'code': 'finished'})
        assert await WakeupSupervisor(store).once(now=time.time() + 121) == 1
        due = store.take_box(lead.session_id)
        captured = ledger.turn(store.db, lead.session_id, due.turn_id)
        assert captured.task_id == ledger.wakeup(store.db, wake['wakeup_id'])
        assert captured.task_id != original.task_id and captured.allowed_target_fields == ('slack:A',)


@pytest.mark.asyncio
async def test_new_input_and_steer_share_task_while_child_is_running(tmp_path):
    with closing(Store(tmp_path / 'live.sqlite3')) as store:
        lead = add(store, tmp_path, "lead", owner_user_id="U1")
        child = add(store, tmp_path, "child", owner_user_id="U1")
        native(store, lead, "U1", "original")
        first = store.take_box(lead.session_id)
        original = ledger.turn(store.db, lead.session_id, first.turn_id)
        Egress(store).send(lead.session_id, "work", child.target, PARTS, mode="c2c",
                           request={'source_turn_id': first.turn_id})
        await Delivery(store, {"slack": Surface()}).once()
        work = store.take_box(child.session_id)
        store.fail_turn(first.turn_id, {'code': 'finished'})
        native(store, lead, "U1", "addition")
        next_box = store.take_box(lead.session_id)
        assert ledger.turn(store.db, child.session_id, work.turn_id).revision == 2
        assert ledger.turn(store.db, lead.session_id, next_box.turn_id).task_id == original.task_id
        native(store, lead, "U1", "steer")
        pending = store.stage_steers(next_box.turn_id)
        store.consumed(next_box.turn_id, [pending[0].item_id])
        assert ledger.turn(store.db, child.session_id, work.turn_id).revision == 3


def test_operation_and_level_must_come_from_the_same_rule():
    from azimuthd.core.authority.field_policy import FieldPolicy

    routes = {'platforms': {'qq': {'groups': {'dest': {'tags': ['team']}}}}}
    rules = [
        {'user': 'qq:two', 'field': 'tag:team', 'level': 'read', 'operations': ['overlay.read']},
        {'user': 'qq:two', 'field': 'tag:team', 'level': 'admin', 'operations': ['policy.write']},
    ]
    policy = FieldPolicy.from_runtime_config(routes, {'rules': rules})
    assert policy.operation_allowed('qq:two', 'qq:dest', 'overlay.read')
    assert not policy.operation_allowed('qq:two', 'qq:dest', 'overlay.read', required_level='admin')
    assert policy.operation_allowed('qq:two', 'qq:dest', 'policy.write', required_level='admin')
    explicit = FieldPolicy.from_runtime_config(routes, {'rules': [*rules,
        {'user': 'qq:two', 'field': 'qq:dest', 'level': 'admin', 'operations': ['history.read']},
    ]})
    assert explicit.operation_allowed('qq:two', 'qq:dest', 'history.read')
    assert not explicit.operation_allowed('qq:two', 'qq:dest', 'policy.write')
