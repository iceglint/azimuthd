"""Run the source example against the actual wakeup HTTP API over loopback."""
import asyncio
from dataclasses import replace
import json
import os
from pathlib import Path
import socket
import subprocess
import sys
from threading import Thread
import time

import pytest
import uvicorn

from azimuthd.core.host.composition.message_app import create_app
from azimuthd.core.edge.ports.contracts import Part, Session, Target
from azimuthd.core.custody.outbox import Delivery
from azimuthd.core.host.composition.ledger import Store
from azimuthd.core.events.scheduling.wakeups import WakeupSupervisor
from azimuthd.core.policy.routes.routes import RouteTable
from route_test_support import install_routes


PLUGIN = Path(__file__).resolve().parents[2] / "examples/plugins/deferred-revisit/azimuth-revisit"


@pytest.fixture
def live(tmp_path):
    class Wire:
        def __init__(self):
            self.sent = []

        async def send(self, target, part, key, receipt, checkpoint):
            self.sent.append((target, part))
            return {"message_id": f"200.{len(self.sent):06d}", "confirmed": True}

        async def inspect(self, target, part, key, receipt):
            return None

        def conversation_target(self, target, receipt):
            return replace(target, thread=receipt["message_id"])

    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        port = sock.getsockname()[1]
        store = Store(tmp_path / "core.sqlite3")
        root = tmp_path / "workspace"
        root.mkdir()
        for sid, thread in (("base", None), ("slack:team:room:1.000001", "1.000001"),
                            ("slack:team:room:2.000001", "2.000001")):
            store.put_session(Session(sid, Target("slack", "room", thread), str(root), config={"access": "private"}))
        origin, child = "slack:team:room:1.000001", "slack:team:room:2.000001"
        nested = root / "nested"
        nested.mkdir()
        store.put_session(Session("nested", Target("slack", "nested"), str(nested), config={"access": "private"}))
        store.put_session(Session("shared", Target("slack", "shared"), str(root), config={"access": "semi_public"}))
        routes = install_routes(store, tmp_path, slack={
            "room": {"workspace": str(root), "access": "private"},
            "nested": {"workspace": str(nested), "access": "private"},
            "shared": {"workspace": str(root), "access": "semi_public"},
        })
        wire = Wire()
        lost = False
        server_app = None

        async def app(scope, receive, send):
            async def response(message):
                nonlocal lost
                if (lost and scope["method"] == "POST" and message["type"] == "http.response.start"
                        and message["status"] == 201):
                    # The real route already committed; simulate a broken
                    # upstream response so the plugin cannot trust success.
                    lost = False
                    message = {**message, "status": 503}
                await send(message)
            await server_app(scope, receive, response)

        def lose_next():
            nonlocal lost
            lost = True

        server = uvicorn.Server(uvicorn.Config(app, lifespan="off", log_level="warning"))
        store.plugin_config = {"slack_owner_user_id": "U1"}
        leases = {}
        for sid, mid in ((origin, "1.000002"), (child, "2.000002")):
            target = store.session(sid).target
            item = store.ingest(sid, f"slack:{target.channel}:{mid}", (Part("text", text="revisit"),),
                                actor="U1", target=target, source_context={"message_ts": mid})
            box = store.take_box(sid)
            store.consumed(box.turn_id, [item])
            leases[sid] = store.issue_lease(sid, box.turn_id)
        def serve():
            nonlocal server_app
            worker_store = Store(tmp_path / "core.sqlite3")
            worker_routes = RouteTable(routes.path, store=worker_store)
            def authorize(ctx, target, action):
                return not (action == "wakeups" and ctx["session_id"] != origin and target.thread == "1.000001")
            server_app = create_app(worker_store, Delivery(worker_store, {"slack": wire}), run_delivery=False,
                                    authorize=authorize, route_table=worker_routes, service_config=store.plugin_config)
            try:
                server.run(sockets=[sock])
            finally:
                worker_store.close()

        worker = Thread(target=serve, daemon=True)
        worker.start()
        deadline = time.monotonic() + 5
        while not server.started and worker.is_alive() and time.monotonic() < deadline:
            time.sleep(0.01)
        assert server.started
        env = {k: v for k, v in os.environ.items() if not k.startswith(("CORTEX_", "AZIMUTH_", "AZIMUTHD_REVISIT_"))}
        endpoint = f"http://127.0.0.1:{port}"
        env["AZIMUTH_TASK_API_URL"] = endpoint  # Example plugin and native watch brief CLI.

        def fire(item):
            async def trigger():
                await WakeupSupervisor(store).once(now=item["due_at"])
                return await Delivery(store, {"slack": wire}).once()
            assert asyncio.run(trigger())
            delivery_id = json.loads(store.db.execute(
                'SELECT runtime_state FROM wakeups WHERE wakeup_id=?', (item["wakeup_id"],),
            ).fetchone()[0])["delivery_id"]
            out = store.delivery(delivery_id)
            assert out["state"] == "delivered", out.get("error")
            sid = store.db.execute("SELECT session_id FROM inbox WHERE item_id=?", (out["target_item"],)).fetchone()[0]
            box = store.take_box(sid)
            store.consumed(box.turn_id, [out["target_item"]])
            leases[sid] = store.issue_lease(sid, box.turn_id)
            return sid, wire.sent

        def run(*command, spawned=False, error=None, override=None, cli=False):
            sid = child if spawned is True else spawned or origin
            current = {**env, "AZIMUTH_TASK_TOKEN": leases[sid], "AZIMUTH_SESSION_ID": sid, **(override or {})}
            bin_args = (["-m", "azimuthd.core.host.lifecycle.cli", "watch", "brief"] if cli else [str(PLUGIN), *command])
            result = subprocess.run([sys.executable, *bin_args, "--json"],
                                    cwd=root, env=current, text=True, capture_output=True, timeout=15)
            if error:
                assert result.returncode == 2, result.stdout
                err = json.loads(result.stderr)
                assert (err["detail"]["code"] if cli else err["error"]) == error, result.stderr
                return
            assert result.returncode == 0, result.stderr
            return json.loads(result.stdout)

        try:
            yield root, store, run, lose_next, fire
        finally:
            server.should_exit = True
            worker.join(timeout=5)
            assert not worker.is_alive()
            store.close()


def test_preview_generated_and_bound_doc_lifecycle(live):
    root, store, run, _, fire = live
    args = ("schedule", "--in", "24h", "--title", "Verify cleanup", "--goal", "Check log",
            "--artifact", "result.json", "--criteria", "Zero failures", "--key", "cleanup", "--max-rounds", "2")
    preview = run(*args, "--dry-run")
    assert "Zero failures" in preview["document"]
    assert preview["payload"]["spec"]["destination"] == "new_thread"
    assert not (root / ".cortex").exists()
    assert not store.db.execute("SELECT 1 FROM wakeups").fetchone()
    run(*args, "--api-url", "http://127.0.0.1:1", error="api_base_mismatch")
    assert not (root / ".cortex").exists()
    assert not store.db.execute("SELECT 1 FROM wakeups").fetchone()
    first = run(*args, override={"AZIMUTH_API_BASE_URL": "http://127.0.0.1:1"})
    assert Path(first["doc"]).read_text() == preview["document"]
    assert run(*args)["due_at"] == first["due_at"]
    assert run("list") == [first]
    assert run("show", first["id"], "--with-doc")["document"] == preview["document"]
    run("cancel", first["id"], spawned=True, error="session_not_found")
    assert "pending_action" not in run("show", first["id"])
    run("defer", first["id"], "--in", "bad", "--reason", "Rejected", spawned=True,
        error="cross_session_defer_unsupported")
    run("defer", first["id"], "--in", "bad", "--reason", "Rejected", error="invalid_timer_delay")
    assert run("show", first["id"]) == first
    recipient, _ = fire(first)
    assert store.db.execute("SELECT state FROM wakeups WHERE wakeup_id=?", (first["wakeup_id"],)).fetchone()[0] == "fired"
    run("defer", first["id"], "--in", "bad", "--reason", "Rejected", spawned=recipient, error="invalid_timer_delay")
    assert run("show", first["id"]) == first
    external = root / "notes.md"
    external.write_text("# Updated goal\n")
    second = run("defer", first["id"], "--at", "2039-01-01T00:00Z", "--reason", "More evidence",
                 "--doc", "notes.md", spawned=recipient)
    assert second["state"] == "deferred" and second["round"] == 2
    assert second["history"][0]["reason"] == "More evidence"
    assert second["doc"] == str(external)
    assert second["wakeup_session"] != first["wakeup_session"]
    run("defer", first["id"], "--in", "1h", "--reason", "Again", error="max_rounds_reached")
    assert run("done", first["id"], "--summary", "Verified", spawned=recipient)["state"] == "done"
    assert run("done", first["id"], "--summary", "Verified", spawned=recipient)["summary"] == "Verified"
    # Binding an existing document at schedule time must not rewrite it.
    other = run("schedule", "--in", "2d", "--title", "Another", "--doc", "notes.md")
    assert Path(other["doc"]).read_text() == "# Updated goal\n"
    assert run("cancel", other["id"], "--reason", "Obsolete")["state"] == "cancelled"
    assert not run("list")
    assert {row["state"] for row in run("list", "--all")} == {"done", "cancelled"}
    assert sorted(r[0] for r in store.db.execute("SELECT state FROM wakeups")) == ["cancelled", "cancelled", "fired"]


def test_outcome_loss_replays_one_arm_and_defer(live):
    _, store, run, lose_next, _ = live
    args = ("schedule", "--in", "24h", "--title", "Try once", "--goal", "Verify", "--key", "attempt")
    lose_next()
    run(*args, error="task_api_error")
    assert run("list")[0]["pending_action"] == "schedule"
    before = store.db.execute("SELECT wakeup_id,due_at FROM wakeups").fetchone()
    item = run(*args)
    after = store.db.execute("SELECT wakeup_id,due_at FROM wakeups").fetchall()
    assert after == [before]
    args = ("defer", item["id"], "--in", "48h", "--reason", "Later")
    lose_next()
    run(*args, error="task_api_error")
    assert run("list")[0]["pending_action"] == "defer"
    new_wakeup = store.db.execute("SELECT wakeup_id FROM wakeups").fetchone()[0]
    assert new_wakeup != before["wakeup_id"]
    assert run(*args)["round"] == 2
    assert [row[0] for row in store.db.execute("SELECT wakeup_id FROM wakeups")] == [new_wakeup]


def test_outside_doc_and_ledger_scope(live):
    root, store, run, _, _ = live
    outside = root.parent / "outside.md"
    outside.write_text("Private")
    (root / "link.md").symlink_to(outside)
    for path in ("../outside.md", str(outside), "link.md"):
        run("schedule", "--in", "24h", "--title", "No", "--doc", path, error="doc_outside_workspace")
    assert not store.db.execute("SELECT 1 FROM wakeups").fetchone()
    db = root.parent / "shared" / "db.sqlite"
    env = {"AZIMUTHD_REVISIT_DB": str(db)}
    row = run("schedule", "--in", "1h", "--title", "Yes", "--goal", "Inspect", override=env)
    assert db.is_file() and run("list", override=env) == [row]
    other = root.parent / "other"
    other.mkdir()
    assert run("list", "--workspace", str(other), override=env) == []


def test_shared_workspace_snapshot_and_close_without_parent_write(live):
    root, store, run, _, fire = live
    # Use another channel with the very same workspace; it is not a
    # cross-workspace handoff. Semi-public Slack must send only a title.
    doc = root / "startup.md"
    doc.write_text("initial", encoding="utf-8")
    item = run("schedule", "--in", "1h", "--title", "Recheck", "--doc", str(doc), "--channel", "slack:shared")
    doc.write_text("edited before delivery", encoding="utf-8")
    recipient, sent = fire(item)
    assert [part.text for _, part in sent] == ["Recheck"]
    outside = root.parent / "private.md"
    outside.write_text("OUTSIDE", encoding="utf-8")
    doc.unlink()
    doc.symlink_to(outside)
    run("show", item["id"], "--with-doc", error="doc_not_readable")
    assert run("show", item["id"], "--with-doc", spawned=recipient)["document"] == "edited before delivery"
    assert run(spawned=recipient, cli=True)["document"] == "edited before delivery"
    run(cli=True, error="wakeup_brief_not_found")
    assert run("done", item["id"], "--summary", "Done", spawned=recipient)["state"] == "done"


def test_nested_workspaces_reject_plugin_without_partial_arm(live):
    root, store, run, _, _ = live
    doc = root / "nested" / "brief.md"
    doc.write_text("nested", encoding="utf-8")
    args = ("schedule", "--in", "1h", "--title", "Recheck", "--doc", str(doc))
    run(*args, "--channel", "slack:nested", error="target_workspace_mismatch")
    run(*args, "--workspace", str(doc.parent), error="source_workspace_mismatch")
    assert run("list") == run("list", "--workspace", str(doc.parent)) == []
    assert not store.db.execute("SELECT 1 FROM wakeups").fetchone()


def test_migrated_timer_atomic_defer(live):
    from azimuthd.core.custody.outbox.lead_handoff import commit

    _, store, run, _, fire = live
    item = run("schedule", "--in", "1h", "--title", "Later", "--goal", "Check")
    old = store.session(item["wakeup_session"])
    fresh = store.session("slack:team:room:2.000001")
    with store.tx():
        commit(store, old.session_id, fresh.session_id, fresh.target, "lead-cut")
    run("defer", item["id"], "--in", "bad", "--reason", "Rejected", spawned=True, error="invalid_timer_delay")
    saved = store.db.execute("SELECT * FROM wakeups WHERE wakeup_id=?", (item["wakeup_id"],)).fetchone()
    assert (saved["session_id"], saved["state"], saved["due_at"]) == (fresh.session_id, "armed", item["due_at"])
    result = run("defer", item["id"], "--in", "2h", "--reason", "Live", spawned=True)
    assert result["wakeup_session"] == fresh.session_id and result["wakeup_id"] != item["wakeup_id"]
    assert not store.db.execute("SELECT 1 FROM wakeups WHERE wakeup_id=?", (item["wakeup_id"],)).fetchone()
