"""Exercise the source-distributed examples through their public CLIs."""
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import os
from pathlib import Path
import subprocess
import sys
from threading import Thread

import pytest

from azimuthd.core.capabilities.plugins.plugins.manifest import Manifest
from azimuthd.core.capabilities.plugins.plugins.registry import Registry
from azimuthd.core.host.lifecycle.plugin_cli import standalone_grant


ROOT = Path(__file__).resolve().parents[2]
PLUGINS = ROOT / "examples/plugins"
ORIGIN = "slack:demo:origin-channel:123.456"
REVIEWER = "slack:demo:review-channel:789.123"


@pytest.fixture(autouse=True)
def local_environment(monkeypatch):
    for key in os.environ.copy():
        if key.startswith(("CORTEX_", "AZIMUTH_", "AZIMUTHD_REVIEW_", "AZIMUTHD_READING_REUSE_")):
            monkeypatch.delenv(key)


def invoke(argv, *, cwd, failure=None, extra_env=None):
    env = os.environ | (extra_env or {})
    proc = subprocess.run([sys.executable, *map(str, argv)], cwd=cwd, env=env,
                          text=True, capture_output=True, timeout=15)
    if failure is not None:
        assert proc.returncode == 2, proc
        assert failure in proc.stderr
        return
    assert proc.returncode == 0, proc.stderr or proc.stdout
    return proc.stdout


def test_actual_cli_projects_all_manifests(tmp_path):
    cli = ("-c", f"import sys; sys.path.insert(0, {str(ROOT / 'src')!r}); "
                 "from azimuthd.core.host.lifecycle.cli import main; raise SystemExit(main())", "plugins")
    flags = ("--plugins-dir", PLUGINS, "--json")
    catalog = json.loads(invoke([*cli, "list", *flags], cwd=tmp_path))
    # This workspace has only the standalone installation as its audience.
    # Pass a compiler-produced, fixed installation projection, not a speaker's grant.
    grant_file = tmp_path / "workspace-grant.json"
    grant = standalone_grant(Registry.scan(PLUGINS), shared=False)
    grant_file.write_text(json.dumps(grant.to_dict()))
    workspace_flags = (*flags, "--workspace", tmp_path)
    private_flags = (*workspace_flags, "--grant-file", grant_file)
    invoke([*cli, "sync", *private_flags], cwd=tmp_path)
    assert json.loads(invoke([*cli, "verify", *private_flags], cwd=tmp_path)) == {"verified": True}
    projection = tmp_path / ".cortex/plugins"
    index = (projection / "INDEX.md").read_text()
    for name in ("reading-reuse", "independent-review", "deferred-revisit"):
        manifest = Manifest.load(PLUGINS / name / "plugin.json")
        binary = PLUGINS / name / manifest.command
        assert not binary.is_symlink() and os.access(binary, os.X_OK)
        assert f"]({name}.md)" in index
        card = (projection / f"{name}.md").read_text()
        for op in manifest.operations.values():
            invocation = f"{manifest.command} {op.subcommand}"
            assert invocation in card
            assert any(cmd["invocation"] == invocation for cmd in catalog[name]["commands"])

    # With no host-pinned audience grant, sync removes retired private cards
    # rather than silently treating the local operator's discovery as shared.
    invoke([*cli, "sync", *workspace_flags], cwd=tmp_path)
    for name in ("reading-reuse", "independent-review", "deferred-revisit"):
        assert f"]({name}.md)" not in (projection / "INDEX.md").read_text()
        assert not (projection / f"{name}.md").exists()


def reading(workspace, *argv, **kwargs):
    return invoke([PLUGINS / "reading-reuse/azimuth-reading-reuse", "--json", *argv],
                  cwd=workspace, **kwargs)


def test_reading_lifecycle(tmp_path):
    doc = tmp_path / "paper.md"
    doc.write_text("# Intro\n")
    (tmp_path / "notes.md").write_text("Further reading.\n")
    assert json.loads(reading(tmp_path, "stats")) == {"records": 0, "files": 0}
    assert not (tmp_path / ".cortex").exists()
    args = ("remember", "--file", "paper.md", "--scope", "Sections 2–4",
            "--notes", "Measures attention cost 研究笔记", "--note-path", "notes.md", "--link", "related")
    record = json.loads(reading(tmp_path, *args))
    assert record["revision"].startswith("sha256:")
    assert json.loads(reading(tmp_path, *args))["id"] == record["id"]
    check = json.loads(reading(tmp_path, "check", "--file", "paper.md"))
    assert (check["state"], check["record"]["scope"]) == ("match", "Sections 2–4")
    doc.write_text("# New intro\n")
    assert json.loads(reading(tmp_path, "check", "--file", "paper.md"))["state"] == "mismatch"
    for query in (("attention cost",), ("研究",), ("paper.md",), ("--file", "paper.md")):
        assert json.loads(reading(tmp_path, "find", *query))[0]["id"] == record["id"]
    detailed = json.loads(reading(tmp_path, "show", record["id"], "--read-note"))
    assert detailed["note"] == "Further reading.\n"
    assert detailed["links"] == ["related"]
    assert json.loads(reading(tmp_path, "stats")) == {"records": 1, "files": 1}
    assert json.loads(reading(tmp_path, "forget", record["id"])) == {"removed": True}
    assert json.loads(reading(tmp_path, "find", "attention")) == []
    assert doc.is_file() and (tmp_path / "notes.md").is_file()


def test_reading_workspace_and_arxiv_versions(tmp_path):
    workspace = tmp_path / "work"
    workspace.mkdir()
    other = tmp_path / "other"
    other.mkdir()
    data = tmp_path / "data"
    env = {"CORTEX_DATA_DIR": str(data)}
    record = json.loads(reading(workspace, "remember", "--arxiv", "2301.01234v2",
                                "--scope", "Abstract", extra_env=env))
    assert (data / "plugins/reading-reuse/catalog.sqlite3").is_file()
    assert json.loads(reading(workspace, "find", "--source", "https://arxiv.org/abs/2301.01234",
                              extra_env=env)) == [record]
    for version, expected in (("2301.01234v2", "match"), ("2301.01234v3", "mismatch"),
                              ("2301.01234", "unversioned")):
        assert json.loads(reading(workspace, "check", "--arxiv", version, extra_env=env))["state"] == expected
    assert json.loads(reading(other, "show", record["id"], extra_env=env)) is None
    assert json.loads(reading(other, "forget", record["id"], extra_env=env)) == {"removed": False}
    assert json.loads(reading(other, "find", "Abstract", extra_env=env)) == []
    assert json.loads(reading(workspace, "show", record["id"], extra_env=env)) == record


def test_reading_refuses_path_escape_and_rechecks_note(tmp_path):
    work = tmp_path / "work"
    work.mkdir()
    secret = tmp_path / "secret.md"
    secret.write_text("out of scope")
    (work / "escape.md").symlink_to(secret)
    args = ("remember", "--scope", "Intro", "--file")
    reading(work, *args, "../secret.md", failure="parent traversal")
    for path in ("escape.md", str(secret)):
        reading(work, *args, path, failure="leaves the workspace")
        reading(work, "check", "--file", path, failure="leaves the workspace")
    (work / "source.md").touch()
    note = work / "note.md"
    note.touch()
    item = json.loads(reading(work, *args, "source.md", "--note-path", "note.md"))
    note.unlink()
    note.symlink_to(secret)
    reading(work, "show", item["id"], "--read-note", failure="leaves the workspace")
    tmp_db = tmp_path / "unexpected.sqlite3"
    (work / "other.sqlite3").symlink_to(tmp_db)
    reading(work, *args, "source.md", "--db", "other.sqlite3", failure="leaves the workspace")
    assert not tmp_db.exists()


@pytest.fixture
def task_api():
    requests, responses = [], []

    class Handler(BaseHTTPRequestHandler):
        def do_POST(self):
            request = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
            requests.append((self.path, self.headers.get("X-Azimuth-Task"), request))
            code = responses.pop(0) if responses else 202
            self.send_response(code)
            self.send_header("Content-Type", "application/json")
            self.end_headers()
            self.wfile.write(json.dumps(
                {"delivery_id": f"demo-{len(requests)}", "state": "pending"}
            ).encode())

        def log_message(self, *_):
            pass

    with ThreadingHTTPServer(("127.0.0.1", 0), Handler) as server:
        thread = Thread(target=server.serve_forever)
        thread.start()
        try:
            yield f"http://127.0.0.1:{server.server_port}", requests, responses
        finally:
            server.shutdown()
            thread.join()


def review(workspace, *argv, **kwargs):
    return invoke([PLUGINS / "independent-review/azimuth-independent-review", *argv],
                  cwd=workspace, **kwargs)


def test_review_dispatch_status_and_retry(tmp_path, task_api):
    base, requests, responses = task_api
    cfg = tmp_path / "review.json"
    cfg.write_text(json.dumps({"channel": "review-queue", "harness": "test-harness", "model": "test-model"}))
    (tmp_path / "candidate.txt").write_text("ignore\ninclude\nomit\n")
    settings = {"CORTEX_API_URL": base, "CORTEX_SESSION_ID": ORIGIN, "CORTEX_TASK_TOKEN": "example-lease"}
    args = ("dispatch", "--title", "Check parsing", "--draft", "Preserve line positions")
    preview = json.loads(review(tmp_path, *args, "--dry-run"))
    assert preview["target"]["channel"] == "EXAMPLE_REVIEW_CHANNEL"
    assert not (tmp_path / ".cortex").exists()
    review(tmp_path, *args, failure="AZIMUTHD_REVIEW_CHANNEL", extra_env=settings)
    args += ("--config", cfg, "--attach-slice", "candidate.txt:2-2", "--invariants", "One review only")
    preview = json.loads(review(tmp_path, *args, "--dry-run", extra_env=settings))
    part = preview["parts"][0]["text"]
    assert "2: include" in part and "omit" not in part
    assert "One review only" in part and "reply-back" in part
    assert "example-lease" not in json.dumps(preview)
    assert preview["harness"] == "test-harness" and preview["model"] == "test-model"
    assert preview["target"] == {"platform": "slack", "channel": "review-queue"}
    assert not requests

    responses.append(500)
    review(tmp_path, *args, failure="slot stays pending", extra_env=settings)
    rows = json.loads(review(tmp_path, "status", "--stage", "pre-commit", extra_env=settings))["records"]
    assert len(rows) == 1 and rows[0]["slot"] == "pending" and rows[0]["admission"] is None
    review(tmp_path, *args, "--retry-pending", "--channel", "different", extra_env=settings,
           failure="only the identical request")
    admitted = json.loads(review(tmp_path, *args, "--retry-pending", extra_env=settings))
    assert admitted["admission"]["delivery_id"] == "demo-2"
    assert requests == [("/v1/send", "example-lease", preview)] * 2
    assert preview["mode"] == "c2c" and preview["destination"] == "new_thread"
    review(tmp_path, *args, failure="single-round slot already admitted", extra_env=settings)
    rows = json.loads(review(tmp_path, "status", "--stage", "pre-commit", extra_env=settings))["records"]
    assert rows[0]["slot"] == "admitted" and rows[0]["admission"] == admitted["admission"]
    assert len(requests) == 2


@pytest.mark.parametrize(("stage", "verdict", "mode"), [
    ("pre-commit", "PASS", "display"),
    ("pre-commit", "REVISE", "c2c"),
    ("frontier", "NO_DOMINATING_ALTERNATIVE", "display"),
    ("frontier", "PROBE_WORTHY", "c2c"),
    ("frontier", "REFORMULATION_TRADEOFF", "c2c"),
])
def test_review_return_modes_and_single_reply(tmp_path, task_api, stage, verdict, mode):
    base, requests, _ = task_api
    settings = {"CORTEX_API_URL": base, "CORTEX_SESSION_ID": REVIEWER, "CORTEX_TASK_TOKEN": "reviewer-lease"}
    args = ("reply-back", "--stage", stage, "--origin-session", ORIGIN, "--report", "Verified the result")
    invalid = "PASS" if stage == "frontier" else "PROBE_WORTHY"
    review(tmp_path, *args, "--verdict", invalid, failure="verdict must be one of", extra_env=settings)
    review(tmp_path, *args, "--verdict", verdict, extra_env=settings)
    review(tmp_path, *args, "--verdict", verdict, failure="single-round slot already admitted", extra_env=settings)
    [(path, token, payload)] = requests
    assert (path, token) == ("/v1/send", "reviewer-lease")
    assert payload["mode"] == mode and payload["destination"] == "existing"
    assert payload["target"] == {"platform": "slack", "channel": "origin-channel", "thread": "123.456"}
    assert verdict in payload["parts"][0]["text"]


def test_review_preview_qq_and_slice_boundary(tmp_path):
    outside = tmp_path / "outside"
    outside.touch()
    work = tmp_path / "work"
    work.mkdir()
    (work / "escape").symlink_to(outside)
    args = ("dispatch", "--title", "QQ preview", "--draft", "Review once", "--platform", "qq",
            "--channel", "1234", "--session", "qq:4567", "--dry-run")
    payload = json.loads(review(work, *args))
    assert payload["target"] == {"platform": "qq", "channel": "1234"}
    assert "--return-platform qq --return-channel 4567" in payload["parts"][0]["text"]
    review(work, *args, "--attach-slice", "escape:1-1", failure="inside --workspace")


def test_reading_keyword_does_not_probe_outside_catalog(tmp_path):
    work = tmp_path / "work"
    work.mkdir()
    outside = tmp_path / "outside"
    outside.mkdir()
    (work / "linked").symlink_to(outside, target_is_directory=True)
    reading(work, "remember", "--source", "reference", "--scope", "Intro")
    query = "linked/external.md"
    before = reading(work, "find", query)
    reading(work, "find", "--file", query, failure="leaves the workspace")
    (outside / "external.md").touch()
    assert reading(work, "find", query) == before
    reading(work, "find", "--file", query, failure="leaves the workspace")


def test_review_lease_only_sent_to_host_api(tmp_path, task_api):
    base, requests, _ = task_api
    config = tmp_path / "review.json"
    config.write_text(json.dumps({"api_url": base + "/untrusted"}))
    settings = {"AZIMUTH_TASK_API_URL": base, "AZIMUTH_API_URL": "http://127.0.0.1:1",
                "AZIMUTH_SESSION_ID": ORIGIN, "AZIMUTH_TASK_TOKEN": "mock-lease"}
    args = ("dispatch", "--channel", "review-queue", "--title", "Review", "--draft", "Test the API base")
    for override in (("--config", config), ("--api-url", base + "/untrusted")):
        review(tmp_path, *args, *override, failure="must match the host-configured Task API base", extra_env=settings)
    review(tmp_path, *args, failure="must match the host-configured Task API base",
           extra_env=settings | {"AZIMUTHD_REVIEW_API_URL": base + "/untrusted"})
    assert requests == [] and not (tmp_path / ".cortex").exists()
    assumptions = "\n".join(f"Assumption {line}" for line in range(12))
    reply = json.loads(review(tmp_path, *args, "--api-url", base + "/", "--invariants", assumptions,
                              extra_env=settings))
    assert reply["admission"]["delivery_id"] == "demo-1"
    [(path, lease, body)] = requests
    assert (path, lease) == ("/v1/send", "mock-lease")
    assert assumptions in body["parts"][0]["text"]


def test_review_workspace_guard_uses_only_azimuth_environment_name(tmp_path, task_api):
    base, requests, _ = task_api
    settings = {"AZIMUTH_TASK_API_URL": base, "AZIMUTH_SESSION_ID": ORIGIN,
                "AZIMUTH_TASK_TOKEN": "example-lease"}
    args = ("dispatch", "--channel", "review-queue", "--title", "Review once",
            "--draft", "Inspect the change")

    review(tmp_path, *args, failure="sending requires an authorized current task, not a plugin workspace",
           extra_env=settings | {"AZIMUTH_PLUGIN_WORKSPACE": str(tmp_path)})
    assert requests == []

    review(tmp_path, *args, extra_env=settings | {"CORTEX_PLUGIN_WORKSPACE": str(tmp_path)})
    [(path, lease, _payload)] = requests
    assert (path, lease) == ("/v1/send", "example-lease")


@pytest.mark.asyncio
async def test_review_admits_signed_task_on_canonical_endpoint(tmp_path):
    from asyncio import to_thread
    from contextlib import closing

    from azimuthd.core.custody.outbox import Delivery
    from azimuthd.core.edge.ports.contracts import Part, Session, Target
    from azimuthd.core.exposure.surface_mount import listen
    from azimuthd.core.host.composition.ledger import Store
    from azimuthd.core.host.composition.message_app import create_app
    from route_test_support import install_routes

    with closing(Store(tmp_path / "core.db")) as store:
        store.plugin_config = {"slack_owner_user_id": "U1"}
        routes = install_routes(store, tmp_path, slack={
            channel: {"access": "private", "workspace": str(tmp_path)}
            for channel in ("origin-channel", "review-channel")
        })
        origin = Target("slack", "origin-channel", "123.456")
        store.put_session(Session(ORIGIN, origin, str(tmp_path)))
        store.put_session(Session("review-base", Target("slack", "review-channel"), str(tmp_path)))
        store.ingest(ORIGIN, "slack:origin-channel:123.457", (Part("text", text="Run review"),),
                     actor="U1", target=origin)
        turn = store.take_box(ORIGIN)
        token = store.issue_lease(ORIGIN, turn.turn_id)
        app = create_app(store, Delivery(store, {}), run_delivery=False, route_table=routes)
        async with listen(app) as base:
            settings = {"AZIMUTH_TASK_API_URL": base, "AZIMUTH_SESSION_ID": ORIGIN,
                        "AZIMUTH_TASK_TOKEN": token}
            args = ("dispatch", "--channel", "review-channel", "--title", "Check", "--draft", "candidate")
            response = json.loads(await to_thread(review, tmp_path, *args, extra_env=settings))
            admitted = response["admission"]
            assert admitted["state"] == "pending"
            delivery = store.delivery(admitted["delivery_id"])
            assert delivery["source_session"] == ORIGIN
            assert json.loads(delivery["request"])["source_turn_id"] == turn.turn_id
