import json
from contextlib import closing
from pathlib import Path
import sqlite3
import subprocess

import pytest

from azimuthd.core.host.lifecycle.cli import main
from azimuthd.core.edge.ports.contracts import Session, Target
from azimuthd.plugins.dreaming.dispatcher import CallableRunner
from azimuthd.plugins.dreaming.engine import DreamEngine
from azimuthd.plugins.dreaming.probes import PROBES
from azimuthd.plugins.dreaming.schema import DreamConfig, DreamJobSpec
from azimuthd.core.host.composition.event_sdk import EventClient, DREAM_RUN_COMPLETED
from azimuthd.core.host.composition.ledger import Store


def history(root, **options):
    path = root / "messages.jsonl"
    path.touch()
    return DreamJobSpec(id="mem", template="group_memory", path=path, **options)


def test_gate_dispatch_rollback_events(tmp_path):
    job = history(tmp_path, cooldown_seconds=60, max_runs_per_day=1)
    calls, clock = [], [100]
    config = DreamConfig(jobs=[job], event_db=tmp_path / "core.db")
    engine = DreamEngine(
        config,
        tmp_path / "state",
        runner=CallableRunner(calls.append),
        clock=lambda: clock[0],
    )
    with closing(Store(config.event_db)) as store:
        store.put_session(Session("worker", Target("slack", "group"), str(tmp_path)))
        EventClient(store=store, session_id="worker").subscribe(
            {"type": DREAM_RUN_COMPLETED}
        )
    assert engine.run("mem")["reason"] == "no_delta" and calls == []
    job.path.write_text('{"text":"A"}\n{"text":')
    assert engine.run("mem", dry_run=True)["request"]["items"] == [{"text": "A"}]
    first = engine.run("mem")
    assert (
        first["status"] == "completed"
        and Path(first["report_path"]).with_suffix(".md").is_file()
    )
    with closing(Store(config.event_db)) as store:
        assert DREAM_RUN_COMPLETED in store.take_box("worker").items[0].parts[0].text
    with job.path.open("a") as f:
        f.write('"B"}\n')
    assert engine.run("mem")["reason"] == "cooldown"
    clock[0] += 61
    assert engine.run("mem")["reason"] == "daily_quota"
    second = engine.run("mem", force=True)
    assert calls[0]["session"] != calls[1]["session"] and calls[1]["items"] == [
        {"text": "B"}
    ]
    engine.rollback("mem", second["run_id"])
    assert engine.plan("mem")["count"] == 1
    with pytest.raises(ValueError):
        engine.rollback("mem", second["run_id"])


def test_probe_git_and_buffer(tmp_path):
    repo = tmp_path / "repo"
    subprocess.run(["git", "init", "-q", repo], check=True)
    (repo / "a").write_text("hello")
    subprocess.run(["git", "-C", repo, "add", "a"], check=True)
    subprocess.run(
        [
            "git",
            "-C",
            repo,
            "-c",
            "user.email=t@example.org",
            "-c",
            "user.name=Test",
            "commit",
            "-qm",
            "init",
        ],
        check=True,
    )
    project = DreamJobSpec(id="repo", template="project", path=repo)
    delta = PROBES["git"].inspect(project, {})
    assert delta.items[0]["path"] == "a"
    assert not PROBES["git"].inspect(project, delta.cursor).has_changes
    job = DreamJobSpec(id="pref", template="preference", path=tmp_path / "buffer.db")
    with closing(sqlite3.connect(job.path)) as db:
        db.execute("CREATE TABLE preference_materials(status TEXT, text TEXT)")
        db.executemany(
            "INSERT INTO preference_materials VALUES(?,?)",
            [("pending", "retain"), ("done", "old")],
        )
        db.commit()
    assert PROBES["buffer"].inspect(job, {}).items[0]["text"] == "retain"


def test_session_probe_active_and_worker_failure(tmp_path):
    path = tmp_path / "core.db"
    job = history(tmp_path, session_id="s", core_db=path)
    job.path.write_text("{}\n")

    def fail(request):
        raise ValueError("runner failed")

    engine = DreamEngine(
        DreamConfig(jobs=[job]), tmp_path / "state", runner=CallableRunner(fail)
    )
    with closing(Store(path)) as store:
        store.put_session(Session("s", Target("slack", "group"), str(tmp_path)))
        store.db.execute(
            "INSERT INTO turns(turn_id,session_id,box_id,state,started) VALUES('t','s','b','running',1)"
        )
        assert engine.run("mem", force=True)["reason"] == "active_turn"
        by_route = job.model_copy(
            update={
                "session_id": None,
                "target": {"platform": "slack", "channel": "group"},
            }
        )
        routed = DreamEngine(DreamConfig(jobs=[by_route]), tmp_path / "routed")
        assert routed.run("mem")["reason"] == "active_turn"
        store.db.execute("UPDATE turns SET finished=2,state='completed'")
    session = DreamJobSpec(id="s", template="preference", probe="session", path=path)
    assert PROBES["session"].inspect(session, {}).items[0]["turn_id"] == "t"
    result = engine.run("mem")
    assert result["status"] == "failed" and not engine.status("mem").get("cursor")


def test_config_cli_and_invalid_ids(tmp_path, capsys):
    config = tmp_path / "jobs.yaml"
    config.write_text(
        "jobs:\n  - id: group\n    template: group_memory\n    path: history.jsonl\n"
    )
    (tmp_path / "history.jsonl").write_text("{}\n")
    for args in [
        ("list",),
        ("plan", "group"),
        ("status",),
        ("run", "group", "--dry-run"),
    ]:
        main(
            [
                "dream",
                *args,
                "--config",
                str(config),
                "--state-dir",
                str(tmp_path / "state"),
                "--json",
            ]
        )
        assert json.loads(capsys.readouterr().out) is not None
    engine = DreamEngine(
        DreamConfig.load(config),
        tmp_path / "state",
        runner=CallableRunner(lambda r: "done"),
    )
    engine.run("group")
    main(
        [
            "dream",
            "rollback",
            "group",
            "--config",
            str(config),
            "--state-dir",
            str(tmp_path / "state"),
            "--json",
        ]
    )
    assert json.loads(capsys.readouterr().out)["cursor"] == {}
    with pytest.raises(ValueError):
        DreamJobSpec(id="../outside", template="project", path=tmp_path)


def test_http_dispatch_resumes_same_delivery_until_worker_finishes(
    tmp_path, monkeypatch
):
    from azimuthd.core.authority.task_authority import grant_for
    from azimuthd.core.edge.ports.contracts import Part
    from http.server import BaseHTTPRequestHandler, HTTPServer
    from threading import Thread

    seen = []
    core = tmp_path / "core.db"

    class API(BaseHTTPRequestHandler):
        def do_POST(self):
            body = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
            token = self.headers.get("X-Azimuth-Task")
            seen.append((self.path, token, body))
            with closing(Store(core)) as host:
                try:
                    context = host.lease(token)
                    grant = grant_for(host, host.session(context['session_id']), context=context)
                    if not grant.allows('c2c_send', 'slack:example'):
                        raise PermissionError
                except PermissionError:
                    self.send_error(403)
                    return
            self.send_response(202)
            self.end_headers()
            self.wfile.write(b'{"delivery_id":"d"}')

        def log_message(self, *args):
            pass

    with HTTPServer(("127.0.0.1", 0), API) as server:
        thread = Thread(target=server.serve_forever, daemon=True)
        thread.start()
        try:
            monkeypatch.delenv("AZIMUTH_TASK_HTTP_PROXY", raising=False)
            job = history(
                tmp_path,
                core_db=core,
                target={"platform": "slack", "channel": "example"},
                api_url=f"http://127.0.0.1:{server.server_port}",
            )
            job.path.write_text("{}\n")
            cfg = DreamConfig(jobs=[job])
            engine = DreamEngine(cfg, tmp_path / "state")
            with closing(Store(core)) as db:
                db.put_session(
                    Session("worker", Target("slack", "example"), str(tmp_path))
                )
                db.plugin_config = {'authority_policy': {'aliases': {'slack:operator': 'owner'}}}
                caller = Target('slack', 'example', 'control-thread')
                db.put_session(Session('caller', caller, str(tmp_path)))
                db.ingest('caller', 'start', (Part('text', text='launch Dreaming'),), actor='operator', target=caller)
                turn = db.take_box('caller')
                token = db.issue_lease('caller', turn.turn_id)
                monkeypatch.setenv('AZIMUTH_TASK_TOKEN', token)
                receipt = engine.run("mem")
                assert receipt["status"] == "pending"
                path, sent_token, payload = seen[0]
                assert path == "/v1/send" and sent_token == token
                assert payload["request_key"] == receipt["run_id"]
                request_file = tmp_path / "state" / "runs" / receipt["run_id"] / "request.json"
                assert json.loads(request_file.read_text())["items"] == [{}]
                assert str(request_file) in payload["parts"][0]["text"]
                assert payload["parts"][0]["kind"] == "markdown"
                assert (
                    payload["mode"] == "c2c" and payload["destination"] == "new_thread"
                )
                engine = DreamEngine(cfg, tmp_path / "state")
                assert engine.run("mem") == receipt and not engine.status("mem").get(
                    "cursor"
                )
                db.db.execute(
                    """INSERT INTO deliveries(delivery_id,source_session,request_key,target,
                  parts,mode,state,due,created,updated,target_item)
                  VALUES('d','worker','k','{}','[]','c2c','delivered',1,1,1,'i')"""
                )
                db.db.execute(
                    """INSERT INTO inbox(item_id,session_id,source_key,kind,mode,parts,state,
                    created,target,turn_id) VALUES('i','worker','k','c2c','queue','[]','completed',1,'{}','t')"""
                )
                db.db.execute(
                    """INSERT INTO turns(turn_id,session_id,box_id,state,started,finished)
                    VALUES('t','worker','box','completed',1,2)"""
                )
                assert engine.run("mem")["status"] == "completed"
                assert engine.status("mem")["cursor"]["offset"] == 3
                assert len(seen) == 1
        finally:
            server.shutdown()
            thread.join()


def test_bad_source_emits_failure_without_advancing(tmp_path):
    job = history(tmp_path)
    job.path.write_text("invalid json\n")
    cfg = DreamConfig(jobs=[job], event_db=tmp_path / "events.db")
    engine = DreamEngine(cfg, tmp_path / "state")
    result = engine.run(job.id)
    assert result["status"] == "failed"
    assert not engine.status(job.id).get("cursor")
    with closing(Store(cfg.event_db)) as store:
        assert (
            store.db.execute("SELECT type FROM events").fetchone()[0]
            == "dream.run.failed"
        )








def test_git_probe_limits_subdirectory_to_its_own_tree(tmp_path):
    def git(*args):
        subprocess.run(["git", "-C", tmp_path, "-c", "user.name=Test",
                        "-c", "user.email=test@example.org", *args], check=True)

    git("init", "-q")
    workspace = tmp_path / "workspace"
    workspace.mkdir()
    inside = workspace / "inside.txt"
    inside.write_text("first")
    sibling = tmp_path / "sibling"
    sibling.mkdir()
    outside = sibling / "outside.txt"
    outside.write_text("first")
    git("add", ".")
    git("commit", "-qm", "initial")
    job = DreamJobSpec(id="subtree", template="workspace-tidy", path=workspace)
    initial = PROBES["git"].inspect(job, {})
    assert initial.has_changes and [item["path"] for item in initial.items] == ["inside.txt"]
    assert initial.items[0]["age_seconds"] is not None

    outside.write_text("second")
    git("commit", "-qam", "outside only")
    external = PROBES["git"].inspect(job, initial.cursor)
    assert not external.has_changes and external.items == []

    inside.write_text("second")
    git("commit", "-qam", "inside only")
    internal = PROBES["git"].inspect(job, initial.cursor)
    assert internal.has_changes and [item["path"] for item in internal.items] == ["inside.txt"]
    assert internal.items[0]["age_seconds"] is not None
