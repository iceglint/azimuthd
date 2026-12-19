import os, sys
from event_support import bus, subscribe, start, done, emit
from azimuthd.core.host.lifecycle import job_runner as job
from azimuthd.core.events.bus.points import create, resolve, health, read_ref


def test_instance_and_runner(bus, monkeypatch):
    owner = bus.session("p")
    p = create(
        bus,
        owner,
        kind="job",
        subject="x",
        monitor_instance={"pid": os.getpid(), "start_time_ticks": job.proc(os.getpid())[1] + 1},
    )
    job.reconcile(bus, job.ExitProbePolicy(lambda p: True))
    assert not bus.db.execute("SELECT 1 FROM events").fetchone()
    job.reconcile(bus)
    job.reconcile(bus)
    assert [r[0] for r in bus.db.execute("SELECT type FROM events")] == ["job.publisher_lost"]
    r = job.run(bus, owner, "cmd", [sys.executable, "-c", "print('界'*1500)"])
    data = read_ref(bus, owner, r["source"], "exit")["payload"]
    assert data["exit_code"] == 0 and len(data["stdout_tail"].encode()) <= 1500
    monkeypatch.setattr(
        job.subprocess,
        "run",
        lambda *a, **kw: job.subprocess.CompletedProcess(
            [], 0, "InvocationID=" + "a" * 32 + "\nActiveState=active"
        ),
    )
    assert job.exited(dict(systemd_unit="a.service", invocation_id="b" * 32))
    assert not job.exited(dict(systemd_unit="a.service", invocation_id="a" * 32))


async def test_decision_and_health(bus):
    from azimuthd.core.authority.task_authority import grant_for
    from azimuthd.core.custody.outbox import Delivery
    from test_passive_c2c import Provider

    done(bus, start(bus))
    tid = start(bus, "c")
    owner = bus.session("c")
    from azimuthd.core.storage.task_authority import turn
    p = create(bus, owner, kind="decision", subject="choice", copy_parent=True,
               task_authority_id=turn(bus.db, "c", tid).task_id,
               grant=grant_for(bus, owner, turn_id=tid))
    assert len(health(bus, owner)["blocking"]) == 1
    done(bus, tid)
    resolve(
        bus,
        p["waitpoint_id"],
        token=p["callback_token"],
        subject="choice",
        type="decision.resolved",
        event_id="ok",
        payload={"answer": "yes"},
    )
    delivery = Delivery(bus, {"slack": Provider()})
    assert await delivery.once()
    assert not bus.take_box("p")
    assert (
        bus.db.execute("SELECT state FROM inbox WHERE session_id='p' AND kind='c2c'").fetchone()[0]
        == "buffered"
    )
    box = bus.take_box("c")
    assert "decision.resolved" in box.items[0].parts[0].text
    bus.consumed(box.turn_id, [box.items[0].item_id])
    done(bus, box.turn_id)
    assert health(bus, owner)["stats"][0]["suspected_false_positive"] == 1
    assert not health(bus, bus.session("other"))["stats"]


def test_log_tail_never_overrides_exit(bus):
    owner = bus.session("p")
    for rc in (0, 7):
        r = job.run(
            bus,
            owner,
            str(rc),
            [
                sys.executable,
                "-c",
                f"import sys; print('activity.log'); print('activity.log',file=sys.stderr);sys.exit({rc})",
            ],
        )
        job.reconcile(bus)
        fact = read_ref(bus, owner, r["source"], "exit")
        assert fact["type"] == ("job.failed" if rc else "job.completed")
        assert fact["payload"]["exit_code"] == rc and "activity.log" not in str(fact)
        assert bus.db.execute("SELECT count(*) FROM events WHERE source=?", (r["source"],)).fetchone()[0] == 1


def test_reconcile_recovers_spooled_exit_instead_of_publisher_lost(bus, tmp_path, monkeypatch):
    import hashlib
    import json
    import os
    from azimuthd.core.events.bus import job_monitor
    from event_support import start
    turn = start(bus)
    monitor = dict(pid=os.getpid(),start_time_ticks=job_monitor.proc(os.getpid())[1])
    invocation = 'e'*32
    reg = job_monitor.register_local(bus,bus.session('p'),turn,
           dict(request_key='spooled',monitor_instance=monitor,invocation_id=invocation,
                callback_hash=hashlib.sha256(b'test').hexdigest(),command_digest='a'*64))
    receipt = dict(subject=reg['subject'], monitor_instance=monitor, type='job.completed',
                   event_id='exit',payload={'exit_code':0,'summary':'committed before callback'})
    root = tmp_path/'data-workspace'/'.azimuth-local-jobs'
    root.mkdir(parents=True, exist_ok=True)
    (root/(invocation+'.json')).write_text(json.dumps(receipt),encoding='utf-8')
    monkeypatch.setattr(job_monitor,'exited',lambda i:i==monitor)
    assert not bus.db.execute("SELECT 1 FROM events WHERE type='job.completed'").fetchone()
    job_monitor.reconcile(bus)
    assert bus.db.execute("SELECT type FROM events WHERE source=?",(reg['source'],)).fetchone()[0]=='job.completed'
    assert not bus.db.execute("SELECT 1 FROM events WHERE type='job.publisher_lost'").fetchone()


def test_json_expanded_outcome_stays_in_budget_and_transient_reads_defer(bus,tmp_path,monkeypatch):
    import hashlib
    import json
    import os
    from azimuthd.core.events.bus import job_monitor
    from azimuthd.core.host.lifecycle.job_runner import encode_outcome
    from event_support import start
    turn = start(bus)
    instance = dict(pid=os.getpid(),start_time_ticks=job_monitor.proc(os.getpid())[1])
    inv = 'f'*32
    reg = job_monitor.register_local(bus,bus.session('p'),turn,
            dict(request_key='expanded',monitor_instance=instance,invocation_id=inv,
                 callback_hash=hashlib.sha256(b'fixture').hexdigest(),command_digest='b'*64))
    body = dict(event_id='exit',subject=reg['subject'],monitor_instance=instance,type='job.failed',
                payload={'exit_code':7,'stdout_tail':'\x00'*1500,'stderr_tail':'\x00'*1500})
    assert len(json.dumps(body).encode())>job_monitor.OUTCOME_LIMIT
    raw = encode_outcome(body)
    assert len(raw)<=job_monitor.OUTCOME_LIMIT and json.loads(raw)['payload']['exit_code']==7
    (tmp_path/'data-workspace'/'.azimuth-local-jobs'/(inv+'.json')).write_bytes(raw)
    monkeypatch.setattr(job_monitor,'exited',lambda _: True)
    original = os.open
    first = True
    def intermittent(path,*args,**kwargs):
        nonlocal first
        if first and path==inv+'.json':
            first = False
            raise OSError('transient fixture read')
        return original(path,*args,**kwargs)
    monkeypatch.setattr(os,'open',intermittent)
    job_monitor.reconcile(bus)
    assert bus.db.execute("SELECT state FROM event_waitpoints WHERE waitpoint_id=?",(reg['waitpoint_id'],)).fetchone()[0]=='open'
    job_monitor.reconcile(bus)
    assert bus.db.execute("SELECT type FROM events WHERE source=?",(reg['source'],)).fetchone()[0]=='job.failed'


def test_missing_job_workspace_fails_before_registration(bus,tmp_path):
    import hashlib
    import os
    import pytest
    from azimuthd.core.events.bus import job_monitor
    from event_support import start
    turn = start(bus)
    (tmp_path/'data-workspace').rmdir()
    instance = dict(pid=os.getpid(),start_time_ticks=job_monitor.proc(os.getpid())[1])
    with pytest.raises(ValueError,match='local_job_receipt_directory_unavailable'):
        job_monitor.register_local(bus,bus.session('p'),turn,
                     dict(request_key='missing-data',monitor_instance=instance,invocation_id='c'*32,
                          callback_hash=hashlib.sha256(b'fixture').hexdigest(),command_digest='c'*64))
    assert not bus.db.execute('SELECT 1 FROM event_waitpoints').fetchone()


def test_local_job_cli_delivers_real_exit_to_parked_session(bus, monkeypatch):
    """The CLI launches a real process; the wrapper publishes to an isolated Core."""
    import json
    import subprocess
    import threading
    import time
    import uvicorn
    from azimuthd.core.host.composition.message_app import create_app
    from azimuthd.core.custody.outbox.delivery import Delivery
    from azimuthd.core.host.composition.ledger import Store
    from azimuthd.core.events.bus.subscriptions import change
    from azimuthd.core.storage.task_authority import turn

    tid = start(bus)
    lease = bus.issue_lease("p", tid)
    monkeypatch.setenv("AZIMUTH_TASK_TOKEN", lease)
    monkeypatch.chdir(bus.session("p").workspace)
    servers = []

    def serve():
        from contextlib import closing
        with closing(Store(bus.path)) as view:
            view.plugin_config = bus.plugin_config
            app = create_app(view, Delivery(view, {}), run_delivery=False)
            server = uvicorn.Server(uvicorn.Config(app, host="127.0.0.1", port=0, log_level="error"))
            servers.append(server)
            server.run()

    # The server owns an independent SQLite connection and a kernel-assigned port.
    thread = threading.Thread(target=serve, daemon=True)
    thread.start()
    try:
        deadline = time.monotonic() + 35
        while not (servers and servers[0].started):
            assert thread.is_alive() and time.monotonic() < deadline
            time.sleep(.02)
        server = servers[0]
        port = server.servers[0].sockets[0].getsockname()[1]
        completed = subprocess.run([sys.executable, "-m", "azimuthd.core.host.lifecycle.cli",
                                    "job", "submit", "--request-key", "e2-real-local",
                                    "--api-url", f"http://127.0.0.1:{port}", "--",
                                    "/usr/bin/printf", "e2-local-job-ok"],
                                   check=True, capture_output=True, text=True, timeout=40)
        handle = json.loads(completed.stdout)
        key = handle["waitpoint_id"]
        session = bus.session("p")
        reg = change(bus, session, session, dict(type="job.completed", source=handle["source"],
                     subject=handle["subject"], waitpoint_id=key, wait_mode="blocking", wait_key="e2-job"),
                     task_authority_id=turn(bus.db, "p", tid).task_id)
        done(bus, tid)
        deadline = time.monotonic() + 35
        while not (wake := bus.take_box("p")):
            assert time.monotonic() < deadline, "job did not naturally wake subscriber"
            time.sleep(.03)
        row = bus.db.execute("""SELECT p.state AS point_state,e.event_id,e.payload,m.state AS match_state
            FROM event_waitpoints p JOIN events e USING(waitpoint_id)
            JOIN event_matches m ON (m.source,m.event_id)=(e.source,e.event_id)
            WHERE p.waitpoint_id=? AND e.type='job.completed' AND m.subscription=?""",
            (key, reg["id"])).fetchone()
        assert row["point_state"] == "resolved"
        assert row["match_state"] == "admitted"
        result = json.loads(row["payload"])
        assert result["stdout_tail"] == "e2-local-job-ok"
        assert result["exit_code"] == 0
        bus.consumed(wake.turn_id, [item.item_id for item in wake.items])
        done(bus, wake.turn_id)
        assert bus.db.execute("SELECT state FROM turns WHERE turn_id=?", (wake.turn_id,)).fetchone()[0] == "completed"
    finally:
        if servers:
            servers[0].should_exit = True
        thread.join(timeout=5)
