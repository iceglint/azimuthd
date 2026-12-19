from contextlib import closing
import asyncio
import json
import pytest
from event_support import bus, emit
from azimuthd.core.edge.ports.contracts import Part
from azimuthd.core.events.bus.wait import wait, claim, poll
from azimuthd.core.host.composition.ledger import Store
from azimuthd.core.events.bus.settlement import prune
import time

SPEC = dict(wait_key="join", combinator="all", members=[dict(type="job.anomaly"), dict(type="job.completed")])


async def test_signal_and_yield(bus):
    owner = bus.session("p")
    task = asyncio.create_task(wait(bus, owner, SPEC))
    await asyncio.sleep(0)
    other = Store(bus.path)
    try:
        emit(other, 1, "job.anomaly")
        other.ingest("p", "human", (Part("text", text="interrupt"),))
        yielded = await asyncio.wait_for(task, 2)
        assert yielded["status"] == "yielded"
        emit(other, 2)
        row = bus.db.execute("SELECT * FROM inbox WHERE actor='cortex:event'").fetchone()
        assert json.loads(row["source_context"])["event_subscription"] == yielded["subscription_id"]
        assert "job.anomaly" in row["parts"]
    finally:
        other.close()


async def test_prior_input_wins(bus):
    from event_support import done

    bus.ingest("p", "human", (Part("text", text="interrupt"),))
    emit(bus, 1)
    assert (await wait(bus, bus.session("p"), dict(wait_key="first", type="job.completed")))[
        "status"
    ] == "yielded"
    human = bus.take_box("p")
    assert [item.source_id for item in human.items] == ["human"]
    bus.consumed(human.turn_id, [item.item_id for item in human.items])
    done(bus, human.turn_id)
    continuation = bus.take_box("p")
    assert len(continuation.items) == 1
    assert "job.completed" in continuation.items[0].parts[0].text


def test_reconnect_pin_ack(bus):
    owner = bus.session("p")
    key, old = claim(bus, owner, SPEC)
    emit(bus, 1, "job.anomaly", retry_until=time.time())
    emit(bus, 2)
    other = Store(bus.path)
    try:
        prune(other, now=time.time() + 90000)
        same, new = claim(other, owner, SPEC)
        assert same == key and new > old
        with pytest.raises(ValueError):
            poll(bus, owner, key, old, ack=True)
        assert len(poll(other, owner, key, new)["settled"]) == 2
        assert poll(other, owner, key, new, ack=True)["status"] == "completed"
    finally:
        other.close()


def test_cli_job_wait_ack_health_and_audit(bus, capsys):
    import os, sys, subprocess
    from pathlib import Path
    from azimuthd.core.host.lifecycle import cli

    env = dict(os.environ, PYTHONPATH=str(Path(__file__).resolve().parents[2] / "src"))

    def invoke(module, *args):
        proc = subprocess.run(
            [sys.executable, "-m", module, *args], env=env, capture_output=True, text=True, timeout=40
        )
        assert proc.returncode == 0, proc.stderr
        return json.loads(proc.stdout)

    def ctl(name, spec=None):
        cli.main([
            "events",
            name,
            "--db",
            bus.path,
            "--session-id",
            "p",
            *(["--spec", json.dumps(spec)] if spec else []),
        ])
        return json.loads(capsys.readouterr().out)

    invoke(
        "azimuthd.core.host.lifecycle.job_runner",
        bus.path,
        "p",
        "cli-job",
        "--",
        sys.executable,
        "-c",
        'print("done")',
    )
    value = ctl("wait", dict(type="job.completed", subject="cli-job", wait_key="cli"))
    assert value["settled"][0]["payload"]["stdout_tail"] == "done\n"
    assert ctl("health")["blocking"]
    assert ctl("ack", {k: value[k] for k in ("subscription_id", "claim_generation")})["status"] == "completed"
    assert not ctl("health")["blocking"]
    cli.main(["wakeups", "audit-zombies", "--db", bus.path])
    assert json.loads(capsys.readouterr().out) == []


def test_ack_before_yield(bus):
    owner = bus.session("p")
    k, g = claim(bus, owner, dict(wait_key="job", type="job.completed"))
    emit(bus, 1)
    assert poll(bus, owner, k, g)["status"] == "ready"
    bus.ingest("p", "human", (Part("text", text="later"),))
    assert poll(bus, owner, k, g, ack=True)["status"] == "completed"
    assert len(bus.take_box("p").items) == 1


def test_c2c_only_yields(bus):
    owner = bus.session("p")
    k, g = claim(bus, owner, dict(wait_key="answer", type="user.replied", subject="p"))
    bus.ingest("p", "urgent", (Part("text", text="interrupt"),), kind="c2c")
    assert poll(bus, owner, k, g)["status"] == "yielded"

    def state():
        return bus.db.execute("SELECT state FROM event_subscriptions WHERE id=?", (k,)).fetchone()[0]

    assert state() == "active"
    bus.ingest("p", "human", (Part("text", text="answer"),))
    assert state() == "completed"


@pytest.mark.parametrize("ready", [False, True])
def test_resume_after_harness_failure(bus, ready):
    from event_support import start

    tid = start(bus)
    owner = bus.session("p")
    k, g = claim(bus, owner, SPEC)
    emit(bus, 1, "job.anomaly")
    if ready:
        emit(bus, 2)
        assert poll(bus, owner, k, g)["status"] == "ready"
    bus.fail_turn(tid, {"code": "transport"}, unknown=ready)
    with closing(Store(bus.path)) as resumed:
        same, new = claim(resumed, owner, SPEC)
        assert same == k and new > g
        if not ready:
            emit(resumed, 2)
        assert len(poll(resumed, owner, k, new)["settled"]) == 2
        assert poll(resumed, owner, k, new, ack=True)["status"] == "completed"
        assert (
            resumed.db.execute("SELECT count(*) FROM events WHERE type='session.failed'").fetchone()[0] == 1
        )


def test_new_dispatch_does_not_claim_failed_run(bus):
    from event_support import start

    tid = start(bus)
    owner = bus.session("p")
    k, g = claim(bus, owner, SPEC)
    run = bus.db.execute("SELECT run_id FROM turns WHERE turn_id=?", (tid,)).fetchone()[0]
    emit(bus, 1, "job.anomaly")
    bus.fail_turn(tid, {"code": "connection"})
    with pytest.raises(ValueError):
        poll(bus, owner, k, g)
    start(bus, key="next")
    fresh, _ = claim(bus, owner, SPEC)
    assert fresh != k
    restored, new = claim(bus, owner, {**SPEC, "resume_run_id": run})
    assert restored == k and new > g
    emit(bus, 2)
    assert poll(bus, owner, fresh, 1) is None
    assert len(poll(bus, owner, restored, new)["settled"]) == 2


@pytest.mark.parametrize('synchronous',[False,True])
@pytest.mark.parametrize('explicit_first',[False,True])
def test_wait_replay_preserves_effective_failure_policy(bus,synchronous,explicit_first):
    from azimuthd.core.events.bus.barrier import LEGACY_FAILURES, DEFAULT_FAILURES, failure_digest, normalize, wait_digest
    from azimuthd.core.events.bus.subscriptions import change, _options
    owner = bus.session('p')
    spec = SPEC | {'fail_fast':True}
    explicit = spec | {'fail_types':LEGACY_FAILURES}
    first, other = (explicit,spec) if explicit_first else (spec,explicit)
    def register(spec):
        return claim(bus,owner,spec)[0] if synchronous else change(bus,owner,owner,spec)['id']
    ident = register(first)

    # Seed the legacy digest (both forms used legacy defaults in the digest).
    opts,members,fields = normalize(first,'p')
    legacy = failure_digest(['p',members,'all','blocking',LEGACY_FAILURES,True,None,True])
    bus.db.execute('UPDATE event_subscriptions SET selector_digest=? WHERE id=?',
                   (wait_digest(legacy,None if synchronous else _options(opts)),ident))
    assert register(first)==ident
    with pytest.raises(ValueError,match='request_key_conflict'):
        register(other)
    equivalent = LEGACY_FAILURES if explicit_first else DEFAULT_FAILURES
    assert register(spec | {'fail_types':list(reversed(equivalent))})==ident
