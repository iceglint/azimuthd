import json
import time
import pytest
from dataclasses import replace
from event_support import bus, subscribe, emit, start, done, Part
from azimuthd.core.events.bus.subscriptions import cancel
from azimuthd.core.events.bus.settlement import prune
from azimuthd.core.custody.outbox.lead_handoff import commit
from azimuthd.core.custody.outbox import Delivery, Egress
from test_passive_c2c import Provider, buffer, state as inbox_state


def state(bus, sid="p"):
    return bus.db.execute(
        "SELECT state FROM event_runs WHERE session_id=? ORDER BY started DESC LIMIT 1", (sid,)
    ).fetchone()[0]


def test_cancel_expiry_buffered_and_user_reply(bus):
    tid = start(bus)
    sub = subscribe(bus, type="job.completed")
    done(bus, start(bus, "c"))
    passive = buffer(bus, "fyi", source="c", sid="p")
    assert inbox_state(bus, passive) == "buffered"
    done(bus, tid)
    assert state(bus) == "waiting"
    cancel(bus, bus.session("p"), sub["id"])
    assert state(bus) == "settled"
    again = bus.ingest("p", "again", (Part("text", text="start"),), actor="U1")
    box = bus.take_box("p")
    assert [item.item_id for item in box.items] == [passive, again]
    tid = box.turn_id
    bus.consumed(tid, [passive, again])
    subscribe(bus, type="job.completed", expires=time.time() + 1)
    done(bus, tid)
    prune(bus, now=time.time() + 5)
    assert state(bus) == "settled"
    tid = start(bus, key="next")
    subscribe(bus, type="user.replied", wait_mode="blocking")
    done(bus, tid)
    assert state(bus) == "waiting"
    reply = bus.ingest("p", "reply", (Part("text", text="ok"),), actor="U1")
    assert [item.item_id for item in bus.take_box("p").items] == [reply]


@pytest.mark.parametrize("admitted,failed", [(True, False), (False, False), (True, True)])
async def test_c2c_inbox_only(bus, admitted, failed):
    tid = start(bus, "c")
    db = bus.db
    run = db.execute("SELECT run_id FROM turns WHERE turn_id=?", (tid,)).fetchone()[0]
    subscribe(bus, types=["session.settled", "session.failed"], subject="c", run_id=run)
    did = Egress(bus).send("c", "k", bus.session("p").target, (Part("text", text="urgent"),),
                           mode="c2c", request={"source_turn_id": tid, "target_session": "p"})
    if failed:
        bus.fail_turn(tid, {"code": "test"})
    else:
        done(bus, tid)
        assert not bus.take_box("p")
    if admitted:
        await Delivery(bus, {"slack": Provider()}).once()
        assert bus.delivery(did)["state"] == "delivered"
    else:
        bus.set_delivery(did, "delivery_failed")
    # An independent terminal observation and the child's report cannot
    # acquire one another's task authority. Check both, in inbox order.
    if failed or not admitted:
        notice = bus.take_box("p")
        (event,) = notice.items
        data = json.loads(event.parts[0].text)
        assert data["type"] == ("session.failed" if failed else "session.settled")
        assert data["payload"]["run_id"] == run
        bus.consumed(notice.turn_id, [event.item_id])
        done(bus, notice.turn_id)
    if admitted:
        report = bus.take_box("p")
        (item,) = report.items
        assert item.item_id == bus.delivery(did)["target_item"]
        assert item.kind == "c2c" and item.parts[-1].text == "urgent"
        bus.consumed(report.turn_id, [item.item_id])
        done(bus, report.turn_id)
    assert not bus.take_box("p")
    assert (
        db.execute(
            "SELECT count(*) FROM events WHERE run_id=? AND type IN ('session.settled','session.failed')",
            (run,),
        ).fetchone()[0]
        == 1
    )
    assert not subscribe(bus, subject="c", type="session.settled", run_id="next")["settled_immediately"]


@pytest.mark.parametrize("public", [False, True])
def test_lead_reprojection(bus, public):
    subscribe(bus, type="job.completed")
    emit(bus, 1)
    if public:
        bus.put_session(replace(bus.session("new"), config=dict(public=True)))
    with bus.tx():
        commit(bus, "p", "new", bus.session("new").target, "handover")
    assert not bus.take_box("p")
    assert bool(bus.take_box("new")) != public
    assert bool(bus.db.execute("SELECT * FROM event_quarantine").fetchone()) == public


def test_exact_child_terminal_wait_and_staged_blocker(bus):
    from azimuthd.core.events.bus.subscriptions import change

    tid = start(bus, "c")
    parent = bus.session("p")
    run = bus.db.execute("SELECT run_id FROM turns WHERE turn_id=?", (tid,)).fetchone()[0]
    reg = change(bus, parent, parent, {"type": "session.settled", "subject": "c",
                                       "run_id": run, "once": True})
    item = bus.ingest("c", "later", (Part("text", text="file"),), preparing=True)
    done(bus, tid)
    assert not bus.take_box("p")
    bus.prepared(item, (Part("text", text="ready"),))
    box = bus.take_box("c")
    bus.consumed(box.turn_id, [item])
    done(bus, box.turn_id)
    assert len(bus.take_box("p").items) == 1
    assert bus.db.execute("SELECT state FROM event_subscriptions WHERE id=?", (reg["id"],)).fetchone()[0] == "completed"


@pytest.mark.parametrize("partial", [False, True])
def test_transfer_timeout(bus, partial):
    from azimuthd.core.events.bus.settlement import drain

    sub = subscribe(
        bus,
        combinator="all",
        members=[dict(type="job.completed", subject=str(i)) for i in range(2)],
        timeout_at=time.time() + 5,
    )
    if partial:
        emit(bus, 0)
    drain(bus, now=time.time() + 10)
    with bus.tx():
        commit(bus, "p", "new", bus.session("new").target, "timeout")
    assert not bus.take_box("p")
    box = bus.take_box("new")
    assert box and len(box.items) == 1
    data = json.loads(box.items[0].parts[0].text)
    assert data["mode"] == "timeout" and len(data["settled"]) == int(partial)
    assert len(data["pending"]) == 2 - int(partial)
    assert (
        bus.db.execute("SELECT manager FROM event_subscriptions WHERE id=?", (sub["id"],)).fetchone()[0]
        == "new"
    )
