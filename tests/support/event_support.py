import pytest
from azimuthd.core.edge.ports.contracts import Session, Target, Part, TurnResult
from azimuthd.core.custody.outbox import Egress
from azimuthd.core.host.composition.ledger import Store
from azimuthd.core.events.bus.routing import publish
from azimuthd.core.events.bus.subscriptions import change


@pytest.fixture
def bus(tmp_path):
    (tmp_path / "data-workspace").mkdir()
    store = Store(tmp_path / "events.db")
    for sid in ("p", "c", "other", "new"):
        cfg = {"owner_user_id": "U1"}
        if sid == "c":
            cfg["c2c_parent_session_id"] = "p"
        store.put_session(Session(sid, Target("slack", "C1", sid), str(tmp_path), config=cfg))
    yield store
    store.close()


def subscribe(bus, sid="p", **spec):
    session = bus.session(sid)
    return change(bus, session, session, spec)


def emit(bus, key, typ="job.completed", **kw):
    return publish(
        bus, source="runner", event_id=typ + str(key), type=typ, subject=str(key), payload={"key": key}, **kw
    )


def start(bus, sid="p", key="user"):
    item = bus.ingest(
        sid, key, (Part("text", text="start"),), actor="U1", source_context={"actor_role": "owner"}
    )
    bus.plugin_config = {**getattr(bus, "plugin_config", {}), "slack_owner_user_id": "U1"}
    box = bus.take_box(sid)
    bus.consumed(box.turn_id, [item])
    return box.turn_id


def done(bus, tid):
    Egress(bus).finish(tid, TurnResult(disposition="no_reply"))


def legacy_observer(store, sid, *, request_key, kind, spec, now=None, state="armed"):
    """Represent a row written by a prior version, never provision a watcher."""
    import time
    from azimuthd.core.edge.ports.wire import dumps, uid
    now = time.time() if now is None else now
    wid = uid()
    with store.tx():
        store.db.execute("""INSERT INTO wakeups(wakeup_id,session_id,request_key,kind,state,spec,
            due_at,created_at,updated_at) VALUES(?,?,?,?,?,?,?,?,?)""",
            (wid, sid, request_key, kind, state, dumps(spec), now, now, now))
    return {"wakeup_id": wid}
