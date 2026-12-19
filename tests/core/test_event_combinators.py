import time, json
from event_support import bus, subscribe, emit
from azimuthd.core.events.bus.settlement import drain


def test_all_overlap_any_fast(bus):
    members = [dict(types=["job.completed", "job.failed"], subject=str(i)) for i in range(3)]
    emit(bus, 0)
    a = subscribe(bus, members=members + [members[0]], combinator="all")
    assert a["remaining_count"] == 2
    assert subscribe(bus, members=members, combinator="any")["settled_immediately"]
    subscribe(bus, members=members, combinator="all", fail_fast=True)
    emit(bus, 1, "job.failed")
    emit(bus, 1)
    assert bus.db.execute("SELECT count(*) FROM inbox").fetchone()[0] == 2
    emit(bus, 2)
    items = bus.take_box("p").items
    data = [json.loads(i.parts[0].text) for i in items]
    assert [d["mode"] for d in data] == ["any", "fail_fast", "all"]
    assert len(data[-1]["settled"]) == 4


def test_timeout(bus):
    subscribe(
        bus,
        members=[dict(type="job.completed", subject=str(i)) for i in range(2)],
        combinator="all",
        timeout_at=time.time() + 5,
    )
    emit(bus, 0)
    drain(bus, now=time.time() + 10)
    data = json.loads(bus.take_box("p").items[0].parts[0].text)
    assert data["mode"] == "timeout" and data["pending"] == ["1"] and len(data["settled"]) == 1


def test_blocking_all_survives_restart_and_duplicate_terminal_facts(tmp_path):
    """Out-of-order, retried runner callbacks yield exactly one claimable continuation."""
    from contextlib import closing
    from event_support import start, done, Store, Session, Target

    path = tmp_path / "recoverable.db"
    with closing(Store(path)) as ledger:
        ledger.put_session(Session("p", Target("slack", "C1", "1.000001"), str(tmp_path),
                                   config={"owner_user_id": "U1"}))
        turn = start(ledger)
        subscribe(ledger, combinator="all", wait_mode="blocking", members=[
            dict(type="job.completed", subject=key, source="runner") for key in "abc"
        ])
        done(ledger, turn)
        assert not emit(ledger, "c")["replayed"]
        drain(ledger)
        assert ledger.take_box("p") is None

    with closing(Store(path)) as ledger:
        assert emit(ledger, "c")["replayed"]
        assert not emit(ledger, "a")["replayed"]
        drain(ledger)
        assert ledger.take_box("p") is None
        assert not emit(ledger, "b")["replayed"]
        drain(ledger)
        box = ledger.take_box("p")
        assert box is not None
        item, = box.items
        event = json.loads(item.parts[0].text)
        assert event["mode"] == "all" and not event["pending"]
        assert sorted(fact["subject"] for fact in event["settled"]) == ["a", "b", "c"]
        ledger.consumed(box.turn_id, [item.item_id])
        done(ledger, box.turn_id)

    with closing(Store(path)) as ledger:
        assert emit(ledger, "b")["replayed"]
        drain(ledger)
        assert ledger.take_box("p") is None


def test_async_registration_is_idempotent_within_authorized_run(bus):
    import pytest
    from azimuthd.core.events.bus.subscriptions import change
    from event_support import start
    owner = bus.session('p')
    turn = start(bus)
    spec = dict(wait_key='fanout', combinator='all', members=[dict(type='job.completed', subject='one')])
    first = change(bus, owner, owner, spec, task_turn=turn)
    again = change(bus, owner, owner, spec, task_turn=turn)
    assert again['replayed'] and first['id'] == again['id']
    assert again['members'][0]['subject'] == 'one'
    with pytest.raises(ValueError, match='request_key_conflict'):
        change(bus, owner, owner, {**spec, 'fail_fast': True}, task_turn=turn)
    emit(bus, 'one')
    change(bus, owner, owner, spec, task_turn=turn)
    assert bus.db.execute("SELECT count(*) FROM inbox WHERE actor='cortex:event'").fetchone()[0] == 1


def test_terminal_answer_is_projected_at_input_claim(bus):
    import json
    import pytest
    from azimuthd.core.custody.outbox import Egress
    from azimuthd.core.edge.ports.contracts import Part, TurnResult
    from azimuthd.core.events.bus.points import read_ref
    from event_support import start, done

    from azimuthd.core.events.bus.subscriptions import change
    from azimuthd.core.storage import task_authority as ledger

    parent_turn = start(bus)
    parent = bus.session('p')
    task = ledger.turn(bus.db, 'p', parent_turn)
    change(bus, parent, parent, dict(type='session.settled', subject='c', wait_mode='blocking'),
           task_authority_id=task.task_id)
    done(bus, parent_turn)
    child_turn = start(bus, 'c')
    text = '终答结果' * 100
    Egress(bus).finish(child_turn, TurnResult((Part('text', text=text),)))
    row = bus.db.execute("SELECT parts FROM inbox WHERE actor='cortex:event'").fetchone()
    assert text not in row['parts'] and 'read_ref' not in row['parts']
    box = bus.take_box('p')
    projected = json.loads(box.items[0].parts[0].text)['payload']
    # The event protocol caps the summary at 512 UTF-8 bytes, retaining the
    # actual prefix and not emitting an incomplete code point.
    assert projected['summary'] == text.encode()[:512].decode(errors='ignore')
    ref = projected['read_ref']
    assert read_ref(bus, bus.session('p'), **ref, reader_turn=box.turn_id)['payload']['answer'] == text
    other_turn = start(bus, 'other')
    with pytest.raises(KeyError):
        read_ref(bus, bus.session('other'), **ref, reader_turn=other_turn)
    bus.db.execute("UPDATE task_authority SET determined_level='read' WHERE task_id=?", (task.task_id,))
    with pytest.raises(KeyError):
        read_ref(bus, bus.session('p'), **ref, reader_turn=box.turn_id)


def test_local_cancel_targets_only_new_losing_edges(bus):
    import hashlib
    import os
    from event_support import start
    from azimuthd.core.events.bus.job_monitor import proc, register_local
    from azimuthd.core.events.bus.points import create, resolve
    from azimuthd.core.events.bus.subscriptions import change
    from azimuthd.core.storage.task_authority import turn as turn_authority
    parent = bus.session('p')
    turn = start(bus)
    inst = dict(pid=os.getpid(), start_time_ticks=proc(os.getpid())[1])
    def point(i, scope):
        return register_local(bus,parent,turn,dict(request_key=str(i),monitor_instance=inst,
                              callback_hash=hashlib.sha256(str(i).encode()).hexdigest(),
                              invocation_id=f'{i:032x}',command_digest='0'*64,cancel_scope=scope))
    winner,managed,detach = (point(i,scope) for i,scope in enumerate(('managed','managed','detach')))
    old = create(bus,parent,kind='job',subject='old')
    change(bus, parent, parent, dict(combinator='any', members=[
        dict(type='job.completed', waitpoint_id=p['waitpoint_id']) for p in (winner,managed,detach,old)
    ]), task_authority_id=turn_authority(bus.db, 'p', turn).task_id)
    body = dict(token='0',event_id='exit',subject=winner['subject'],type='job.completed',
                payload={'exit_code':0},monitor_instance=inst)
    resolve(bus,winner['waitpoint_id'],**body)
    resolve(bus,winner['waitpoint_id'],**body)
    assert [r[0] for r in bus.db.execute("SELECT waitpoint_id FROM events WHERE type='cancel.requested'")] == [managed['waitpoint_id']]


def test_dream_subscription_holds_fact_until_recoverable_consumer_ack(bus):
    from azimuthd.core.events.bus.settlement import configure_dream_watch, prune
    from event_support import start, done
    ident = configure_dream_watch(bus,'slack:C1','test','cortex','session.settled',True)
    done(bus,start(bus,'p'))
    assert bus.db.execute("SELECT count(*) FROM event_matches WHERE subscription=? AND state='dream_pending'",
                          (ident,)).fetchone()[0] == 1
    prune(bus,now=time.time()+172800)
    assert bus.db.execute("SELECT e.payload FROM events e JOIN event_matches m USING(source,event_id) WHERE m.subscription=?",
                          (ident,)).fetchone()[0]
    assert not bus.db.execute("SELECT 1 FROM inbox WHERE actor='cortex:event'").fetchone()
    configure_dream_watch(bus,'slack:C1','test','cortex','session.settled',False)
    assert bus.db.execute("SELECT state FROM event_matches WHERE subscription=?",(ident,)).fetchone()[0] == 'cancelled'


async def test_stop_propagates_only_new_run_after_parent_yield(bus):
    import os
    from dataclasses import replace
    from hashlib import sha256
    from event_support import start,done
    from azimuthd.core.authority.task_authority import admit_native
    from azimuthd.core.edge.ports.contracts import IngressContext
    from azimuthd.core.events.bus.job_monitor import proc,register_local
    from azimuthd.core.host.composition.control_actions import force_stop_session
    parent = bus.session('p')
    turn = start(bus)
    inst = dict(pid=os.getpid(),start_time_ticks=proc(os.getpid())[1])
    point = register_local(bus,parent,turn,dict(request_key='managed', monitor_instance=inst,
                          callback_hash=sha256(b'fixture').hexdigest(),invocation_id='1'*32,
                          command_digest='2'*64,cancel_scope='managed'))
    subscribe(bus,type='job.completed',waitpoint_id=point['waitpoint_id'],wait_mode='blocking')
    done(bus,turn)
    assert not bus.active_turn('p')
    context = IngressContext(source_key='test-stop',actor='U1',source_context={'actor_role':'owner'})
    grant = admit_native(bus, parent, context.actor, source_ref=context.source_key)
    projected = replace(parent, config={**parent.config, 'turn_grant': grant.to_dict()})
    result = await force_stop_session(bus,projected,expected_turn_id='',context=context)
    assert result.code == 'cooperative_cancel_requested'
    assert result.data['cancel_requests']==1 and not result.data['worker_terminated']
    body = bus.db.execute("SELECT payload FROM events WHERE type='cancel.requested'").fetchone()[0]
    assert json.loads(body)['reason']=='stop'


async def test_cancel_cursor_skips_64_waiting_requests_without_losing_them(bus,monkeypatch):
    import asyncio
    import pytest
    from event_support import start
    from azimuthd.core.events.bus.runs import ensure_run
    from azimuthd.core.events.bus.routing import publish
    from azimuthd.core.host.composition import control_actions
    start(bus,'c')
    running = bus.active_turn('c')
    cursor_run = running['run_id']
    for i in range(65):
        sid = 'other' if i<64 else 'c'
        run = ensure_run(bus,sid) if i<64 else cursor_run
        publish(bus,source='cortex.cancel',event_id=f'{i:03d}',type='cancel.requested',subject=sid,
                payload={'target':sid,'target_run':run,'parent':'p','parent_run':'parent-sample'},terminal=True)
    notified = asyncio.Event()
    monkeypatch.setattr('azimuthd.core.events.bus.runs._cancel_authorized',lambda *_, **kw: True)
    async def interrupt(store,session,turn):
        assert session.session_id=='c' and turn==running['turn_id']
        notified.set()
        return {'consumed_item_ids':[]}
    monkeypatch.setattr(control_actions,'interrupt_worker',interrupt)
    worker = asyncio.create_task(control_actions.consume_cooperative_cancels(bus))
    try:
        await asyncio.wait_for(notified.wait(),1)
        assert bus.db.execute("SELECT count(*) FROM event_matches WHERE state='control_pending'").fetchone()[0]==64
    finally:
        worker.cancel()
        with pytest.raises(asyncio.CancelledError):
            await worker
