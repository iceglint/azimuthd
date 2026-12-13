"""Offline end-to-end custody and ordinary/reconciliation retry boundaries."""
import asyncio
from contextlib import closing
import json
import time

import httpx

from cortex.api import create_app
from cortex.contracts import CortexError, Part, ReadbackPending, Session, Target, TurnResult
from cortex.egress import Delivery, Egress
from cortex.egress.activity_auth import headers, provision
from cortex.ingress.messages import MessageIntake, input_parts
from cortex.store import Store
from cortex.wakeups import arm_wakeup
from cortex_input.wire import read, write
from cortex_slack.listener import Listener


async def test_bad_attachment_terminal_but_transient_reference_keeps_order(tmp_path):
    dest = Session('s', Target('slack', 'C1'), str(tmp_path))
    recovered = False

    async def prepare(_session, refs, _raw):
        if refs == ('gone',):
            request = httpx.Request('GET', 'http://127.0.0.1/file')
            httpx.Response(404, request=request).raise_for_status()
        if not recovered:
            raise CortexError('not_ready', retryable=True)
        return (Part('text', text='attachment recovered'),)

    with closing(Store(tmp_path / 'core.db')) as store:
        store.put_session(dest)
        bad = store.ingest('s', 'removed', input_parts((), ('gone',)), preparing=True)
        temporary = store.ingest('s', 'temporary', input_parts((), ('busy',)), preparing=True)
        good = store.ingest('s', 'following', (Part('text', text='later input'),))
        intake = MessageIntake(store, None, prepare_media=prepare)
        report = await intake.recover_preparing()
        assert [(e['item_id'], e['retryable']) for e in report['errors']] == [(bad, False), (temporary, True)]
        row = store.db.execute('SELECT state,error FROM inbox WHERE item_id=?', (bad,)).fetchone()
        assert row['state'] == 'failed' and json.loads(row['error'])['status_code'] == 404
        assert store.take_box('s') is None
        recovered = True
        assert (await intake.recover_preparing())['prepared'] == [temporary]
        assert [item.item_id for item in store.take_box('s').items] == [temporary, good]


async def test_listener_and_worker_restart_keep_original_input_and_one_native_write(tmp_path):
    path = tmp_path / 'slack.json'
    root = {'state_dir': str(tmp_path), 'providers': {'slack': {'config_file': str(path)}}}
    db = tmp_path / 'core.db'
    session = Session('s', Target('slack', 'C1', '1.1'), str(tmp_path))
    payload = {'event_id': 'E1', 'event': {'channel': 'C1', 'text': 'original input'}}
    listener = Listener(root, {})
    await listener.capture(payload)
    listener.queue.close()

    # Source restarts with pending input. The first handoff commits to Core
    # but the UDS connection closes before its admission receipt.
    receptions = []
    acknowledged = asyncio.Event()
    async def downstream(reader, writer):
        try:
            event = (await read(reader))['payload']
            with closing(Store(db)) as store:
                store.put_session(session)
                item = store.ingest('s', event['event_id'], (Part('text', text=event['event']['text']),))
            receptions.append(item)
            if len(receptions) > 1:
                await write(writer, {'ok': True})
                acknowledged.set()
        finally:
            writer.close()
            await writer.wait_closed()

    listener = Listener(root, {})
    server = await asyncio.start_unix_server(downstream, path=listener.input_socket)
    stop = asyncio.Event()
    async with server:
        relay = asyncio.create_task(listener.relay(stop))
        try:
            await asyncio.wait_for(acknowledged.wait(), 5)
            await asyncio.wait_for(relay_drained(listener), 2)
        finally:
            stop.set()
            await relay
            listener.queue.close()
            listener.input_socket.unlink(missing_ok=True)
    assert len(receptions) == 2 and receptions[0] == receptions[1]

    # Replace the independent consumer after it has staged, but not confirmed,
    # an input. Recovery returns the same ID to a replacement worker.
    with closing(Store(db)) as store:
        box = store.take_box('s')
        assert box.items[0].item_id == receptions[0]
        store.defer_unsubmitted(box.turn_id)
    with closing(Store(db)) as store:
        box = store.take_box('s')
        assert len(box.items) == 1 and box.items[0].parts[0].text == 'original input'
        store.consumed(box.turn_id, (receptions[0],))
        did = Egress(store).finish(box.turn_id, TurnResult((Part('text', text='completed once'),)))

    writes = []
    class Native:
        async def send(self, _target, part, _key, _receipt, checkpoint):
            writes.append(part.text)
            checkpoint({'native_id': '1.2'})
            raise ReadbackPending('native_read_lags')

        async def inspect(self, _target, _part, _key, receipt):
            assert receipt['native_id'] == '1.2'
            return {'native_id': '1.2', 'confirmed': True}

    with closing(Store(db)) as store:
        await Delivery(store, {'slack': Native()}, max_attempts=1).once()
        assert store.delivery(did)['state'] == 'delivery_unknown'
    with closing(Store(db)) as store:
        store.db.execute('UPDATE deliveries SET due=0')
        await Delivery(store, {'slack': Native()}, max_attempts=1).once()
        assert store.delivery(did)['state'] == 'delivered'
        assert store.take_box('s') is None
    assert writes == ['completed once']


async def relay_drained(listener):
    while listener.queue.next('slack') is not None:
        await asyncio.sleep(.01)
    return True


async def test_known_retry_exhaustion_is_a_diagnosable_terminal_state(tmp_path):
    class Native:
        async def send(self, *_args):
            raise CortexError('rate_limit', retryable=True)

        async def inspect(self, *_args):
            return None

    target = Target('qq', '1')
    with closing(Store(tmp_path / 'core.db')) as store:
        store.put_session(Session('s', target, str(tmp_path)))
        did = Egress(store).send('s', 'reply', target, (Part('text', text='retry'),))
        runner = Delivery(store, {'qq': Native()}, max_attempts={'qq': 2})
        assert await runner.once()
        assert store.delivery(did)['state'] == 'retrying'
        store.db.execute('UPDATE deliveries SET due=0')
        assert await runner.once()
        row = store.delivery(did)
        assert row['state'] == 'delivery_failed'
        assert row['error']['code'] == 'delivery_retry_exhausted'
        assert row['error']['last_failure_code'] == 'rate_limit'
        assert row['error']['max_attempts'] == 2
        assert not await runner.once()


async def test_activity_reads_require_local_service_credential_and_scoped_wakeup_cancels(tmp_path):
    target = Target('qq', '1')
    config = {'state_dir': str(tmp_path), 'services': {'timer': {
        'credential': 'local-fixture', 'default_target': {'platform': 'qq', 'channel': '1'},
        'wakeup_kinds': ['timer']}}}
    provision(config)
    with closing(Store(tmp_path / 'core.db')) as store:
        store.put_session(Session('s', target, str(tmp_path)))
        wakeup = arm_wakeup(store, 's', request_key='scheduled', kind='timer',
                            spec={'due_at': time.time() + 120, 'message': 'timer'})
        app = create_app(store, Delivery(store, {}), run_delivery=False, service_config=config)
        transport = httpx.ASGITransport(app=app, client=('127.0.0.1', 0))
        async with httpx.AsyncClient(transport=transport, base_url='http://127.0.0.1') as client:
            for path in ('activity/snapshot', 'activity/stream', 'groups/1/activity-state'):
                assert (await client.get('/cortex/v1/' + path)).status_code == 403
            auth = headers(config, 'http://127.0.0.1')
            assert (await client.get('/cortex/v1/groups/1/activity-state', headers=auth)).json()['idle']
            assert (await client.get('/cortex/v1/activity/snapshot', headers=auth)).json()['kind'] == 'snapshot'
            reply = await client.delete('/cortex/v1/wakeups/' + wakeup['wakeup_id'],
                                        params={'session_id': 's'}, headers={'X-Cortex-Service': 'local-fixture'})
            assert reply.status_code == 200, reply.text
            assert reply.json()['state'] == 'cancelled'


async def test_qq_progress_projects_background_and_timeout_without_reaction_support(tmp_path):
    from cortex.contracts import ToolActivityEvent
    from cortex_qq.activity import QQActivity

    target = Target('qq', '1')
    calls = []
    class Bridge:
        unsupported = False

        async def set_reaction(self, mid, emoji, *, set_reaction=True):
            calls.append((mid, emoji, set_reaction))
            if self.unsupported:
                raise CortexError('qq_reaction_unsupported')

    with closing(Store(tmp_path / 'core.db')) as store:
        store.put_session(Session('s', target, str(tmp_path)))
        item = store.ingest('s', 'qq:1:23', (Part('text', text='work'),))
        bridge = Bridge()
        cfg = {'1': {'agent_process_status_reactions': True, 'completion_reaction_emoji_id': 9989}}
        sink = QQActivity(store, bridge, cfg)
        sink.watch(item)
        await sink.once()
        assert calls == [('23', 128064, True)]
        box = store.take_box('s')
        store.consumed(box.turn_id, (item,))
        sink.hub.publish('s', box.turn_id, ToolActivityEvent(call_id='work', phase='running'))
        await sink.once()
        assert calls[-2:] == [('23', 373, True), ('23', 128064, False)]
        sink.hub.publish('s', box.turn_id, ToolActivityEvent(call_id='native-background-wait', phase='running'))
        await sink.once()
        assert calls[-2:] == [('23', 9203, True), ('23', 373, False)]
        bridge.unsupported = True
        sink.hub.publish('s', box.turn_id, ToolActivityEvent(call_id='native-background-wait', phase='completed'))
        await sink.once()
        store.fail_turn(box.turn_id, CortexError('turn_timeout').to_dict())
        await sink.once()
        await sink.once()
        replies = store.db.execute("SELECT parts FROM deliveries WHERE request_key LIKE 'qq-turn-timeout:%'").fetchall()
        assert len(replies) == 1 and '超时' in json.loads(replies[0]['parts'])[0]['text']


def test_terminal_marker_does_not_require_markdown_it(monkeypatch):
    import sys
    from cortex.egress.service import _final_reply_parts

    monkeypatch.setitem(sys.modules, 'markdown_it', None)
    normal = Part('markdown', text='one\ntwo\n[[cortex:no-reply]]')
    assert _final_reply_parts((normal,))[0].text == 'one\ntwo'
    code = Part('markdown', text='```text\n[[cortex:no-reply]]')
    assert _final_reply_parts((code,)) == (code,)


async def test_configured_but_unavailable_renderer_degrades_qq_without_changing_source(tmp_path, monkeypatch):
    from cortex_qq.presentation import prepare_parts

    async def unavailable(*_args, **_kwargs):
        raise httpx.ConnectError('local renderer stopped')

    monkeypatch.setattr('cortex.rendering.render_markdown', unavailable)
    session = Session('s', Target('qq', '1'), str(tmp_path), config={'renderer_url': 'http://127.0.0.1:18187'})
    structured = Part('markdown', text='- first\n- second\n\n```sh\necho readable\n```')
    assert await prepare_parts(session, (structured,)) == (structured,)
