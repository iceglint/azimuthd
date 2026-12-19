"""Original source custody and Slack's immediate interactive ACK are distinct."""
import asyncio
import json
import sqlite3
from pathlib import Path
import threading
from types import SimpleNamespace

import pytest

from azimuthd.surfaces.source.spool.queue import PendingInputs
from azimuthd.tools.process.sqlite_maintenance import incremental_vacuum
from azimuthd.surfaces.source.wire.wire import read, write
from azimuthd.surfaces.slack.source.listener import Listener
from azimuthd.surfaces.slack.product.native_host import NativeHost
from azimuthd.surfaces.slack.product.interactions.demo import DemoForms, ACTION, CALLBACK


def test_pending_queue_reopen_duplicate_and_physical_reclamation(tmp_path):
    path=tmp_path/'queue.sqlite3'
    queue=PendingInputs(path)
    payload={'event_id':'E0','event':{'channel':'C1','ts':'1.2','text':'原始输入'*65536}}
    queue.capture('slack','E0',payload,lane='C1')
    queue.capture('slack','E0',payload,lane='C1')
    assert queue.stats('slack')['events']==1
    assert queue.stats('slack')['bytes']==len(json.dumps(payload,ensure_ascii=False).encode())
    queue.close();queue=PendingInputs(path)
    row=queue.next('slack','C1')
    assert json.loads(row['payload'])==payload
    assert queue.stats('slack')['oldest_at']==row['created']
    peak=path.stat().st_size
    queue.admitted(row['position']);queue.maintain()
    assert queue.stats('slack')=={'events':0,'bytes':0,'oldest_at':None}
    assert queue.next('slack') is None
    assert path.stat().st_size < peak//2
    assert queue.db.execute('PRAGMA freelist_count').fetchone()[0]==0
    assert Path(str(path)+'-wal').stat().st_size==0
    queue.close()


@pytest.mark.asyncio
async def test_downstream_unknown_receipt_retains_original_identity_and_other_lanes_continue(tmp_path):
    path=tmp_path/'config.json';path.write_text('{}')
    owner=Listener({'state_dir':str(tmp_path),'providers':{'slack':{'legacy_config':str(path)}}},{})
    payload={'event_id':'E1','event':{'channel':'C1','ts':'1.2','text':'待交接'}}
    await owner.capture(payload)
    stop=asyncio.Event();relay=asyncio.create_task(owner.relay(stop))
    # There is no business socket. A failed/unknown receipt cannot delete input.
    for _ in range(100):
        if owner.last_error:break
        await asyncio.sleep(.001)
    assert owner.last_error
    assert json.loads(owner.queue.next('slack')['payload'])==payload
    seen=[]
    async def downstream(reader,writer):
        body=await read(reader);seen.append(body['payload'])
        await write(writer,{'ok':body['payload']['event']['channel']=='C2'})
        writer.close();await writer.wait_closed()
    server=await asyncio.start_unix_server(downstream,path=owner.input_socket)
    second={'event_id':'E2','event':{'channel':'C2','ts':'2.2','text':'另一频道'}}
    try:
        await owner.capture(second)
        async def delivered():
            while owner.queue.next('slack','C2') is not None:await asyncio.sleep(.001)
        await asyncio.wait_for(delivered(),2)
        assert second in seen
        assert json.loads(owner.queue.next('slack','C1')['payload'])==payload
    finally:
        stop.set();await relay
        server.close();await server.wait_closed();owner.queue.close()


@pytest.mark.asyncio
async def test_interactive_ack_precedes_modal_api_and_preserves_validation(tmp_path):
    release=threading.Event();entered=threading.Event()
    class Web:
        def views_open(self,**kwargs):
            entered.set();release.wait(5);return {'ok':True}
    cfg={'team_id':'T1','owner_user_id':'U1'}
    forms=DemoForms(Web(),cfg,tmp_path/'forms.sqlite3')
    row=forms.enqueue('C1','original-source','1.1')
    with forms.db() as db:
        db.execute("UPDATE demos SET status='published',slack_ts='1.2' WHERE id=?",(row['id'],))
    host=object.__new__(NativeHost);host.path=tmp_path/'config.json';host.admitting=set()
    await host.start_source_input(forms)
    owner=Listener({'state_dir':str(tmp_path),'providers':{'slack':{'legacy_config':str(host.path)}}},{})
    class Client:
        def __init__(self):self.acks=[]
        def send_socket_mode_response(self,response):self.acks.append(response)
    client=Client()
    try:
        req=SimpleNamespace(envelope_id='button-envelope',payload={
            'type':'block_actions','team':{'id':'T1'},'user':{'id':'U1'},'channel':{'id':'C1'},
            'message':{'ts':'1.2'},'trigger_id':'original-trigger',
            'actions':[{'action_id':ACTION,'value':row['id']}]})
        await asyncio.wait_for(owner.forward_interaction(client,req),2)
        assert len(client.acks)==1 and client.acks[0].envelope_id=='button-envelope'
        assert not release.is_set()
        release.set();await host.drain_admissions()
        req=SimpleNamespace(envelope_id='submission-envelope',payload={
            'type':'view_submission','team':{'id':'T1'},'user':{'id':'U1'},
            'view':{'callback_id':CALLBACK,'private_metadata':row['id'],'state':{'values':{}}}})
        await owner.forward_interaction(client,req)
        assert client.acks[-1].payload=={'response_action':'errors','errors':{'style':'请选择一种回答方式。'}}
        req.payload['view']['state']['values']={'style':{'answer':{'selected_option':{'value':'text'}}}}
        await owner.forward_interaction(client,req)
        assert client.acks[-1].payload['response_action']=='update'
        with forms.db() as db:
            assert db.execute('SELECT status FROM demos WHERE id=?',(row['id'],)).fetchone()[0]=='submitted'
    finally:
        release.set();await host.drain_admissions()
        host.source_input.close();await host.source_input.wait_closed();owner.queue.close()


@pytest.mark.parametrize('mode', ['INCREMENTAL', 'NONE'])
def test_incremental_vacuum_page_budget_and_legacy_database(tmp_path, mode):
    with sqlite3.connect(tmp_path / 'reclaim.sqlite3') as db:
        db.execute(f'PRAGMA auto_vacuum={mode}')
        db.execute('PRAGMA journal_mode=WAL').fetchone()
        db.execute('CREATE TABLE payloads(data)')
        db.execute('INSERT INTO payloads VALUES(zeroblob(524288))')
        db.execute('INSERT INTO payloads VALUES(?)', ('keep',))
        db.execute("DELETE FROM payloads WHERE typeof(data)='blob'")
    try:
        free = db.execute('PRAGMA freelist_count').fetchone()[0]
        assert free > 64
        incremental_vacuum(db, max_pages=64)
        remaining = db.execute('PRAGMA freelist_count').fetchone()[0]
        assert remaining == (free - 64 if mode == 'INCREMENTAL' else free)
        assert not db.in_transaction
        incremental_vacuum(db)
        assert db.execute('PRAGMA freelist_count').fetchone()[0] == (0 if mode == 'INCREMENTAL' else free)
        assert db.execute('SELECT data FROM payloads').fetchall() == [('keep',)]
    finally:
        db.close()


@pytest.mark.asyncio
async def test_generated_slack_preflight_listener_and_host_use_same_config(tmp_path, capsys, monkeypatch):
    """Works with installed modules and no checkout, real local socket custody."""
    from azimuthd.core.host.lifecycle.cli import main
    from azimuthd.core.host.composition.configuration import read_config
    from azimuthd.surfaces.listener_cli import main as source_main
    from azimuthd.surfaces.slack.source import listener

    data = tmp_path / 'state'
    main(['init', '--platform', 'slack', '--data-dir', str(data), '--harness', 'mock',
          '--team-id', 'T123', '--owner-user-id', 'U123', '--slack-bot-user-id', 'U234',
          '--slack-channel-id', 'C123', '--json'])
    result = json.loads(capsys.readouterr().out)
    cfgfile = result['config_path']
    assert any(step.startswith('azimuthctl up ') and '--host-config' not in step for step in result['next_steps'])
    env = data / 'slack.env'
    env.touch(mode=0o600)
    env.write_text('SLACK_APP_TOKEN=fixture-app\nSLACK_BOT_TOKEN=fixture-bot\n')
    monkeypatch.setattr('sys.argv', ['source', 'slack', '--config', cfgfile, '--preflight'])
    source_main()
    assert 'Slack listener preflight passed' in capsys.readouterr().out
    root = read_config(Path(cfgfile))
    assert not root.get('checkout')
    assert 'legacy_config' not in root['providers']['slack']
    host = NativeHost(root, root['providers']['slack']['config_file'])
    source = Listener(root, host.cfg)
    stop = asyncio.Event()
    socket_stage = []
    class Web:
        def __init__(self, **_): pass
        def auth_test(self): return {'team_id': 'T123', 'user_id': 'U234'}

    class Socket:
        def __init__(self, **_): self.socket_mode_request_listeners = []
        def connect(self): socket_stage.append('connected')
        def is_connected(self): return True
        def close(self): socket_stage.append('closed')

    monkeypatch.setattr('slack_sdk.WebClient', Web)
    monkeypatch.setattr(listener, 'WebClient', Web)
    monkeypatch.setattr(listener, 'SocketModeClient', Socket)
    monkeypatch.setattr(listener, 'notify_ready', stop.set)
    try:
        assert source.input_socket == host.path.parent / 'source-input.sock'
        await host.start()
        assert source.input_socket.is_socket()
        await source.run(stop)
        assert socket_stage == ['connected', 'closed']
    finally:
        await host.close()


def test_stale_slack_listener_heartbeat_is_not_connected(tmp_path, monkeypatch):
    from azimuthd.surfaces.slack.source import listener
    path = tmp_path / 'slack-listener-health.json'
    connection = listener.ListenerConnection({'state_dir': str(tmp_path)})
    monkeypatch.setattr(listener.time, 'time', lambda: 1000)
    for age, expected in ((0, True), (listener.HEALTH_MAX_AGE_SECONDS + 1, False), (-1, False)):
        path.write_text(json.dumps({'running': True, 'socket_connected': True, 'heartbeat': 1000 - age}))
        assert connection.is_connected() is expected
