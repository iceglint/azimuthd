"""Provider refusal across native ACP, real Worker, Outbox and QQ readback."""
from contextlib import closing
from dataclasses import asdict
import json
from pathlib import Path
import os
import shutil
from tempfile import TemporaryDirectory
from textwrap import dedent
import sys

import pytest

from azimuthd.core.custody.outbox import Delivery, Egress, OutputProcessor
from azimuthd.core.edge.ports.contracts import CortexError, Part, Session, Target, TurnResult
from azimuthd.core.edge.ports.provider_refusal import PROMPT_SAFETY_REFUSAL_TEXT, normalize_content_refusal_recovery
from azimuthd.core.host.composition.ledger import Store
from azimuthd.core.host.composition.worker import WorkerHandler
from azimuthd.core.host.lifecycle.bootstrap import WorkerContext
from azimuthd.core.edge.http.control_server import Control
from azimuthd.core.edge.ports.control import process_birth
from azimuthd.core.host.composition.message_app import create_app
from azimuthd.core.host.composition.workspace_surfaces import WorkspaceSurfaces
from azimuthd.surfaces.qq.product.provider import QQGateway, QQProvider
from im_protocol_fixture import wire
from public_test_support import isolated_execution_config


MODEL = 'gemini-4-hydrogen-high'
GROUP = '123'
OLD = 'previous-context-not-for-recovery'
TRIGGER = '请说明这个样例表的列名'
ANSWER = '列名是项目、数量和备注。'


def agy_peer(tmp_path, mode):
    """Respond only to the ACP protocol; keep launch, session, and prompt evidence."""
    options = tmp_path / 'acp-options.json'
    options.write_text(json.dumps({'mode': mode, 'answer': ANSWER, 'model': MODEL}))
    command = tmp_path / 'acp-peer'
    command.write_text('#!' + sys.executable + '\n' + dedent(r'''
        import atexit
        import json
        import os
        from pathlib import Path
        import sqlite3
        import subprocess
        import sys

        options = json.loads(Path(__file__).with_name('acp-options.json').read_text())
        path = Path('agy-native-wire.jsonl')
        launch = os.getpid()
        children = []

        def close_children():
            for child in children:
                child.stdin.close()
                child.wait(timeout=10)

        atexit.register(close_children)

        def attach_tools(params):
            for spec in params.get('mcpServers', []):
                env = {**os.environ, **{entry['name']: entry['value'] for entry in spec.get('env', [])}}
                child = subprocess.Popen([spec['command'], *spec.get('args', [])], env=env,
                    stdin=subprocess.PIPE, stdout=subprocess.PIPE, text=True)
                children.append(child)
                for ident, method in enumerate(('initialize', 'tools/list'), 1):
                    child.stdin.write(json.dumps({'jsonrpc': '2.0', 'id': ident,
                                                  'method': method, 'params': {}}) + '\n')
                    child.stdin.flush()
                    result = json.loads(child.stdout.readline())['result']
                assert 'request' in {tool['name'] for tool in result['tools']}

        def record(method, params):
            with path.open('a') as handle:
                print(json.dumps({'pid': launch, 'method': method, 'params': params}), file=handle)

        def send(value):
            print(json.dumps({'jsonrpc': '2.0', **value}), flush=True)

        for raw in sys.stdin:
            request = json.loads(raw)
            if 'id' not in request:
                continue
            method, params = request['method'], request.get('params', {})
            record(method, params)
            response = {}
            if method == 'initialize':
                response = {'protocolVersion': 1, 'agentCapabilities': {'loadSession': True}}
            elif method in ('session/new', 'session/resume'):
                attach_tools(params)
                cid = params.get('sessionId') or ('new-native-' + str(launch))
                db = Path(os.environ['HOME']) / '.gemini/antigravity-cli/conversations' / (cid + '.db')
                db.parent.mkdir(parents=True, exist_ok=True)
                with sqlite3.connect(db) as connection:
                    connection.execute('CREATE TABLE IF NOT EXISTS steps(idx INTEGER, step_type INTEGER, status INTEGER, step_payload BLOB, metadata BLOB)')
                response = {'sessionId': cid, 'models': {'currentModelId': options['model']}}
            elif method == 'session/prompt':
                fail = options['mode'] == 'exhausted' or cid == 'existing-native'
                chunks = (
                    ['\n⚠ agent executor error: generating and executing: A response attempt was blocked by content safety filters: OTHER\n',
                     'Output retries exhausted after 4 attempts\n']
                    if fail else [options['answer']])
                for n, text in enumerate(chunks):
                    send({'method': 'session/update', 'params': {'sessionId': cid, 'update': {
                        'sessionUpdate': 'agent_message_chunk', 'done': n == len(chunks) - 1,
                        'content': {'type': 'text', 'text': text}}}})
                response = {'stopReason': 'end_turn'}
            send({'id': request['id'], 'result': response})
    '''))
    command.chmod(0o700)
    return str(command)


@pytest.mark.parametrize('mode', ['pointer', 'missing-id', 'exhausted', 'disabled'])
async def test_qq_refusal_has_one_outcome_and_never_replays_native_context(tmp_path, wire, mode, monkeypatch):
    # This test exercises ACP refusal recovery, not bubblewrap execution; allow
    # capability admission on bwrap-less hosts (e.g. generic Linux CI runners).
    orig_which = shutil.which
    if orig_which('bwrap') is None:
        monkeypatch.setattr(shutil, 'which',
            lambda name, *a, **kw: '/usr/bin/bwrap' if name == 'bwrap' else orig_which(name, *a, **kw))
    base, audience = wire
    db = tmp_path / 'core.db'
    known = mode != 'missing-id'
    expected_failure = mode in ('exhausted', 'disabled')
    audience['qq'][:] = [
        {'chat_id': GROUP, 'message_id': mid, 'sender_id': '101', 'timestamp': stamp,
         'content': text, 'metadata': {'role': 'user'}}
        for mid, stamp, text in (('77', 1700000002, TRIGGER), ('76', 1700000000, OLD))
    ]
    prior = len(audience['qq'])
    session = Session(f'qq:{GROUP}:req:recoverytest01', Target('qq', GROUP), str(tmp_path),
        harness='agy', native_session_id='existing-native', config={
            **isolated_execution_config(tmp_path, credentials=True),
            'access': 'public', 'ephemeral': True, 'no_fallback': True,
            'fallback_harnesses': [], 'preferred_harness': 'agy', 'model': MODEL,
            'developer_instructions': 'GROUP PERSONA INSTRUCTIONS',
            'content_refusal_recovery': normalize_content_refusal_recovery(None, default_enabled=True),
            'native_session_reuse': True, 'core_db': str(db), 'qqbot_base_url': base,
            'agy_executable': agy_peer(tmp_path, mode),
            'context_provider': 'azimuthd.surfaces.qq.product.context:sections',
            **({'content_refusal_recovery': {'enabled': False}} if mode == 'disabled' else {}),
        })
    native_db = (Path(session.config['agy_home']) /
        '.gemini/antigravity-cli/conversations/existing-native.db')
    native_db.parent.mkdir(parents=True, exist_ok=True)
    # The agent owns this SQLite file; the native protocol consumes it on resume.
    import sqlite3
    with closing(sqlite3.connect(native_db)) as connection:
        connection.execute('CREATE TABLE steps(idx INTEGER, step_type INTEGER, status INTEGER, step_payload BLOB, metadata BLOB)')
        connection.commit()
    with closing(Store(db)) as store:
        store.put_session(session)
        prior_input = store.ingest(session.session_id, 'previous-input',
            (Part('text', text=OLD if mode == 'pointer' else 'Earlier completed request'),),
            actor='101', mode='queue',
            source_context={'source_message_id': '76'} if mode == 'pointer' else {})
        prior_turn = store.take_box(session.session_id)
        store.consumed(prior_turn.turn_id, [prior_input])
        assert Egress(store).finish(prior_turn.turn_id, TurnResult(
            disposition='no_reply', native_session_id='existing-native')) is None

        store.ingest(session.session_id, 'qq:123:77' if known else 'unaddressable-input', (Part('text', text=TRIGGER),),
                     actor='101', mode='queue', source_context={
                         'source_message_id': '77' if known else '', 'reply_to_message_id': '76',
                     })
        box = store.take_box(session.session_id)
        worker = WorkerHandler(context=WorkerContext('test', asdict(session), None, tmp_path),
                               config={'db_path': str(db)})
        events = []

        async def emit(event):
            events.append(event)

        app = create_app(store, Delivery(store, {}), run_delivery=False)
        store.db.execute("""INSERT INTO workers(session_id,generation,pid,birth,state,updated)
                           VALUES(?,?,?,?,'running',0)""",
                         (box.session_id, 'test', os.getpid(), process_birth(os.getpid())))
        with TemporaryDirectory() as control_root:
            control = Control(store, Path(control_root) / 'control.sock', api_base_url='http://127.0.0.1:1')
            control.workspace_surfaces = WorkspaceSurfaces(app, None, {})
            worker.config['control_socket'] = str(control.path)
            await control.start()
            try:
                if expected_failure:
                    with pytest.raises(CortexError) as fault:
                        await worker.handle('run', {'box': asdict(box)}, emit)
                    assert fault.value.code == 'content_refused'
                else:
                    result = await worker.handle('run', {'box': asdict(box)}, emit)
                    assert result['disposition'] == 'reply'
                    assert await OutputProcessor(store).once()
            finally:
                await worker.close()
                await control.close()
                await control.workspace_surfaces.close()

        peer = [json.loads(line) for line in (tmp_path / 'agy-native-wire.jsonl').read_text().splitlines()]
        sessions = [entry for entry in peer if entry['method'] in ('session/new', 'session/resume')]
        prompts = [entry for entry in peer if entry['method'] == 'session/prompt']
        assert sessions[0]['method'] == 'session/resume'
        assert sessions[0]['params']['sessionId'] == 'existing-native'
        assert len(prompts) == len(sessions) == (1 if mode == 'disabled' else 2)
        first = str(prompts[0]['params']['prompt'])
        assert TRIGGER in first and '[CONTENT_REFUSAL_RETRY_DIRECTIVE]' not in first
        if mode != 'disabled':
            assert sessions[-1]['method'] == 'session/new'
            assert prompts[-1]['params']['sessionId'] != prompts[0]['params']['sessionId']
            configured = [entry['params']['modelId'] for entry in peer if entry['method'] == 'session/set_model']
            assert len(set(configured)) <= 1
            second = str(prompts[-1]['params']['prompt'])
            assert OLD not in second and '[QQ_VIEW_PURE]' not in second
            if known:
                assert TRIGGER not in second
                assert 'message_id=77' in second and 'sender_id=101' in second and 'reply_to=76' in second
                assert 'GET /v1/history' in second
            else:
                assert TRIGGER in second
            assert 'CONTENT_REFUSAL_RETRY_DIRECTIVE' in second
            notice = store.db.execute('SELECT projection,delivery_id,data FROM notices WHERE notice_id=?',
                ('content-refusal-recovery:' + box.turn_id,)).fetchone()
            assert (notice['projection'], notice['delivery_id']) == ('local_only', None)
            assert json.loads(notice['data'])['internal_detail']['outcome'] == (
                'failed_refused' if expected_failure else 'recovered')
        if not expected_failure:
            assert store.session(session.session_id).native_session_id == prompts[-1]['params']['sessionId']
        assert not store.db.execute('SELECT 1 FROM incidents').fetchall()
        provider = QQProvider(QQGateway(base), napcat_base_url=base)
        outbox = Delivery(store, {'qq': provider})
        try:
            while await outbox.once():
                pass
            post, = audience['qq'][prior:]
            assert post['chat_id'] == GROUP
            visible = post['content'] + str(post['parts'])
            assert (PROMPT_SAFETY_REFUSAL_TEXT if expected_failure else ANSWER) in visible
            assert 'CONTENT_REFUSAL_RETRY_DIRECTIVE' not in visible and OLD not in visible
        finally:
            await outbox.close()
