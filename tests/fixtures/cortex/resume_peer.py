#!/usr/bin/env python3
"""Local ACP/app-server/stream-json peer with native wire receipts."""
import json
import fcntl
import os
from pathlib import Path
import re
import socket
import sys
import time

scenario_path = Path('resume-scenario.json')
scenario = json.loads(scenario_path.read_text()) if scenario_path.exists() else {}
patch = Path(sys.argv[sys.argv.index('--patch') + 1]).read_text() if '--patch' in sys.argv else ''
home = Path(os.environ['DSH_HOME']) if patch else Path.cwd()
home.mkdir(parents=True, exist_ok=True)
saved = home / 'peer-native-id'
mode = scenario.get('resume', 'valid')
codex = scenario.get('codex')
dsh_status = scenario.get('dsh_status')
held_prompt = None
counter = 0
thread, turn, first = 'fresh-thread', None, None

def send(**message):
    print(json.dumps(message), flush=True)

def codex_event(method, **params):
    send(method=method, params={'threadId': thread, 'turnId': turn, **params})

def update(native, tag='agent_message_chunk', **content):
    send(jsonrpc='2.0', method='session/update', params={'sessionId': native, 'update': {
        'sessionUpdate': tag, **content,
    }})

def locked(name):
    path = (scenario.get('locks') or {}).get(name)
    if not path:
        return None
    with Path(path).open('a') as handle:
        try:
            fcntl.flock(handle, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            return True
        return False

def agy_peer(spec):
    """A scripted ACP server, including the peer's on-disk step journal."""
    import sqlite3

    native = '47eb7ddf-e2d7-4ad5-87a6-793caa128532'
    db = Path.home() / '.gemini/antigravity-cli/conversations' / (native + '.db')
    log = Path('agy-wire.jsonl')
    # A native resume may arrive at a new ACP process after a transport failure.
    offset = (sum(json.loads(row)['kind'] == 'prompt' for row in log.read_text().splitlines())
              if spec.get('resume_script') and log.exists() else 0)
    exchanges = iter(spec.get('prompts', ())[offset:])
    held = []

    def record(kind, **metadata):
        with log.open('a') as stream:
            stream.write(json.dumps({'kind': kind, 'pid': os.getpid(), **metadata}) + '\n')

    def wait_marker(marker):
        deadline = time.monotonic() + 15
        while not Path(marker).is_file() and time.monotonic() < deadline:
            time.sleep(.02)
        return Path(marker).is_file()

    def varint(number):
        out = bytearray()
        while number >= 128:
            out.append((number & 127) | 128)
            number >>= 7
        return bytes(out + bytes([number]))

    def field(index, payload):
        payload = payload.encode() if isinstance(payload, str) else payload
        return varint(index << 3 | 2) + varint(len(payload)) + payload

    def persist(rows):
        if not rows:
            return
        db.parent.mkdir(parents=True, exist_ok=True)
        with sqlite3.connect(db) as conn:
            conn.execute('CREATE TABLE IF NOT EXISTS steps(idx INTEGER PRIMARY KEY, step_type INTEGER, '
                         'status INTEGER, task_details BLOB, step_payload BLOB, metadata BLOB)')
            for index, kind, *values in rows:
                status, task, payload, metadata = 3, None, b'', None
                if kind == 'answer':
                    kind, payload = 15, field(20, field(1, values[0]))
                elif kind == 'error':
                    kind, payload = 17, values[0].encode()
                elif kind == 'refusal':
                    kind, payload = 17, field(24, field(3, field(1, values[0]) + field(2, values[1])))
                elif kind == 'unreadable-tool':
                    # Older journal without background-task details. SQLite raises
                    # OperationalError when decoding the damaged tool metadata.
                    conn.execute('ALTER TABLE steps DROP COLUMN task_details')
                    conn.execute("INSERT INTO steps VALUES (?,132,3,NULL,CAST(X'80' AS TEXT))", (index,))
                    continue
                elif kind == 'tool':
                    name, args, status = values
                    kind = 132
                    metadata = field(4, field(1, f'call-{index}') + field(2, name) + field(3, json.dumps(args)))
                elif kind == 'task':
                    kind, task = 132, field(1, values[0]) + field(7, 'command')
                    metadata = field(4, field(2, 'run_command'))
                elif kind == 'notice':
                    kind = 101
                    payload = field(114, field(1, f'Task id "{values[0]}" finished with result: ok')
                                    + field(3, 'task_notification'))
                elif values:
                    status = values[0]
                    if kind == 132:
                        metadata = field(4, field(2, 'run_command'))
                conn.execute('INSERT INTO steps VALUES (?,?,?,?,?,?)',
                             (index, kind, status, task, payload, metadata))

    if '--input-format' in sys.argv:
        hook = Path(sys.argv[sys.argv.index('--add-dir') + 1]) / 's.sock'
        def notify(event, **data):
            with socket.socket(socket.AF_UNIX) as client:
                client.settimeout(5)
                client.connect(str(hook))
                payload = {'conversationId': native, **data}
                client.sendall((json.dumps({'hook_event': event, 'payload': payload}) + '\n').encode())
                with client.makefile() as response:
                    record('hook', event=event, response=json.load(response))

        if not db.exists():
            persist(spec.get('seed', ()))
        record('stream-launch')
        send(event='init', conversation_id=native)
        for line in sys.stdin:
            prompt = json.loads(line)['message']['content']
            record('stream-prompt', text=prompt)
            if edits := spec.get('edits'):
                send(event='step_update', step_update={'step_index': 0, 'step_type': 'user_input',
                                                       'text_delta': prompt, 'state': 'DONE'})
                for index, (filename, text, failed) in enumerate(edits, 1):
                    tool = {'name': 'edit_file', 'args': {'Path': filename}}
                    notify('PreToolUse', stepIdx=index, toolCall=tool)
                    if not failed:
                        Path(filename).write_text(text)
                    notify('PostToolUse', stepIdx=index, toolCall=tool, error=failed)
                persist(spec.get('rows', ()))
                send(event='step_update', step_update={'step_index': index + 1, 'step_type': 'agent_response',
                                                       'text_delta': '**完成**', 'state': 'DONE'})
                send(event='result', result={'response': '**完成**', 'status': 'SUCCESS'})
                continue
            for index, kind, text in [(0, 'user_input', prompt),
                                      (1, 'agent_response', 'Waiting for native stream hook')]:
                send(event='step_update', step_update={'step_index': index, 'step_type': kind,
                     'text_delta': text, 'state': 'DONE'})
            if event := spec.get('hook_event'):
                if not wait_marker('hook-now'):
                    send(event='result', result={'status': 'ERROR', 'response': 'fixture hook not triggered'})
                    break
                notify(event)
        return

    def frame(**value):
        send(jsonrpc='2.0', **value)

    for line in sys.stdin:
        msg = json.loads(line)
        method, key = msg.get('method'), msg.get('id')
        params = msg.get('params') or {}
        if method == 'session/cancel':
            record('cancel', session=params.get('sessionId'))
            for prompt_id in held:
                frame(id=prompt_id, result=spec.get('cancel', {'stopReason': 'cancelled'}))
            held.clear()
        if key is None:
            continue
        result = {}
        if method == 'initialize':
            record('launch', args=sys.argv[1:])
            result = {'protocolVersion': 1, 'agentCapabilities': {},
                      'agentInfo': {'name': 'Antigravity ACP Server', 'version': '1.5.10'}}
        elif method in {'session/new', 'session/resume'}:
            record(method, session=params.get('sessionId'))
            if method == 'session/resume' and spec.get('resume_error'):
                frame(id=key, error={'code': -32603, 'message': spec['resume_error']})
                continue
            if not db.exists():
                persist(spec.get('seed', ()))
            result = {'sessionId': native}
        elif method == 'session/set_model' and spec.get('stream'):
            frame(id=key, error={'code': -32602, 'message': 'model not available via ACP'})
            continue
        elif method == 'session/prompt':
            prompt = ''.join(block.get('text', '') for block in params['prompt'])
            record('prompt', session=params['sessionId'], text=prompt)
            exchange = next(exchanges, None)
            if exchange is None:
                frame(id=key, error={'code': -32603, 'message': 'unexpected fixture prompt'})
                continue
            persist(exchange.get('rows', ()))
            for index, tool in enumerate(exchange.get('permissions', ())):
                request = f'permission-{index}'
                frame(id=request, method='session/request_permission', params={
                    'sessionId': native, 'toolCall': tool, 'options': [
                        {'kind': 'allow_once', 'optionId': 'allow'}, {'kind': 'reject_once', 'optionId': 'deny'},
                    ],
                })
                answer = json.loads(sys.stdin.readline())
                assert answer['id'] == request
                record('permission', option=answer['result']['outcome']['optionId'])
            if exchange.get('echo'):
                update(native, 'user_message_chunk', done=True, content={'type': 'text', 'text': prompt})
            for kind, text, *metadata in exchange.get('updates', ()):
                content = {'type': 'text', 'text': text} if isinstance(text, str) else text
                update(native, kind, content=content, **(metadata[0] if metadata else {}))
            if exchange.get('hold'):
                held.append(key)
                continue
            if (marker := exchange.get('release')) and not wait_marker(marker):
                frame(id=key, error={'code': -32603, 'message': 'fixture release was not observed'})
                continue
            if error := exchange.get('error'):
                frame(id=key, error=error)
                continue
            result = {'stopReason': 'end_turn', **exchange.get('result', {})}
        frame(id=key, result=result)


if 'agy' in scenario:
    agy_peer(scenario['agy'])
    sys.exit(0)


for line in sys.stdin:
    frame = json.loads(line)
    if 'id' not in frame:
        if frame.get('method') == 'session/cancel' and held_prompt:
            send(jsonrpc='2.0', id=held_prompt, result={'stopReason': 'cancelled'})
            held_prompt = None
        continue
    method, params = frame['method'], frame.get('params') or {}
    with Path('resume-wire.jsonl').open('a') as log:
        log.write(json.dumps({'method': method, 'params': params, 'home': str(home),
                              'pid': os.getpid(),
                              'creation_reserved': locked('creation') if method in {
                                  'session/new', 'session/set_config_option'} else None,
                              'native_reserved': locked('native') if method == 'session/set_config_option' else None,
                              }) + '\n')
    result, error = {}, None
    if method == 'initialize' and not patch and codex == 'offline':
        error = {'code': -32603, 'message': 'Service unavailable',
                 'data': {'httpStatusCode': 503}}
    elif method == 'initialize' and codex == 'invalid':
        error = {'code': -32602, 'message': 'Invalid initialization',
                 'data': {'httpStatusCode': 400}}
    elif method == 'initialize' and patch and dsh_status in {'unavailable', 'invalid'}:
        error = {'code': -32603, 'message': ('HTTP 503 service unavailable' if dsh_status == 'unavailable'
                                              else 'HTTP 400 invalid initialization')}
    elif method == 'initialize' and patch:
        if scenario.get('approval'):
            send(jsonrpc='2.0', id='native-approval', method='session/request_permission', params={})
            reply = json.loads(sys.stdin.readline())
            config = re.search(r'^        configPath: (.+)$', patch, re.MULTILINE)
            hooks = json.loads(Path(json.loads(config[1])).read_text())['hooks']
            with Path('approval-receipt.json').open('w') as output:
                json.dump({'reply': reply, 'hooks': hooks,
                           'mode': os.environ['DSH_PERMISSION_MODE']}, output)
        result = {'agentInfo': {'name': 'fixture-acp', 'version': '1'}}
    elif method == 'session/new':
        native = 'peer-' + home.name
        saved.write_text(native)
        result = {'sessionId': native, 'configOptions': [
            {'id': 'reasoning_effort', 'currentValue': 'low', 'options': [{'value': 'high'}]},
        ]}
    elif method == 'session/set_config_option':
        result = {'configOptions': [{'id': 'reasoning_effort', 'currentValue': params['value']}]}
    elif method == 'session/resume':
        if mode in {'wrong-workspace', 'busy', 'invalid-mcp'}:
            error = {'code': -32602, 'message': {
                'wrong-workspace': 'Invalid params: session cwd does not match: /work',
                'busy': 'Invalid params: session is already active: old-native',
                'invalid-mcp': 'Invalid params: invalid MCP server declaration',
            }[mode]}
        elif mode == 'wrong-model':
            result = {'configOptions': [{'id': 'model', 'currentValue':
                        json.dumps(['deepseek-official', 'deepseek-v4-pro'])}]}
        elif mode in {'missing-other-model', 'missing-selected-model'}:
            model = 'glm-5.3-flash' if mode == 'missing-other-model' else 'glm-5.3'
            error = {'code': -32602, 'message': 'Invalid params', 'data': {
                'details': f'pi-ai provider "example-gateway" has no configured model "{model}"'}}
        elif not saved.exists() or saved.read_text() != params['sessionId']:
            error = {'code': -32602, 'message':
                     'Invalid params: session is not resumable: ' + params['sessionId']}
        else:
            result = {'configOptions': [{'id': 'reasoning_effort', 'currentValue': 'high', 'options': [{'value': 'high'}]}]}
    elif method == 'session/prompt':
        native = params['sessionId']
        content = '\n'.join(block.get('text', '') for block in params['prompt'])
        observer = re.search(r'^        socketPath: (.+)$', patch, re.MULTILINE)
        if observer and not scenario.get('omit_receipt'):
            with socket.socket(socket.AF_UNIX) as client:
                client.connect(json.loads(observer[1]))
                ids = re.findall(r'^\[cortex-input:([A-Za-z0-9_.:-]+)\]', content, re.MULTILINE)
                client.sendall((json.dumps({'action': 'request', 'sessionId': native, 'ids': ids}) + '\n').encode())
                client.makefile('rb').readline()
        if dsh_status == 'held':
            held_prompt = frame['id']
            update(native, 'agent_thought_chunk', content={'type': 'text', 'text': 'waiting for cancellation'})
            continue
        if scenario.get('hold_for_hook'):
            update(native, 'agent_thought_chunk', content={'type': 'text', 'text': 'waiting on hook'})
            deadline = time.monotonic() + 25
            while not Path('finish-prompt').exists() and time.monotonic() < deadline:
                time.sleep(.02)
            if not Path('finish-prompt').exists():
                send(jsonrpc='2.0', id=frame['id'], error={'code': -32603, 'message': 'fixture hook did not settle'})
                continue
        elif scenario.get('tool_effect'):
            update(native, 'tool_call', toolCallId='write', name='write_file', status='completed')
        update(native, content={'type': 'text', 'text': 'Reply from ' + native})
        result = {'stopReason': 'end_turn'}
    elif method == 'thread/resume':
        if codex == 'silent-resume':
            continue  # The process stays up but never replies to this RPC.
        if codex:
            thread = params['threadId']
            result = {'thread': {'id': thread, 'turns': []}}
        else:
            message = 'invalid thread id' if mode == 'invalid-id' else 'no rollout found for thread id old-native'
            error = {'code': -32600, 'message': message}
    elif method == 'thread/start':
        result = {'thread': {'id': thread, 'turns': []}}
    elif method == 'thread/read' and 'turns' in scenario:
        assert params['threadId'] == thread and params['includeTurns']
        result = {'thread': {'id': thread, 'turns': scenario['turns']}}
    elif method == 'thread/read' and scenario.get('history'):
        result = {'thread': {'id': thread, 'turns': [{'id': turn, 'items': [
            {'type': 'agentMessage', 'text': 'Original native work is still readable'},
        ]}]}}
    elif method == 'thread/turns/list':
        result = {'data': [{'id': 'historical-turn', 'status': 'inProgress'}]}
    elif method == 'turn/steer' and codex == 'held':
        result = {'turnId': turn}
    elif method == 'turn/start':
        counter += 1
        turn = f'native-turn-{counter}'
        first = {'type': 'userMessage', 'id': 'user-' + turn, 'clientId': params['clientUserMessageId']}
        result = {'turn': {'id': turn}}
        if codex == 'capacity' and scenario.get('drop') == counter:
            break  # The submit reached the native peer, but its response never returned.
    if codex == 'done' and method in {'thread/start', 'thread/resume'}:
        result.update(model='native-default', reasoningEffort='medium')
    send(jsonrpc='2.0', id=frame['id'], **({'error': error} if error else {'result': result}))
    if method == 'turn/start' and codex == 'done':
        if counter == 1:
            for diff in scenario.get('patches', ()):
                codex_event('turn/diff/updated', diff=diff)
        if scenario.get('compact') == first['clientId']:
            codex_event('item/completed', item={'type': 'contextCompaction', 'id': 'compaction'})
        final = {'type': 'agentMessage', 'id': 'reply-' + turn, 'phase': 'final_answer', 'text': 'done'}
        codex_event('item/completed', item={'type': 'agentMessage', 'id': 'progress-' + turn,
                                           'phase': 'commentary', 'text': 'checking'})
        codex_event('turn/completed', turn={'id': turn, 'status': 'completed', 'items': [first, final]})
    elif method == 'turn/start' and codex == 'held':
        codex_event('item/completed', item={'type': 'agentMessage', 'id': 'ack-' + turn,
                                           'phase': 'commentary', 'text': 'native is waiting'})
    elif method == 'turn/steer' and codex == 'held':
        codex_event('item/completed', item=first)
        if (marker := scenario.get('finish_after_steer')) and marker in json.dumps(params):
            deadline = time.monotonic() + 8
            while not Path('finish-steer').is_file() and time.monotonic() < deadline:
                time.sleep(.02)
            status = 'completed' if Path('finish-steer').is_file() else 'failed'
            final = {'type': 'agentMessage', 'id': 'answer-' + turn, 'text': 'Final report',
                     'phase': 'final_answer'}
            codex_event('turn/completed', turn={'id': turn, 'status': status, 'items': [first, final]})
    elif method == 'turn/interrupt':
        codex_event('turn/completed', turn={'id': turn, 'status': 'interrupted', 'items': [first]})
    elif method in {'turn/start', 'turn/steer'} and codex == 'capacity':
        if scenario.get('steer') and counter == 1:
            codex_event('item/completed', item={'type': 'userMessage', 'id': method,
                                               'clientId': params['clientUserMessageId']})
            if method == 'turn/start':
                continue
            assert params['expectedTurnId'] == turn
        if scenario.get('diffs'):
            path = scenario['diffs'][counter - 1]
            codex_event('turn/diff/updated', diff=(
                f'diff --git a/{path} b/{path}\n--- a/{path}\n+++ b/{path}\n@@ -1 +1 @@\n-old\n+new\n'))
        stages = scenario['stages']
        stage = stages[min(counter - 1, len(stages) - 1)]
        code = {'interrupted': 'serverOverloaded',
                'unavailable': {'httpConnectionFailed': {'httpStatusCode': 503}}}.get(stage, stage)
        error = {'codexErrorInfo': code,
                 'message': 'native diagnostic'}
        if scenario.get('effect') and counter > 1:
            stale = {'id': 'native-turn-1', 'status': 'failed', 'items': [],
                     'error': {'codexErrorInfo': 'serverOverloaded'}}
            for notification in ('turn/started', 'turn/completed'):
                send(method=notification, params={'threadId': thread, 'turnId': stale['id'], 'turn': stale})
            send(method='item/completed', params={'threadId': thread, 'turnId': 'native-turn-1',
                 'item': {'type': 'agentMessage', 'id': 'stale', 'phase': 'final_answer', 'text': 'stale final'}})
        if stage == 'internal-retry':
            codex_event('error', error={'codexErrorInfo': 'serverOverloaded', 'message': 'Reconnecting... 1/5'}, willRetry=True)
        if stage in {'internal-retry', 'done'}:
            answer = {'type': 'agentMessage', 'id': 'final-' + turn, 'text': 'done', 'phase': 'final_answer'}
            codex_event('turn/completed', turn={'id': turn, 'status': 'completed', 'items': [first, answer]})
        else:
            hints = [first]
            if scenario.get('effect'):
                if not scenario.get('tool_only'):
                    hints.append({'type': 'agentMessage', 'id': 'comment-' + turn,
                                  'phase': 'commentary', 'text': 'visible once'})
                hints.append({'type': 'commandExecution', 'id': 'effect-' + turn,
                              'command': 'fixture', 'status': 'completed'})
                if counter == 1:
                    for item in hints[1:]:
                        codex_event('item/completed', item=item)
            elif scenario.get('output'):
                hints.append({'type': 'agentMessage', 'id': 'partial', 'phase': 'commentary', 'text': 'already visible'})
            codex_event('turn/completed', turn={'id': turn, 'items': hints,
                'status': 'interrupted' if stage == 'interrupted' else 'failed', 'error': error})
