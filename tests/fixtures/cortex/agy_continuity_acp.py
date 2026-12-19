#!/usr/bin/env python3
"""Local stdio ACP peer; log accepted prompts and keep account-owned history."""
import json
import os
from pathlib import Path
import re
import socket
import sqlite3
import sys
import time

scenario = json.loads(Path('scenario.json').read_text())
case = scenario['scenario']
is_dsh = '--profile' in sys.argv
version = scenario.get('version', '1.5.10')
root = Path.home() / '.gemini' / 'antigravity-cli'
token = root / 'antigravity-oauth-token'
account = json.loads(token.read_text())['token'] if token.is_file() else 'primary'
native = {'primary': 'f42b184d-3f27-480b-8c22-0fa3f78f080e',
          'second': 'd0de6dd7-b516-4627-b0e2-2092047a6767'}[account]
database = root / 'conversations' / f'{native}.db'
Path("native.pid").write_text(str(os.getpid()))
model = 'gemini-4-neon-high'
resumed = False
held = None


def send(**frame):
    print(json.dumps({'jsonrpc': '2.0', **frame}), flush=True)


def update(update_type, **fields):
    send(method='session/update', params={'sessionId': native, 'update': {'sessionUpdate': update_type, **fields}})


def chunk(text, kind='agent_message_chunk', **fields):
    update(kind, content={'type': 'text', 'text': text}, **fields)


def receipt_for_dsh(prompt):
    patch = Path(sys.argv[sys.argv.index('--patch') + 1]).read_text()
    encoded = next(line.split(': ', 1)[1] for line in patch.splitlines() if 'socketPath: ' in line)
    with socket.socket(socket.AF_UNIX) as client:
        client.connect(json.loads(encoded))
        record = {'action': 'request', 'sessionId': native, 'ids': re.findall(r'\[cortex-input:([^\]]+)\]', prompt)}
        client.sendall((json.dumps(record) + '\n').encode())
        assert json.loads(client.makefile().readline()) == {}


def record(method, session, **extra):
    with Path('wire.jsonl').open('a') as file:
        file.write(json.dumps(dict(method=method, session=session, **extra)) + '\n')



def varint(value):
    output = bytearray()
    while value >= 128:
        output.append((value & 127) | 128)
        value >>= 7
    return bytes(output + bytes([value]))


def field(number, value):
    value = value.encode() if isinstance(value, str) else value
    return varint((number << 3) | 2) + varint(len(value)) + value


def step(index, kind, *, status=3, payload=b'', task=None):
    task_data = field(1, task) + field(7, 'background command') if task else None
    metadata = field(4, field(2, 'run_command')) if kind == 132 else None
    with sqlite3.connect(database) as db:
        db.execute('INSERT OR REPLACE INTO steps VALUES (?, ?, ?, ?, ?, ?)',
                   (index, kind, status, task_data, payload, metadata))


def answer(index, text, *, tools=False):
    body = field(1, text) + field(3, 'private reasoning should never be delivered')
    if tools:
        body += field(7, field(1, 'read_file'))
    step(index, 15, payload=field(20, body))


def task_notice(index):
    result = field(1, 'Task id "cid/background" finished with result: Command exited with code 0.')
    step(index, 101, payload=field(114, result + field(3, 'task_notification')))


def wait_for(marker):
    while not Path(marker).exists():
        time.sleep(.01)


def foreground_end(key):
    send(id=key, result={'stopReason': 'end_turn', 'response': 'Preparing report'})
    Path('foreground-ended').touch()


def create_database():
    database.parent.mkdir(parents=True, exist_ok=True)
    with sqlite3.connect(database) as db:
        db.execute('CREATE TABLE IF NOT EXISTS steps (idx INTEGER PRIMARY KEY, step_type INTEGER, '
                   'status INTEGER, task_details BLOB, step_payload BLOB, metadata BLOB)')


def write_rows(rows, prompt=''):
    for row in rows:
        idx, kind, *value = row
        if kind == 'answer':
            answer(idx, value[0], tools=len(value) > 1 and value[1])
        elif kind == 'input':
            step(idx, 14, payload=prompt.encode())
        elif kind == 'error':
            status, message = value
            step(idx, 17, status=status, payload=field(24, field(3, field(2, message))))
        elif kind == 'notice':
            if value:
                task = value[0]
                result = field(1, f'Task id "{task}" finished with result: Command exited with code 0.')
                step(idx, 101, payload=field(114, result + field(3, 'task_notification')))
            else:
                task_notice(idx)
        elif kind == 'message':
            task, body = value
            message = f'[Message] timestamp=2026-01-01T00:00:00Z sender={task} priority=MESSAGE_PRIORITY_HIGH content={body}'
            step(idx, 101, payload=field(114, field(1, message) + field(3, 'task_notification')))
        else:
            step(idx, kind, **(value[0] if value else {}))


def scripted_exchange(index, prompt, key):
    exchange = scenario['answers'][index]
    write_rows(exchange.get('native', ()), prompt)
    if exchange.get('echo'):
        chunk(prompt, 'user_message_chunk', done=True)
    for frame in exchange.get('updates', ()):
        if isinstance(frame, str):
            chunk(frame)
        else:
            update(**frame)
    if not exchange.get('hold'):
        for earlier in held_prompts:
            send(id=earlier, result={'stopReason': 'end_turn'})
        held_prompts.clear()
        send(id=key, result={'stopReason': 'end_turn', **exchange.get('result', {})})
    else:
        held_prompts.append(key)
    if after := exchange.get('after_release'):
        wait_for('release-answer')
        write_rows(after)
    for marker, rows in exchange.get('stages', ()):
        wait_for(marker)
        write_rows(rows)
        Path(marker + '-written').touch()


def stream_json():
    def send_stream(**frame):
        print(json.dumps(frame), flush=True)

    create_database()
    write_rows(scenario.get('history', ()))
    send_stream(event='init', conversation_id=native)
    for index, line in enumerate(sys.stdin):
        prompt = json.loads(line)['message']['content']
        record('stream/prompt', native, text=prompt)
        exchange = scenario['answers'][index]
        write_rows(exchange['native'])
        for index, kind, content in exchange['steps']:
            send_stream(event='step_update', step_update={
                'step_index': index, 'step_type': kind, 'state': 'DONE',
                'text_delta': prompt if kind == 'user_input' else content,
            })
        send_stream(event='result', result=exchange['result'])


if '--input-format' in sys.argv:
    stream_json()
    sys.exit(0)


exchange_index = 0
held_prompts = []
for line in sys.stdin:
    message = json.loads(line)
    if 'id' not in message:
        continue
    key, method, params = message['id'], message['method'], message.get('params') or {}
    result = {}
    if method == 'initialize':
        if case == 'startup-exit' and not Path('first-launch').exists():
            Path('first-launch').touch()
            record(method, None)
            sys.exit(1)
        result = {'protocolVersion': 1, 'agentCapabilities': {},
                  'agentInfo': {'name': 'Antigravity ACP Server', 'version': version}}
    elif method in {'session/new', 'session/resume'}:
        resumed = method == 'session/resume'
        record(method, params.get('sessionId'))
        if resumed and (params['sessionId'] != native or not database.is_file()):
            send(id=key, error={'code': -32603, 'message': 'session not found'})
            continue
        if case != 'steer-wire' and not scenario.get('no_db'):
            create_database()
        result = {'sessionId': native}
        if case == 'stream-recovery':
            result['models'] = {'availableModels': [{'modelId': 'unselected-model'}]}
    elif method == 'session/set_model':
        model = params['modelId']
    elif method == 'session/prompt':
        assert params['sessionId'] == native
        prompt = '\n'.join(part.get('text', '') for part in params['prompt'])
        record(method, native, text=prompt, model=model, account=account, backend='dsh' if is_dsh else 'agy')
        if case == 'routes':
            route = 'dsh' if is_dsh else f'{account}:{model}'
            failure = scenario.get('failures', {}).get(route)
            if failure == 'quota':
                failure = 'Individual quota reached. Resets in 4d2h.' if not is_dsh else 'HTTP 402 Insufficient Balance'
            if failure:
                send(id=key, error={'code': -32603, 'message': failure})
                continue
            if is_dsh:
                receipt_for_dsh(prompt)
            chunk('Finished via ' + route)
        elif case == 'scripted':
            scripted_exchange(exchange_index, prompt, key)
            exchange_index += 1
            continue
        elif case == 'resume':
            if not resumed or version == "1.5.10":
                with sqlite3.connect(database) as db:
                    db.execute("INSERT INTO steps (step_type, status) VALUES (14, 3)")
            if version == '1.5.9':
                if resumed:
                    chunk('First request', 'user_message_chunk')
                    chunk('Previous answer (not part of this reply)')
                chunk(prompt, 'user_message_chunk')
            chunk('Current answer from ACP' if resumed else 'Previous answer (not part of this reply)')
        elif case.startswith('steer'):
            original = 'Owner report from ACP'
            correction = 'Corrected report from ACP'
            on_disk = '-db' in case
            if held is None:
                held = key
                if on_disk:
                    step(0, 14)
                    answer(1, original)
                chunk(original)
                continue
            send(id=held, result={'stopReason': 'end_turn', 'response': original})
            silent = 'c2c' in case
            final = '[[cortex:no-reply]]' if silent else correction
            if on_disk:
                step(2, 14)
                if case.endswith('-tool'):
                    answer(3, 'Tool is running', tools=True)
                    step(4, 132)
                    update('tool_call', toolCallId='check', kind='read', status='completed')
                answer(5, final)
            chunk('from ACP\n\n' + final if case.endswith('-tail') else final)
            combined = ('from ACP' if case.endswith('-tail') else original) + '\n\n' + final
            send(id=key, result={'stopReason': 'end_turn', 'response': combined})
            continue
        elif case.startswith('background-'):
            step(0, 14)
            step(1, 132, status=2, task='cid/background')
            answer(2, 'Preparing report')
            chunk('Preparing report')
            if case == 'background-timeout-notified':
                step(1, 132, task='cid/background')
                task_notice(3)
                step(4, 132)
            foreground_end(key)
            if case.startswith('background-timeout') or case == 'background-cancel':
                continue
            wait_for('release-notice')
            step(1, 132, task='cid/background')
            task_notice(3)
            answer(4, 'Checking the attachment', tools=True)
            Path('task-notified').touch()
            wait_for('release-answer')
            step(5, 132)
            answer(6, 'Attachment verified.')
            continue
        elif case == 'database-only':
            if not resumed:
                step(0, 14)
                answer(1, 'Previous answer (not part of this reply)')
                chunk('Previous answer (not part of this reply)')
            else:
                step(2, 14)
                answer(3, 'Current answer from native history')
        elif case == 'startup-exit':
            chunk('Recovered after launch failure.')
        elif case == 'transient-after-output':
            if not Path('first-attempt').exists():
                Path('first-attempt').touch()
                step(0, 14)
                chunk('Working on the report')
                send(id=key, error={'code': -32603, 'message': 'HTTP 503 Service Unavailable'})
                continue
            step(1, 14)
            chunk('Resumed without replay.')
        else:
            fail = (case == 'no-cross-route-after-output' or account == 'primary'
                    or (case == 'swap-family' and model != 'claude-opus-5-5-high'))
            if case == 'no-cross-route-after-output':
                with Path('effects.log').open('a') as effects:
                    effects.write('changed once\n')
                update('tool_call', toolCallId='write-once', kind='edit', status='completed')
                chunk('Change applied')
            if fail:
                send(id=key, error={'code': -32603, 'message': 'Individual quota reached. Resets in 4d2h.'})
                continue
            chunk('Completed on second account')
        result = {'stopReason': 'end_turn'}
    send(id=key, result=result)
