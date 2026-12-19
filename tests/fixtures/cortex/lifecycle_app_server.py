#!/usr/bin/env python3
"""Local Codex JSONL peer: consume, hold, steer, interrupt, or finish."""
import json
import os
from pathlib import Path
import re
import select
import sys
from uuid import uuid4

history = []
control = Path('rebuild-peer-mode')
rebuild = control.read_text().strip() if control.exists() else ''


def send(**frame):
    print(json.dumps(frame), flush=True)


def note(method, **params):
    send(method=method, params={'threadId': thread, 'turnId': turn['id'], **params})


def record(labels):
    with Path('model-effects.log').open('a') as effects:
        effects.writelines(label + '\n' for label in labels)


def consume(params):
    marker = {'type': 'userMessage', 'id': params['clientUserMessageId'],
              'clientId': params['clientUserMessageId']}
    turn['items'].append(marker)
    note('item/completed', item=marker)
    if rebuild:
        with Path('rebuild-wire.jsonl').open('a') as log:
            print(json.dumps({'thread': thread, 'input': params['input']}), file=log)
    else:
        record(labels)


def finish(status, text=None):
    if text:
        final = {'type': 'agentMessage', 'phase': 'final_answer', 'id': turn['id'] + '-final',
                 'text': text}
        turn['items'].append(final)
        note('item/completed', item=final)
    turn['status'] = status
    note('turn/completed', turn=turn)


def requests():
    # Keep answering thread/read until the test has observed the refusal.
    stream = sys.stdin.fileno()
    failure = Path('fail-native-turn')
    buffer = b''
    while True:
        if not rebuild and history and history[-1]['status'] == 'in_progress':
            if failure.exists():
                failure.unlink()
                sys.exit(23)
            if not select.select([stream], [], [], .02)[0]:
                continue
        chunk = os.read(stream, 65536)
        if not chunk:
            return
        *lines, buffer = (buffer + chunk).split(b'\n')
        yield from lines


for line in requests():
    request = json.loads(line)
    if 'id' not in request:
        continue
    method, params = request['method'], request.get('params') or {}
    result = {}
    if method in {'thread/start', 'thread/resume', 'thread/read'}:
        if method == 'thread/start':
            thread, history = str(uuid4()), []
        else:
            thread = params['threadId']
        result = {'thread': {'id': thread, 'turns': history}}
    elif method == 'turn/start':
        turn = {'id': 'turn-' + str(len(history) + 1), 'status': 'in_progress', 'items': []}
        history.append(turn)
        result = {'turn': {'id': turn['id']}}
    labels = [] if rebuild else re.findall(r'LIFECYCLE_[A-Z]+', str(params.get('input', ())))
    if method == 'turn/steer':
        assert params['expectedTurnId'] == turn['id']
        if 'LIFECYCLE_DECLINE' in labels:
            record(['rejected'])
            send(id=request['id'], error={'message': 'steer_rejected', 'code': -32000})
            continue
    send(id=request['id'], result=result)
    if method in {'turn/start', 'turn/steer'}:
        consume(params)
        if rebuild:
            text = '\n'.join(part.get('text', '') for part in params['input'])
            if method == 'turn/steer':
                finish('completed', 'CURRENT APPROVAL FINISHED')
            elif 'CONTINUE IN NEW CONTEXT' in text:
                finish('completed', 'REBUILT APPROVAL')
            elif 'HOLD CURRENT APPROVAL' not in text:
                finish('completed', 'BLUE LABEL CONFIRMED')
            continue
    if method == 'turn/start':
        if 'LIFECYCLE_DECLINE' in labels:
            finish('completed', 'Declined request recovered')
        elif 'LIFECYCLE_BACKGROUND' in labels:
            note('item/completed', item={'id': 'effect', 'type': 'commandExecution',
                 'command': 'example check', 'status': 'completed', 'exitCode': 0})
        elif not set(labels) & {'LIFECYCLE_HOLD', 'LIFECYCLE_CANCEL', 'LIFECYCLE_CRASH'}:
            finish('completed', 'Completed: ' + ', '.join(labels))
    elif method == 'turn/steer' and 'LIFECYCLE_ACCEPT' not in labels:
        finish('completed', 'Updated: ' + ', '.join(labels))
    elif method == 'turn/interrupt':
        assert not rebuild, 'rebuild must not interrupt an active turn'
        assert params['turnId'] == turn['id']
        finish('interrupted')
