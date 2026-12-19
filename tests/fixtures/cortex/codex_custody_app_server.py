"""Native JSONL peer for persisted history and interrupt receipts (no model)."""
import json
import os
from pathlib import Path
import sys
import time

root = Path.cwd()
rollout = root / 'rollout.json'
thread = 'local-native-thread'
mode = (root / 'mode.txt').read_text()
history = []
persist = False
if mode == 'mount':
    (root / 'launch-arguments.json').write_text(json.dumps(sys.argv[1:]))


def send(**frame):
    print(json.dumps(frame), flush=True)


def note(method, **params):
    send(method=method, params={'threadId': thread, **params})


def record(event):
    with (root / 'native.log').open('a') as file:
        file.write(event + '\n')


(root / 'native.pid').write_text(str(os.getpid()))
for line in sys.stdin:
    message = json.loads(line)
    if 'id' not in message:
        continue
    key, method, params = message['id'], message['method'], message.get('params') or {}
    result = {}
    if method == 'thread/start':
        record(method)
        # Model the negotiated rollout mode: this peer only implements legacy
        # rollouts, not the alternate SQLite/paginated history presentation.
        persist = params.get('historyMode') == 'legacy' and params.get('ephemeral') is not True
        result = {'thread': {'id': thread, 'turns': [], 'path': str(rollout) if persist else None}}
    elif method == 'thread/resume':
        record(method)
        with (root / 'resume.log').open('a') as attempts:
            print(params['threadId'], file=attempts)
        if mode == 'invalid-id':
            send(id=key, error={'code': -32600, 'message': 'invalid thread id'})
            continue
        if params['threadId'] != thread or not rollout.is_file():
            send(id=key, error={'code': -32600, 'message': 'no rollout found'})
            continue
        if 'historyMode' in params:
            send(id=key, error={'code': -32602, 'message': 'Resume must use existing history mode'})
            continue
        history = json.loads(rollout.read_text())
        persist = True
        result = {'thread': {'id': thread, 'turns': history, 'path': str(rollout)}}
    elif method == 'thread/read':
        result = {'thread': {'id': thread, 'turns': history}}
    elif method == 'turn/start':
        record(method)
        turn = {'id': 'turn-' + str(len(history) + 1), 'status': 'in_progress', 'items': []}
        history.append(turn)
        result = {'turn': {'id': turn['id']}}
    elif method == 'turn/interrupt':
        assert params['turnId'] == turn['id']
        record(method)
        if mode == 'lost-transport':
            sys.exit(0)
    send(id=key, result=result)
    if method == 'turn/start':
        if mode == 'quota':
            turn.update(status='failed', error={
                'message': 'You have hit your usage limit.',
                'codexErrorInfo': 'usageLimitExceeded',
            })
            note('turn/completed', turn=turn)
            continue
        note('item/completed', turnId=turn['id'], item={
            'type': 'userMessage', 'id': params['clientUserMessageId'],
            'clientId': params['clientUserMessageId'],
        })
        if mode == 'history':
            text = 'Remembered the first result' if len(history) > 1 else 'Recorded the first result'
            final = {'type': 'agentMessage', 'phase': 'final_answer', 'id': 'final-' + turn['id'], 'text': text}
            turn['items'].append(final)
            turn['status'] = 'completed'
            if persist:
                rollout.write_text(json.dumps(history))
            note('item/completed', turnId=turn['id'], item=final)
            note('turn/completed', turn=turn)
        elif mode == 'terminal-failure':
            turn.update(status='failed', error={'message': 'Turn refused by local peer'})
            note('turn/completed', turn=turn)
    elif method == 'turn/interrupt' and mode == 'receipt':
        note('turn/completed', turn={'id': 'other-turn', 'status': 'completed'})
        record('unrelated completion')
        # The test explicitly releases the matching receipt only after
        # observing the unrelated notification and pending controller wait.
        while not (root / 'release').exists():
            time.sleep(.01)
        turn['status'] = 'interrupted'
        record('matching receipt')
        note('turn/completed', turn=turn)
