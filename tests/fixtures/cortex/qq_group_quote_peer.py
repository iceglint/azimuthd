#!/usr/bin/env python3
"""Local ACP / Codex JSONL peer for QQ quote and scripted protocol replays."""
import json
import os
from pathlib import Path
import sys
import time


def send(**frame):
    print(json.dumps({'jsonrpc': '2.0', **frame}), flush=True)


def response(payload):
    reaction = os.environ.get('QQ_TEST_REACTION')
    if reaction:
        from urllib.error import HTTPError
        from urllib.request import Request, urlopen

        url, lease, logfile = json.loads(reaction)
        request = Request(url + '/cortex/v1/operation',
                          data=b'{"operation":"reaction","payload":{"reaction":"sleep"}}',
                          headers={'Content-Type': 'application/json', 'X-Cortex-Task': lease})
        try:
            with urlopen(request, timeout=5) as result:
                outcome = result.status
        except HTTPError as error:
            outcome = error.code
        Path(logfile).write_text(str(outcome))
    script = os.environ.get('QQ_TEST_ACP_SCRIPT')
    if script:
        path = Path(script)
        trace = path.with_suffix('.jsonl')
        index = len(trace.read_text().splitlines()) if trace.is_file() else 0
        with trace.open('a') as output:
            print(json.dumps(payload, ensure_ascii=False), file=output)
        return json.loads(path.read_text())[index]
    prompt = json.dumps(payload, ensure_ascii=False)
    return '32加27等于59。' if '32加27等于多少？' in prompt else '未收到被引用的问题。'


def update(tag, text='', **fields):
    send(method='session/update', params={'sessionId': 'quote-peer', 'update': {
        'sessionUpdate': tag, 'content': {'type': 'text', 'text': text}, **fields}})


def permission(path, index):
    rid = f'permission-{index}'
    send(id=rid, method='session/request_permission', params={
        'sessionId': 'quote-peer', 'toolCall': {
            'toolCallId': rid, 'kind': 'read', 'name': 'read_file',
            'locations': [{'path': path}],
        }, 'options': [{'kind': 'allow_once', 'optionId': 'read-once'},
                       {'kind': 'reject_once', 'optionId': 'reject-once'}],
    })
    # The only outstanding client reply while this prompt is waiting.
    receipt = json.loads(sys.stdin.readline())
    if receipt['id'] != rid:
        raise ValueError(receipt)
    return receipt['result']['outcome']['optionId']


def barrier(path):
    path = Path(path)
    path.touch()
    deadline = time.monotonic() + 8
    while not path.with_suffix('.ready').exists():
        if time.monotonic() >= deadline:
            raise TimeoutError(path)
        time.sleep(.01)


def acp(frame):
    if 'id' not in frame:
        return
    method = frame['method']
    result = {}
    if method == 'initialize':
        result = {'protocolVersion': 1, 'agentCapabilities': {}}
    elif method == 'session/new':
        result = {'sessionId': 'quote-peer', 'models': {'currentModelId': 'fixture-model'}}
    elif method == 'session/prompt':
        text = response(frame['params']['prompt'])
        step = text if isinstance(text, dict) else {'text': text}
        if step.get('before'):
            barrier(step['before'])
        if 'reads' in step:
            options = [permission(path, i) for i, path in enumerate(step['reads'])]
            with Path(os.environ['QQ_TEST_ACP_SCRIPT']).with_suffix('.permissions').open('a') as out:
                print(json.dumps(options), file=out)
        for tag, chunk, fields in step.get('updates', []):
            update(tag, chunk, **fields)
        text = step.get('text', '')
        if text:
            update('agent_message_chunk', text, done=True,
                   **({'stepIndex': step['step']} if 'step' in step else {}))
        result = {'stopReason': 'end_turn', 'status': 'SUCCESS', 'response': text}
        send(id=frame['id'], result=result)
        if step.get('after'):
            barrier(step['after'])
        for tag, chunk, fields in step.get('late', []):
            update(tag, chunk, **fields)
        return
    send(id=frame['id'], result=result)


def codex(frame):
    if 'id' not in frame:
        return
    method = frame['method']
    thread = 'quote-thread'
    turn_id = 'quote-turn'
    result = {}
    if method in {'thread/start', 'thread/read', 'thread/resume'}:
        result = {'thread': {'id': thread, 'turns': []}}
    elif method == 'turn/start':
        result = {'turn': {'id': turn_id}}
    send(id=frame['id'], result=result)
    if method != 'turn/start':
        return
    params = frame['params']
    client_id = params['clientUserMessageId']
    user = {'type': 'userMessage', 'id': client_id, 'clientId': client_id}
    final = {'type': 'agentMessage', 'phase': 'final_answer', 'id': 'final',
             'text': response(params['input'])}
    for item in (user, final):
        send(method='item/completed', params={'threadId': thread, 'turnId': turn_id, 'item': item})
    send(method='turn/completed', params={'threadId': thread, 'turn': {
        'id': turn_id, 'status': 'completed', 'items': [user, final]}})


if '--input-format' in sys.argv and os.environ.get('QQ_TEST_FAST_JSON'):
    sys.stdin.read()
    send(status='SUCCESS', structured_output=json.loads(os.environ['QQ_TEST_FAST_JSON']))
    sys.exit(0)

for line in sys.stdin:
    (codex if 'app-server' in sys.argv else acp)(json.loads(line))
