#!/usr/bin/env python3
"""ACP peer persists first-use identities and the actual prompt for each turn."""
import json
import os
from pathlib import Path
import re
import socket
import sys
import time


def send(**payload):
    print(json.dumps({'jsonrpc': '2.0', **payload}), flush=True)


def acknowledge_dsh(text, session):
    # DSH's ACP completion isn't a consumption receipt. The native observer
    # sends this separate event to the address in the generated ACP patch.
    if '--patch' not in sys.argv:
        return
    patch = Path(sys.argv[sys.argv.index('--patch') + 1])
    match = re.search(r'- id: cortex-consumption\n.*?socketPath: ([^\n]+)', patch.read_text(), re.S)
    assert match, 'DSH patch has no consumption observer'
    address = json.loads(match[1])
    ids = re.findall(r'\[cortex-input:([^\]]+)\]', text)
    assert ids, 'current DSH input has no receipt marker'
    with socket.socket(socket.AF_UNIX) as bridge:
        bridge.settimeout(10)
        bridge.connect(address)
        bridge.sendall((json.dumps({'action': 'request', 'sessionId': session, 'ids': ids}) + '\n').encode())
        with bridge.makefile('rb') as reply:
            assert json.loads(reply.readline()) == {}


if '--output-format' in sys.argv:
    # The actual AGY recognizer copies the recording to an isolated cwd.
    # Return the fixture transcript over that CLI's ordinary JSON protocol.
    root = Path(os.environ['REBUILD_AUDIO_FIXTURE'])
    recording, = Path.cwd().glob('recording.*')
    assert recording.read_bytes()[:4] == b'RIFF'
    with (root / 'asr-requests').open('a') as seen:
        seen.write('recording\n')
    if (root / 'asr-hold').is_file():
        until = time.monotonic() + 30
        while not (root / 'asr-release').is_file() and time.monotonic() < until:
            time.sleep(.01)
        assert (root / 'asr-release').is_file()
    text = (root / 'transcript.txt').read_text()
    print(json.dumps({'structured_output': {'status': 'ok' if text else 'no_speech', 'text': text}}))
    sys.exit(0)


log = Path('rebuilt-acp.jsonl')
for line in sys.stdin:
    request = json.loads(line)
    if 'id' not in request:
        continue
    method, params = request.get('method'), request.get('params') or {}
    result = {}
    if method == 'initialize':
        result = {'protocolVersion': 1, 'agentInfo': {'name': 'fixture', 'version': '1'},
                  'agentCapabilities': {'loadSession': True}}
    elif method in {'session/new', 'session/resume', 'session/load'}:
        counter = Path('acp-native-count')
        number = int(counter.read_text()) if counter.exists() else 0
        if method == 'session/new':
            counter.write_text(str(number + 1))
            native = f'99f775b1-bb95-47db-8bd3-{number + 1:012d}'
        else:
            native = params['sessionId']
        result = {'sessionId': native}
    elif method == 'session/prompt':
        text = '\n'.join(part['text'] for part in params['prompt'] if part['type'] == 'text')
        acknowledge_dsh(text, native)
        with log.open('a') as output:
            output.write(json.dumps({'session': native, 'text': text}) + '\n')
        answer = 'REBUILD ANSWER' if 'LATEST REVISION OF THE REQUEST' in text else 'FIRST ANSWER'
        send(method='session/update', params={'sessionId': native, 'update': {
            'sessionUpdate': 'agent_message_chunk', 'content': {'type': 'text', 'text': answer}, 'done': True}})
        result = {'stopReason': 'end_turn', 'status': 'SUCCESS', 'response': answer}
    send(id=request['id'], result=result)
