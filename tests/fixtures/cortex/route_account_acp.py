"""Synthetic ACP peer accepts only the credential projected into its own HOME."""
import json
import os
from pathlib import Path
import sys
import time

login = Path.home() / '.gemini' / 'antigravity-cli' / 'antigravity-oauth-token'
token = json.loads(login.read_text())['token']
account = {'fixture-a': 'a', 'fixture-b': 'b'}[token]
native = f'native-{account}'

def send(**frame):
    print(json.dumps({'jsonrpc': '2.0', **frame}), flush=True)

for line in sys.stdin:
    request = json.loads(line)
    if 'id' not in request:
        continue
    method, params = request['method'], request.get('params', {})
    result = {}
    if method == 'initialize':
        result = {'protocolVersion': 1, 'agentCapabilities': {'loadSession': True}}
    elif method in {'session/new', 'session/resume', 'session/load'}:
        with Path(os.environ['FIXTURE_ACCOUNT_TRACE']).open('a') as log:
            log.write(json.dumps([account, params.get('sessionId')]) + '\n')
        assert params.get('sessionId') in (None, native), 'foreign conversation'
        result = {'sessionId': native}
    elif method == 'session/prompt':
        assert params['sessionId'] == native
        Path(os.environ['FIXTURE_ACCOUNT_TRACE']).with_suffix('.prompt').write_text(
            json.dumps(params['prompt'], ensure_ascii=False))
        if release := os.environ.get('FIXTURE_HOLD_PROMPT'):
            for _ in range(3000):
                if Path(release).exists():
                    break
                time.sleep(.01)
            else:
                raise TimeoutError('Backup prompt was never released')
        failure = os.environ.get('FIXTURE_ACCOUNT_A_ERROR') if account == 'a' else None
        if failure in {'quota_exhausted', 'third_party_quota'}:
            signal = os.environ.get('FIXTURE_QUOTA_SIGNAL', '')
            if 'text' in signal:
                send(method='session/update', params={'sessionId': native, 'update': {
                    'sessionUpdate': 'agent_message_chunk', 'stepIndex': 1,
                    'content': {'type': 'text', 'text': 'actual earlier answer'}, 'done': True}})
            if 'tool' in signal:
                with Path('quota-effect.log').open('a') as effect:
                    effect.write('external write\n')
                send(method='session/update', params={'sessionId': native, 'update': {
                    'sessionUpdate': 'tool_call', 'stepIndex': 2, 'toolCallId': 'write-once',
                    'status': 'completed', 'title': 'Record external effect'}})
            if failure == 'third_party_quota':
                text = 'Third-party quota reached. Please switch to Gemini models or upgrade your subscription to increase your limits. Resets in 3h55m11s.'
            else:
                text = '⚠ Individual quota reached. Please upgrade your subscription to increase your limits. Resets in 18h42m53s.'
        elif failure == 'authentication_required':
            send(id=request['id'], error={'code': -32603, 'message': 'HTTP 401: invalid API key'})
            continue
        else:
            text = 'managed backup'
        send(method='session/update', params={'sessionId': native, 'update': {
             'sessionUpdate': 'agent_message_chunk', 'stepIndex': 3, 'content': {'type': 'text', 'text': text},
             'done': True}})
        result = {'stopReason': 'end_turn', 'status': 'SUCCESS', 'response': text}
    elif method not in {'session/set_model', 'session/set_mode'}:
        raise AssertionError('Unexpected ACP method: ' + method)
    send(id=request['id'], result=result)
