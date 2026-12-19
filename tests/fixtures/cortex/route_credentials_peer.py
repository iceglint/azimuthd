"""A local Codex app-server peer reports a synthetic credential receipt."""
import atexit
import json
import os
from pathlib import Path
import signal
import sys
import time

assert 'app-server' in sys.argv
NATIVE = 'credential-fixture'

if evidence := os.environ.get('FIXTURE_LEASE_EVIDENCE'):
    record = Path(evidence)
    pending = Path(os.environ['FIXTURE_LEASE_MARKER'])
    home = Path(os.environ['CODEX_HOME'])
    synthetic_login = json.loads((home / 'auth.json').read_text())['tokens']['access_token']
    record.write_text(json.dumps({'args': sys.argv, 'home': str(home), 'pending': pending.exists(),
                                  'synthetic_login': synthetic_login == 'synthetic-local-credential'}))

    @atexit.register
    def closing():
        record.with_suffix('.closed').write_text(json.dumps({'pending': pending.exists()}))

    signal.signal(signal.SIGTERM, lambda *_: sys.exit(0))

def send(**frame):
    print(json.dumps(frame), flush=True)

for line in sys.stdin:
    request = json.loads(line)
    if 'id' not in request:
        continue
    method = request['method']
    if trace := os.environ.get('FIXTURE_CODEX_WIRE'):
        with Path(trace).open('a') as stream:
            stream.write(json.dumps(request) + '\n')
    if method in {'thread/start', 'thread/read', 'thread/resume'}:
        result = {'thread': {'id': NATIVE, 'turns': []}}
    elif method == 'turn/start':
        if evidence:
            params = request['params']
            record.with_suffix('.turn').write_text(json.dumps({
                'approvalPolicy': params.get('approvalPolicy'), 'permissions': params.get('permissions')}))
        result = {'turn': {'id': 'turn'}}
    elif method == 'model/list':
        with Path('model-list.log').open('a') as log:
            log.write('model/list\n')
        if Path('hold-catalog').exists():
            for _ in range(500):
                if Path('release-catalog').exists():
                    break
                time.sleep(.01)
            else:
                raise TimeoutError('Fixture was not released')
        result = {'data': [{'model': 'gpt-fixture', 'defaultReasoningEffort': 'low',
                           'supportedReasoningEfforts': [{'reasoningEffort': 'medium'}]}]}
    elif method == 'initialize':
        result = {'userAgent': 'credential-fixture'}
    else:
        raise AssertionError('Unexpected method: ' + method)
    send(id=request['id'], result=result)
    if method != 'turn/start':
        continue
    key = os.environ.get('DEEPSEEK_API_KEY')
    receipt = {'file-test-value': 'file', 'explicit-test-value': 'explicit'}.get(key, 'absent' if not key else 'foreign')
    model = request['params'].get('model') or 'default'
    if trace := os.environ.get('FIXTURE_CODEX_INPUT'):
        Path(trace).write_text(json.dumps(request['params']['input'], ensure_ascii=False))
    attempts = Path('native-models.jsonl')
    already_tried = attempts.exists() and json.dumps(model) in attempts.read_text().splitlines()
    with attempts.open('a') as log:
        log.write(json.dumps(model) + '\n')
    fail_model = os.environ.get('FIXTURE_UNAVAILABLE_MODEL')
    status = int(os.environ.get('FIXTURE_NATIVE_STATUS', '503'))
    fail = model == fail_model and not (already_tried and os.environ.get('FIXTURE_FAIL_ONCE'))
    if model.startswith('deepseek-') and not key:
        turn = {'id': 'turn', 'status': 'failed', 'items': [],
                'error': {'codexErrorInfo': 'other',
                          'message': 'Missing environment variable: `DEEPSEEK_API_KEY`.'}}
    elif fail:
        code, message = {
            401: ('httpConnectionFailed', 'HTTP 401 invalid API key'),
            403: ('model_forbidden', 'HTTP 403 model access denied'),
            429: ('httpConnectionFailed', 'HTTP 429: Individual quota reached'),
            503: ('httpConnectionFailed', 'HTTP 503 Service Unavailable'),
        }[status]
        if status == 403 and os.environ.get('FIXTURE_STRUCTURED_ONLY'):
            code, message = 'responseStreamConnectionFailed', '{"error":{"type":"invalid_request_error"}}'
        turn = {'id': 'turn', 'status': 'failed', 'items': [],
                'error': {'codexErrorInfo': {code: {'httpStatusCode': status}}, 'message': message}}
    else:
        response = Path(__file__).with_suffix('.response')
        if response.is_file():
            receipt = response.read_text()
            Path(__file__).with_suffix('.wire').write_text(json.dumps({'model': model}))
        item = {'type': 'agentMessage', 'phase': 'final_answer', 'id': 'answer', 'text': receipt}
        send(method='item/completed', params={'threadId': NATIVE, 'turnId': 'turn', 'item': item})
        turn = {'id': 'turn', 'status': 'completed', 'items': [item]}
    send(method='turn/completed', params={'threadId': NATIVE, 'turnId': 'turn', 'turn': turn})
