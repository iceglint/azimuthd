"""Native wire and Slack audio process entrypoints for managed consumer scenarios."""
from contextlib import contextmanager
import json
import os
from pathlib import Path
import runpy
import sys
import time

AGY_LOGIN = '.gemini/antigravity-cli/antigravity-oauth-token'


@contextmanager
def local_deepseek(endpoint):
    """Connect to the fixture at the SDK transport boundary, preserving actual HTTP."""
    import httpx
    upstream = httpx.URL(endpoint)
    assert upstream.host == '127.0.0.1' and upstream.scheme == 'http'
    send = httpx.AsyncHTTPTransport.handle_async_request

    async def route(transport, request):
        if request.url.host == 'api.deepseek.com':
            request.url = request.url.copy_with(scheme=upstream.scheme, host=upstream.host, port=upstream.port)
        return await send(transport, request)

    httpx.AsyncHTTPTransport.handle_async_request = route
    try:
        yield
    finally:
        httpx.AsyncHTTPTransport.handle_async_request = send


def append(path, row):
    with Path(path).open('a') as output:
        output.write(json.dumps(row) + '\n')


def codex(cfg):
    def send(**payload):
        print(json.dumps(payload), flush=True)

    session, turn = 'managed-review', 'review-turn'
    auth = json.loads((Path(os.environ['CODEX_HOME']) / 'auth.json').read_text())
    for line in sys.stdin:
        request = json.loads(line)
        if 'id' not in request:
            continue
        method, params = request['method'], request.get('params', {})
        result = {'thread': {'id': session, 'turns': []}} if method == 'thread/start' else {}
        if method == 'turn/start':
            append(cfg['trace'], {'key': auth['tokens']['access_token'], 'prompt': params['input'][0]['text'],
                                  'pending': Path(cfg['pending']).is_file(), 'approval': params['approvalPolicy']})
            result = {'turn': {'id': turn}}
        send(id=request['id'], result=result)
        if method == 'turn/start':
            item = {'id': 'answer', 'type': 'agentMessage', 'text': json.dumps(cfg['result'])}
            send(method='turn/completed', params={'threadId': session, 'turnId': turn,
                 'turn': {'id': turn, 'status': 'completed', 'items': [item]}})


def acp(cfg):
    def send(**payload):
        print(json.dumps({'jsonrpc': '2.0', **payload}), flush=True)

    login = Path.home() / AGY_LOGIN
    for line in sys.stdin:
        request = json.loads(line)
        method = request.get('method')
        if method is None or 'id' not in request:
            continue
        result = {}
        if method == 'initialize':
            result = {'protocolVersion': 1, 'agentCapabilities': {'loadSession': True}}
        elif method == 'session/new':
            result = {'sessionId': 'managed-acp'}
        if method == 'session/prompt':
            choices = []
            for seq, path in enumerate([*cfg['reads'], str(login)]):
                send(id=f'read-{seq}', method='session/request_permission', params={
                    'sessionId': 'managed-acp', 'toolCall': {'kind': 'read', 'locations': [{'path': path}]},
                    'options': [{'kind': 'allow_once', 'optionId': 'allow'}, {'kind': 'reject_once', 'optionId': 'reject'}],
                })
                for line in sys.stdin:
                    reply = json.loads(line)
                    if reply.get('id') == f'read-{seq}':
                        choices.append(reply['result']['outcome'].get('optionId'))
                        break
                    if 'method' in reply and 'id' in reply:
                        send(id=reply['id'], result={})
            append(cfg['trace'], {'key': json.loads(login.read_text())['token'], 'home': str(login.parents[2]),
                                  'choices': choices})
            text = 'permission check complete'
            send(method='session/update', params={'sessionId': 'managed-acp', 'update': {
                'sessionUpdate': 'agent_message_chunk', 'stepIndex': 1,
                'content': {'type': 'text', 'text': text}, 'done': True}})
            result = {'stopReason': 'end_turn', 'status': 'SUCCESS', 'response': text}
        send(id=request['id'], result=result)


def voice(cfg):
    login = Path.home() / AGY_LOGIN
    auth = json.loads(login.read_text())
    append(cfg['trace'], {'staged': str(login), 'login': auth,
                          'recording': (Path.cwd() / 'recording.wav').is_file()})
    if cfg.get('refresh') and auth['token'] == cfg['refresh_from']:
        login.write_text(json.dumps(cfg['refresh']))
        if released := cfg.get('released'):
            for _ in range(1000):
                if Path(released).exists():
                    break
                time.sleep(.01)
            else:
                raise TimeoutError('fixture refresh was never released')
    print(json.dumps({'structured_output': {'status': 'ok', 'text': cfg['text']}}))


def slack_worker(cfg):
    script = sys.argv.pop(1)
    raw = Path(sys.argv[-1]).read_text()
    routing = json.loads(raw)['_account_route']['config']
    append(cfg['trace'], {'key': os.environ.get('DEEPSEEK_API_KEY'), 'foreign': os.environ.get('UNRELATED_SECRET'),
                          'inline_secret': any(secret in raw for secret in ('managed-env-value', 'foreign-env-value')),
                          'access': routing.get('access'),
                          'managed': any(routing.get(key) for key in ('account', 'account_pool', 'account_policy'))})
    os.environ['PYTHONPATH'] = os.pathsep.join((str(Path(__file__).parent), os.environ['PYTHONPATH']))
    with local_deepseek(cfg['endpoint']):
        runpy.run_path(script, run_name='__main__')


def unexpected_native(cfg):
    append(cfg['trace'], {'argv': sys.argv[1:]})
    raise SystemExit(1)


if __name__ == '__main__':
    config = json.loads(Path(__file__).with_suffix('.json').read_text())
    {'codex': codex, 'acp': acp, 'voice': voice, 'slack-worker': slack_worker,
     'unexpected-native': unexpected_native}[config['action']](config)
