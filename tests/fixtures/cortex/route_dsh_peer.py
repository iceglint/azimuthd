"""DSH ACP peer records which endpoint and synthetic key reached the native process."""
import json
import os
from pathlib import Path
import re
import socket
import sys

patch = Path(sys.argv[sys.argv.index('--patch') + 1]).read_text()
def value(name):
    field = re.search(r'^\s+' + name + r': ("[^"]*")', patch, re.M)
    return json.loads(field[1]) if field else None

key_label = value('apiKeyEnv') or 'DEEPSEEK_API_KEY'  # built-in subscription config
key = os.environ.get(key_label)
with Path(__file__).with_suffix('.wire').open('a') as log:
    log.write(json.dumps({'base': value('baseURL'), 'api': value('api'), 'model': value('model'),
                          'provider': value('provider'), 'key_env': key_label, 'key': key,
                          'advertised': re.findall(r'^\s+- id: "([^"]*)"', patch, re.M),
                          'credential_in_patch': bool(key and key in patch)}) + '\n')

def write(**frame):
    print(json.dumps({'jsonrpc': '2.0', **frame}), flush=True)

for line in sys.stdin:
    request = json.loads(line)
    method = request.get('method')
    if 'id' not in request:
        continue
    if method == 'initialize':
        result = {'protocolVersion': 1, 'agentInfo': {'name': 'fixture-dsh'}}
    elif method == 'session/resume':
        Path(__file__).with_suffix('.resume').write_text(request['params']['sessionId'])
        write(id=request['id'], error={'code': -32602, 'message': 'session not found'})
        continue
    elif method in {'session/new', 'session/set_config_option'}:
        effort = 'medium' if method == 'session/new' else request['params']['value']
        if method == 'session/set_config_option':
            assert request['params']['configId'] == 'reasoning_effort'
            Path(__file__).with_suffix('.effort').write_text(effort)
        result = {'sessionId': 'native-dsh-fixture', 'configOptions': [{
            'id': 'reasoning_effort', 'currentValue': effort,
            'options': [{'value': 'low'}, {'value': 'medium'}]}]}
    elif method == 'session/prompt':
        if observer := value('socketPath'):
            prompt = '\n'.join(block['text'] for block in request['params']['prompt'] if block['type'] == 'text')
            ids = re.findall(r'^\[cortex-input:([A-Za-z0-9_.:-]+)\]', prompt, re.M)
            assert ids, 'No observed input identity'
            with socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as bridge:
                bridge.settimeout(8)
                bridge.connect(observer)
                bridge.sendall((json.dumps({'action': 'step_receipt', 'ids': ids,
                                            'sessionId': request['params']['sessionId']}) + '\n').encode())
                with bridge.makefile() as reply:
                    assert not json.loads(reply.readline()).get('ignored')
        response = Path(__file__).with_suffix('.response')
        text = response.read_text() if response.is_file() else json.dumps({
            'decision': 'new_request', 'reason': 'synthetic model result'})
        write(method='session/update', params={'sessionId': 'native-dsh-fixture', 'update': {
            'sessionUpdate': 'agent_message_chunk', 'content': {'type': 'text', 'text': text}}})
        result = {'stopReason': 'end_turn'}
    else:
        raise AssertionError('Unexpected ACP method: ' + str(method))
    write(id=request['id'], result=result)
