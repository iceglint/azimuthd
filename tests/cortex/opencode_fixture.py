"""Local OpenAI wire fixture and a fresh, credential-free OpenCode profile."""
from __future__ import annotations

from contextlib import contextmanager
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import os
from pathlib import Path
import queue
import signal
import subprocess
import threading
import time
from uuid import uuid4

import httpx


class MockLLM:
    def __init__(self):
        self.requests = []
        self.responses = queue.Queue()
        self.entered = threading.Event()
        self.release = threading.Event()
        owner = self

        class Handler(BaseHTTPRequestHandler):
            def do_POST(self):
                body = json.loads(self.rfile.read(int(self.headers['Content-Length'])))
                owner.requests.append(body)
                owner.entered.set()
                spec = owner.responses.get_nowait() if not owner.responses.empty() else {'text': 'OK'}
                if callable(spec):
                    spec = spec(body)
                if spec.get('wait'):
                    owner.release.wait(10)
                self.send_response(spec.get('status', 200))
                self.send_header('Content-Type', 'text/event-stream')
                self.send_header('Connection', 'close')
                try:
                    self.end_headers()
                except (BrokenPipeError, ConnectionResetError):
                    return
                if spec.get('status', 200) != 200:
                    self.wfile.write(json.dumps({'error': {'message': 'synthetic unavailable'}}).encode())
                    return
                delta = {'role': 'assistant'}
                if 'tool' in spec:
                    if 'text' in spec:
                        delta['content'] = spec['text']
                    delta['tool_calls'] = [{'index': 0, 'id': 'call_' + uuid4().hex,
                        'type': 'function', 'function': {'name': spec['tool'],
                        'arguments': json.dumps(spec.get('arguments', {}))}}]
                else:
                    delta['content'] = spec.get('text', 'OK')
                try:
                    for value, finish in ((delta, None), ({}, 'tool_calls' if 'tool' in spec else 'stop')):
                        event = {'id': 'synthetic', 'object': 'chat.completion.chunk', 'created': 0,
                            'model': body.get('model'), 'choices': [{'index': 0, 'delta': value, 'finish_reason': finish}]}
                        self.wfile.write(('data: ' + json.dumps(event) + '\n\n').encode())
                        self.wfile.flush()
                    self.wfile.write(b'data: [DONE]\n\n')
                except (BrokenPipeError, ConnectionResetError):
                    pass

            def log_message(self, *_):
                pass

        self.server = ThreadingHTTPServer(('127.0.0.1', 0), Handler)
        self.server.daemon_threads = True
        self.thread = threading.Thread(target=self.server.serve_forever, daemon=True)

    def __enter__(self):
        self.thread.start()
        return self

    def __exit__(self, *_):
        self.release.set()
        self.server.shutdown()
        self.server.server_close()
        self.thread.join()

    def config(self):
        return {'providers': {'mock': {'package': '@opencode/ai/providers/openai-compatible',
            'settings': {'baseURL': f'http://127.0.0.1:{self.server.server_port}/v1', 'apiKey': 'synthetic'},
            'models': {'probe': {'name': 'Synthetic Probe', 'limit': {'context': 32768, 'output': 1024}}}}}}


def profile_environment(root, config):
    env = {k: v for k, v in os.environ.items() if not any(s in k.upper() for s in
        ('API_KEY', 'TOKEN', 'CREDENTIAL', 'GOOGLE_', 'GEMINI_', 'OPENCODE_', 'ALL_PROXY'))}
    for key, name in (('HOME', 'home'), ('XDG_DATA_HOME', 'data'), ('XDG_CONFIG_HOME', 'config'),
                      ('XDG_STATE_HOME', 'state'), ('XDG_CACHE_HOME', 'cache')):
        path = Path(root) / name
        path.mkdir(parents=True, exist_ok=True, mode=0o700)
        env[key] = str(path)
    env.update(OPENCODE_CONFIG_CONTENT=json.dumps(config), OPENCODE_CONFIG_PROJECT_DISABLE='1',
        OPENCODE_DISABLE_CLAUDE_CODE='1', OPENCODE_DISABLE_MODELS_FETCH='1',
        OPENCODE_FILEWATCHER_DISABLE='1', OPENCODE_DISABLE_FFF='1',
        OPENCODE_SERVER_PASSWORD='synthetic-' + uuid4().hex,
        NO_PROXY='127.0.0.1,localhost', no_proxy='127.0.0.1,localhost')
    return env


class NativeServer:
    def __init__(self, root, config, *, env=None):
        self.root = Path(root).resolve()
        self.root.mkdir(parents=True, exist_ok=True)
        self.env = env or profile_environment(self.root / 'profile', config)
        self.log = self.root / ('serve-' + uuid4().hex + '.log')
        self.proc = None
        self.client = None
        self.events = []
        self.event_stop = threading.Event()

    def __enter__(self):
        binary = os.environ['OPENCODE_TEST_EXECUTABLE']
        self.output = self.log.open('w+')
        self.proc = subprocess.Popen([binary, 'serve', '--hostname', '127.0.0.1', '--port', '0'],
            cwd=self.root, env=self.env, start_new_session=True, stdout=self.output, stderr=subprocess.STDOUT)
        deadline = time.monotonic() + 15
        while time.monotonic() < deadline:
            import re
            match = re.search(r'http://127\.0\.0\.1:\d+', self.log.read_text())
            if match:
                self.client = httpx.Client(base_url=match[0] + '/api/', trust_env=False,
                    auth=('opencode', self.env['OPENCODE_SERVER_PASSWORD']), timeout=30)
                try:
                    value = self.call('GET', 'session?limit=1')
                    if isinstance(value.get('data'), list):
                        return self
                except (httpx.HTTPError, ValueError):
                    self.client.close()
            if self.proc.poll() is not None:
                break
            time.sleep(.05)
        self.__exit__()
        raise RuntimeError('OpenCode mock server failed to start')

    def call(self, method, path, data=None):
        response = self.client.request(method, path, json=data)
        response.raise_for_status()
        return response.json() if response.content else None

    def start_events(self):
        self.event_ready = threading.Event()

        def reader():
            try:
                with httpx.Client(trust_env=False, auth=('opencode', self.env['OPENCODE_SERVER_PASSWORD']),
                                  timeout=httpx.Timeout(30, read=None)) as client:
                    with client.stream('GET', str(self.client.base_url) + 'event') as stream:
                        self.event_ready.set()
                        for line in stream.iter_lines():
                            if line.startswith('data:'):
                                self.events.append(json.loads(line[5:]))
                            if self.event_stop.is_set():
                                break
            except (httpx.HTTPError, ValueError):
                pass

        self.event_thread = threading.Thread(target=reader, daemon=True)
        self.event_thread.start()
        assert self.event_ready.wait(5)

    def settled_catalog(self):
        deadline = time.monotonic() + 20
        while time.monotonic() < deadline:
            result = self.call('GET', 'model')
            if any(item.get('providerID') == 'mock' for item in result['data']):
                return result
            time.sleep(.1)
        raise TimeoutError('model plugins did not settle')

    def create(self, **extra):
        value = self.call('POST', 'session', {'title': 'Synthetic fixed title',
            'model': {'providerID': 'mock', 'id': 'probe'}, **extra})['data']
        return value['id']

    def prompt(self, session, text='Reply OK', **extra):
        msg = 'msg_' + uuid4().hex
        self.call('POST', f'session/{session}/prompt', {'id': msg, 'text': text,
            'model': {'providerID': 'mock', 'id': 'probe'}, **extra})
        return msg

    def wait(self, session, msg, timeout=10):
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            rows = self.call('GET', f'session/{session}/message?limit=100')['data']
            if any(row['id'] == msg for row in rows) and rows[0]['type'] == 'idle':
                return rows
            time.sleep(.05)
        raise TimeoutError('Synthetic session did not settle')

    def __exit__(self, *_):
        self.event_stop.set()
        if self.proc and self.proc.poll() is None:
            os.killpg(self.proc.pid, signal.SIGTERM)
            try:
                self.proc.wait(3)
            except subprocess.TimeoutExpired:
                os.killpg(self.proc.pid, signal.SIGKILL)
                self.proc.wait()
        if hasattr(self, 'event_thread'):
            self.event_thread.join(2)
        if self.client:
            self.client.close()
        if hasattr(self, 'output'):
            self.output.close()
