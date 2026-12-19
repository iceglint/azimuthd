#!/usr/bin/env python3
"""Local OpenCode HTTP/SSE peer. Scenario files describe only native wire state."""
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import os
from pathlib import Path
import sys
import time
from urllib.parse import urlsplit

root = Path(__file__).resolve().parent
spec = json.loads((root / 'oc-scenario.json').read_text())
if spec.get('cli'):
    (root / 'oc-launch.json').write_text(json.dumps({
        'args': sys.argv[1:], 'home': os.environ['HOME'], 'proxy': os.environ.get('HTTPS_PROXY'),
        'mcp': 'mcp' in json.loads(os.environ.get('OPENCODE_CONFIG_CONTENT', '{}')),
    }))
    if sys.argv[1:4] == ['--standalone', 'auth', 'login']:
        raise SystemExit(0)
reads = {}
rows = []
session = {}
state = Path(os.environ['HOME']) / 'native-transcript.json'
if state.exists():
    session, rows = json.loads(state.read_text())

def finish(kind, error=None):
    assistant_error = spec.get('assistant_error')
    rows[:0] = [
        {'type': 'idle', 'id': 'idle-' + str(len(rows)), 'outcome': 'failed' if error else 'succeeded',
         'error': error},
        {'type': 'assistant', 'id': 'reply-' + str(len(rows)), 'model': session['model'],
         'time': {'completed': 1}, 'finish': kind,
         'error': assistant_error,
         'content': [] if assistant_error else [
             {'type': 'text', 'text': spec.get('reply', 'durable reply' if error else 'continued reply')},
         ]},
    ]

class Handler(BaseHTTPRequestHandler):
    def serve(self):
        path = urlsplit(self.path).path.removeprefix('/api/')
        body = json.loads(self.rfile.read(int(self.headers.get('Content-Length', '0'))) or 'null')
        with (root / 'oc-wire.jsonl').open('a') as log:
            log.write(json.dumps([self.command, self.path, body]) + '\n')
        if path == 'event':
            attempt = reads.get('event', 0)
            reads['event'] = attempt + 1
            self.send_response(200)
            self.send_header('Content-Type', 'text/event-stream')
            self.end_headers()
            if spec.get('gap') and not attempt:
                self.wfile.write(b': disconnect before terminal\n\n')
                return
            # Model a stable idle stream. Repeated immediate EOF races client
            # cancellation at shutdown and is not part of a catalog test.
            try:
                for _ in range(240):
                    self.wfile.write(b': keepalive\n\n')
                    time.sleep(.25)
            except (BrokenPipeError, ConnectionResetError):
                pass
            return
        endpoint = path.split('/')[-1]
        count = reads.get(endpoint, 0)
        reads[endpoint] = count + 1
        status, data = 200, None
        if endpoint in spec.get('catalog', {}):
            snapshots = spec['catalog'][endpoint]
            data = snapshots[min(count, len(snapshots) - 1)]
        elif path == 'session' and self.command == 'GET':
            if spec.get('unavailable'):
                status = 503
            data = []
        elif path == 'session' and self.command == 'POST':
            expected = spec.get('required_model')
            if expected is not None and body.get('model') != expected:
                status, data = 422, {'error': 'native model must include the selected variant'}
            else:
                session.update(body, id='native')
                data = session
        elif path == 'session/native':
            if self.command == 'PATCH':
                session.update(body)
            data = session
        elif endpoint in {'inbox', 'permission'}:
            data = []
        elif endpoint == 'message':
            data = rows
        elif endpoint == 'prompt':
            rows.insert(0, {'type': 'user', 'id': body['id']})
            if not spec.get('held'):
                finish(spec.get('finish', 'stop'), spec.get('error'))
            data = {}
        elif endpoint == 'interrupt' and spec.get('held'):
            rows.insert(0, {'type': 'idle', 'id': 'interrupted', 'outcome': 'interrupted'})
            data = {}
        elif endpoint == 'synthetic' and spec.get('allow_continuation'):
            finish('stop')
            data = {}
        else:
            status = 404
        if self.command != 'GET' and status == 200:
            state.write_text(json.dumps([session, rows]))
        content = json.dumps(data if path == 'config' else {'data': data}).encode()
        self.send_response(status)
        self.send_header('Content-Type', 'application/json')
        self.send_header('Content-Length', str(len(content)))
        self.end_headers()
        self.wfile.write(content)

    do_GET = do_POST = do_PATCH = serve

    def log_message(self, *_):
        pass

with ThreadingHTTPServer(('127.0.0.1', 0), Handler) as server:
    print(f'http://127.0.0.1:{server.server_port}', flush=True)
    server.serve_forever()
