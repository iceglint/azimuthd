"""Loopback task transport used by native harness tests."""
from contextlib import contextmanager
from http.server import BaseHTTPRequestHandler, HTTPServer
import json
import threading


@contextmanager
def api(media=None):
    calls = []
    class Handler(BaseHTTPRequestHandler):
        def do_GET(self):
            calls.append((self.path, self.headers.get('X-Cortex-Task')))
            if self.path.startswith('/cortex/v1/media?') and media is not None:
                self.send_response(200); self.end_headers()
                self.wfile.write(json.dumps(media).encode())
                return
            self.send_response(200); self.end_headers()
            self.wfile.write(b'TASK_API_TRANSPORT_OK')
        def do_POST(self):
            raw = self.rfile.read(int(self.headers['Content-Length']))
            ctype = self.headers.get('Content-Type', '')
            if self.path == '/markdown-images/v1/renderers/markdown/v1/render':
                calls.append((self.path, ctype, raw, self.headers.get('X-Cortex-Task')))
                self.send_response(200)
                self.send_header('Content-Type', 'application/zip'); self.end_headers()
                self.wfile.write(b'PK\x03\x04ZIPPAYLOAD')
                return
            if 'application/json' in ctype:
                body = json.loads(raw)
            else:
                body = raw.decode(errors='replace')
            calls.append((self.path, body, self.headers.get('X-Cortex-Task')))
            self.send_response(404 if self.path in {'/missing', '/cortex/v1/reactions'} else 200)
            self.send_header('Content-Type', 'application/json'); self.end_headers()
            self.wfile.write(json.dumps({'received': body}, ensure_ascii=False).encode())
        def log_message(self, *args): pass
    http = HTTPServer(('127.0.0.1', 0), Handler)
    thread = threading.Thread(target=http.serve_forever, daemon=True); thread.start()
    try: yield f'http://127.0.0.1:{http.server_port}', calls
    finally: http.shutdown(); http.server_close(); thread.join()
