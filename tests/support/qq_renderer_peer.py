"""Loopback companion service speaking the documented Markdown ZIP protocol."""
from email.parser import BytesParser
from email.policy import default
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import io
import json
import threading
from types import SimpleNamespace
import zipfile

from PIL import Image
import pytest


def png(color):
    buffer = io.BytesIO()
    Image.new('RGB', (12, 12), color).save(buffer, 'PNG')
    return buffer.getvalue()


@pytest.fixture
def qq_renderer():
    peer = SimpleNamespace(requests=[], fail=False, pages=[png('red'), png('blue')])

    class Handler(BaseHTTPRequestHandler):
        def log_message(self, *_args):
            pass

        def do_POST(self):
            if self.path != '/v1/renderers/markdown/v1/render':
                self.send_error(404)
                return
            body = self.rfile.read(int(self.headers['Content-Length']))
            message = BytesParser(policy=default).parsebytes(
                b'Content-Type: ' + self.headers['Content-Type'].encode() + b'\r\n\r\n' + body)
            payload, = [p.get_payload(decode=True) for p in message.iter_parts()
                        if p.get_param('name', header='content-disposition') == 'payload']
            peer.requests.append(json.loads(payload))
            if peer.fail:
                self.send_error(503)
                return
            output = io.BytesIO()
            with zipfile.ZipFile(output, 'w') as archive:
                names = [f'page-{i}.png' for i in range(len(peer.pages))]
                archive.writestr('manifest.json', json.dumps({
                    'renderer': 'markdown', 'pages': [{'name': name} for name in names],
                }))
                for name, page in zip(names, peer.pages, strict=True):
                    archive.writestr(name, page)
            self.send_response(200)
            self.send_header('Content-Type', 'application/zip')
            self.send_header('Content-Length', str(output.tell()))
            self.end_headers()
            self.wfile.write(output.getvalue())

    with ThreadingHTTPServer(('127.0.0.1', 0), Handler) as server:
        peer.url = f'http://127.0.0.1:{server.server_port}'
        thread = threading.Thread(target=server.serve_forever, kwargs={'poll_interval': .02})
        thread.start()
        try:
            yield peer
        finally:
            server.shutdown()
            thread.join()
