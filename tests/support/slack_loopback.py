"""Socket-level JSON/form peer for synthetic Slack API scenarios."""
from contextlib import contextmanager
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import threading
from urllib.parse import parse_qs, urlsplit


@contextmanager
def slack_loopback(dispatch):
    """dispatch(method, parameters, raw_body) returns a body, (status, body), or None to drop the connection."""
    class Handler(BaseHTTPRequestHandler):
        def log_message(self, *_):
            pass

        def handle_api(self):
            url = urlsplit(self.path)
            raw = self.rfile.read(int(self.headers.get('Content-Length', 0)))
            params = {k: v[0] for k, v in parse_qs(url.query).items()}
            content_type = self.headers.get_content_type()
            if raw and content_type == 'application/json':
                params.update(json.loads(raw))
            if raw and content_type == 'application/x-www-form-urlencoded':
                params.update({k: v[0] for k, v in parse_qs(raw.decode()).items()})
            answer = dispatch(url.path.rsplit('/', 1)[-1], params, raw)
            if answer is None:
                self.close_connection = True
                return
            status, answer = answer if isinstance(answer, tuple) else (200, answer)
            data = answer if isinstance(answer, bytes) else json.dumps(answer).encode()
            self.send_response(status)
            self.send_header('Content-Type', 'application/json')
            self.send_header('Content-Length', str(len(data)))
            self.end_headers()
            self.wfile.write(data)

        do_GET = do_POST = handle_api

    with ThreadingHTTPServer(('127.0.0.1', 0), Handler) as server:
        worker = threading.Thread(target=server.serve_forever, kwargs={'poll_interval': 0.02})
        worker.start()
        try:
            yield 'http://127.0.0.1:' + str(server.server_port)
        finally:
            server.shutdown()
            worker.join()


class NativeSlack:
    """Synthetic Slack thread/channel peer for delivery and provenance checks."""

    def __init__(self):
        self.parents = {('C1', '1.000001'): {'ts': '1.000001', 'text': 'parent'}}
        self.messages = []
        self.calls = []
        self.remove_parent_after_post = False

    def answer(self, method, payload, _raw):
        self.calls.append((method, payload))
        channel = payload.get('channel')
        if method == 'chat.postMessage':
            parent = payload.get('thread_ts')
            # Reproduce the actual original receipt + native history: an invalid
            # channel/parent combination was accepted as a main-channel message.
            thread = parent if (channel, parent) in self.parents else None
            message = {**payload, 'ts': f'{10 + len(self.messages)}.000001', 'thread_ts': thread}
            self.messages.append(message)
            if not parent:
                self.parents[(channel, message['ts'])] = message
            if self.remove_parent_after_post:
                self.parents.pop((channel, parent), None)
            return {'ok': True, 'ts': message['ts'], 'channel': channel, 'message': message}
        if method == 'conversations.replies':
            parent = self.parents.get((channel, payload['ts']))
            if parent is None:
                return {'ok': False, 'error': 'thread_not_found'}
            rows = [parent, *(m for m in self.messages
                              if m['channel'] == channel and m.get('thread_ts') == payload['ts'])]
        elif method == 'conversations.history':
            rows = [m for m in self.messages if m['channel'] == channel]
        else:
            raise AssertionError(f'unexpected platform write/read: {method}')
        if payload.get('oldest') and payload.get('latest'):
            rows = [m for m in rows if payload['oldest'] <= m['ts'] <= payload['latest']]
        return {'ok': True, 'messages': rows[:int(payload.get('limit', 100))]}
