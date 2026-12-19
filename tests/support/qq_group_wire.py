"""Loopback QQ history, reliable source and outbound protocol for group scenarios."""
from contextlib import contextmanager
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
from threading import Thread
from time import sleep, time
from urllib.parse import parse_qsl, urlsplit

import pytest


@contextmanager
def open_qq_group_wire():
    class Wire:
        rows = []
        bridge_parts = {}
        subscriptions = []
        pending = []
        acknowledgements = []
        sent = []
        reads = []
        ack_observer = None
        read_observer = None
        reject_outbound = False
        reject_reaction = False
        reactions = []
        completions = []
        completion_auth = []
        next_id = None
        model_reply = None

    wire = Wire()

    class Handler(BaseHTTPRequestHandler):
        def log_message(self, *args):
            pass

        def reply(self, value, status=200):
            body = json.dumps(value).encode()
            self.send_response(status)
            self.send_header('Content-Type', 'application/json')
            self.send_header('Content-Length', str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def do_GET(self):
            request = urlsplit(self.path)
            args = dict(parse_qsl(request.query))
            wire.reads.append((request.path, args))
            if wire.read_observer:
                wire.read_observer(request.path, args)
            group = args.get('chat_id') or args.get('group_id')
            rows = sorted((row for row in wire.rows if row['group_id'] == group),
                          key=lambda row: row['metadata']['qq_real_seq_v1'])
            mid = args.get('message_id', args.get('current_message_id'))
            index = next((i for i, row in enumerate(rows) if row['message_id'] == mid), None)
            current = None if index is None else rows[index]
            before = int(args.get('before', 0))
            after = int(args.get('after', 0))
            if request.path == '/api/messages/get':
                return self.reply({'status': 'ok', 'message': current} if current else {'status': 'not_found'})
            if request.path == '/api/messages/query':
                lo, hi = float(args.get('since', '-inf')), float(args.get('until', 'inf'))
                matches = [row for row in reversed(rows) if lo <= row['timestamp'] <= hi]
                offset, limit = int(args.get('offset', 0)), int(args.get('limit', 100))
                return self.reply({'status': 'ok', 'messages': matches[offset:offset + limit],
                                   'has_more': len(matches) > offset + limit})
            if request.path == '/api/messages/context':
                window = [] if index is None else rows[max(0, index - before):index + after + 1]
                return self.reply({'status': 'ok' if current else 'not_found', 'messages': window})
            if request.path == '/api/controller-bridge/context' and current:
                recent = rows[max(0, index - before):index]
                parts = current['metadata'].get('parts', [])
                quoted = current['metadata'].get('reply_to') or next((
                    str(p.get('message_id') or p.get('id')) for p in parts if p['type'] == 'reply'), None)
                target = next((row for row in rows if row['message_id'] == quoted), None)
                reply = {'state': 'none'}
                if quoted:
                    reply = {'target_message_id': quoted, 'state': (
                        'in_window' if target in recent else 'outside_window' if target else 'unavailable')}
                    if target in recent:
                        reply['ordinal'] = recent.index(target) + 1
                    elif target:
                        reply['message'] = target
                return self.reply({'schema': 'qq-controller-context.v1', 'group_id': group,
                                   'current_message_id': mid, 'context_status': 'complete',
                                   'recent': recent, 'current': {
                                       **current,
                                       'parts': wire.bridge_parts.get((group, mid), parts),
                                   }, 'reply': reply})
            self.reply({'status': 'not_found'}, 404)

        def do_POST(self):
            payload = json.loads(self.rfile.read(int(self.headers['Content-Length'])))
            consumer = payload.get('consumer_id')
            if self.path == '/api/reliable/subscribe':
                wire.subscriptions.append((consumer, payload['chat_id']))
                return self.reply({'status': 'ok', 'consumer_id': consumer})
            if self.path in {'/api/reliable/poll', '/api/reliable/ack'}:
                # Poll is non-destructive, including when a receiver disconnects during reload.
                chat = dict(wire.subscriptions).get(consumer)
                pending = next((item for item in wire.pending if item[1]['group_id'] == chat), None)
            if self.path == '/api/reliable/poll':
                if pending:
                    position, message = pending
                    return self.reply({'status': 'event', 'consumer_id': consumer,
                                       'position': position, 'message': message})
                if payload.get('timeout'):
                    sleep(.05)
                return self.reply({'status': 'timeout', 'consumer_id': consumer})
            if self.path == '/api/reliable/ack':
                if not pending:
                    return self.reply({'status': 'error'}, 409)
                position, event = pending
                if payload['position'] != position or str(payload['message_id']) != event['message_id']:
                    return self.reply({'status': 'error'}, 400)
                if wire.ack_observer:
                    wire.ack_observer(event)
                wire.pending.remove(pending)
                wire.acknowledgements.append((position, event['message_id']))
                return self.reply({'status': 'acknowledged', 'consumer_id': consumer,
                                   'acknowledged_position': position})
            if self.path == '/api/outbound/send':
                if wire.reject_outbound:
                    return self.reply({'status': 'error', 'outcome': 'rejected',
                                       'error_kind': 'DeliveryRejectedError'})
                mid = wire.next_id or str(50000 + len(wire.sent))
                wire.next_id = None
                wire.sent.append({**payload, 'message_id': mid})
                group = str(payload['target']['id'])
                parts = payload['message']
                if isinstance(parts, str):
                    parts = [{'type': 'text', 'text': parts}]
                reply = next((p['message_id'] for p in parts if p['type'] == 'reply'), '')
                text = ''.join(p.get('text', '') for p in parts)
                seq = max((r['metadata']['qq_real_seq_v1'] for r in wire.rows), default=0) + 1
                wire.rows.append({'message_id': mid, 'group_id': group, 'chat_id': group,
                                  'content': text, 'reply_to': reply, 'timestamp': time(),
                                  'metadata': {'role': 'assistant', 'parts': parts, 'qq_real_seq_v1': seq}})
                return self.reply({'status': 'ok', 'outcome': 'confirmed',
                                   'message_id': mid, 'target': payload['target']})
            if self.path == '/api/delivery/reaction':
                wire.reactions.append(payload)
                if wire.reject_reaction:
                    return self.reply({'status': 'error'}, 503)
                return self.reply({'status': 'ok'})
            if self.path == '/v1/chat/completions':
                wire.completions.append(payload)
                wire.completion_auth.append(self.headers.get('Authorization'))
                raw = wire.model_reply(payload) if callable(wire.model_reply) else wire.model_reply
                if raw is None:
                    return self.reply({'error': {'message': 'provider unavailable'}}, 503)
                return self.reply({'choices': [{'message': {'content': raw}}]})
            self.reply({'status': 'not_found'}, 404)

    with ThreadingHTTPServer(('127.0.0.1', 0), Handler) as listener:
        wire.url = f'http://127.0.0.1:{listener.server_port}'
        thread = Thread(target=listener.serve_forever, kwargs={'poll_interval': .01})
        thread.start()
        try:
            yield wire
        finally:
            listener.shutdown()
            thread.join()


@pytest.fixture
def qq_group_wire():
    with open_qq_group_wire() as wire:
        yield wire
