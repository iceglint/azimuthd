"""Loopback task transport used by native harness tests."""
from contextlib import contextmanager
from http.server import BaseHTTPRequestHandler, HTTPServer
import json
import threading
from types import SimpleNamespace

import pytest


@contextmanager
def api(media=None):
    calls = []
    class Handler(BaseHTTPRequestHandler):
        def do_GET(self):
            calls.append((self.path, self.headers.get('X-Azimuth-Task')))
            if self.path.startswith('/v1/media?') and media is not None:
                self.send_response(200); self.end_headers()
                self.wfile.write(json.dumps(media).encode())
                return
            self.send_response(200); self.end_headers()
            self.wfile.write(b'TASK_API_TRANSPORT_OK')
        def do_POST(self):
            raw = self.rfile.read(int(self.headers['Content-Length']))
            ctype = self.headers.get('Content-Type', '')
            if self.path == '/markdown-images/v1/renderers/markdown/v1/render':
                calls.append((self.path, ctype, raw, self.headers.get('X-Azimuth-Task')))
                self.send_response(200)
                self.send_header('Content-Type', 'application/zip'); self.end_headers()
                self.wfile.write(b'PK\x03\x04ZIPPAYLOAD')
                return
            if 'application/json' in ctype:
                body = json.loads(raw)
            else:
                body = raw.decode(errors='replace')
            calls.append((self.path, body, self.headers.get('X-Azimuth-Task')))
            self.send_response(404 if self.path in {'/missing', '/v1/reactions'} else 200)
            self.send_header('Content-Type', 'application/json'); self.end_headers()
            self.wfile.write(json.dumps({'received': body}, ensure_ascii=False).encode())
        def log_message(self, *args): pass
    http = HTTPServer(('127.0.0.1', 0), Handler)
    thread = threading.Thread(target=http.serve_forever, daemon=True); thread.start()
    try: yield f'http://127.0.0.1:{http.server_port}', calls
    finally: http.shutdown(); http.server_close(); thread.join()


class TaskApiHarness:
    """Use Core's real HTTP routes; tests still control leases and authority."""
    def __init__(self, store, delivery, **app_options):
        from azimuthd.core.host.composition.message_app import create_app

        self.store = store
        self.app = create_app(store, delivery, run_delivery=False, **app_options)

    def client(self, *, base_url='http://test', peer=None, headers=None):
        from httpx import ASGITransport, AsyncClient

        transport = ASGITransport(app=self.app, **({'client': peer} if peer is not None else {}))
        return AsyncClient(transport=transport, base_url=base_url, headers=headers)

    def headers(self, sid, task, **lease_options):
        return {'X-Azimuth-Task': self.store.issue_lease(sid, task, **lease_options)}


@pytest.fixture
def slack_task_host(tmp_path):
    """Compose native Slack ingress and the real task/outbox paths around a test wire.

    Callers supply the routes, service policy and provider URL; the fixture
    owns only its SQLite connection, bindings and async transport lifetimes.
    Reentering the same root simulates a host reopen, not a new ledger.
    """
    from contextlib import AsyncExitStack, asynccontextmanager
    from azimuthd.core.custody.outbox import Delivery
    from azimuthd.core.host.composition.ledger import Store
    from azimuthd.core.host.composition.route_bindings import RouteBindings
    from azimuthd.core.authority.task_authority import grant_for
    from azimuthd.core.exposure.profile import profile_from_grant
    from azimuthd.surfaces.slack.product.bindings import SlackBindings
    from azimuthd.surfaces.slack.source.ingress import SlackIngress
    from azimuthd.surfaces.slack.transport.provider import SlackHTTP, SlackProvider
    from route_test_support import install_routes

    @asynccontextmanager
    async def open_host(url, *, channels=None, policy=None, max_attempts=None, session_options=None):
        async with AsyncExitStack() as stack:
            store = Store(tmp_path / 'task.db')
            stack.callback(store.close)
            config = tmp_path / 'config.json'
            config.write_text(json.dumps({'team_id': 'T1', 'bot_user_id': 'B1',
                'owner_user_id': 'U1', 'codex_home': str(tmp_path), 'workspace': str(tmp_path)}))
            config.chmod(0o600)
            routes = install_routes(store, tmp_path, slack=channels, defaults={
                'slack': {'workspace': str(tmp_path), 'codex_home': str(tmp_path),
                          'model': 'mock/mock', **(session_options or {})},
            })
            bindings = RouteBindings(store, routes, sources={
                'slack': SlackBindings(store, config, routes=routes),
            })
            stack.callback(bindings.close)
            ingress = SlackIngress(store, bindings, prepare_immediately=False)
            provider = SlackProvider(SlackHTTP(base_url=url))
            delivery = Delivery(store, {'slack': provider}, session_bindings=bindings,
                                **({'max_attempts': max_attempts} if max_attempts is not None else {}))
            stack.push_async_callback(delivery.close)
            settings = {'slack_owner_user_id': 'U1'}
            if policy is not None:
                settings['authority_policy'] = policy
            store.plugin_config = settings
            api = TaskApiHarness(store, delivery, route_table=routes, session_bindings=bindings,
                                 service_config=settings)

            async def receive_native(channel, ts, text, *, actor='U1', thread=None, event_id=None, mode=None):
                event = {'type': 'message', 'channel': channel, 'ts': ts, 'user': actor, 'text': text}
                if thread is not None:
                    event['thread_ts'] = thread
                return await ingress.receive({
                    'team_id': 'T1', 'event_id': event_id or 'event-' + ts, 'event': event,
                }, mode=mode)

            async def receive(channel, ts, text, *, actor='U1'):
                await receive_native(channel, ts, text, actor=actor)
                return store.session(f'slack:T1:{channel}:{ts}')

            @asynccontextmanager
            async def client(session, turn_id):
                headers = api.headers(session.session_id, turn_id)
                grant = grant_for(store, session, turn_id=turn_id)
                if grant.network.egress_mode == 'direct':
                    async with api.client(headers=headers) as http:
                        yield http
                else:
                    from httpx import ASGITransport, AsyncClient
                    scoped = api.app.state.build_scoped_app(profile_from_grant(grant), binding=session)
                    async with AsyncClient(transport=ASGITransport(app=scoped), base_url='http://test',
                                           headers=headers) as http:
                        yield http

            yield SimpleNamespace(store=store, delivery=delivery, receive=receive, client=client,
                                  receive_native=receive_native, bindings=bindings)

    return open_host
