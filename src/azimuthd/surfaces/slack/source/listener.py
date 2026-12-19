"""Stable Socket Mode reception and durable custody, separate from IM business."""
import asyncio
import fcntl
import json
import logging
from pathlib import Path
import signal
import time

from slack_sdk import WebClient
from slack_sdk.socket_mode.response import SocketModeResponse
from azimuthd.core.edge.ports.credentials import credentials
from azimuthd.core.host.lifecycle.health import write_snapshot
from azimuthd.surfaces.source.spool.queue import PendingInputs
from azimuthd.core.host.lifecycle.input_service import notify_ready
from azimuthd.surfaces.source.wire.wire import request
from azimuthd.surfaces.slack.product.config_path import config_path
from azimuthd.surfaces.slack.source.socket import SocketModeClient, event_receiver

log = logging.getLogger(__name__)
HEALTH_INTERVAL_SECONDS = 5  # Existing Cortex heartbeat cadence.
HEALTH_MAX_AGE_SECONDS = 3 * HEALTH_INTERVAL_SECONDS
RETRY_INITIAL_SECONDS = 1
RETRY_MAX_SECONDS = 30  # Existing intake/reconnect retry policy, not a queue cap.


class ListenerConnection:
    """Business host observes the independent owner; close never closes its WS."""
    def __init__(self, root):
        self.root = root
        self.closed = False

    def is_connected(self):
        if self.closed:
            return False
        try:
            state = json.loads((Path(self.root['state_dir']) / 'slack-listener-health.json').read_text())
            return (isinstance(state, dict) and state.get('running') is True
                    and state.get('socket_connected') is True
                    and 0 <= time.time() - state['heartbeat'] <= HEALTH_MAX_AGE_SECONDS)
        except (OSError, ValueError, KeyError, TypeError):
            return False

    def close(self):
        self.closed = True


class Listener:
    def __init__(self, root, cfg, *, queue=None):
        self.root, self.cfg = root, cfg
        self.queue = queue or PendingInputs(Path(root['state_dir']) / 'input-queue.sqlite3')
        self.wake = asyncio.Event()
        self.wake.set()  # Resume any retained input after source-process restart.
        self.socket = None
        self.last_error = None
        self.capture_error = None
        self.admitted_count = 0
        self.workers = {}
        self.input_socket = config_path(root.get('providers', {}).get('slack', {})).parent / 'source-input.sock'

    async def capture(self, payload):
        # Core will still apply identity, membership and route policy. This is
        # custody of the raw provider envelope, not permission to execute it.
        event_id = payload.get('event_id')
        if not event_id:
            raise ValueError('Slack event_id is required for source custody')
        event = payload.get('event') or {}
        lane = str(event.get('channel') or (event.get('item') or {}).get('channel') or event_id)
        try:
            self.queue.capture('slack', str(event_id), payload, lane=lane)
            self.capture_error = None
        except Exception as exc:
            self.capture_error = {'code': type(exc).__name__, 'detail': str(exc)}
            raise
        self.wake.set()

    async def forward_interaction(self, client, req):
        # Modal validation needs its existing synchronous ACK response. Do not
        # replace that protocol with an unconditional ACK or a delayed fake UI.
        try:
            result = await request(self.input_socket, {
                'type': 'interactive', 'payload': req.payload, 'envelope_id': req.envelope_id})
            if not result.get('ok'):
                raise RuntimeError(result.get('error'))
            await asyncio.to_thread(client.send_socket_mode_response,
                SocketModeResponse(envelope_id=req.envelope_id, payload=result.get('response')))
        except Exception:
            log.exception('Slack interactive forwarding failed; upstream ACK withheld')

    async def relay_lane(self, lane, stop):
        delay = RETRY_INITIAL_SECONDS
        while not stop.is_set():
            row = self.queue.next('slack', lane)
            if row is None:
                return
            try:
                result = await request(self.input_socket, {'type': 'events_api', 'payload': json.loads(row['payload'])})
                if not result.get('ok'):
                    raise RuntimeError(result.get('error'))
                self.queue.admitted(row['position'])
                self.admitted_count += 1
                self.last_error = None
                delay = RETRY_INITIAL_SECONDS
            except Exception as exc:
                # Expected while a consumer is being replaced: keep custody.
                self.last_error = {'code': type(exc).__name__, 'detail': str(exc)}
                try:
                    await asyncio.wait_for(stop.wait(), delay)
                except TimeoutError:
                    pass
                delay = min(RETRY_MAX_SECONDS, delay * 2)

    async def relay(self, stop):
        try:
            while not stop.is_set():
                self.wake.clear()
                for lane in self.queue.lanes('slack'):
                    if lane not in self.workers or self.workers[lane].done():
                        task = asyncio.create_task(self.relay_lane(lane, stop))
                        self.workers[lane] = task
                        task.add_done_callback(lambda done: self.wake.set())
                for lane, task in list(self.workers.items()):
                    if task.done():
                        task.result()
                        del self.workers[lane]
                self.queue.maintain()
                wake = asyncio.create_task(self.wake.wait())
                closing = asyncio.create_task(stop.wait())
                try:
                    await asyncio.wait((wake, closing), return_when=asyncio.FIRST_COMPLETED)
                finally:
                    for task in (wake, closing):
                        task.cancel()
                    await asyncio.gather(wake, closing, return_exceptions=True)
        finally:
            for task in self.workers.values():
                task.cancel()
            await asyncio.gather(*self.workers.values(), return_exceptions=True)
            self.workers.clear()

    def _snapshot(self, *, running, connected):
        write_snapshot(self.root, 'slack-listener', running=running,
            socket_connected=connected, pending=self.queue.stats('slack'),
            admitted_count=self.admitted_count, downstream_error=self.last_error,
            capture_error=self.capture_error)

    async def run(self, stop):
        keys = credentials(self.cfg['credential_file'])
        web = WebClient(token=keys['SLACK_BOT_TOKEN'], timeout=20, retry_handlers=[])
        identity = await asyncio.to_thread(web.auth_test)
        if (identity['team_id'], identity['user_id']) != (self.cfg['team_id'], self.cfg['bot_user_id']):
            raise ValueError('Slack source listener identity mismatch')
        self.socket = SocketModeClient(app_token=keys['SLACK_APP_TOKEN'], web_client=web)
        loop = asyncio.get_running_loop()
        owner = self
        class Interactions:
            def handle(self, client, req):
                return asyncio.run_coroutine_threadsafe(owner.forward_interaction(client, req), loop)
        self.socket.socket_mode_request_listeners.append(event_receiver(loop, self.capture, Interactions()))
        relay = asyncio.create_task(self.relay(stop), name='slack-source-relay')
        ready = False
        try:
            await asyncio.to_thread(self.socket.connect)
            while not stop.is_set():
                if relay.done():
                    relay.result()
                    raise RuntimeError('Slack source relay stopped')
                connected = self.socket.is_connected()
                self._snapshot(running=True, connected=connected)
                if connected and not ready:
                    notify_ready()
                    ready = True
                try:
                    await asyncio.wait_for(stop.wait(), HEALTH_INTERVAL_SECONDS)
                except TimeoutError:
                    pass
        finally:
            orderly_stop = stop.is_set()
            stop.set()
            await asyncio.to_thread(self.socket.close)
            # An unknown downstream result remains queued; a later replay is
            # idempotent under the original Slack event identity.
            relay.cancel()
            await asyncio.gather(relay, return_exceptions=True)
            try:
                if orderly_stop:
                    self._snapshot(running=False, connected=False)
            finally:
                self.queue.close()


async def run(root):
    cfg = json.loads(config_path(root.get('providers', {}).get('slack', {})).read_text())
    lock = (Path(root['state_dir']) / 'slack-listener.lock').open('a+')
    fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
    stop = asyncio.Event()
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGINT, signal.SIGTERM):
        loop.add_signal_handler(sig, stop.set)
    try:
        await Listener(root, cfg).run(stop)
    finally:
        lock.close()
