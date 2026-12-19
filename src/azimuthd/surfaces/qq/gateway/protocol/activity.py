"""A binding-owned producer of idle observation opportunities."""
from __future__ import annotations
import asyncio
from collections import OrderedDict
import math
import json
from pathlib import Path
import time
from uuid import uuid4

from azimuthd.core.policy.routes.activity_policy import HeatSampler
from azimuthd.surfaces.qq.gateway.protocol.triggers import TriggerEvent
from azimuthd.surfaces.qq.gateway.protocol.activity_parameters import ActivityParameters, save_parameters


def is_observation(task):
    return task.get('origin') == 'trigger:observation' and task.get('trigger_provider') == 'observation'


class ActivityObserver:
    def __init__(self, binding, lane, qq, store, bot_qq_id, poll_timeout=25, *, parameter_path=None):
        self.binding, self.lane, self.qq, self.store = binding, lane, qq, store
        self.bot_qq_id, self.poll_timeout = str(bot_qq_id), poll_timeout
        self.parameter_path = Path(parameter_path) if parameter_path is not None else None
        self.parameters = ActivityParameters()
        self.parameters_persisted = False
        self.parameter_load_error = None
        if self.parameter_path is not None:
            try:
                self.parameters = ActivityParameters.from_saved(json.loads(self.parameter_path.read_text()))
                self.parameters_persisted = True
            except FileNotFoundError:
                pass
            except (OSError, ValueError) as exc:
                self.parameter_load_error = type(exc).__name__
                self.record('parameters_load_failed', {'error_kind': self.parameter_load_error})
        self.pending_points = []
        self.sampler = HeatSampler(now=time.monotonic(), **self.parameters.sampler_args())
        self.changed = asyncio.Event()
        self.seen = OrderedDict()
        self.serial = self.consumed = 0
        self.latest_id = ''
        self.subscription = None
        self.watch_until = self.next_watch = 0.0
        self.started_at = int(time.time())
        self.connected = False
        lane.observation_completed = self.completed

    def parameter_status(self):
        return {'status': 'ok', 'parameters': self.parameters.as_dict(),
                'persisted': self.parameters_persisted,
                'load_error': self.parameter_load_error, 'connected': self.connected}

    def update_parameters(self, patch):
        new = self.parameters.updated(patch)
        if self.parameter_path is None:
            raise OSError('parameter persistence is not configured')
        before = self.parameters.as_dict()
        # Same event-loop transaction: persistence then old-hazard settlement,
        # no await until all sampler state and the effective response agree.
        save_parameters(self.parameter_path, new)
        self.pending_points.extend(self.sampler.advance(time.monotonic()))
        self.sampler.tau = new.decay_seconds
        self.sampler.k = new.heat_scale
        self.sampler.rate = new.max_rate_per_minute / 60
        self.parameters = new
        self.parameters_persisted = True
        self.parameter_load_error = None
        self.changed.set()
        self.record('parameters_updated', {'before': before, 'after': new.as_dict()})
        return self.parameter_status()

    def take_points(self, current):
        points, self.pending_points = self.pending_points + current, []
        return points

    def completed(self, task, outcome=None):
        now = time.monotonic()
        if not is_observation(task):
            self.consumed = self.serial
        if is_observation(task):
            if outcome and outcome.get('status') == 'delivered' and outcome.get('watch_followup'):
                self.watch_until, self.next_watch = now+300, now+60
            else:
                self.watch_until = self.next_watch = 0.0
        self.changed.set()

    def record(self, kind, payload, task_id=None):
        self.store.event('observation.'+kind, payload, task_id=task_id,
                         group_id=self.binding.group_id, agent=self.binding.agent)

    async def opportunity(self, reason, now):
        self.record('candidate', {'reason': reason, 'source_ref': self.latest_id})
        event = TriggerEvent(
            provider='observation', event_id=uuid4().hex,
            taskbook_ref='observation', source_ref='',
            scope_id=self.binding.group_id, principal_id='', executor=self.binding.agent,
            body='观察当前群聊，自行决定是否参与。',
            context={'reason': reason, 'reference_time': time.time(),
                     'latest_message_id': self.latest_id, 'followup': reason == 'followup'})
        result = await self.lane.submit_observation(event)
        self.record('admitted' if result else 'busy_skip', {'reason': reason}, result)
        if result:
            self.consumed = self.serial

    def subscription_state(self, subscription):
        self.subscription = subscription
        self.connected = subscription is not None
        self.sampler = HeatSampler(now=time.monotonic(), **self.parameters.sampler_args())
        self.pending_points.clear()
        self.started_at = int(time.time())
        self.watch_until = self.next_watch = 0.0
        self.record('subscription_reset', {'connected': self.connected})
        self.changed.set()

    async def receive(self, subscription, message):
        now = time.monotonic()
        if self.subscription != subscription:
            self.subscription_state(subscription)
            now = time.monotonic()
        mid = str(message.get('message_id') or '')
        metadata = message.get('metadata') or {}
        if not isinstance(metadata, dict):
            metadata = {}
        sender = str(message.get('sender_id') or '')
        timestamp = message.get('timestamp')
        if not mid or mid in self.seen or not sender or sender == self.bot_qq_id:
            return
        if metadata.get('role') == 'assistant' or metadata.get('actor_kind') == 'controller':
            return
        try:
            if timestamp is not None and float(timestamp) < self.started_at:
                return
        except (TypeError, ValueError):
            return
        self.seen[mid] = None
        if len(self.seen) > 4096:
            self.seen.popitem(last=False)
        # Commit the whole state update before any lane admission can await.
        points = self.take_points(self.sampler.message(now))
        self.serial += 1
        self.latest_id = mid
        self.changed.set()
        for _point in points:
            if self.connected and now >= self.watch_until:
                await self.opportunity('heat', now)

    async def poll(self):
        async for subscription, message in self.qq.resilient_poll(
            group_id=self.binding.group_id,
            channel=f'qq-observation-{self.binding.group_id}',
            timeout=self.poll_timeout, modes=('all',), actors=(),
            on_subscription_state=self.subscription_state,
        ):
            try:
                await self.receive(subscription, message)
            finally:
                mid = str(message.get('message_id') or '')
                if mid:
                    await self.qq.ack(subscription, mid)

    async def tick(self, now):
        if self.watch_until and now >= self.watch_until:
            self.watch_until = self.next_watch = 0.0
        for _point in self.take_points(self.sampler.advance(now)):
            if self.connected and not self.watch_until:
                await self.opportunity('heat', now)
        if self.watch_until and now >= self.next_watch:
            self.next_watch = now+60
            if self.serial > self.consumed:
                await self.opportunity('followup', now)

    async def timer(self):
        while True:
            self.changed.clear()
            await self.tick(time.monotonic())
            due = min(self.sampler.due, self.next_watch or math.inf, self.watch_until or math.inf)
            timeout = max(0.001, due-time.monotonic()) if math.isfinite(due) else None
            try:
                await asyncio.wait_for(self.changed.wait(), timeout=timeout)
            except asyncio.TimeoutError:
                pass

    async def run(self):
        # A failed producer never silently leaves its timer running alone.
        poll = asyncio.create_task(self.poll())
        timer = asyncio.create_task(self.timer())
        try:
            done, _ = await asyncio.wait({poll, timer}, return_when=asyncio.FIRST_COMPLETED)
            for task in done:
                task.result()
        except Exception as exc:
            self.record("producer_failed", {"error_kind": type(exc).__name__})
            raise
        finally:
            poll.cancel()
            timer.cancel()
            await asyncio.gather(poll, timer, return_exceptions=True)
