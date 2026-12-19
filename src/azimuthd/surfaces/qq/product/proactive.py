"""Independent proactive participation service (cortex-activity.service)."""
from __future__ import annotations

import asyncio
from collections import OrderedDict
from dataclasses import asdict
import json
import math
import logging
import random
import sqlite3
import os
from pathlib import Path
import signal
import sys
import time
from typing import Any
from uuid import uuid4

import httpx

from azimuthd.core.edge.ports.contracts import Part, Session, Target
from azimuthd.core.policy.routes.routes import RouteTable
from azimuthd.surfaces.qq.product.observation_targets import ObservationTargets

logger = logging.getLogger(__name__)


def _message_targets_bot(message: dict[str, Any], bot_qq_id: str, bot_message_ids: set[str]) -> bool:
    if not bot_qq_id:
        return False
    metadata = message.get("metadata") if isinstance(message.get("metadata"), dict) else {}
    at_list = metadata.get("at_list") if isinstance(metadata.get("at_list"), list) else []
    if bot_qq_id in {str(x) for x in at_list}:
        return True
    content = str(message.get("content") or message.get("raw_message") or "")
    if f"[CQ:at,qq={bot_qq_id}" in content or f"@{bot_qq_id}" in content:
        return True
    reply_sender = str(metadata.get("reply_sender_id") or "")
    if reply_sender and reply_sender == bot_qq_id:
        return True
    reply_to = str(message.get("reply_to") or metadata.get("reply_to") or "")
    if reply_to and reply_to in bot_message_ids:
        return True
    return False


class GroupActivityRunner:
    """Monitors one QQ group via HeatSampler + watch_followup and submits ephemeral observations."""

    def __init__(
        self,
        *,
        group_id: str,
        route_entry: dict[str, Any],
        core_config: dict[str, Any],
        api_base_url: str,
        qq_public_url: str,
        settle_seconds: float = 0.5,
    ) -> None:
        from azimuthd.surfaces.qq.product.configs import ControllerConfig
        from azimuthd.core.policy.routes.activity_policy import HeatSampler
        from azimuthd.surfaces.qq.gateway.protocol.activity_parameters import ActivityParameters
        from azimuthd.surfaces.qq.gateway.protocol.client import QQClient

        self.group_id = str(group_id)
        from azimuthd.core.policy.routes.live_policy import policy_from_config
        self.live_policy = policy_from_config({**core_config, '_policy_boundary': 'qq.proactive',
                                                '_policy_target': f'qq:{self.group_id}'})
        self._mention_epoch = 0
        self._mention_blocked = False
        self.route_entry = dict(route_entry)
        self.core_config = core_config
        self.state_dir = Path(core_config["state_dir"])
        self.api_base_url = api_base_url.rstrip("/")
        self.qq_public_url = qq_public_url.rstrip("/")
        self.settle_seconds = settle_seconds

        from azimuthd.surfaces.qq.product.configuration import parse_route
        from azimuthd.surfaces.qq.product.business_store import BusinessStore
        from azimuthd.surfaces.qq.product.media import MediaAdapter
        self.legacy_config = parse_route(route_entry, core_config)
        self.binding = self.legacy_config.bindings[self.group_id]
        self.bot_qq_id = str(self.legacy_config.bot_qq_id or "")
        self.audit_store = BusinessStore(core_config['db_path'],route_entry['archive_source'])
        self.media = MediaAdapter.from_config(self.legacy_config.model_dump(mode='json'),
            artifact_dir=str(self.state_dir/'inbound-media'))
        self.qq = QQClient(self.media.qq.base_url,self.audit_store,
            client=self.media.qq.client,headers=self.media.qq.headers)
        self.param_path = self.state_dir / f"observation-params-{self.group_id}.json"
        self.targets = ObservationTargets(self.state_dir, self.group_id, Path(core_config["db_path"]))
        self._param_mtime_ns: int | None = None
        self.parameters = ActivityParameters()
        self._reload_parameters_if_changed()

        self.sampler = HeatSampler(now=time.monotonic(), **self.parameters.sampler_args())
        self.pending_points: list[float] = []
        self.seen: OrderedDict[str, None] = OrderedDict()
        self.bot_message_ids: OrderedDict[str, None] = OrderedDict()
        self.serial = 0
        self.consumed = 0
        self.latest_id = ""
        self.last_direct_trigger_at = 0.0
        self.started_at = int(time.time())
        self.connected = False
        self.subscription: str | None = None
        self.changed = asyncio.Event()
        self._stop = asyncio.Event()
        self._tasks: list[asyncio.Task[None]] = []
        self.stats = {
            "candidates": 0,
            "admitted": 0,
            "busy_skips": 0,
            "direct_skips": 0,
            "target_candidates": 0,
            "target_admitted": 0,
        }

    def _reload_parameters_if_changed(self) -> None:
        from azimuthd.surfaces.qq.gateway.protocol.activity_parameters import ActivityParameters

        try:
            st = self.param_path.stat()
        except FileNotFoundError:
            return
        except OSError:
            return
        if self._param_mtime_ns == st.st_mtime_ns:
            return
        try:
            loaded = ActivityParameters.from_saved(
                json.loads(self.param_path.read_text(encoding="utf-8"))
            )
            self._param_mtime_ns = st.st_mtime_ns
            if hasattr(self, "sampler"):
                self.pending_points.extend(self.sampler.advance(time.monotonic()))
                self.sampler.tau = loaded.decay_seconds
                self.sampler.k = loaded.heat_scale
                self.sampler.rate = loaded.max_rate_per_minute / 60.0
            self.parameters = loaded
        except Exception:
            pass

    def _read_watch_until_wall(self) -> float:
        watch_file = self.state_dir / "activity-watch.json"
        if not watch_file.is_file():
            return 0.0
        try:
            data = json.loads(watch_file.read_text(encoding="utf-8"))
            entry = data.get(self.group_id) if isinstance(data, dict) else None
            if isinstance(entry, dict):
                return float(entry.get("until") or 0.0)
        except Exception:
            pass
        return 0.0

    def _subscription_state(self, subscription: str | None) -> None:
        from azimuthd.core.policy.routes.activity_policy import HeatSampler

        self.subscription = subscription
        self.connected = subscription is not None
        self.sampler = HeatSampler(now=time.monotonic(), **self.parameters.sampler_args())
        self.pending_points.clear()
        self.started_at = int(time.time())
        self.changed.set()

    def _mention_gate(self):
        from azimuthd.core.edge.ports.contracts import Target
        from azimuthd.surfaces.qq.source.ingress import mention_required
        required, version = mention_required(getattr(self, 'live_policy', None), Target('qq', self.group_id))
        if required and not getattr(self, '_mention_blocked', False):
            from azimuthd.core.policy.routes.activity_policy import HeatSampler
            self._mention_epoch += 1
            self.pending_points.clear()
            self.consumed = self.serial
            self.latest_id = ''
            self.sampler = HeatSampler(now=time.monotonic(), rng=self.sampler.rng, **self.parameters.sampler_args())
            logger.debug("QQ proactive candidates retired: group=%s policy=%s", self.group_id, version)
        self._mention_blocked = required
        return required

    async def receive_message(self, subscription: str | None, message: dict[str, Any]) -> None:
        now = time.monotonic()
        if self.subscription != subscription:
            self._subscription_state(subscription)
            now = time.monotonic()
        self._reload_parameters_if_changed()
        mid = str(message.get("message_id") or "")
        if not mid or mid in self.seen:
            return
        metadata = message.get("metadata") if isinstance(message.get("metadata"), dict) else {}
        sender = str(message.get("sender_id") or "")
        if sender == self.bot_qq_id or metadata.get("role") == "assistant" or metadata.get("actor_kind") == "controller":
            self.bot_message_ids[mid] = None
            if len(self.bot_message_ids) > 1024:
                self.bot_message_ids.popitem(last=False)
            return
        ts = message.get("timestamp")
        try:
            if ts is not None and float(ts) < self.started_at:
                return
        except (TypeError, ValueError):
            return

        self.seen[mid] = None
        if len(self.seen) > 4096:
            self.seen.popitem(last=False)

        # Skip @bot mentions and replies to bot: those already spawn direct per-request turns!
        if _message_targets_bot(message, self.bot_qq_id, set(self.bot_message_ids)):
            self.last_direct_trigger_at = now
            self.consumed = self.serial
            self.stats["direct_skips"] += 1
            return

        if self._mention_gate():
            return
        points = self.pending_points + self.sampler.message(now)
        self.pending_points = []
        self.serial += 1
        self.latest_id = mid
        self.changed.set()
        watch_until = self._read_watch_until_wall()
        heat_admitted = False
        for _ in points:
            if self.connected and time.time() >= watch_until:
                heat_admitted = await self.try_admit_observation("heat") or heat_admitted
        if self.connected and time.time() >= watch_until and not heat_admitted:
            await self._try_target(sender, mid)

    async def _try_target(self, sender: str, mid: str) -> None:
        task_id = uuid4().hex
        try:
            details, candidate = self.targets.reserve(sender, task_id, time.time(), random.random)
        except (OSError, ValueError, sqlite3.Error):
            logger.exception("Error reading observation targets for %s", self.group_id)
            return
        self.stats["target_candidates"] += int(candidate)
        if details:
            admitted = await self.try_admit_observation("target_watch", task_id=task_id,
                extra_details={**details, "latest_message_id": mid})
            if admitted:
                self.stats["target_admitted"] += 1
            else:
                self.targets.rejected(task_id)

    def _build_observation_session_dict(
        self,
        task_id: str,
        reason: str,
        obs_details: dict[str, Any] | None = None,
    ) -> tuple[dict[str, Any], list[dict[str, Any]]]:
        from dataclasses import replace
        from azimuthd.core.host.composition.transient_session import build_transient_session
        from azimuthd.surfaces.qq.product.bindings import build_session
        # Apply the ordinary binding policy without persisting an unadmitted session.
        session = build_transient_session(build_session, self.route_entry, self.legacy_config, self.core_config,
                                          request_key='observation:' + task_id)
        details=obs_details or {'reason':reason,'latest_message_id':self.latest_id,
            'followup':reason=='followup','reference_time':time.time()}
        cfg={**session.config,'core_db':self.core_config['db_path'],'observation':True,
            'observation_details':details,'context_provider':'azimuthd.surfaces.qq.product.context:sections'}
        session=replace(session,session_id='qq:obs:'+task_id,config=cfg)
        return asdict(session),[asdict(Part('text',text='这是一次主动观察机会。读取当前群最近聊天，再决定沉默、独立发言或引用回复。需要发言时正常返回完整最终回复；沉默只返回 [[cortex:no-reply]]。引用或追踪用当前 Task API 的 observation.finish。'))]

    async def try_admit_observation(self, reason: str, *, task_id: str | None = None,
                                    extra_details: dict[str, Any] | None = None) -> bool:
        if self._mention_gate():
            return False
        epoch = getattr(self, '_mention_epoch', 0)
        self.stats["candidates"] += 1
        trigger_started = time.monotonic()
        if self.settle_seconds > 0:
            await asyncio.sleep(self.settle_seconds)
        if self._mention_gate() or epoch != getattr(self, '_mention_epoch', 0):
            return False
        # If a direct @bot or reply-to-bot arrived during the settle window, yield immediately.
        if self.last_direct_trigger_at >= trigger_started:
            self.stats["direct_skips"] += 1
            return False

        async with httpx.AsyncClient(timeout=10.0, trust_env=False) as client:
            from azimuthd.core.edge.http.activity_auth import headers
            st_resp = await client.get(
                f"{self.api_base_url}/v1/groups/{self.group_id}/activity-state",
                headers=headers(self.core_config, self.api_base_url),
            )
            st_resp.raise_for_status()
            if st_resp.json().get("busy", False):
                self.stats["busy_skips"] += 1
                return False

            obs_details = {
                "reason": reason,
                "latest_message_id": self.latest_id,
                "followup": reason == "followup",
                "reference_time": time.time(),
                **(extra_details or {}),
            }
            task_id = task_id or uuid4().hex
            session_dict, parts = self._build_observation_session_dict(
                task_id, reason, obs_details
            )
            from azimuthd.core.edge.http.admin_auth import headers
            from azimuthd.core.authority.identity.service_auth import configured_credential
            cfg = getattr(self, 'core_config', {})
            service = cfg.get('observation_service')
            credentials = {'X-Azimuth-Service': configured_credential(cfg, service)} if service else headers(cfg)
            management = (f"http://127.0.0.1:{cfg['admin_port']}" if cfg.get('admin_port') is not None
                          else self.api_base_url)
            if self._mention_gate() or epoch != getattr(self, '_mention_epoch', 0):
                return False
            resp = await client.post(
                f"{management}/v1/observations/admit", headers=credentials,
                json={
                    "group_id": self.group_id,
                    "session": session_dict,
                    "source_id": task_id,
                    "parts": parts,
                    "actor": "observation",
                },
            )
            if resp.status_code == 200 and resp.json().get("admitted"):
                self.consumed = self.serial
                self.stats["admitted"] += 1
                return True
            self.stats["busy_skips"] += 1
            return False

    async def _poll_loop(self) -> None:
        while not self._stop.is_set():
            try:
                async for sub, msg in self.qq.resilient_poll(
                    group_id=self.group_id,
                    channel=f"qq-observation-{self.group_id}",
                    timeout=25,
                    modes=("all",),
                    actors=(),
                    on_subscription_state=self._subscription_state,
                ):
                    if self._stop.is_set():
                        break
                    try:
                        await self.receive_message(sub, msg)
                    finally:
                        mid = str(msg.get("message_id") or "")
                        if mid:
                            await self.qq.ack(sub, mid)
            except asyncio.CancelledError:
                raise
            except Exception:
                await asyncio.sleep(2.0)

    async def _timer_loop(self) -> None:
        next_watch_mono = 0.0
        while not self._stop.is_set():
            self.changed.clear()
            try:
                self.targets.reconcile(time.time())
            except (OSError, ValueError, sqlite3.Error):
                logger.exception("Error reconciling observation targets for %s", self.group_id)
            now = time.monotonic()
            self._reload_parameters_if_changed()
            watch_until_wall = self._read_watch_until_wall()
            in_watch = time.time() < watch_until_wall
            required = self._mention_gate()
            points = [] if required else self.pending_points + self.sampler.advance(now)
            self.pending_points = []
            for _ in points:
                if self.connected and not in_watch:
                    await self.try_admit_observation("heat")
            if in_watch:
                if next_watch_mono <= 0.0:
                    next_watch_mono = now + 60.0
                elif now >= next_watch_mono:
                    next_watch_mono = now + 60.0
                    if not required and self.serial > self.consumed:
                        await self.try_admit_observation("followup")
            else:
                next_watch_mono = 0.0

            due = self.sampler.due
            if next_watch_mono > 0.0:
                due = min(due, next_watch_mono)
            timeout = max(0.05, min(5.0, due - time.monotonic())) if math.isfinite(due) else 5.0
            try:
                await asyncio.wait_for(self.changed.wait(), timeout=timeout)
            except asyncio.TimeoutError:
                pass

    def start(self) -> None:
        self._tasks = [
            asyncio.create_task(self._poll_loop(), name=f"activity-poll-{self.group_id}"),
            asyncio.create_task(self._timer_loop(), name=f"activity-timer-{self.group_id}"),
        ]

    async def stop(self) -> None:
        self._stop.set()
        self.changed.set()
        for t in self._tasks:
            t.cancel()
        await asyncio.gather(*self._tasks, return_exceptions=True)
        self._tasks.clear()
        await self.qq.close()
        await self.media.close()


class ActivityService:
    """Standalone resident service driving proactive participation across activity-enabled groups."""

    def __init__(self, core_config: dict[str, Any], *, runner_cls=GroupActivityRunner) -> None:
        self.core_config = core_config
        self.state_dir = Path(core_config["state_dir"])
        self.state_dir.mkdir(parents=True, exist_ok=True)
        routes_path = Path(
            core_config.get("routes_file") or (self.state_dir / "routes.json")
        )
        self.route_table = RouteTable(routes_path,root=core_config)
        default_host = core_config.get("host", "127.0.0.1")
        default_port = core_config.get("port", 18184)
        self.api_base_url = str(core_config.get("api_base_url") or f"http://{core_config.get('bind', f'{default_host}:{default_port}')}")
        qq_pub_bind = str(core_config.get("qq_public_bind") or "127.0.0.1:18186")
        self.qq_public_url = f"http://{qq_pub_bind}"
        self.runner_cls = runner_cls
        self.runners: dict[str, GroupActivityRunner] = {}
        self._stop = asyncio.Event()

    async def reconcile(self) -> dict[str, Any]:
        self.route_table.reload_if_changed()
        from azimuthd.surfaces.qq.product.bindings import resolved_route
        desired = {gid: resolved_route(self.route_table, gid, route)
                   for gid, route in self.route_table.activity_groups().items()}
        for gid in list(self.runners):
            if gid not in desired or self.runners[gid].route_entry!=desired[gid]:
                runner = self.runners.pop(gid)
                await runner.stop()
        for gid, entry in sorted(desired.items()):
            if gid not in self.runners:
                runner = self.runner_cls(
                    group_id=gid,
                    route_entry=entry,
                    core_config=self.core_config,
                    api_base_url=self.api_base_url,
                    qq_public_url=self.qq_public_url,
                )
                runner.start()
                self.runners[gid] = runner
        self._write_health()
        return {"groups": sorted(self.runners.keys()), "routes_mtime_ns": self.route_table._mtime_ns}

    def _write_health(self) -> None:
        health_file = self.state_dir / "activity-health.json"
        payload = {
            "status": "ok",
            "pid": os.getpid(),
            "loaded_generation": self.core_config.get("_loaded_generation"),
            "updated_at": time.time(),
            "routes_mtime_ns": self.route_table._mtime_ns,
            "groups": {
                gid: {
                    "connected": r.connected,
                    "serial": r.serial,
                    "consumed": r.consumed,
                    "stats": dict(r.stats),
                }
                for gid, r in sorted(self.runners.items())
            },
        }
        tmp = health_file.with_name(f".activity-health.{os.getpid()}.tmp")
        tmp.write_text(json.dumps(payload, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
        tmp.replace(health_file)

    async def run_forever(self) -> None:
        loop = asyncio.get_running_loop()
        for sig in (signal.SIGTERM, signal.SIGINT):
            loop.add_signal_handler(sig, self._stop.set)
        try:
            while not self._stop.is_set():
                await self.reconcile()
                try:
                    await asyncio.wait_for(self._stop.wait(), timeout=3.0)
                except asyncio.TimeoutError:
                    pass
        finally:
            for gid in list(self.runners):
                runner = self.runners.pop(gid)
                await runner.stop()


async def run_activity_service(config: dict[str, Any]) -> None:
    svc = ActivityService(config)
    await svc.run_forever()
