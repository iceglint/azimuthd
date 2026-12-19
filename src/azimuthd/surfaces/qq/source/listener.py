"""Stable QQ source listener. No Core ledger, harness or business host dependency.

Gateway owns the durable queue; this process keeps receiving while consumers
and the Core are replaced. Its own updates are independent deployment units.
"""
import asyncio
import json
import logging
from pathlib import Path
import signal

from azimuthd.core.host.lifecycle.health import write_snapshot
from azimuthd.core.host.lifecycle.input_service import notify_ready
from azimuthd.surfaces.qq.source.onebot_ws import OneBotWsIngress

log = logging.getLogger(__name__)
HEALTH_INTERVAL_SECONDS = 5  # Same cadence as existing Cortex service snapshots.


def read_health(root):
    """Read the source owner's own observation, not a business-host projection."""
    if not (root.get('providers') or {}).get('qq', {}).get('onebot_ws_url'):
        return None
    try:
        result = json.loads((Path(root['state_dir']) / 'qq-listener-health.json').read_text())
    except (OSError, ValueError):
        return {'state': 'degraded', 'connected': False,
                'failure': {'code': 'qq_listener_health_unavailable'}}
    if not result.get('running'):
        return {'state': 'degraded', 'connected': False,
                'failure': {'code': 'qq_listener_stopped'}}
    return result.get('onebot_ws') or {'state': 'starting', 'connected': False}


async def serve(root, stop, *, ingress=None):
    if ingress is None:
        ingress = OneBotWsIngress.from_config(root['providers']['qq'])
        ingress.configure_archive(root)
    task = asyncio.create_task(ingress.run(stop), name='qq-source-listener')
    ready = False

    def snapshot(running, health):
        write_snapshot(root, 'qq-listener', running=running, onebot_ws=health,
                       queued_groups=len(ingress._group_inbound_tails))

    try:
        while not stop.is_set():
            if task.done():
                # A dead source worker must not leave a healthy heartbeat behind.
                task.result()
                raise RuntimeError('QQ source listener exited before shutdown')
            health = ingress.health()
            # Before the first connection outcome, leave the predecessor's
            # terminal heartbeat untouched. Startup cannot extend its deadline.
            # A known transport or recording failure is always observable.
            if ready or health['state'] != 'starting':
                snapshot(True, health)
            if health['connected'] and not ready:
                notify_ready()
                ready = True
            try:
                await asyncio.wait_for(stop.wait(), HEALTH_INTERVAL_SECONDS)
            except TimeoutError:
                pass
    finally:
        orderly_stop = stop.is_set()
        stop.set()
        await task
        if orderly_stop:
            snapshot(False, ingress.health())


async def run(root):
    stop = asyncio.Event()
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGINT, signal.SIGTERM):
        loop.add_signal_handler(sig, stop.set)
    await serve(root, stop)
