"""QQ native due-time polling behind the Surface lifecycle contract."""
import asyncio
import time
import logging
from azimuthd.core.events.scheduling.unified import tick_credential, record_tick

log = logging.getLogger(__name__)


async def tick(scheduler, scope):
        import httpx
        socket=scheduler.config[f'qq_{scope}_http_socket']
        async with httpx.AsyncClient(transport=httpx.AsyncHTTPTransport(uds=socket),
                                     base_url='http://qq-scheduler',timeout=None) as client:
            result=await client.post('/internal/scheduler/tick',
                                     headers={'X-Azimuth-Scheduler': tick_credential(scheduler.spec)})
            result.raise_for_status()
            return result.json()

async def run_scope(scheduler, scope):
    next_in=0.
    while not scheduler.stop.is_set():
        if next_in:
            try:
                await asyncio.wait_for(scheduler.stop.wait(),next_in)
                return
            except TimeoutError:
                pass
        try:
            result=await tick(scheduler, scope)
            if result['runs']:
                record_tick(scheduler.store,'qq.'+scope,at=time.time(),receipt=result['runs'])
            next_in=float(result['after_seconds'])
        except Exception as exc:
            log.warning('Scheduled QQ source %s unavailable: %s',scope,exc)
            next_in=scheduler.wakeups.interval



def jobs(scheduler):
    return [(f'qq.{scope}', run_scope(scheduler, scope)) for scope in ('private', 'public')
            if scheduler.config.get(f'qq_{scope}_http_socket')]
