"""Dispatcher composition, independent of outbound/IM composition."""
import asyncio
import signal
import json
import os
import time
from pathlib import Path
from .configuration import open_store
from .dispatch import Dispatcher
from .runtime.pool import WorkerPool
from .runtime.control import process_birth

async def worker_heartbeat(config, stop, *, interval=5, dispatcher=None):
    """Latest event-loop availability for the existing independent file probe.

    This is not a task-progress or business-success claim. One atomic snapshot
    and one reusable staging path bound storage even across repeated failures.
    """
    path=Path(config['state_dir'])/'workers-health.json'
    temporary=path.with_suffix('.tmp')
    while not stop.is_set():
        temporary.write_text(json.dumps({'service':'cortex-workers','running':True,
            'pid':os.getpid(),'birth':process_birth(os.getpid()),'heartbeat':time.time(),
            'loaded_generation':config.get('_loaded_generation'),
            'admission_waits':dispatcher.admission_waits() if dispatcher else []}))
        temporary.replace(path)
        try:await asyncio.wait_for(stop.wait(),interval)
        except asyncio.TimeoutError:pass


async def workers(config):
    from .logging_setup import configure_logging
    configure_logging('workers')
    store=open_store(config)
    from .configuration import session_bindings
    from .resources import PoolMemorySupervisor
    from .wakeups import WakeupSupervisor
    from .live_policy import policy_from_config
    bindings=session_bindings(config,store)
    pool=WorkerPool(config.get('checkout'),config['state_dir'],config.get('python'),store=store,idle_seconds=config.get('worker_idle_seconds',600),idle_retirement=config.get('worker_idle_retirement'))
    dispatcher=Dispatcher(store,pool,bindings=bindings,worker_config={'control_socket':config.get('control_socket',str(Path(config['state_dir'])/'control.sock')),'components':config.get('components',{}), 'routes_file':str(bindings.routes.path),
        'route_root':{k:config[k] for k in ('state_dir','data_dir','db_path','_config_path') if k in config},
        **{k:config[k] for k in ('live_policy_file','live_policy_platforms') if k in config}})
    policy=policy_from_config({**config, '_policy_boundary': 'core.supervision', '_policy_on_demand': True})
    mem_supervisor=PoolMemorySupervisor(store,live_policy=policy,reclaim_idle=pool.reclaim_idle)
    wakeup_supervisor=WakeupSupervisor(store,interval=float(config.get('wakeup_poll_seconds',2.0)),
                                      live_policy=policy)
    scheduler=wakeup_supervisor
    if config.get('unified_scheduler'):
        from .scheduling.unified import UnifiedScheduler
        scheduler=UnifiedScheduler(store,config,wakeup_supervisor)
    loop=asyncio.get_running_loop()
    def _stop_all():
        dispatcher.stop.set()
        mem_supervisor.stop.set()
        wakeup_supervisor.stop.set()
    for sig in (signal.SIGTERM,signal.SIGINT):loop.add_signal_handler(sig,_stop_all)
    tasks=[
        asyncio.create_task(dispatcher.run()),
        asyncio.create_task(worker_heartbeat(config,dispatcher.stop,dispatcher=dispatcher)),
        asyncio.create_task(mem_supervisor.run()),
        asyncio.create_task(scheduler.run()),
    ]
    try:await asyncio.gather(*tasks)
    finally:
        _stop_all()
        for task in tasks:task.cancel()
        await asyncio.gather(*tasks,return_exceptions=True)
        await dispatcher.detach_close();bindings.close();store.close()
