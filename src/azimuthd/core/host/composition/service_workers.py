"""Dispatcher composition, independent of outbound/IM composition."""
import asyncio
import signal
import json
import os
import re
import time
from pathlib import Path
from azimuthd.core.edge.ports.components import load
from azimuthd.core.host.composition.configuration import open_store
from azimuthd.core.host.composition.worker_dispatch import Dispatcher
from azimuthd.core.runtime.sessions.pool import WorkerPool
from azimuthd.core.edge.ports.control import process_birth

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


def worker_route_root(config):
    """Carry the Policy compiler inputs, not provider credentials."""
    keys = ('state_dir', 'data_dir', 'db_path', '_config_path', 'workspace_data_root', 'authority_policy',
            'plugins_enabled', 'asset_catalogs', 'workspace_upstream_enforces_public_dns')
    root = {key: config[key] for key in keys if key in config}
    root.update({key: value for key, value in config.items()
                 if re.fullmatch(r'(?:[a-z][a-z0-9_]*_)?owner_user_id', key)
                 and type(value) in (int, str)})
    providers = {name: {'owner_user_id': spec['owner_user_id']}
                 for name, spec in config.get('providers', {}).items()
                 if isinstance(spec, dict) and type(spec.get('owner_user_id')) in (int, str)}
    if providers:
        root['providers'] = providers
    services = {name: {key: spec[key] for key in ('enabled', 'delegate') if key in spec}
                for name, spec in (config.get('services') or {}).items() if isinstance(spec, dict)}
    if services:
        root['services'] = services
    return root


async def workers(config):
    from azimuthd.core.host.lifecycle.logging_setup import configure_logging
    configure_logging('workers')
    store=open_store(config)
    from azimuthd.core.host.composition.configuration import session_bindings
    from azimuthd.core.runtime.sessions.resources import PoolMemorySupervisor
    from azimuthd.core.events.scheduling.wakeups import WakeupSupervisor
    from azimuthd.core.policy.routes.live_policy import policy_from_config
    bindings=session_bindings(config,store)
    pool=WorkerPool(config.get('checkout'),config['state_dir'],config.get('python'),store=store,idle_seconds=config.get('worker_idle_seconds',600),idle_retirement=config.get('worker_idle_retirement'))
    dispatcher=Dispatcher(store,pool,bindings=bindings,resolve_presenter=load,worker_config={'control_socket':config.get('control_socket',str(Path(config['state_dir'])/'control.sock')),'components':config.get('components',{}), 'routes_file':str(bindings.routes.path),
        'route_root':worker_route_root(config),
        **{k:config[k] for k in ('live_policy_file','live_policy_platforms','plugins_enabled') if k in config}})
    policy=policy_from_config({**config, '_policy_boundary': 'core.supervision', '_policy_on_demand': True})
    mem_supervisor=PoolMemorySupervisor(store,live_policy=policy,reclaim_idle=pool.reclaim_idle)
    wakeup_supervisor=WakeupSupervisor(store,interval=float(config.get('wakeup_poll_seconds',2.0)),
                                      live_policy=policy)
    scheduler=wakeup_supervisor
    if config.get('unified_scheduler'):
        from azimuthd.core.events.scheduling.unified import UnifiedScheduler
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
