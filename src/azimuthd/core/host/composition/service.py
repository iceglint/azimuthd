"""Cortex process composition. Loading config never starts/restarts another service."""
from __future__ import annotations

import asyncio
from collections.abc import MutableMapping
from dataclasses import replace
import json
import os
from pathlib import Path
import signal
import time

from azimuthd.core.host.composition.message_app import create_app
from azimuthd.core.edge.ports.contracts import session_from_dict
from azimuthd.core.edge.http.control_server import Control
from azimuthd.core.custody.outbox import Delivery
from azimuthd.core.host.composition.ledger import Store


from azimuthd.core.host.composition.configuration import read_config, open_store, credentials


def __getattr__(name):
    if name in {'workers', 'worker_heartbeat'}:
        import importlib
        return getattr(importlib.import_module('azimuthd.core.host.composition.service_workers'), name)
    raise AttributeError(name)


class LazyProviders(MutableMapping):
    """Construct the platform transport on first actual use, not API startup."""
    def __init__(self, config, route_table):
        self.config, self.route_table = config, route_table
        self.pending = {name: cfg for name, cfg in config.get('providers', {}).items()
                        if 'protocols' not in cfg}
        self.loaded = {}

    def __getitem__(self, name):
        if name not in self.loaded:
            cfg = self.pending[name]
            from azimuthd.core.edge.ports.components import load
            provider = load(cfg['factory'])(cfg, self.config)
            if hasattr(provider, 'route_table'):
                provider.route_table = self.route_table
            self[name] = provider
        return self.loaded[name]

    def __setitem__(self, name, provider):
        self.pending.pop(name, None)
        self.loaded[name] = provider

    def __delitem__(self, name):
        if name in self.pending:
            del self.pending[name]
        else:
            del self.loaded[name]

    def __contains__(self, name):
        return name in self.loaded or name in self.pending

    def __iter__(self):
        return iter((*self.loaded, *self.pending))

    def __len__(self):
        return len(self.loaded) + len(self.pending)

    def opened(self):
        return self.loaded.values()


def providers_from_config(config):
    from azimuthd.core.edge.ports.components import load
    return {platform:load(cfg['factory'])(cfg,config) for platform,cfg in config.get('providers',{}).items()
            if 'protocols' not in cfg}


def media_reader_from(providers):
    async def read(session,reference):
        provider=providers[session.target.platform]
        if hasattr(provider,'media_adapter'):
            return await provider.media_adapter.read(session.target,reference,session=session)
        return await provider.media(session.target,reference)
    return read


def activity_server(app,activity,*,before_stop=None,http_drain_seconds=8,**settings):
    import logging, uvicorn
    log=logging.getLogger(__name__)
    # This second budget covers late arrivals and closing connections once
    # Uvicorn stops listening. It must not reintroduce an unbounded drain.
    settings.setdefault('timeout_graceful_shutdown', 2)
    class Server(uvicorn.Server):
        def handle_exit(self,sig,frame):
            if before_stop is None:
                activity.close();super().handle_exit(sig,frame)
            elif getattr(self,'drain_task',None) is None:
                async def drain():
                    try:
                        try:await before_stop()
                        except Exception:log.warning('before_stop failed during shutdown; continuing exit',exc_info=True)
                        activity.close()
                        # Give existing requests a chance to commit/reply while
                        # the old listener is still alive. After this budget,
                        # let Uvicorn stop accepting and cancel remaining tasks.
                        tasks = tuple(self.server_state.tasks)
                        if tasks:
                            _, pending = await asyncio.wait(tasks, timeout=http_drain_seconds)
                            if pending:
                                log.warning('Message HTTP drain expired with %s requests active', len(pending))
                    finally:
                        activity.close()
                        super(Server,self).handle_exit(sig,frame)
                self.drain_task=asyncio.create_task(drain())
            elif self.drain_task.done():
                super().handle_exit(sig,frame)
    return Server(uvicorn.Config(app,**settings))


async def serve(config):
    from azimuthd.core.host.lifecycle.logging_setup import configure_logging
    configure_logging('service')
    from azimuthd.core.edge.http.activity_auth import provision
    provision(config)
    from azimuthd.core.edge.http.surface_auth import provision as provision_surface
    provision_surface(config)
    store=open_store(config)
    from azimuthd.core.cognition.state.member_cognitive import register_overrides, state_for
    if state_dir := state_for(config):
        from azimuthd.core.cognition.state.cognitive_store import CognitiveStore
        CognitiveStore(state_dir).initialize()
        register_overrides()
    from azimuthd.core.custody.outbox.activity import ActivityHub
    activity=ActivityHub(live_turns=lambda:[tuple(r) for r in store.db.execute("SELECT session_id,turn_id FROM turns WHERE state='running'")])
    activity_task=asyncio.create_task(activity.run())
    host=config.get('host','127.0.0.1');port=config.get('port',18184)
    control=Control(store,config.get('control_backend_socket') or config.get('control_socket',str(Path(config['state_dir'])/'control.sock')),
                    api_base_url=config.get('api_base_url',f'http://{host}:{port}'),activity=activity,
                    router_pid_file=config.get('router_pid_file'))
    await control.start()
    from azimuthd.core.capabilities.plugins.extensions import ExtensionError, hook, require_component
    bridge, bridge_error = None, None
    enabled = config.get('incident_reporting', bool(config.get('incident_database')))
    try:
        module = require_component(config, 'core.incidents', required=enabled)
        if module:
            bridge = hook(module, 'core.incidents', 'create_bridge')(store, config)
    except ExtensionError as exc:
        bridge_error = str(exc)
    from azimuthd.core.host.composition.configuration import session_bindings
    bindings=session_bindings(config,store);route_table=bindings.routes
    store.event_route_table = route_table
    cognition = None
    if state_dir:
        from azimuthd.core.cognition.state.dream_job import maintain
        cognition = asyncio.create_task(maintain(config, store, route_table))
    else:
        from azimuthd.core.events.bus.settlement import retire_dream_watches
        retire_dream_watches(store)
    from azimuthd.core.host.composition.control_actions import consume_cooperative_cancels
    cancel_consumer = asyncio.create_task(consume_cooperative_cancels(store))
    providers=LazyProviders(config, route_table)
    from azimuthd.core.policy.routes.live_policy import policy_from_config
    from azimuthd.core.authority.grants.managed_actions import bound_actions_from_config
    live_policy = policy_from_config({**config, '_policy_boundary': 'core.delivery', '_policy_on_demand': True})
    from azimuthd.core.authority.assets import AssetService
    assets = AssetService.from_config(config)
    delivery=Delivery(store,providers,assets=assets,live_policy=live_policy,bound_actions=bound_actions_from_config(config),session_bindings=bindings,renderer_url=config.get('renderer_url'),state_dir=config.get('state_dir'), max_attempts=config.get('outbox_max_attempts', 20))
    workspace_surfaces = None
    try:
        settings={'uds':config['message_http_socket']} if config.get('message_http_socket') else {'host':host,'port':port}
        app=create_app(store,delivery,incident_bridge=bridge,loaded_generation=config.get('_loaded_generation'),media_reader=media_reader_from(providers),session_bindings=bindings,route_table=route_table,activity=activity,service_config=config)
        from azimuthd.core.host.composition.workspace_surfaces import WorkspaceSurfaces
        workspace_surfaces = WorkspaceSurfaces(app, route_table, config)
        control.workspace_surfaces = workspace_surfaces
        app.state.incident_extension_error = bridge_error
        if config.get('message_http_socket'):
            from azimuthd.core.host.lifecycle.sockets import LocalUnixTransport
            app.add_middleware(LocalUnixTransport)
        async def before_stop():
            # Keep HTTP/control serving while an old file upload/formatter
            # finishes. Only the short actual backend replacement is held.
            import logging
            log=logging.getLogger(__name__)
            drain=getattr(app.state,'drain_background',None)
            if drain:
                try:await drain()
                except Exception:log.warning('drain_background failed during shutdown; continuing router suspend',exc_info=True)
            try:
                from azimuthd.core.host.lifecycle.sockets import suspend_router
                await suspend_router(config,'message')
            except Exception:
                log.warning('message router suspend failed during shutdown; continuing exit',exc_info=True)
        server=activity_server(app,activity,before_stop=before_stop,**settings,
                               log_level='info',log_config=None,access_log=False)
        if config.get('message_http_socket') or config.get('admin_port') is not None:
            from contextlib import ExitStack
            from azimuthd.core.host.lifecycle.sockets import private_listener, tcp_listener
            with ExitStack() as stack:
                business = (private_listener(config['message_http_socket'])
                            if config.get('message_http_socket') else tcp_listener(host, port))
                sockets = [stack.enter_context(business)]
                if config.get('admin_port') is not None:
                    if not config.get('admin_token_file'):
                        raise ValueError('admin_port requires admin_token_file')
                    sockets.append(stack.enter_context(tcp_listener('127.0.0.1', int(config['admin_port']))))
                await server.serve(sockets=sockets)
        else:
            await server.serve()
    finally:
        cancel_consumer.cancel()
        await asyncio.gather(cancel_consumer, return_exceptions=True)
        if workspace_surfaces is not None:
            await workspace_surfaces.close()
        if cognition:
            cognition.cancel()
            await asyncio.gather(cognition, return_exceptions=True)
        activity_task.cancel();await asyncio.gather(activity_task,return_exceptions=True)
        await control.close()
        if bindings:bindings.close()
        for provider in providers.opened():
            if hasattr(provider,'media_adapter'):await provider.media_adapter.close()
        store.close()
