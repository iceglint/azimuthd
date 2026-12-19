"""Composition of the Message HTTP application with local lifecycle and update operations."""
import asyncio
from contextlib import asynccontextmanager
import logging
from pathlib import Path
import time

from azimuthd.core.edge.http.api import build_app
from azimuthd.core.host.composition.ledger import Store
from azimuthd.core.runtime.sessions.store import without_busy_wait

log = logging.getLogger('uvicorn.error.cortex.api')
_OUTBOX_SHUTDOWN_GRACE = 35


def _update_view(config, ledger_path, scope):
    from azimuthd.core.host.lifecycle.onboarding import config_path
    from azimuthd.core.host.lifecycle.update.config import Context
    from azimuthd.core.host.lifecycle.update.engine import view

    p = config_path(config.get('_config_path') or config.get('config_file') or (
        Path(ledger_path).parent / 'config.json' if ledger_path not in ('', ':memory:') else None))
    return view(Context.load(p), scope)


def _lifespan(store, delivery, service_config, run_delivery, incident_bridge, routes=None, media_reader=None):
    @asynccontextmanager
    async def lifespan(app):
        from azimuthd.core.custody.outbox import OutputProcessor
        from azimuthd.core.host.lifecycle.maintenance import Maintenance
        from azimuthd.core.host.lifecycle.onboarding import config_path
        from azimuthd.core.host.lifecycle.update.scheduler import AutoUpdateScheduler
        config = service_config or {}
        maintenance=Maintenance(store, state_dir=config.get('state_dir'),
                                plugin_config=config,
                                update_scheduler=(AutoUpdateScheduler(config_path(config.get('_config_path') or config.get('config_file')))
                                                  if config and not config.get('checkout') else None))
        maintenance_task=asyncio.create_task(maintenance.run()) if run_delivery else None
        output = OutputProcessor(store)
        formatter = asyncio.create_task(output.run()) if run_delivery else None
        incident_task=asyncio.create_task(incident_bridge.run()) if incident_bridge else None
        task = asyncio.create_task(delivery.run()) if run_delivery else None
        background={'delivery':task,'formatter':formatter,'maintenance':maintenance_task,'incidents':incident_task}
        archive_task = None
        durable = run_delivery and store.path not in ('', ':memory:')
        eager = (config.get('voice') or {}).get('archive') == 'eager'
        if durable and not eager:
            from azimuthd.core.capabilities.media.voice.archive import set_mode
            set_mode(store.db, 'on_demand')
        if durable and eager:
            from azimuthd.core.capabilities.media.voice.worker import VoiceArchive
            archive_task = asyncio.create_task(VoiceArchive(store, config, routes, media_reader).run())
            background['voice_archive'] = archive_task
        app.state.background=background;app.state.stopping=False;app.state.started_at=time.time()
        def completed(name,finished):
            if app.state.stopping or finished.cancelled():return
            exc=finished.exception()
            if exc is None:
                return
            # This also supplies evidence when the database that failed the
            # loop cannot record its failure. Never wait for its writer here.
            log.error('Core background loop %s failed', name, exc_info=exc)
            try:
                with without_busy_wait(store.db):
                    store.incident('background:'+name,{'code':'background_loop_failed','detail':str(exc),'loop':name})
            except Exception as ledger_error:
                log.warning('Could not persist background failure for %s: %s', name, ledger_error)
        for name,job in background.items():
            if job:job.add_done_callback(lambda done,label=name:completed(label,done))
        async def drain_background():
            app.state.stopping=True
            if archive_task:
                archive_task.cancel()
            delivery.stop.set();delivery.wake.set();output.stop.set();maintenance.stop.set()
            if incident_bridge:incident_bridge.stop.set()
            if task and not task.done():
                # The Message unit has 60s to stop. Leave at least 25s for
                # router suspension, HTTP drain, and lifespan cleanup. Only
                # stop the Outbox on shutdown: its in-flight write and native
                # checkpoints remain in the ledger for the next process.
                _, pending = await asyncio.wait((task,), timeout=_OUTBOX_SHUTDOWN_GRACE)
                if pending:
                    log.warning('Message Outbox drain expired; handing in-flight delivery to recovery')
                    task.cancel()
            await asyncio.gather(*(job for job in background.values() if job is not None),return_exceptions=True)
        app.state.drain_background=drain_background
        try:
            yield
        finally:
            await drain_background()
            await delivery.close()
    return lifespan


def create_app(store, delivery, *, authorize=None, run_delivery=True, incident_bridge=None, loaded_generation=None,media_reader=None,session_bindings=None,route_table=None,activity=None,service_config=None,catalog=None):
    from azimuthd.core.host.composition.ingress import Ingress
    return build_app(
        store, delivery, authorize=authorize, run_delivery=run_delivery,
        incident_bridge=incident_bridge, loaded_generation=loaded_generation, media_reader=media_reader,
        session_bindings=session_bindings, route_table=route_table, activity=activity,
        service_config=service_config, catalog=catalog,
        lifespan=_lifespan(store, delivery, service_config, run_delivery, incident_bridge, route_table, media_reader),
        update_view=_update_view, writer_factory=Store, ingress_factory=Ingress,
    )


def __getattr__(name):
    """Expose the existing request/response types at the composed app entry."""
    from azimuthd.core.edge.http import api
    return getattr(api, name)
