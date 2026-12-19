"""Bind durable ingress to the host's typed command implementations."""
import asyncio

from azimuthd.core.custody.inbox import service as _ingress
from azimuthd.core.host.composition.control_actions import ControlExecutor, interrupt_worker


class Ingress(_ingress.Ingress):
    def __init__(self, *args, **options):
        super().__init__(*args, **options, control_executor=ControlExecutor, interrupt_worker=interrupt_worker)


async def handle_pending(store, session, box, *, catalog=None):
    return await _ingress.handle_pending(store, session, box, ingress_factory=Ingress, catalog=catalog)


def __getattr__(name):
    return getattr(_ingress, name)


async def run(config,platform):
    from azimuthd.core.host.composition.configuration import open_store
    import signal
    from azimuthd.core.edge.ports.components import load
    store=open_store(config);stop=asyncio.Event();loop=asyncio.get_running_loop()
    for sig in (signal.SIGTERM,signal.SIGINT):loop.add_signal_handler(sig,stop.set)
    try:await load(config['ingress'][platform]['entrypoint'])(config,store,stop)
    finally:store.close()
