"""Local Store assembly for the event client exposed to tools and plugins."""
from contextlib import closing, contextmanager

from azimuthd.core.events.bus import sdk as _bus
from azimuthd.core.host.composition.ledger import Store


@contextmanager
def local_event_client(path, *, source):
    with closing(Store(path)) as store:
        yield _bus.EventClient(store=store, source=source)


def __getattr__(name):
    return getattr(_bus, name)
