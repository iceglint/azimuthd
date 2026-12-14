"""Publish durable facts and their deliveries without a second execution path."""
from .routing import InboxInput, publish

__all__ = ['InboxInput', 'publish']

from .sdk import EventClient, publish_local_event

__all__ += ['EventClient', 'publish_local_event']


from contextlib import closing, contextmanager


@contextmanager
def local_event_client_impl(path, *, source):
    from ..store import Store
    from .sdk import EventClient
    with closing(Store(path)) as ledger:
        yield EventClient(store=ledger, source=source)
