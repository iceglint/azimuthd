"""Public producer/subscriber interface over the existing Cortex event bus."""
from contextlib import contextmanager

from urllib.parse import quote
from uuid import uuid4

from .routing import publish
from .subscriptions import cancel, change, current_session, list_subscriptions

DREAM_RUN_COMPLETED = "dream.run.completed"
DREAM_RUN_FAILED = "dream.run.failed"
DREAM_RUN_SKIPPED = "dream.run.skipped"
PREFERENCE_REVISION_COMMITTED = "preference.revision.committed"
EVENT_TYPES = (
    DREAM_RUN_COMPLETED,
    DREAM_RUN_FAILED,
    DREAM_RUN_SKIPPED,
    PREFERENCE_REVISION_COMMITTED,
)


def publish_local_event(store, *, source, type, subject, payload, event_id=None):
    """Publish a durable fact; reuse an event_id when retrying the same fact."""
    return publish(
        store,
        source=source,
        type=type,
        subject=subject,
        payload=payload,
        event_id=event_id or uuid4().hex,
    )


@contextmanager
def local_event_client(path, *, source):
    """Publish to a local event ledger without exposing the Store to plugins."""
    from . import local_event_client_impl
    with local_event_client_impl(path, source=source) as client:
        yield client


class EventClient:
    """Use a trusted local Store or authenticated HTTP transport (ServiceClient)."""

    def __init__(self, *, store=None, transport=None, source="local", session_id=None):
        if (store is None) == (transport is None):
            raise ValueError("choose exactly one event backend")
        self.store, self.transport = store, transport
        self.source, self.session_id = source, session_id

    def publish(self, type, subject, payload, *, event_id=None):
        fact = dict(
            type=type,
            subject=subject,
            payload=payload,
            event_id=event_id or uuid4().hex,
        )
        if self.transport:
            return self.transport.request("POST", "/cortex/v1/events", fact)
        return publish_local_event(self.store, source=self.source, **fact)

    def _owner(self):
        if not self.session_id:
            raise ValueError("local subscriptions require session_id")
        return current_session(self.store, self.session_id)

    def subscriptions(self):
        if self.transport:
            return self.transport.request("GET", "/cortex/v1/subscriptions")[
                "subscriptions"
            ]
        return list_subscriptions(self.store, self._owner())

    def subscribe(self, spec):
        if self.transport:
            return self.transport.request("POST", "/cortex/v1/subscriptions", spec)
        owner = self._owner()
        target = current_session(self.store, spec.get("session_id", owner.session_id))
        return change(self.store, owner, target, spec)

    def cancel(self, subscription_id):
        if self.transport:
            return self.transport.request(
                "DELETE", "/cortex/v1/subscriptions/" + quote(subscription_id, safe="")
            )
        return cancel(self.store, self._owner(), subscription_id)
