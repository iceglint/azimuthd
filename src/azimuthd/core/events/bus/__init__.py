"""Publish durable facts and their deliveries without a second execution path."""
from azimuthd.core.events.bus.routing import InboxInput, publish

__all__ = ['InboxInput', 'publish']

from azimuthd.core.events.bus.sdk import EventClient, publish_local_event

__all__ += ['EventClient', 'publish_local_event']
