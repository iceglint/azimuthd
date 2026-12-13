"""Durable Slack thread presentation; independent of native session routing."""
from .store import install
from .subagents import Subagents, VERSION, enabled
from .delivery import ThreadDelivery
