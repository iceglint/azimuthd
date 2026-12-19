"""Outbox results for providers checkpointing multiple writes in one part."""
from dataclasses import dataclass

from azimuthd.core.edge.ports.contracts import CortexError


@dataclass(frozen=True)
class ResumeDelivery:
    """Positive inspection of prior writes; the remaining writes are known unsent."""
    receipt: dict


class NativeWriteRejected(CortexError):
    """The current native request did not write; earlier requests are checkpointed."""
