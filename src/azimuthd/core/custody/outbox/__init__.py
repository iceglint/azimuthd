"""Cortex output: durable semantic delivery and transient latest-state activity."""

__all__ = ['Egress', 'Delivery', 'OutputProcessor']

def __getattr__(name):
    if name == 'Egress':
        from azimuthd.core.custody.outbox.service import Egress
        return Egress
    if name == 'Delivery':
        from azimuthd.core.custody.outbox.delivery import Delivery
        return Delivery
    if name == 'OutputProcessor':
        from azimuthd.core.custody.outbox.output import OutputProcessor
        return OutputProcessor
    raise AttributeError(name)
