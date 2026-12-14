"""Cortex output: durable semantic delivery and transient latest-state activity."""
from .service import Egress

__all__ = ['Egress', 'Delivery', 'OutputProcessor']

def __getattr__(name):
    if name == 'Delivery':
        from .delivery import Delivery
        return Delivery
    if name == 'OutputProcessor':
        from .output import OutputProcessor
        return OutputProcessor
    raise AttributeError(name)
