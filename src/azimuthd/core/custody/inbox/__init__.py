"""Durable input admission and consumption."""

__all__ = ['Ingress']


def __getattr__(name):
    if name == 'Ingress':
        from azimuthd.core.custody.inbox.service import Ingress
        return Ingress
    raise AttributeError(name)
