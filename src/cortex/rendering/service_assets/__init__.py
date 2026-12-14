"""Azimuthd 0.8 compatibility package; remove in 1.0."""
from azimuthd._legacy import package

__getattr__, __dir__ = package(__name__, 'azimuthd.core.rendering.service_assets')
