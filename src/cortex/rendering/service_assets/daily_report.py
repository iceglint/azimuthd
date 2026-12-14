"""Azimuthd 0.8 compatibility module; remove in 1.0."""
from azimuthd._legacy import forward

forward(__name__, 'azimuthd.core.rendering.service_assets.daily_report')
