"""Azimuthd 0.8 compatibility module; remove in 1.0."""
from azimuthd._legacy import forward

forward(__name__, 'azimuthd.surfaces.slack.automation.thread_goal_canvas')
