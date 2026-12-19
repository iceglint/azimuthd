"""Slack incident integration points; normal Slack operation needs no sink."""
from azimuthd.core.capabilities.plugins.extensions import component, hook


def callback(config, method):
    extension = component(config, 'slack.incidents')
    return hook(extension, 'slack.incidents', method) if extension else None
