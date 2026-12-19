"""Lazy registration through the public plugin registry."""
from azimuthd.core.capabilities.plugins.plugin_registry import Plugin, deferred

PLUGIN = Plugin(cli=deferred('.cli', 'register', package=__package__))
