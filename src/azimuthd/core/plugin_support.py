"""Workspace tool projections shared by harness launchers and plugin providers."""
from . import paths
from .plugin_registry import call

PLUGIN_BIN = paths.resolve_state_dir() / 'plugins-bin'
PRIVATE_PLUGINS = str(PLUGIN_BIN / 'private')
PUBLIC_PLUGINS = str(PLUGIN_BIN / 'public')


def registry(config=None):
    return call(config, 'host_tool_registry')
