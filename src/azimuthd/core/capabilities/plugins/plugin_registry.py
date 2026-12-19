"""Process-local SPI for trusted, installed Python plugins.

Only operator configuration selects plugins. A plugin is application code, not a
sandboxed workspace tool. Session hooks receive context, never installation rights.
"""
from dataclasses import dataclass, field
from functools import cache
from importlib import import_module
from importlib.metadata import EntryPoint, entry_points

from azimuthd.core.edge.ports.entrypoints import declared, installed
from pathlib import Path
from types import MappingProxyType
import os
import tomllib

from azimuthd.core.edge.ports.components import ExtensionError

GROUP = 'azimuthd.plugins'
BUILTIN_PREFERENCES = ('preferences', 'azimuthd.plugins.preferences.setup:PLUGIN')

def deferred(module, name, *, package=None):
    """Resolve a SPI callback on first invocation, not when selecting plugins.

    Return the original result untouched (including awaitables from async hooks).
    """
    @cache
    def load():
        return getattr(import_module(module, package), name)

    def invoke(*args, **kwargs):
        return load()(*args, **kwargs)

    return invoke


@dataclass(frozen=True)
class Plugin:
    cli: object = None                 # (subparsers)
    init_options: object = None        # (init_parser)
    initialize: object = None          # (setup)
    doctor: object = None              # (config, path, data) -> {check_id: check}
    context: object = None             # (session, ContextRequest) -> ContextContribution
    controls: dict = field(default_factory=dict)  # {request_type: async handler}
    hooks: dict = field(default_factory=dict)     # named, synchronous services
    http: object = None                # (api_services) -> APIRouter
    send_context: object = None        # async (api_services, body, context) -> context
    tick: object = None                # async (config, store)
    event: object = None               # (config, store, event) inside fact transaction


@dataclass(frozen=True)
class ContextRequest:
    generation: str
    actor: str | None = None
    minimal: bool = False
    isolated_review: bool = False
    owner: bool = False
    pref_read: bool = False
    restricted_actor: bool = False
    authority_principal: str | None = None
    authority_origins: tuple = ()


@dataclass(frozen=True)
class ContextContribution:
    sections: tuple = ()
    isolated: bool = False
    policy_layers: tuple = ()
    maintenance_text: str = ''
    authority_text: str = ''


@dataclass
class Setup:
    args: object
    config: dict
    data: Path
    workspace: Path
    files: dict
    identity: dict
    results: dict = field(default_factory=dict)
    preflight: list = field(default_factory=list)
    activate: list = field(default_factory=list)
    extra_created: list = field(default_factory=list)
    next_steps: list = field(default_factory=list)


@cache
def _discover():
    # Match an unpacked development tree to its own project metadata, rather
    # than loading stale installed metadata for that same distribution.
    entries = {}
    document = Path(__file__).resolve().parents[5] / 'pyproject.toml'
    project = {}
    if document.is_file():
        project = tomllib.loads(document.read_text())['project']
        entries.update((name, EntryPoint(name, value, GROUP))
                       for name, value in declared('plugins', project.get('entry-points', {})).items())
    for ep in installed('plugins', entry_points):
        if project and getattr(ep.dist, 'name', None) == project['name'] and ep.name in declared('plugins', project.get('entry-points', {})):
            continue
        if ep.name in entries:
            raise ExtensionError(f'duplicate plugin entry point: {ep.name}')
        entries[ep.name] = ep
    return MappingProxyType(entries)


@cache
def _load(ep):
    try:
        plugin = ep.load()
    except (ImportError, OSError) as exc:
        raise ExtensionError(f'{ep.name}: plugin could not be loaded') from exc
    if not isinstance(plugin, Plugin):
        raise ExtensionError(f'{ep.name}: expected a Plugin descriptor')
    return plugin


def _selected(config):
    selection = (config or {}).get('plugins_enabled', {})
    if selection is False or os.environ.get('AZIMUTHD_PLUGINS') == 'none':
        return ()
    if not isinstance(selection, dict) or any(not isinstance(v, bool) for v in selection.values()):
        raise ExtensionError('plugins_enabled must be false or a mapping of names to booleans')
    entries = _discover()
    missing = {name for name, value in selection.items() if value and name not in entries}
    if missing:
        raise ExtensionError(f'configured plugins not installed: {", ".join(sorted(missing))}')
    return tuple(ep for name, ep in sorted(entries.items()) if selection.get(name, True))


def enabled(config=None):
    return tuple(_load(ep) for ep in _selected(config))


def callbacks(config, kind, *, entrypoint=None):
    """Optionally confine a sensitive hook to an exact distribution declaration."""
    return tuple(callback for ep in _selected(config)
                 if (entrypoint is None or (ep.name, ep.value) == entrypoint)
                 and (callback := getattr(_load(ep), kind)) is not None)


def resolve(config, slot):
    matches = [p.hooks[slot] for p in enabled(config) if slot in p.hooks]
    if len(matches) > 1:
        raise ExtensionError(f'multiple plugins implement {slot}')
    return matches[0] if matches else None


def call(config, slot, *args, default=None, **kwargs):
    callback = resolve(config, slot)
    return callback(*args, **kwargs) if callback else default


def control(config, request_type):
    matches = [p.controls[request_type] for p in enabled(config) if request_type in p.controls]
    if len(matches) > 1:
        raise ExtensionError(f'multiple plugins implement {request_type.__name__}')
    return matches[0] if matches else None


@dataclass(frozen=True)
class HttpServices:
    store: object
    delivery: object
    config: dict
    lease: object
    service_context: object
    permitted: object
    authenticated: object
