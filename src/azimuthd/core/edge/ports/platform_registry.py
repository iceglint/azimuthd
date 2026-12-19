"""Platform extension contract. Core imports do not activate adapters."""
from __future__ import annotations

from dataclasses import dataclass, field
from functools import lru_cache
from importlib.metadata import EntryPoint, entry_points

from azimuthd.core.edge.ports.entrypoints import declared, installed
from pathlib import Path
import tomllib
from typing import Callable, Mapping


@dataclass(frozen=True)
class PolicyField:
    """A behavior-only JSON Schema (Draft 2020-12), owned by one adapter."""
    value_schema: dict
    default: object = None
    description: str = ''
    scope: str = 'target'
    reload: str = 'hot'
    inheritable: bool = False


@dataclass(frozen=True)
class SurfaceAdapter:
    name: str
    # Preserve the positional v0.4.2 constructor contract. New slots follow it.
    validate_routes: Callable | None = None
    bind_root: Callable | None = None
    continuation: Callable | None = None
    integration_bindings: Callable | None = None
    normalize_route: Callable | None = None
    check_route: Callable | None = None
    discover_routes: Callable | None = None
    configure_route: Callable | None = None
    mount_task_controls: Callable | None = None
    task_operations: Callable | None = None
    commentary_sink: Callable | None = None
    ticks: Mapping[str, tuple[str, Callable]] = field(default_factory=dict)
    policy_fields: Mapping[str, PolicyField] = field(default_factory=dict)
    job_binding: Callable | None = None
    display_references: Callable | None = None
    resolve_display_ref: Callable | None = None
    present_human: Callable | None = None
    member_preferences: Callable | None = None
    capabilities: frozenset[str] = frozenset()
    compile_routes: Callable | None = None
    route_collection: str = 'routes'
    legacy_config_key: str | None = None
    route_requires_workspace: bool = True
    create_missing_model_route: bool = False
    canonicalize_route: Callable | None = None
    normalize_routes: Callable | None = None
    validate_document: Callable | None = None
    model_route_disabled: Callable | None = None
    onboarding: Callable | None = None
    doctor: Callable | None = None
    up: Callable | None = None
    target_guard: Callable | None = None
    platform_options: Mapping[str, Callable] = field(default_factory=dict)
    part_options: Mapping[str, Callable] = field(default_factory=dict)
    is_markdown_image: Callable | None = None
    control_plane: Callable | None = None
    context_policy: Callable | None = None
    project_commentary: Callable | None = None
    markdown_renderer: Callable | None = None
    prepare_human: Callable | None = None
    prepare_delivery: Callable | None = None
    context_behavior: Callable | None = None
    actor_policy: Callable | None = None
    owner_id: Callable | None = None
    owner_matches: Callable | None = None
    collaborator_input: Callable | None = None
    admitted_thread_starter: Callable | None = None
    may_interrupt: Callable | None = None
    owned_send_options: tuple[str, ...] = ()
    legacy_send_fields: tuple[str, ...] = ()
    send_options: Callable | None = None
    part_option_keys: Callable | None = None
    validate_part_options: Callable | None = None
    # Optional Surface-owned policies that do not fit a lifecycle slot above.
    # Core supplies named requests and opaque domain arguments, while the
    # Surface keeps protocol interpretation and native IDs out of Core.
    behaviors: Mapping[str, Callable] = field(default_factory=dict)
    policy: Callable | None = None
    configuration_aliases: Mapping[str, tuple[str, ...]] = field(default_factory=dict)
    inspect_target: Callable | None = None


# Platform implementations are discovered from the standard entry-point group.
# This compatibility name lets existing adapters upgrade without changing callers.
PlatformAdapter = SurfaceAdapter
_registry = {}


@lru_cache(maxsize=1)
def _extensions():
    group = 'azimuthd.platforms'
    found = {ep.name: ep for ep in installed('platforms', entry_points)}
    # Uninstalled source checkout: use the same declarations as the wheel.
    image = getattr(__loader__, 'image', None)
    if image is not None:
        try:
            raw = image.read_bytes('_cortex_source_project.toml')
        except FileNotFoundError:
            raw = b''
    else:
        project = Path(__file__).resolve().parents[5] / 'pyproject.toml'
        raw = (project.read_bytes() if project.is_file() and
               project.parent / 'src/azimuthd/core/edge/ports/platform_registry.py' == Path(__file__).resolve() else b'')
    entries = declared('platforms', tomllib.loads(raw.decode()).get('project', {}).get('entry-points', {}))
    found.update({name: EntryPoint(name, value, group) for name, value in entries.items()})
    return found


def register(adapter: PlatformAdapter):
    if not adapter.name:
        raise ValueError('platform name is required')
    _registry[adapter.name] = adapter
    return adapter


def get(name):
    return _registry.get(name)


def names():
    """Discover Surface names without importing their implementations."""
    return tuple(dict.fromkeys((*_extensions(), *_registry)))


def extension_modules(names):
    """Resolve declared module names without loading or activating adapters."""
    installed = _extensions()
    return tuple(installed[name].module for name in names if name in installed)


def activate(name):
    current = get(name)
    if current is not None and current != PlatformAdapter(name):
        return current
    extension = _extensions().get(name)
    if extension:
        try:
            adapter = extension.load()
            if adapter.name != name:
                raise ValueError(f'platform entry point {name} returned a different platform')
            return register(adapter)
        except ModuleNotFoundError as exc:
            if exc.name != extension.module.partition('.')[0]:
                raise
    return get(name)


def adapters(*, discover=False):
    if discover:
        for name in _extensions():
            activate(name)
    return tuple(_registry.values())


def is_markdown_image(platform, part):
    adapter = activate(platform)
    return bool(adapter and adapter.is_markdown_image and adapter.is_markdown_image(part))


def behavior(platform, name, *args, default=None, **kwargs):
    adapter = activate(platform)
    callback = (adapter.behaviors.get(name) or adapter.policy) if adapter else None
    result = callback(name, *args, **kwargs) if callback else None
    return default if result is None else result


def supports(platform, capability):
    adapter = activate(platform)
    return bool(adapter and capability in adapter.capabilities)


def lifecycle(action, *args):
    """Collect optional Surface lifecycle contributions without a platform list."""
    return tuple(value for adapter in adapters(discover=True)
                 if adapter.up and (value := adapter.up(action, *args)) is not None)


def config_value(config, name, default=None):
    """Read a common setting, including Surface-owned historical aliases."""
    if config.get(name):
        return config[name]
    for adapter in adapters(discover=True):
        for alias in adapter.configuration_aliases.get(name, ()):
            if config.get(alias):
                return config[alias]
    return default


FORWARD_OPERATIONS = frozenset({'forward.search', 'forward.quote'})
FORWARD_DENIED = 'forward_not_authorized'


def native_quote_prefix(value):
    for adapter in adapters(discover=True):
        prefix = behavior(adapter.name, 'native_quote_prefix')
        if prefix and value.startswith(prefix):
            return prefix
    return None
