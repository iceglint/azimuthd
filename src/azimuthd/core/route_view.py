"""Immutable, compiled Surface routing facts. Live authorization stays outside."""
from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass
from types import MappingProxyType


def freeze(value):
    if isinstance(value, Mapping):
        return MappingProxyType({key: freeze(item) for key, item in value.items()})
    if isinstance(value, list):
        return tuple(freeze(item) for item in value)
    return value


def thaw(value):
    if isinstance(value, Mapping):
        return {key: thaw(item) for key, item in value.items()}
    if isinstance(value, tuple):
        return [thaw(item) for item in value]
    return value


POLICY_FIELDS = ('policy_packs', 'policy_pack_locale', 'prompt_capabilities', 'context_profile', 'turn_diff', 'announce_tool_reuse')
BOOLEAN_FIELDS = ('public', 'semi_public', 'announce_tool_reuse',
                  'allow_member_calibration', 'dreaming_point_reads')


@dataclass(frozen=True)
class RouteFacts:
    route: Mapping | None
    policy: Mapping
    context: Mapping


@dataclass(frozen=True)
class SurfaceRoutes:
    """Explicit entries include disabled targets. Fallback only covers absence."""
    entries: Mapping[str, RouteFacts]
    fallback: RouteFacts
    declared: Mapping | None = None


def compile_routes(section, defaults, platform, *, collection='routes',
                   policy_fields=POLICY_FIELDS, context_fields=(),
                   explicit_account=False, context_policy=False):
    """Called once by a Surface during reload, never by routing consumers."""
    entries = section.get(collection) or {}
    fallback = section.get('default_workspace')
    inherited = (defaults, defaults.get(platform) or {})
    exclusions = section.get('context_rebuild_excluded_channels', [])

    def facts(entry, *, explicit, excluded=False):
        route = entry if entry is not None and (not explicit or entry.get('enabled', True)) else None
        policy = {}
        for source in (*inherited, route or {}):
            if isinstance(source, dict):
                policy.update({key: source[key] for key in policy_fields if key in source})
        if explicit_account and route and explicit and 'preferred_agy_account' in entry:
            policy['preferred_agy_account'] = entry['preferred_agy_account']
        context = {}
        if context_policy:
            settings = {}
            for source in (*inherited, entry or {}):
                options = source.get('context_rebuild')
                if isinstance(options, dict):
                    settings.update(options)
                context.update({key: source[key] for key in context_fields if key in source})
            context.update(settings=settings, disabled=not (entry or {}).get('enabled', True), excluded=excluded)
        return RouteFacts(freeze(route), freeze(policy), freeze(context))

    compiled = {str(key): facts(entry, explicit=True, excluded=str(key) in exclusions)
                for key, entry in entries.items()}
    # Excluded, undeclared targets still inherit the missing-target route.
    for key in exclusions:
        compiled.setdefault(str(key), facts(fallback, explicit=False, excluded=True))
    return SurfaceRoutes(MappingProxyType(compiled), facts(fallback, explicit=False), freeze(entries))


@dataclass(frozen=True)
class RouteView:
    surfaces: Mapping[str, SurfaceRoutes]

    @classmethod
    def compile(cls, document):
        from .platform_registry import activate
        surfaces = {}
        for name, section in document.get('platforms', {}).items():
            adapter = activate(name)
            compiler = adapter.compile_routes if adapter else None
            surfaces[name] = (compiler(section, document.get('defaults') or {}) if compiler else
                              compile_routes(section, document.get('defaults') or {}, name))
        return cls(MappingProxyType(surfaces))

    def facts(self, platform, target):
        surface = self.surfaces.get(platform)
        return surface.entries.get(str(target), surface.fallback) if surface else RouteFacts(None, {}, {})

    def route(self, platform, target):
        return thaw(self.facts(platform, target).route)

    def declared_routes(self, platform, *, enabled_only=True):
        surface = self.surfaces.get(platform)
        entries = (surface.declared or {}) if surface else {}
        return {str(key): thaw(entry) for key, entry in entries.items()
                if not enabled_only or entry.get('enabled', True)}

    def declared_route(self, platform, target):
        surface = self.surfaces.get(platform)
        return thaw((surface.declared or {}).get(str(target))) if surface else None

    def session_policy(self, platform, target):
        policy = thaw(self.facts(platform, target).policy)
        for flag in BOOLEAN_FIELDS:
            if flag in policy and type(policy[flag]) is not bool:
                raise ValueError(f'{flag} must be boolean')
        return policy

    def context_policy(self, platform, target):
        return thaw(self.facts(platform, target).context)
