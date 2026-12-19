"""Immutable, compiled Surface routing facts. Live authorization stays outside."""
from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass
from types import MappingProxyType

from azimuthd.tools.process.route_metadata import AUDIENCES, migrate_route_access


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


POLICY_FIELDS = ('access', 'activity_disclosure', 'allow_member_calibration', 'exposure', 'alignment_guard', 'content_refusal_recovery', 'policy_packs', 'policy_pack_locale', 'prompt_capabilities', 'default_session_role',
                 'context_profile', 'turn_diff', 'announce_tool_reuse',
                 'member_preferences', 'native_memory_policy', 'dream_jobs', 'cognitive_facets')
BOOLEAN_FIELDS = ('alignment_guard', 'announce_tool_reuse',
                  'allow_member_calibration', 'dreaming_point_reads')


@dataclass(frozen=True)
class RouteFacts:
    route: Mapping | None
    policy: Mapping
    context: Mapping
    field_origins: Mapping | None = None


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
                for key in policy_fields:
                    if key not in source:
                        continue
                    if key == 'channel_audience' and source is not route:
                        continue  # This is a channel assertion, not a workspace default.
                    if key == 'prompt_capabilities':
                        policy[key] = {**policy.get(key, {}), **source[key]}
                    else:
                        policy[key] = source[key]
                if 'account' in source or 'account_pool' in source:
                    for key in ('account', 'account_pool'):
                        policy.pop(key, None)
                        if key in source:
                            policy[key] = source[key]
                if 'account_policy' in source:
                    policy['account_policy'] = merge_account_policy(policy.get('account_policy', {}),
                                                                    source['account_policy'])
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
        return RouteFacts(freeze(route), freeze(policy), freeze(context), freeze((entry or {}).get("field_origins", {})))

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
    def compile(cls, document, *, root=None, normalized=False):
        from azimuthd.core.edge.ports.platform_registry import activate
        surfaces = {}
        for name, section in document.get('platforms', {}).items():
            adapter = activate(name)
            if not normalized:
                from copy import deepcopy
                section = deepcopy(section)
                expand_routes(document, root or {}, name, section, adapter.route_collection if adapter else 'routes')
            compiler = adapter.compile_routes if adapter else None
            surfaces[name] = (compiler(section, document.get('defaults') or {}) if compiler else
                              compile_routes(section, document.get('defaults') or {}, name))
        return cls(MappingProxyType(surfaces))

    def facts(self, platform, target):
        surface = self.surfaces.get(platform)
        return surface.entries.get(str(target), surface.fallback) if surface else RouteFacts(None, {}, {})

    def route(self, platform, target):
        return thaw(self.facts(platform, target).route)

    def effective_targets(self):
        """Enabled declared routes and the separately compiled catch-all."""
        for platform, surface in self.surfaces.items():
            declared = ((key, surface.entries[key]) for key in (surface.declared or {}) if key != '*')
            for target, facts in (*declared, ('*', surface.fallback)):
                if facts.route and not facts.route.get('archive_only') and facts.route.get('enabled', True):
                    yield platform, target, thaw(facts.route)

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


def normalize_tags(tags):
    import re
    if not isinstance(tags, (list, tuple)) or any(
            not isinstance(t, str) or not re.fullmatch(r'[\w.-]+', t.strip()) for t in tags):
        raise ValueError('invalid route tags')
    return sorted({t.strip().lower() for t in tags})


def configured_field_access(entry):
    """Canonical audience. Scope may also describe a platform transport."""
    value = entry.get('access') or 'private'
    if value not in AUDIENCES:
        raise ValueError('invalid route access')
    scope = entry.get('scope')
    return min(value, scope, key=AUDIENCES.index) if scope in AUDIENCES else value


def chains(document):
    templates = document.get('archetypes', {})
    if not isinstance(templates, dict):
        raise ValueError('invalid archetypes')
    result = {None: []}
    for key in templates:
        path = []
        name = key
        while name not in result:
            if name in path or not isinstance(templates.get(name), dict):
                raise ValueError('cyclic or unknown archetype')
            path.append(name)
            parent = templates[name].get('extends')
            if parent is not None and not isinstance(parent, str):
                raise ValueError('invalid archetype parent')
            name = parent
        for child in reversed(path):
            result[child] = result[name] + [(child, templates[child])]
            name = child
    return result


def expand_routes(document, root, platform, section, collection):
    """Compile before Surface validation. Never take trust ceilings from a template."""
    templates = chains(document)
    defaults = document.get('defaults') or {}
    common = {**{k: defaults[k] for k in (*POLICY_FIELDS, 'tags', 'trust_tier', 'public', 'semi_public')
                 if k in defaults}, **document.get('common_defaults', {})}
    specific = {**(defaults.get(platform) or {}), **document.get('platform_defaults', {}).get(platform, {})}
    if 'route_trust_bindings' not in root and root.get('_config_path'):
        import json
        from pathlib import Path
        config = Path(root['_config_path'])
        if config.is_file():
            root = json.loads(config.read_bytes())
    caps = root.get('route_trust_bindings', {})
    entries = list((section.get(collection) or {}).items())
    if isinstance(section.get('default_workspace'), dict):
        entries.append(('*', section['default_workspace']))
    for ident, raw in entries:
        if not isinstance(raw, dict):
            raise ValueError('invalid route')
        key = f'{platform}:{ident}'
        modern = ('archetypes' in document or 'common_defaults' in document or 'platform_defaults' in document
                  or any(k in src for src in (raw, common, specific) for k in ('archetype', 'tags', 'trust_tier')))
        if not modern and not caps:
            # Do not infer a private binding before the adapter applies its preset.
            for k in ('access', 'activity_disclosure', 'allow_member_calibration', 'exposure'):
                if k not in raw and (k in common or k in specific):
                    raw[k] = specific.get(k, common.get(k))
            migrate_route_access(raw, inherited=(common, specific))
            continue
        name = raw.get('archetype')
        if not isinstance(name, (str, type(None))) or name not in templates:
            raise ValueError('unknown archetype')
        effective, origins = {}, {}
        for source, fields in [('common_defaults', common), ('platform_defaults', specific),
                               *[('archetype:' + n, v) for n, v in templates[name]], ('route', raw)]:
            if 'account' in fields or 'account_pool' in fields:
                for binding in ('account', 'account_pool'):
                    effective.pop(binding, None)
                    origins.pop(binding, None)
            for k, value in fields.items():
                if k not in ('extends', 'field_origins') and (k != 'channel_audience' or source == 'route'):
                    if k == 'account_policy':
                        effective[k] = merge_account_policy(effective.get(k, {}), value)
                        for field, setting in value.items():
                            if field == 'purpose_overrides':
                                for purpose, block in setting.items():
                                    if 'account' in block or 'account_pool' in block:
                                        for binding in ('account', 'account_pool'):
                                            origins.pop(f'{k}.{field}.{purpose}.{binding}', None)
                                    for leaf in block:
                                        origins[f'{k}.{field}.{purpose}.{leaf}'] = source
                            else:
                                origins[f'{k}.{field}'] = source
                    else:
                        effective[k] = value
                    origins[k] = source
        cap = caps.get(key, 'public')
        if cap not in AUDIENCES:
            raise ValueError('invalid host trust binding')
        migrate_route_access(effective, origins=origins)
        level = min(cap, configured_field_access(effective), key=AUDIENCES.index)
        effective.update(access=level, tags=normalize_tags(effective.get('tags', [])))
        raw.clear()
        if level == cap:
            origins['access'] = 'host_binding' if key in caps else 'unbound'
        raw.update(effective, field_origins=origins)


def route_key(target):
    return f'{target.platform}:{target.channel}'


def session_route(table, session):
    """Resolve the physical binding, independently of logical field aliases."""
    platform, channel = session.target.platform, session.target.channel
    if hasattr(table, 'declared_route'):
        entry = table.declared_route(platform, channel)
        if entry is not None:
            return 'declared', entry
    if hasattr(table, 'route'):
        fallback = table.route(platform, channel)
        if fallback is not None:
            return 'default', fallback
        from azimuthd.core.edge.ports.platform_registry import behavior
        # A native binding may depend on a Surface default outside the route
        # collection. {} means the Surface requires a workspace but lost it.
        fallback = behavior(platform, 'binding_fallback', table, session)
        if fallback is not None:
            return 'default', fallback or None
    return None, None


def binding_identity(session):
    """A route binds a field. Reply threads are verified by the delivery edge."""
    return [session.target.platform, session.target.channel, session.workspace,
            session.config.get('workspace_generation')]


def same_workspace(workspace, generation, route):
    from pathlib import Path
    if generation != route.get('workspace_generation'):
        return False
    current = route.get('workspace')
    return bool(current and (current == workspace or
                Path(current).expanduser().resolve() == Path(workspace).expanduser().resolve()))


def relation_targets(document, view, identity, policy):
    """Exact platform addresses; only an explicit field: reference expands aliases."""
    if 'c2c_relations' not in document:
        return None
    enabled = {f'{platform}:{channel}' for platform, channel, route in view.effective_targets()
               if channel != '*' and configured_field_access(route) != 'public'}

    def matches(reference, physical):
        return (reference == physical or
                reference.startswith('field:') and reference == policy.field_key(physical))

    return frozenset(physical for physical in enabled
                     for edge in document['c2c_relations']['edges']
                     if (matches(edge['from'], identity) and matches(edge['to'], physical))
                     or (edge.get('bidirectional') and matches(edge['to'], identity)
                         and matches(edge['from'], physical)))


def require_enabled_route(table, target):
    if table is None:
        raise PermissionError('route_unavailable')
    table.reload_if_changed()
    result = table.declared_route(target.platform, target.channel)
    if not result or not result.get('enabled', True) or table.last_error or not table.path.is_file():
        raise PermissionError('route_unavailable')
    return {**table.session_policy(target.platform,target.channel),**result}


def context_rebuild_settings(session):
    explicit = session.config.get('context_rebuild') or {}
    route = session.config.get('_context_rebuild_route') or {}
    defaults = route.get('settings') or {}
    if not defaults:
        return explicit
    merged = {**defaults, **explicit}
    # Precedence applies to tuning, never to a route or session veto.
    for key in ('enabled', 'staircase_enabled'):
        if defaults.get(key) is False or explicit.get(key) is False:
            merged[key] = False
    if defaults.get('strategy'):
        merged['strategy'] = defaults['strategy']
    if 'watermarks_by_family' in defaults and 'watermarks_by_family' in explicit:
        families = dict(defaults['watermarks_by_family'] or {})
        for family, overrides in (explicit['watermarks_by_family'] or {}).items():
            families[family] = {**families.get(family, {}), **overrides}
        merged['watermarks_by_family'] = families
    return merged


def with_surface_route(session, policy):
    from dataclasses import replace
    return replace(session, config={**session.config, '_context_rebuild_route': policy})
ACCOUNT_POLICY_DEFAULTS = {'contention': 'queue', 'wait_timeout_seconds': 30.0,
                           'switch_strategy': 'ordered', 'switch_order': 'account_first'}
ACCOUNT_PURPOSES = frozenset(('main', 'fast_role', 'audio', 'structured'))


def account_policy(value, *, purpose=None):
    """Validate local switch rules without loading a credential or adapter."""
    import math
    if not isinstance(value, Mapping):
        raise ValueError('account_policy must be an object')
    enums = {'contention': {'queue', 'skip_busy', 'exclusive'},
             'switch_strategy': {'ordered', 'sticky_until_error'},
             'switch_order': {'account_first', 'model_first'}}

    def check(block, extra):
        if not isinstance(block, Mapping) or set(block) - (set(ACCOUNT_POLICY_DEFAULTS) | extra):
            raise ValueError('unknown account_policy field')
        for key, allowed in enums.items():
            if key in block and (not isinstance(block[key], str) or block[key] not in allowed):
                raise ValueError(f'invalid account_policy.{key}')
        if 'wait_timeout_seconds' in block:
            delay = block['wait_timeout_seconds']
            if type(delay) not in (int, float) or not math.isfinite(delay) or delay < 0:
                raise ValueError('account_policy.wait_timeout_seconds must be a finite nonnegative number')
        if 'account' in block and 'account_pool' in block:
            raise ValueError('choose one purpose account or account_pool')
    check(value, {'purpose_overrides'})
    overrides = value.get('purpose_overrides', {})
    if not isinstance(overrides, Mapping) or set(overrides) - ACCOUNT_PURPOSES:
        raise ValueError('invalid account_policy purpose')
    for block in overrides.values():
        check(block, {'account', 'account_pool'})
    if purpose is not None and purpose not in ACCOUNT_PURPOSES:
        raise ValueError('invalid credential purpose')
    return {**ACCOUNT_POLICY_DEFAULTS, **{k: v for k, v in value.items() if k != 'purpose_overrides'},
            **(overrides.get(purpose, {}) if purpose else {})}


def merge_account_policy(previous, update):
    account_policy(update)
    out = {**previous, **update}
    purposes = dict(previous.get('purpose_overrides', {}))
    for name, current in update.get('purpose_overrides', {}).items():
        inherited = dict(purposes.get(name, {}))
        if 'account' in current or 'account_pool' in current:
            inherited = {k: v for k, v in inherited.items() if k not in ('account', 'account_pool')}
        purposes[name] = {**inherited, **current}
    if purposes:
        out['purpose_overrides'] = purposes
    return out
