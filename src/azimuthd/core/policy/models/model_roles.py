"""Declarative model specs and resolution independent of IM and persistence."""
from __future__ import annotations

import re

ROLES = ('coordinator', 'worker', 'multimodal', 'fast', 'review')
# Older routes may retain a custom "distill" role. Generic role validation
# keeps those documents readable without scheduling any background inference.
TOKEN = re.compile(r'[A-Za-z0-9][A-Za-z0-9._:/-]*(?:\[1m\])?')
HARNESS = re.compile(r'[a-z][a-z0-9_]*')
FIELDS = ('model', 'effort', 'provider', 'executable', 'context_window', 'max_tokens', 'no_fallback')
DEFAULT_ROLES = {'coordinator': {'harness': 'codex', 'model': 'default'},
                 'default': 'role:coordinator',
                 **dict.fromkeys(ROLES[1:], 'role:coordinator')}


def normalize_roles(mapping, inherited=None):
    """Legacy default provides the coordinator; new docs can omit the alias."""
    if not isinstance(mapping, dict):
        raise ValueError('model_roles must be an object')
    roles = dict(DEFAULT_ROLES if inherited is None else inherited)
    if 'default' in mapping and 'coordinator' not in mapping:
        legacy = mapping['default']
        if legacy not in ('coordinator', 'role:coordinator'):
            roles['coordinator'] = legacy
    roles.update({name: spec for name, spec in mapping.items() if name != 'default'})
    roles['default'] = 'role:coordinator'
    for name, spec in roles.items():
        if not isinstance(name, str):
            raise ValueError('model role names must be strings')
        normalize_spec('role:' + name)
        roles[name] = normalize_spec(spec)
    for name in roles:
        resolve_spec('role:' + name, roles)
    return roles


def route_entry(document, platform, channel):
    section = document.get('platforms', {}).get(platform) or document.get(platform, {})
    from azimuthd.core.edge.ports.platform_registry import activate
    surface = activate(platform)
    key = surface.route_collection if surface else 'routes'
    return section.get(key, {}).get(str(channel), section.get('default_workspace')) or {}


def roles_for_target(document, platform, channel):
    roles = document.get('model_roles') or DEFAULT_ROLES
    return {**roles, **route_entry(document, platform, channel).get('model_roles', {})}


SPAWN_KINDS = ('new_thread', 'handoff', 'repair')


def normalize_role_rules(rules):
    if not isinstance(rules, list):
        raise ValueError('role_rules must be a list')
    for rule in rules:
        if not isinstance(rule, dict) or set(rule) != {'match', 'role'}:
            raise ValueError('invalid role rule')
        if not isinstance(rule['role'], str):
            raise ValueError('invalid role rule name')
        normalize_spec('role:' + rule['role'])
        match = rule['match']
        if not isinstance(match, dict) or set(match) - {'source', 'target', 'kind', 'stage'}:
            raise ValueError('role match requires source/target/kind/stage')
        if any(not isinstance(value, str) or not value.strip() for value in match.values()):
            raise ValueError('role match values must be nonempty strings')
        if 'kind' in match and match['kind'] not in SPAWN_KINDS:
            raise ValueError('invalid role match kind')
        for key in ('source', 'target'):
            if key in match and not all(match[key].partition(':')[i] for i in (0, 2)):
                raise ValueError('role match requires canonical platform:channel')
    return rules


def spawn_role(document, source, target, *, kind='new_thread', stage=None):
    facts = {'source': f'{source.platform}:{source.channel}',
             'target': f'{target.platform}:{target.channel}', 'kind': kind, 'stage': stage}
    entry = route_entry(document, target.platform, target.channel)
    for rules in (entry.get('role_rules', ()), document.get('role_rules', ())):
        for rule in rules:
            if all(facts[k] == v for k, v in rule['match'].items()):
                return rule['role']
    return None


def normalize_spec(value, *, legacy=False, harness='codex', effort=None):
    from azimuthd.core.edge.ports.harness_registry import normalize_model_spec
    return normalize_model_spec(value, legacy=legacy, harness=harness, effort=effort)


def resolve_spec(spec, roles, trail=()):
    if isinstance(spec, str):
        role = spec.removeprefix('role:')
        if role in trail:
            raise ValueError('model role cycle: ' + ' -> '.join((*trail, role)))
        if role not in roles:
            raise ValueError('unknown model role: ' + role)
        resolved, _ = resolve_spec(roles[role], roles, (*trail, role))
        return resolved, role
    primary = {k: v for k, v in spec.items() if k != 'fallbacks'}
    if 'fallbacks' in spec:
        chain = []
        for other in spec['fallbacks']:
            candidate, _ = resolve_spec(other, roles, trail)
            chain.append({k: v for k, v in candidate.items() if k != 'fallbacks'})
            chain.extend(candidate.get('fallbacks', []))
        primary['fallbacks'] = chain
    return primary, None


def uses_target_role(role, roles, entry):
    """Whether the chosen model, including aliases, came from this target."""
    local = entry.get('model_roles', {})
    while role in roles:
        if role in local:
            return True
        spec = roles[role]
        if not isinstance(spec, str):
            break
        role = spec.removeprefix('role:')
    return False


def resolve_effective_model(document, platform, channel, *, binding=None, override=None, available=None, refresh_role=True):
    """Return (spec, source, role); never move a bound native backend implicitly."""
    roles = roles_for_target(document, platform, channel)
    defaults = document.get('defaults', {}).get(platform) or {}
    entry = route_entry(document, platform, channel)
    route_source = f'route:{platform}:{channel}'
    choices = ((override, 'explicit'), (entry.get('model'), route_source),
               (defaults.get('model'), f'defaults:{platform}'), ('role:default', 'model_roles:default'))
    default_sources = {route_source, f'defaults:{platform}', 'model_roles:default'}

    def channel_policy(selected):
        selected = dict(selected)
        if entry.get('no_fallback'):
            selected['no_fallback'] = True
        if entry.get('fallbacks') == []:
            selected['fallbacks'] = []
        elif 'fallbacks' in entry and not (selected.get('no_fallback') or selected.get('fallbacks') == []):
            provider = _isolated_provider(selected, document)
            if provider:
                # An inapplicable channel override is not an explicit stop.
                # Keep the model-local chain (or pool defaults) if none apply.
                candidates = [candidate for value in entry['fallbacks']
                              if _same_pool(candidate := resolve_spec(normalize_spec(value), roles)[0],
                                            selected, provider)]
                if candidates:
                    selected['fallbacks'] = candidates
            else:
                selected['fallbacks'] = entry['fallbacks']
        return selected

    if override is None and binding:
        role = binding.get('role')
        bound = {k: v for k, v in binding.items() if k in {'harness', 'fallbacks', *FIELDS}}
        target_role = binding.get('target_role_override', False)
        if target_role:
            bound['target_role_override'] = True
        dynamic = not binding.get('pinned') and binding.get('source') in default_sources
        if dynamic:
            # Channel policy is a live projection, never binding-owned state.
            bound.pop('fallbacks', None)
            bound.pop('no_fallback', None)
            updated, _, _ = resolve_effective_model(document, platform, channel)
            if (updated['harness'], updated.get('provider')) == (bound['harness'], bound.get('provider')):
                # Inline channel changes select defaults for new sessions.
                # Existing sessions refresh policy without adopting that model.
                for field in ('fallbacks', 'no_fallback'):
                    if field in updated:
                        bound[field] = updated[field]
            if role in roles:
                updated, _ = resolve_spec('role:' + role, roles)
                same_backend = all(updated.get(key) == bound.get(key) for key in ('harness', 'provider'))
                if same_backend and refresh_role and not target_role and not uses_target_role(role, roles, entry):
                    # Keep legacy idle refresh on its original native backend.
                    # Target pilots and pinned dispatches retain their accepted model.
                    bound = updated
                elif same_backend and updated.get('model') == bound.get('model'):
                    for field in ('fallbacks', 'no_fallback'):
                        if field in updated:
                            bound[field] = updated[field]
        if dynamic:
            bound = channel_policy(bound)
        return bound, binding.get('source') or 'session', role
    for raw, source in choices:
        if raw is None:
            continue
        selected, role = resolve_spec(normalize_spec(raw), roles)
        if uses_target_role(role, roles, entry):
            selected['target_role_override'] = True
        if source in default_sources or role is not None:
            selected = channel_policy(selected)
        if available is not None and not selected.get('no_fallback') and not available(selected):
            policy = fallback_policy({**document, 'model_roles': roles}, selected)
            for candidate in policy['fallbacks']:
                if available(candidate):
                    return candidate, source + ':fallback', role
        return selected, source, role
    raise AssertionError('default model role must resolve')


def make_binding(spec, source, role=None, *, pinned=False):
    return {**spec, 'source': source, 'role': role, 'pinned': pinned}


def as_choice(spec, source, role=None):
    """Bridge to existing executor/provider contracts (not the durable schema)."""
    return {**{k: v for k, v in spec.items() if k != 'harness'},
            'backend': spec['harness'], 'source': source, 'role': role}


def choice_spec(choice):
    return {**{k: v for k, v in choice.items() if k in {*FIELDS, 'fallbacks', 'target_role_override'}},
            'harness': choice.get('harness') or choice['backend']}


def role_spec(config, role):
    """Read a role snapshot supplied by the Core or return the portable default."""
    roles = config.get('model_roles') or DEFAULT_ROLES
    return resolve_spec('role:' + (role if role in roles else 'default'), roles)[0]


def normalize_fallback_policy(document, roles):
    """Validate optional routing policy without inventing a fallback chain."""
    result = {'default_fallbacks': _fallback_specs(document.get('default_fallbacks', []), roles)}
    if 'fallback_rules' in document:
        rules = document['fallback_rules']
        if not isinstance(rules, list):
            raise ValueError('fallback_rules must be a list')
        result['fallback_rules'] = []
        for rule in rules:
            if not isinstance(rule, dict) or set(rule) - {'match', 'fallbacks', 'no_fallback'}:
                raise ValueError('invalid fallback rule')
            match = rule.get('match')
            if not isinstance(match, dict) or set(match) - {'harness', 'provider', 'model'}:
                raise ValueError('fallback rule match requires harness/provider/model patterns')
            if any(not isinstance(v, str) or not v for v in match.values()):
                raise ValueError('fallback rule patterns must be non-empty strings')
            if 'no_fallback' in rule and type(rule['no_fallback']) is not bool:
                raise ValueError('invalid fallback rule no_fallback')
            if not rule.get('no_fallback') and 'fallbacks' not in rule:
                raise ValueError('fallback rule requires fallbacks or no_fallback')
            normalized = dict(rule)
            if 'fallbacks' in rule:
                normalized['fallbacks'] = _fallback_specs(rule['fallbacks'], roles)
            result['fallback_rules'].append(normalized)
    return result


def _fallback_specs(values, roles):
    if not isinstance(values, list):
        raise ValueError('fallbacks must be a list')
    normalized = [normalize_spec(value) for value in values]
    for value in normalized:
        resolve_spec(value, roles)
    return normalized


def _isolated_provider(primary, config):
    from azimuthd.core.edge.ports.harness_registry import model_policy
    return model_policy()._isolated_provider(primary, config)


def _same_pool(candidate, primary, definition):
    from azimuthd.core.edge.ports.harness_registry import model_policy
    return model_policy()._same_pool(candidate, primary, definition)


def fallback_policy(config, primary):
    from azimuthd.core.edge.ports.harness_registry import model_policy
    return model_policy().fallback_policy(config, primary)


def pack_session(data):
    """Persist one policy binding; record a different actual native route only if needed."""
    cfg = dict(data['config'])
    binding = cfg.get('model_binding')
    if not binding:
        return data
    actual = {k: cfg[k] for k in FIELDS if k in cfg and cfg[k] is not None and k not in {'executable', 'no_fallback'}}
    preferred = {k: binding[k] for k in FIELDS if k not in {'executable', 'no_fallback'}
                 and binding.get(k) is not None and not (k == 'model' and binding[k] == 'default')}
    if data['harness'] != binding['harness'] or actual != preferred:
        cfg['native_model'] = actual
    else:
        cfg.pop('native_model', None)
    for key in (*FIELDS, 'preferred_harness', 'session_choice', 'channel_choice', 'inherited_model_choice', 'model_fallbacks'):
        if key != 'executable':
            cfg.pop(key, None)
    # Retain backend launch options (environment, login and binary), but do
    # not store a second copy of the active model under harnesses.<backend>.
    cfg['harnesses'] = {backend: {k: v for k, v in options.items() if k not in FIELDS or k == 'executable'}
                       if backend in (data['harness'], binding['harness']) else options
                       for backend, options in cfg.get('harnesses', {}).items()}
    return {**data, 'config': cfg}


def unpack_session(data):
    cfg = dict(data.get('config') or {})
    binding = cfg.get('model_binding')
    if not binding:
        return data
    actual = cfg.pop('native_model', None)
    if actual is None:
        actual = {k: binding[k] for k in FIELDS if binding.get(k) is not None and
                  not (k == 'model' and binding[k] == 'default')}
    actual.pop('no_fallback', None)
    route_fields = set(FIELDS) - {'executable'}
    for field in route_fields:
        cfg.pop(field, None)
    cfg.update(actual)
    harnesses = {k: dict(v) for k,v in cfg.get('harnesses', {}).items()}

    def restore(backend, projection):
        options = harnesses.setdefault(backend, {})
        for field in route_fields:
            options.pop(field, None)
        options.update(projection)

    if binding['harness'] != data['harness']:
        restore(binding['harness'], {k:binding[k] for k in FIELDS if binding.get(k) is not None
                                     and not (k == 'model' and binding[k] == 'default')})
    # The actual snapshot is authoritative even when both harnesses are the
    # same. In particular, being absent from it means no provider override.
    restore(data['harness'], actual)
    cfg['harnesses'] = harnesses
    cfg['preferred_harness'] = binding['harness']
    cfg.pop('no_fallback', None)
    if 'no_fallback' in binding:
        cfg['no_fallback'] = binding['no_fallback']
    cfg.pop('model_fallbacks', None)
    if 'fallbacks' in binding:
        cfg['model_fallbacks'] = binding['fallbacks']
    return {**data, 'config': cfg}
