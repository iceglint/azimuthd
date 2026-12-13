"""Declarative model specs and resolution independent of IM and persistence."""
from __future__ import annotations

import re
from fnmatch import fnmatchcase

ROLES = ('default', 'worker', 'fast', 'review')
# Older routes may retain a custom "distill" role. Generic role validation
# keeps those documents readable without scheduling any background inference.
TOKEN = re.compile(r'[A-Za-z0-9][A-Za-z0-9._:/-]*(?:\[1m\])?')
HARNESS = re.compile(r'[a-z][a-z0-9_]*')
FIELDS = ('model', 'effort', 'provider', 'executable', 'context_window', 'max_tokens', 'no_fallback')
DEFAULT_ROLES = {'default': {'harness': 'codex', 'model': 'default'},
                 **dict.fromkeys(('worker', 'review'), 'role:default')}


def normalize_spec(value, *, legacy=False, harness='codex', effort=None):
    if isinstance(value, str):
        if value.startswith('role:'):
            if not HARNESS.fullmatch(value[5:]):
                raise ValueError('invalid model role reference')
            return value
        if re.match(r'^(?:oc|opencode):', value, re.I):
            value = value.replace(':', '/', 1)
        backend, sep, model = value.partition('/')
        backend = 'opencode' if backend.lower() in ('oc', 'opencode') else backend
        if sep and (not legacy or backend in ('codex', 'agy', 'dsh', 'claude', 'mock', 'gemini_api', 'deepseek_http', 'opencode')):
            value = {'harness': backend, 'model': model}
        elif legacy:
            value = {'harness': harness, 'model': value, **({'effort': effort} if effort else {})}
    if not isinstance(value, dict):
        raise ValueError('model must be role:<name>, <harness>/<model>, or a model object')
    launch_fields = {'codex_home'} if value.get('harness') == 'codex' else set()
    if set(value) - {'harness', 'fallbacks', *FIELDS, *launch_fields}:
        raise ValueError('unknown model spec field')
    if isinstance(value.get('harness'), str) and value['harness'].lower() in ('oc', 'opencode'):
        value = {**value, 'harness': 'opencode'}
    if not isinstance(value.get('harness'), str) or not HARNESS.fullmatch(value['harness']):
        raise ValueError('invalid model harness')
    if not isinstance(value.get('model'), str) or not TOKEN.fullmatch(value['model']):
        raise ValueError('invalid model name')
    for key in ('effort', 'provider', 'executable', *launch_fields):
        if key in value and value[key] is not None and (not isinstance(value[key], str) or not value[key]):
            raise ValueError(f'invalid model {key}')
    for key in ('max_tokens', 'context_window'):
        if key in value and value[key] is not None and (type(value[key]) is not int or value[key] <= 0):
            raise ValueError(f'invalid model {key}')
    if 'no_fallback' in value and type(value['no_fallback']) is not bool:
        raise ValueError('invalid model no_fallback')
    result = dict(value)
    if result['harness'].lower() in ('oc', 'opencode'):
        result['harness'] = 'opencode'
        if '/' in result['model'] and not result.get('provider'):
            result['provider'], result['model'] = result['model'].split('/', 1)
    if 'fallbacks' in value:
        if not isinstance(value['fallbacks'], list):
            raise ValueError('model fallbacks must be a list')
        result['fallbacks'] = [normalize_spec(v) for v in value['fallbacks']]
    return result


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


def resolve_effective_model(document, platform, channel, *, binding=None, override=None, available=None):
    """Return (spec, source, role); never move a bound native backend implicitly."""
    roles = document.get('model_roles') or DEFAULT_ROLES
    defaults = document.get('defaults', {}).get(platform) or {}
    section = document.get('platforms', {}).get(platform) or document.get(platform, {})
    from .platform_registry import activate
    surface = activate(platform)
    key = surface.route_collection if surface else 'routes'
    entry = section.get(key, {}).get(str(channel), section.get('default_workspace')) or {}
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
                updated, _ = resolve_spec(roles[role], roles)
                if (updated['harness'], updated.get('provider')) == (bound['harness'], bound.get('provider')):
                    bound = updated
        if dynamic:
            bound = channel_policy(bound)
        return bound, binding.get('source') or 'session', role
    for raw, source in choices:
        if raw is None:
            continue
        selected, role = resolve_spec(normalize_spec(raw), roles)
        if source in default_sources:
            selected = channel_policy(selected)
        if available is not None and not selected.get('no_fallback') and not available(selected):
            for candidate in selected.get('fallbacks', []):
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
    return {**{k: v for k, v in choice.items() if k in {*FIELDS, 'fallbacks'}},
            'harness': choice.get('harness') or choice['backend']}


def role_spec(config, role):
    """Read a role snapshot supplied by the Core or return the portable default."""
    roles = config.get('model_roles') or DEFAULT_ROLES
    return resolve_spec('role:' + (role if role in roles else 'default'), roles)[0]


def normalize_fallback_policy(document, roles):
    """Validate optional routing policy without inventing a fallback chain."""
    result = {}
    if 'default_fallbacks' in document:
        result['default_fallbacks'] = _fallback_specs(document['default_fallbacks'], roles)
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
    from cortex_harness.custom_provider import definition
    provider = definition(primary.get('provider'), config) if primary['harness'] in {'codex', 'dsh'} else None
    return provider if provider and provider.get('isolate_fallback') is True else None


def _same_pool(candidate, primary, definition):
    from cortex_harness.custom_provider import wire_apis
    wire = {'codex': 'responses', 'dsh': 'openai-completions'}.get(candidate['harness'])
    return candidate.get('provider') == primary.get('provider') and wire in wire_apis(definition)


def fallback_policy(config, primary):
    """Resolve exactly one policy branch for execution and read-only inspection."""
    from cortex_harness.custom_provider import isolated_fallback, upstream_model_id
    roles = config.get('model_roles') or DEFAULT_ROLES
    local = dict(primary)
    if 'model_fallbacks' in config and local.get('fallbacks') != []:
        local['fallbacks'] = config['model_fallbacks']
    if (config.get('no_fallback') or local.get('no_fallback')
            or local.get('fallbacks') == [] or config.get('fallback_harnesses') == []):
        return {'source': 'no_fallback', 'fallbacks': [], 'isolated': False}
    backend, provider = primary['harness'], primary.get('provider')
    entry = _isolated_provider(primary, config)
    isolated = entry is not None
    pool = None if 'fallbacks' in local else isolated_fallback(entry, backend, primary.get('model'), provider)
    if 'fallbacks' in local:
        source, values = 'local fallbacks', local['fallbacks']
    elif isolated:
        source = 'isolated pool'
        values = []
        for target, model in pool:
            upstream = upstream_model_id(model, provider)
            capacity = (entry.get('model_capacities') or {}).get(upstream, {})
            spec = dict(harness=target, provider=provider, model=model, **capacity)
            if backend == target == 'codex':
                defaults = entry.get('codex_models') or {}
                effort = primary.get('effort') or defaults.get(upstream_model_id(primary.get('model'), provider)) or defaults.get(upstream)
                if effort:
                    spec['effort'] = effort
            values.append(spec)
    elif 'fallback_harnesses' in config:
        source, values = 'legacy fallback_harnesses', []
        for target in config['fallback_harnesses']:
            target = 'opencode' if target == 'oc' else target
            route = config.get('harnesses', {}).get(target, {})
            model = route.get('model') or 'default'
            if target == 'agy' and model == 'default':
                from cortex_harness.availability import default_agy_model
                model = default_agy_model(config) or 'default'
            values.append({'harness': target,
                           **{k: v for k, v in route.items() if k in FIELDS},
                           'model': model})
    else:
        source, values = 'none (stop on error)', []
        for index, rule in enumerate(config.get('fallback_rules', [])):
            if all(fnmatchcase(str(primary.get(key) or ''), pattern) for key, pattern in rule['match'].items()):
                source, values = f'fallback_rules[{index}]', [] if rule.get('no_fallback') else rule['fallbacks']
                break
        else:
            if 'default_fallbacks' in config:
                source, values = 'default_fallbacks', config['default_fallbacks']

    def identity(spec):
        key = (spec['harness'], spec.get('provider'), upstream_model_id(spec.get('model'), spec.get('provider')))
        if spec['harness'] == 'codex':
            base = primary if primary['harness'] == 'codex' else {}
            key += tuple(spec.get(field) or base.get(field) for field in ('executable', 'codex_home'))
        return key

    seen, fallbacks = {identity(primary)}, []
    for value in values:
        candidate, _ = resolve_spec(normalize_spec(value), roles)
        if isolated and not _same_pool(candidate, primary, entry):
            raise ValueError('local fallback crosses isolated provider pool')
        key = identity(candidate)
        if key not in seen:
            seen.add(key)
            fallbacks.append({k: v for k, v in candidate.items() if k != 'fallbacks'})
    return {'source': source, 'fallbacks': fallbacks, 'isolated': isolated}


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
