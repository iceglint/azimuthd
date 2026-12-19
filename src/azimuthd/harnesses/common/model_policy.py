"""Shared model catalogs, alias matching and model-choice inheritance."""
from __future__ import annotations
from azimuthd.harnesses.common.execution import execution_scope, explicit_credential_isolation, scoped_credentials
from azimuthd.core.edge.ports import paths
import asyncio
from collections import OrderedDict
from copy import deepcopy
from dataclasses import replace
from fnmatch import fnmatchcase
import inspect
import json
import re
from time import monotonic
from azimuthd.core.edge.ports.contracts import ControlResult, CortexError, Target
from azimuthd.harnesses.common.availability import default_agy_model
from azimuthd.harnesses.codex.app_server import AsyncJsonlAppServer
from azimuthd.core.edge.ports.harness_registry import native_key
from azimuthd.core.runtime.turns.environment import load_env_value
from azimuthd.harnesses.common.common import environment
from azimuthd.harnesses.claude.claude_config import claude_config
from azimuthd.harnesses.dsh.dsh_provider import DEFAULT_DSH_PROVIDER, configured_base_url, configured_key_file
from azimuthd.harnesses.common.custom_provider import base_url as custom_base_url, codex_catalog_routes, definition, upstream_model_id
from azimuthd.harnesses.dsh.dsh_provider import providers
from azimuthd.harnesses.agy.gemini_api import PROVIDER as GEMINI_API, SUFFIX as GEMINI_API_SUFFIX
MODEL_NAME=re.compile(r'[A-Za-z0-9][A-Za-z0-9._:/-]*')
CLAUDE_MODEL_NAME = re.compile(MODEL_NAME.pattern + r'(?:\[1m\])?')


from azimuthd.core.policy.models.model_roles import DEFAULT_ROLES, FIELDS, normalize_spec, resolve_spec, as_choice, choice_spec, make_binding, resolve_effective_model, role_spec, roles_for_target


def legacy_binding(session):
    cfg = session.config
    preset = cfg.get('session_choice')
    if cfg.get('model_binding') and not preset:
        return cfg['model_binding']
    backend = cfg.get('preferred_harness') or session.harness
    choice = None
    if isinstance(preset, dict) and preset.get('backend') and preset.get('model'):
        choice = preset
    else:
        route = dict((cfg.get('harnesses') or {}).get(backend) or {})
        if backend == session.harness:
            route.update({k: cfg[k] for k in ('model', 'effort', 'provider', 'context_window', 'max_tokens')
                          if cfg.get(k) is not None})
        choice = {**route, 'backend': backend}
    return make_binding(choice_spec({**choice, 'model': choice.get('model') or 'default'}),
                        'explicit' if preset else 'session:legacy', pinned=bool(preset))


def baseline(base):
    binding = legacy_binding(base)
    return as_choice(choice_spec(binding), binding.get('source', 'session'), binding.get('role'))


def _routes(store):
    table = getattr(store, 'event_route_table', None)
    return table if callable(getattr(table, 'model', None)) else None


def default_choice(store, base, target):
    table = _routes(store)
    if table:
        data = table.data
        choice = table.model(target.platform, target.channel)
        if data['schema_version'] == 3 or choice[1] != 'model_roles:default':
            return as_choice(*choice)
    # An old durable row can still carry the accepted inherited choice.
    # It is read-only compatibility, never projected onto a new session.
    inherited = base.config.get('inherited_model_choice')
    if isinstance(inherited, dict) and inherited.get('backend') and inherited.get('model'):
        return {**inherited, 'source': 'session:legacy'}
    return baseline(base)


def resolve_source_model_choice(store, base):
    """A live conversation takes its binding; a provisioning template takes the route."""
    if base.config.get('channel_template') or (not base.target.thread and not base.config.get('model_binding') and not base.config.get('session_choice')):
        if _routes(store) is not None or base.config.get('channel_template'):
            return default_choice(store, base, base.target)
        if base.harness != base.config.get('preferred_harness', base.harness):
            return {'backend':base.harness, **{k:base.config[k] for k in ('model','effort','provider') if base.config.get(k)}}
        return baseline(base)
    return dialogue_choice(store, base)


def bind_choice(session, route, *, pinned=False):
    cfg = deepcopy(session.config)
    cfg['model_binding'] = make_binding(choice_spec(route), route.get('source') or
                                        ('explicit' if pinned else 'session'), route.get('role'), pinned=pinned)
    for key in ('session_choice', 'channel_choice', 'inherited_model_choice', 'model_switch_after_turn'):
        cfg.pop(key, None)
    _apply_fallback_policy(cfg, route)
    return replace(session, config=cfg)


def _apply_fallback_policy(config, route):
    for field, key in (('fallbacks', 'model_fallbacks'), ('no_fallback', 'no_fallback')):
        config.pop(key, None)
        if field in route:
            config[key] = route[field]


def apply_choice(session, route, *, bind=False):
    cfg = deepcopy((bind_choice(session, route, pinned=True) if bind else session).config)
    backend = route['backend']
    route_fields = ('model', 'effort', 'provider', 'context_window', 'max_tokens')
    for field in route_fields:
        cfg.pop(field, None)
    previous_backend_cfg = (cfg.get('harnesses') or {}).get(session.harness, {})
    if backend != session.harness:
        for field in ('environment', 'agy_home'):
            if field in previous_backend_cfg:
                cfg.pop(field, None)
    backend_cfg = cfg.setdefault('harnesses', {}).setdefault(backend, {})
    for field in route_fields:
        backend_cfg.pop(field, None)
    for field, value in backend_cfg.items():
        cfg[field] = value
    for field, value in route.items():
        if field in ('backend', 'display_name', 'source', 'role', 'pinned', 'fallbacks', 'no_fallback', 'target_role_override'):
            continue
        if field == 'model' and value == 'default':
            continue
        if field == 'executable':
            cfg[backend + '_executable'] = value
        else:
            cfg[field] = value
        backend_cfg[field] = value
    cfg['preferred_harness'] = backend
    _apply_fallback_policy(cfg, route)
    from azimuthd.harnesses.common.availability import reconcile_fallback_harnesses
    reconcile_fallback_harnesses(cfg, harness=backend, backend=backend, model=route.get('model'),
                                 explicit_disable=False)
    from azimuthd.harnesses.common.execution import backend_config
    cfg = backend_config(session.config, cfg)
    native = session.native_session_id
    old_key = native_key(session.harness, session.config)
    if backend != session.harness or cfg.get('provider') != session.config.get('provider'):
        cfg.pop('agy_account_id', None)
    new_key = native_key(backend, cfg)
    if new_key != old_key:
        if native:
            cfg['native_sessions'] = {**cfg.get('native_sessions', {}), old_key: native}
        native = cfg.get('native_sessions', {}).get(new_key)
    return replace(session, harness=backend, native_session_id=native, config=cfg)


def dialogue_choice(store, session, *, refresh_role=False):
    binding = legacy_binding(session)
    table = _routes(store)
    if table:
        spec, _, role = table.model(session.target.platform, session.target.channel, binding=binding,
                                    refresh_role=refresh_role)
        return as_choice(spec, 'session', role)
    return baseline(session)


def refresh_model(store, session, *, new=False, override=None, reset=False):
    table = _routes(store)
    if table:
        config = dict(session.config)
        for key in ('model_roles', 'default_fallbacks', 'fallback_rules'):
            config.pop(key, None)
            if key in table.data:
                config[key] = table.data[key]
        config['model_roles'] = roles_for_target(table.data, session.target.platform, session.target.channel)
        session = replace(session, config=config)
    active = store.active_turn(session.session_id)
    choice = override or (default_choice(store, session, session.target) if new or reset else
                          dialogue_choice(store, session, refresh_role=not active))
    pinned = bool(override) or (not new and not reset and legacy_binding(session).get('pinned', False))
    if not new and not reset and not override:
        choice = {**choice, 'source': legacy_binding(session)['source']}
    changed = bind_choice(session, choice, pinned=pinned)
    if active:
        # QQ refreshes the binding before admitting every follow-up. Keep the
        # switch barrier until the specific old-model turn has finished.
        if session.config.get('model_switch_after_turn') == active['turn_id']:
            changed.config['model_switch_after_turn'] = active['turn_id']
        return changed
    if not (new or reset or override):
        old = legacy_binding(session)
        native_choice = {k: v for k, v in choice_spec(choice).items() if k not in ('fallbacks', 'no_fallback')}
        native_old = {k: v for k, v in choice_spec(old).items() if k not in ('fallbacks', 'no_fallback')}
        if native_choice == native_old and not session.config.get('session_choice'):
            # A presentation refresh never rewrites the actual native route
            # adopted by a completed fallback.
            return changed
    return apply_choice(changed, choice)


def retired_choice_replacement(session):
    choice = baseline(session)
    name = choice.get('provider')
    if choice.get('backend') != 'dsh':
        return None
    entry = definition(name, session.config) or {}
    model = (entry.get('retired_models') or {}).get(upstream_model_id(choice.get('model'), name))
    if not model:
        return None
    capacity = (entry.get('model_capacities') or {}).get(model) or {}
    return {**choice, 'model': model, 'context_window': capacity.get('context_window'),
            'max_tokens': capacity.get('max_tokens')}


def repair_retired_choice(store, session):
    """Migrate on execution, atomically with respect to newer model controls."""
    with store.tx():
        live = store.session(session.session_id)
        replacement = retired_choice_replacement(live)
        if not replacement:
            return live
        updated = apply_choice(live, replacement, bind=True)
        from azimuthd.core.custody.inbox.surface_ledger import default_input_mode
        mode = default_input_mode(store, session.session_id)
        store.put_session(updated, default_mode=mode)
        return updated


def _codex_role_effort(session, store):
    table = _routes(store)
    role = role_spec(table.data if table is not None else session.config, 'default')
    return role.get('effort') if role['harness'] == 'codex' else None


_CATALOG_TTL = 15
_CATALOG_FAILURE_TTL = 5


class _CatalogCache:
    def __init__(self):
        self.ready = OrderedDict()
        self.active = {}
        # Different profiles may legitimately have different catalogs, but
        # must not all start CLI processes (or network probes) at once.
        self.slots = asyncio.Semaphore(2)

    async def read(self, key, probe):
        saved = self.ready.pop(key, None)
        if saved and saved[0] > monotonic():
            self.ready[key] = saved
            return deepcopy(saved[1])
        task = self.active.get(key)
        if task is None:
            async def refresh():
                try:
                    async with self.slots:
                        result = await probe()
                    ttl = (_CATALOG_FAILURE_TTL if any('unavailable:' in n for n in result[1])
                           else _CATALOG_TTL)
                    self.ready[key] = (monotonic() + ttl, result)
                    if len(self.ready) > 128:
                        self.ready.popitem(last=False)
                    return result
                finally:
                    self.active.pop(key, None)

            task = self.active[key] = asyncio.create_task(refresh())
            # A disconnected caller does not cancel a probe shared by others.
            task.add_done_callback(lambda done: None if done.cancelled() else done.exception())
        return deepcopy(await asyncio.shield(task))


def _catalog_cache():
    loop = asyncio.get_running_loop()
    cache = getattr(loop, '_cortex_model_catalog', None)
    if cache is None:
        cache = loop._cortex_model_catalog = _CatalogCache()
    return cache


async def _codex_catalog(executable, workspace, env):
    choices, notes = {}, []
    server = AsyncJsonlAppServer([executable, 'app-server'], cwd=workspace, env=env)
    try:
        await server.start()
        await server.initialize()
        cursor = None
        while True:
            response = await server.request('model/list', {'cursor': cursor, 'limit': 100}, timeout=30)
            for value in response.get('data', []):
                model = value.get('model') or value.get('id')
                if not isinstance(model, str) or MODEL_NAME.fullmatch(model) is None:
                    continue
                route = {'backend': 'codex', 'model': model}
                supported = [r.get('reasoningEffort') if isinstance(r, dict) else r
                             for r in value.get('supportedReasoningEfforts', [])]
                route['_supported_efforts'] = supported
                effort = value.get('defaultReasoningEffort')
                if effort:
                    route['effort'] = effort
                choices[model] = route
            cursor = response.get('nextCursor')
            if not cursor:
                break
    except Exception as exc:
        notes.append('Codex catalog unavailable: ' + type(exc).__name__)
    finally:
        await server.close()
    return choices, notes


async def _agy_catalog(executable, env):
    choices, notes = {}, []
    try:
        process = await asyncio.create_subprocess_exec(executable, 'models', stdout=asyncio.subprocess.PIPE,
                                                       stderr=asyncio.subprocess.PIPE, stdin=asyncio.subprocess.DEVNULL, env=env)
        try:
            stdout, _ = await asyncio.wait_for(process.communicate(), 30)
        except BaseException:
            try:
                process.kill()
            except ProcessLookupError:
                pass
            await process.wait()
            raise
        if process.returncode:
            raise RuntimeError('AGY model directory failed')
        count = 0
        for line in stdout.decode().splitlines():
            model, separator, _ = line.partition('\t')
            if separator and MODEL_NAME.fullmatch(model):
                choices[model] = {'backend': 'agy', 'model': model, 'executable': executable}
                count += 1
        if not count:
            raise ValueError('empty AGY model directory')
    except Exception as exc:
        notes.append('AGY catalog unavailable: ' + type(exc).__name__)
    return choices, notes


async def _catalog_probe(label, probe):
    try:
        return await probe()
    except Exception as exc:
        return {}, [label + ' catalog unavailable: ' + type(exc).__name__]


async def catalogs(session, *, store=None, include_efforts=False, harness=None):
    """Merge live directories in their existing precedence order."""
    cfg = session.config
    cache = _catalog_cache()
    choices, notes = {}, []
    # Session config for adapters that read provider/profile options; the native
    # CLIs below can share across sessions with the same actual launch inputs.
    profile = (session.workspace, session.harness, json.dumps(cfg, sort_keys=True))
    if harness not in ('claude', 'opencode'):
        env = environment(session)
        env_key = tuple(sorted(env.items()))
    if harness in (None, 'native', 'codex', 'dsh'):
        executable = cfg.get('codex_executable') or paths.resolve_codex_executable()
        native, warnings = await cache.read(('codex', executable, session.workspace, env_key),
                                           lambda: _codex_catalog(executable, session.workspace, env))
        explicit = (cfg.get('harnesses') or {}).get('codex', {}).get('effort')
        if not explicit and session.harness == 'codex':
            explicit = cfg.get('effort')
        inherited = _codex_role_effort(session, store) if not explicit else None
        for route in native.values():
            supported = route['_supported_efforts']
            effort = explicit if not supported or explicit in supported else None
            if not effort and inherited in supported:
                effort = inherited
            if effort:
                route['effort'] = effort
            if not include_efforts:
                route.pop('_supported_efforts')
        choices.update(native)
        notes.extend(warnings)
    if harness in (None, 'native', 'agy', 'dsh'):
        executable = cfg.get('agy_executable') or paths.resolve_agy_executable()
        native, warnings = await cache.read(('agy', executable, env_key), lambda: _agy_catalog(executable, env))
        choices.update(native)
        notes.extend(warnings)
        if not restricted_model_scope(session):
            from azimuthd.harnesses.agy.gemini_api import catalog as gemini_catalog

            async def gemini():
                return await asyncio.to_thread(gemini_catalog, cfg), []

            live, warnings = await cache.read(('gemini', profile),
                                              lambda: _catalog_probe('Gemini API', gemini))
            choices.update(live)
            notes.extend(warnings)
    if harness in (None, 'native', 'codex', 'dsh'):
        try:
            choices.update(codex_catalog_routes(cfg, env, load_env_value_fn=load_env_value,
                                                effort=explicit or inherited))
        except Exception as exc:
            notes.append('Custom Codex catalog unavailable: ' + type(exc).__name__)
    if harness in (None, 'native', 'dsh'):
        # DSH qualification depends on which IDs are already occupied, not on
        # per-request effort annotations on those IDs.
        reserved = {key: route.get('provider') for key, route in choices.items()}

        async def dsh():
            return await asyncio.to_thread(_fetch_dsh_models, session, choices)

        live, warnings = await cache.read(('dsh', profile, tuple(reserved.items())),
                                          lambda: _catalog_probe('DSH live', dsh))
        choices.update(live)
        notes.extend(warnings)
        for model in DSH_MODELS:
            choices.setdefault(model, {'backend': 'dsh', 'model': model, 'catalog_static_fallback': True})
    claude = (claude_config(cfg) if session.harness == 'claude'
              else cfg.get('harnesses', {}).get('claude'))
    model = (claude.get('model') or 'default') if isinstance(claude, dict) else None
    if harness in (None, 'native', 'claude') and isinstance(model, str) and CLAUDE_MODEL_NAME.fullmatch(model):
        # A compatible endpoint can share a model name with another harness.
        choices['claude/' + model] = {'backend': 'claude', 'model': model}
    if harness in (None, 'opencode') and not restricted_model_scope(session) and (
            'opencode' in (cfg.get('harnesses') or {}) or cfg.get('opencode_profile_dir') or session.harness == 'opencode'):
        from azimuthd.harnesses.opencode.opencode import catalog as opencode_catalog
        async def opencode():
            return await opencode_catalog(session), []

        live, warnings = await cache.read(('opencode', profile),
                                          lambda: _catalog_probe('OpenCode', opencode))
        choices.update(live)
        notes.extend(warnings)
    return choices, notes



def restricted_model_scope(session):
    return scoped_credentials(session.config)


async def read_catalog(session, injected, *, store=None, include_efforts=False, harness=None):
    if injected is not None:
        result = injected(session)
    else:
        options = {}
        if include_efforts:
            options['include_efforts'] = True
        if harness is not None:
            options['harness'] = harness
        result = catalogs(session, store=store, **options)
    choices, notes = await result if inspect.isawaitable(result) else result
    if restricted_model_scope(session):
        choices = {name: route for name, route in choices.items() if not isinstance(route, dict)
                   or (route.get('backend') != 'opencode' and route.get('provider') != GEMINI_API)}
    return choices, notes



def channel_base(store, session, target):
    # Logical ancestry is authoritative when several sessions share an IM target.
    seen=set()
    while session.config.get('parent_session_id'):
        if session.session_id in seen:
            raise CortexError('session_parent_cycle',category='routing')
        seen.add(session.session_id)
        session=store.session(session.config['parent_session_id'])
    if session.target == Target(target.platform,target.channel) and not session.config.get('ephemeral'):
        return session
    roots = store.sessions_at(Target(target.platform, target.channel), durable=True)
    if len(roots) > 1:
        raise CortexError('session_route_not_unique', target.channel, category='routing')
    return roots[0] if roots else session






# Preserve established aliases even when a catalog is only partly read.
# Match the shorthand to the live catalog, not to a preinstalled model ID.
_SHORT_ALIAS_SHAPES = {
    '4': re.compile(r'gemini-(?:4)-hydrogen-medium'),
    '3.8f': re.compile(r'gemini-\d+(?:\.\d+)*-neon-medium'),
}
from azimuthd.core.edge.ports.harness_registry import names as harness_names

SUPPORTED_HARNESSES = harness_names()
from azimuthd.harnesses.dsh.dsh_provider import DEFAULT_DSH_MODEL
DSH_MODELS = (DEFAULT_DSH_MODEL, 'deepseek-chat', 'deepseek-reasoner')


def dsh_catalog():
    return {model: {'backend': 'dsh', 'model': model} for model in DSH_MODELS}


def _positive_int(value):
    return value if isinstance(value, int) and not isinstance(value, bool) and value > 0 else None


def _catalog_item_allowed(spec, item):
    if spec.name == DEFAULT_DSH_PROVIDER:
        return True
    if spec.custom is not None:
        model = item.get('id')
        return (isinstance(model, str) and model not in spec.custom.get('excluded_models', ())
                and not model.startswith(tuple(spec.custom.get('excluded_model_prefixes', ()))))
    if item.get('status') not in (None, 'Published'):
        return False
    task_types = item.get('task_type')
    if task_types and not any(str(value).lower() in {'text_generation', 'textgeneration'}
                             for value in task_types):
        return False
    features = item.get('features') if isinstance(item.get('features'), dict) else {}
    tools = features.get('tools') if isinstance(features.get('tools'), dict) else {}
    return tools.get('function_calling') is True


def _build_dsh_route(spec, item):
    model = item.get('id')
    if not isinstance(model, str) or not MODEL_NAME.fullmatch(model):
        return None
    route = {'backend': 'dsh', 'model': model}
    if spec.name != DEFAULT_DSH_PROVIDER:
        route['provider'] = spec.name
    disp = item.get('name')
    if isinstance(disp, str) and disp.strip() and disp.strip().lower() != model.lower():
        route['display_name'] = disp.strip()
    limits = item.get('token_limits') if isinstance(item.get('token_limits'), dict) else {}
    context_window = _positive_int(limits.get('context_window'))
    max_tokens = _positive_int(limits.get('max_output_token_length'))
    known = ((spec.custom or {}).get('model_capacities') or {}).get(model) or {}
    context_window = context_window or _positive_int(known.get('context_window'))
    max_tokens = max_tokens or _positive_int(known.get('max_tokens'))
    if context_window:
        route['context_window'] = context_window
    if max_tokens:
        route['max_tokens'] = max_tokens
    return route


def fetch_provider_model_items(cfg, env, spec, *, timeout=10):
    import urllib.request
    key_file = configured_key_file(spec, cfg) or spec.default_key_file
    api_key = env.get(spec.api_key_env)
    if not api_key:
        api_key = load_env_value(key_file, spec.api_key_env)
    if not api_key:
        raise RuntimeError(f'missing {spec.api_key_env}')
    file_url = load_env_value(key_file, spec.base_url_env) if spec.base_url_env else None
    explicit = configured_base_url(spec, cfg)
    if spec.custom is not None:
        url = env.get(spec.base_url_env) or spec.default_base_url or file_url
        base_url = custom_base_url(url or '')
    else:
        base_url = (env.get(spec.base_url_env) or explicit or file_url or spec.default_base_url).rstrip('/')
    opener = (urllib.request.build_opener(urllib.request.ProxyHandler({}))
              if (spec.custom or {}).get('direct_no_proxy') else urllib.request.build_opener())
    req = urllib.request.Request(f'{base_url}/models', headers={
        'Authorization': f'Bearer {api_key}',
        'Accept': 'application/json',
        'User-Agent': 'cortex-model-catalog/1.0',
    })
    with opener.open(req, timeout=timeout) as resp:
        payload = json.loads(resp.read().decode('utf-8'))
    items = payload.get('data')
    if not isinstance(items, list):
        raise ValueError('invalid model directory')
    return items


def _provider_models(session, spec):
    items = fetch_provider_model_items(session.config, environment(session), spec)
    discovered = {}
    for item in items:
        if not isinstance(item, dict) or not _catalog_item_allowed(spec, item):
            continue
        route = _build_dsh_route(spec, item)
        if route is not None:
            discovered[route['model']] = route
    if not discovered:
        raise ValueError('empty DSH model directory')
    return discovered


def _fetch_dsh_models(session, existing_choices=None):
    discovered, notes = {}, []
    reserved = dict(existing_choices or {})
    for spec in providers(session.config):
        try:
            models = _provider_models(session, spec)
        except Exception as exc:
            notes.append(f'DSH {spec.display_name} catalog unavailable: {type(exc).__name__}')
            continue
        for model, route in models.items():
            occupied = {key.lower() for key in (*reserved, *discovered)}
            prefixes = tuple((spec.custom or {}).get('qualified_model_prefixes', ()))
            if spec.custom is not None and (model.lower() in occupied or model.lower().startswith(prefixes)):
                qualified = f'{spec.name}/{model}'
                if qualified.lower() not in occupied:
                    discovered[qualified] = {**route, 'model': qualified}
                continue
            if model in discovered or model in reserved:
                kept = (discovered.get(model) or reserved.get(model) or {}).get('provider', DEFAULT_DSH_PROVIDER)
                notes.append(f'DSH model {model} appears under multiple providers; kept {kept}')
                continue
            discovered[model] = route
    if not discovered:
        raise RuntimeError('no DSH provider catalog available')
    return discovered, notes


def _match_dsh_model(token):
    matches = model_matches(token, dsh_catalog())
    return matches[0] if len(matches) == 1 else None


def route_backend_label(route):
    """Render the backend plus a non-default provider, if any."""
    backend = str(route.get('backend') or '')
    provider_name = route.get('provider')
    if provider_name and provider_name != DEFAULT_DSH_PROVIDER:
        return f'{backend}/{provider_name}'
    return backend


def is_direct_dsh_choice(value):
    if isinstance(value, dict):
        return (value.get('backend') == 'dsh'
                and value.get('provider') in (None, DEFAULT_DSH_PROVIDER)
                and isinstance(value.get('model'), str)
                and _match_dsh_model(value['model']) is not None)
    if not isinstance(value, str) or not value.strip():
        return False
    req_harness, req_model = None, value.strip()
    for sep in ('/', ':'):
        prefix, found, rest = req_model.partition(sep)
        if found and prefix.lower() in SUPPORTED_HARNESSES and rest.strip():
            req_harness, req_model = prefix.lower(), rest.strip()
            break
    if req_harness not in (None, 'dsh'):
        return False
    if req_harness is None and req_model.lower() == 'dsh':
        return True
    return _match_dsh_model(req_model) is not None


def is_direct_claude_choice(value):
    if isinstance(value, dict):
        return value.get('backend') == 'claude'
    if not isinstance(value, str):
        return False
    value = value.strip().lower()
    return value == 'claude' or value.startswith(('claude/', 'claude:'))


def catalog_control(value):
    credential_bound = gemini_api_token(value) is not None
    return credential_bound, credential_bound or bool(re.match(r'^(?:oc|opencode)(?:[/:]|$)', value, re.I))


def local_control_catalog():
    return dsh_catalog()


def direct_control_choice(value, requested_model):
    if is_direct_dsh_choice(value):
        canonical = _match_dsh_model(requested_model)
        choice = {'backend': 'dsh', 'model': canonical}
        return choice, {**dsh_catalog(), canonical: choice}
    return None


def explicit_alias_control(value):
    return is_direct_claude_choice(value)


def default_harness_choice(store, session, target, harness):
    harness = 'opencode' if harness.lower() == 'oc' else harness.lower()
    if harness not in SUPPORTED_HARNESSES:
        raise ValueError('invalid_harness')
    current = default_choice(store, session, target or session.target)
    if current.get('backend') == harness and current.get('model'):
        route = dict(current)
        if harness == 'agy':
            route.setdefault('executable', session.config.get('agy_executable', paths.resolve_agy_executable()))
        return route
    cfg = session.config
    route = {k: v for k, v in dict(cfg.get('harnesses', {}).get(harness, {})).items()
             if k in ('model', 'effort', 'executable', 'provider', 'context_window', 'max_tokens')}
    if harness == session.harness:
        for field in ('model', 'effort'):
            if cfg.get(field) is not None:
                route.setdefault(field, cfg[field])
    table = _routes(store)
    if table:
        for role in ('default', 'worker', 'fast', 'review'):
            option = role_spec(table.data, role)
            if option['harness'] == harness:
                for key in ('model', 'effort', 'provider', 'executable'):
                    if option.get(key) is not None:
                        route.setdefault(key, option[key])
                break
    if harness == 'agy':
        route.setdefault('model', default_agy_model(cfg) or 'default')
        route.setdefault('executable', cfg.get('agy_executable', paths.resolve_agy_executable()))
    elif harness == 'dsh':
        route.setdefault('model', 'deepseek-flash')
    elif harness == 'codex':
        route.setdefault('model', (cfg.get('model') if session.harness == 'codex' else None) or 'default')
    elif harness == 'claude':
        route.setdefault('model', 'default')  # Claude CLI resolves its native default.
    if harness == 'opencode' and not route.get('model'):
        raise ValueError('model_unavailable')
    route.setdefault('model', 'default')
    route['backend'] = harness
    return route


def _configured_choices(store, session, target):
    cfg = session.config
    executable = cfg.get('agy_executable', paths.resolve_agy_executable())
    known = {}
    for dsh_model in DSH_MODELS:
        known[dsh_model] = {'backend': 'dsh', 'model': dsh_model}
    for b_name, b_cfg in (cfg.get('harnesses') or {}).items():
        if b_name in SUPPORTED_HARNESSES and b_name != 'opencode' and isinstance(b_cfg, dict) and isinstance(b_cfg.get('model'), str):
            entry = {k: v for k, v in b_cfg.items()
                     if k in ('model', 'effort', 'executable', 'provider', 'context_window', 'max_tokens')}
            entry['backend'] = b_name
            if b_name == 'agy':
                entry.setdefault('executable', executable)
            known[b_cfg['model']] = entry
    try:
        current = default_choice(store, session, target or session.target)
    except Exception:
        current = None
    if isinstance(current, dict) and current.get('backend') in SUPPORTED_HARNESSES and current.get('backend') != 'opencode' and isinstance(current.get('model'), str):
        entry = dict(current)
        if entry['backend'] == 'agy':
            entry.setdefault('executable', executable)
        known[entry['model']] = entry
    return known


class _SpawnCatalog:
    """One coherent directory snapshot for matching and effort validation."""
    def __init__(self, store, session, injected):
        self.store, self.session, self.injected = store, session, injected
        self.snapshots = {}

    async def read(self, harness):
        if self.injected is not None:
            harness = None  # injected directories already supply all harnesses
        elif harness != 'opencode' and 'native' in self.snapshots:
            harness = 'native'
        if harness not in self.snapshots:
            self.snapshots[harness] = await read_catalog(
                self.session, self.injected, store=self.store, include_efforts=True, harness=harness)
        return self.snapshots[harness]


async def resolve_spawn_choice(store, session, *, target=None, model=None, harness=None, effort=None,
                               catalog=None, implicit_choice=None):
    reader = _SpawnCatalog(store, session, catalog)
    choice = await _resolve_spawn_choice(store, session, target=target, model=model, harness=harness,
                                         effort=effort, reader=reader)
    if choice is None and implicit_choice is not None:
        choice = implicit_choice()
    if effort is None:
        return choice
    if choice is None:
        choice = default_choice(store, session, target or session.target)
    return await _apply_spawn_effort(session, choice, effort, model=model, reader=reader)


def normalize_effort(effort):
    if not isinstance(effort, str) or not re.fullmatch(r'[a-z][a-z0-9_-]*', effort.strip().lower()):
        raise ValueError('invalid_effort')
    return effort.strip().lower()


async def apply_spawn_effort(store, session, choice, effort, *, model=None, catalog=None):
    return await _apply_spawn_effort(session, choice, effort, model=model,
                                     reader=_SpawnCatalog(store, session, catalog))


async def _apply_spawn_effort(session, choice, effort, *, model=None, reader):
    """Validate an explicit override against the selected backend before admission."""
    from azimuthd.harnesses.common import capabilities
    effort = normalize_effort(effort)
    choice = dict(choice)
    backend, provider = choice.get('backend'), choice.get('provider')
    if model and not model.startswith('role:'):
        selector = re.sub(r'^(?:' + '|'.join(SUPPORTED_HARNESSES) + r')[/:]', '', model, flags=re.I)
        matches, embedded = model_effort_matches(selector, {choice['model']: choice})
        if matches and embedded and embedded != effort:
            raise ValueError('conflicting_effort')
    choices = {}
    if backend in ('agy', 'opencode') or (backend == 'codex' and not provider):
        choices, _ = await reader.read(backend)
    if model and gemini_api_token(model) is not None:
        _, embedded = _gemini_api_matches(gemini_api_token(model)[1], choices)
        if embedded and embedded != effort:
            raise ValueError('conflicting_effort')
    if model and backend == 'opencode' and not model.startswith('role:'):
        match = re.match(r'^(?:oc|opencode)[/:](.*)$', model, re.I)
        _, embedded = _opencode_matches(match[1] if match else model, choices)
        if embedded and embedded != effort:
            raise ValueError('conflicting_effort')
    if backend == 'codex':
        supported = capabilities.codex({}, 'private')['efforts']
        if provider:
            entry = definition(provider, session.config) or {}
            upstream = upstream_model_id(choice.get('model'), provider)
            configured = ((entry.get('model_capacities') or {}).get(upstream) or {}).get('reasoning_efforts')
            if configured is not None:
                supported = configured
        else:
            entry = next((route for route in choices.values() if route.get('backend') == 'codex'
                          and not route.get('provider') and route.get('model') == choice.get('model')), {})
            if entry.get('_supported_efforts') is not None:
                supported = entry['_supported_efforts']
    elif backend == 'agy':
        supported = capabilities.agy({'provider': provider}, 'private')['efforts']
        if provider == GEMINI_API:
            entry = next((route for route in choices.values() if route.get('backend') == 'agy'
                          and route.get('provider') == provider and route.get('model') == choice.get('model')), {})
            if entry.get('thinking') is False:
                raise ValueError('unsupported_effort')
        else:
            name = choice.get('model', '')
            suffix = next((level for level in ('minimal', 'medium', 'xhigh', 'high', 'low', 'max')
                           if name.endswith('-' + level)), None)
            if suffix and suffix != effort:
                selector = model.strip() if isinstance(model, str) else ''
                if selector and not selector.startswith('role:') and selector.lower() not in SUPPORTED_HARNESSES:
                    raise ValueError('conflicting_effort')
                desired = name[:-len(suffix)] + effort
                variant = next((route for route in choices.values() if route.get('backend') == 'agy'
                                and not route.get('provider') and route.get('model') == desired), None)
                if variant is None:
                    raise ValueError('unsupported_effort')
                choice['model'] = desired
    elif backend == 'opencode':
        entry = next((route for route in choices.values() if route.get('backend') == 'opencode'
                      and route.get('provider') == provider and route.get('model') == choice.get('model')), {})
        supported = entry.get('opencode_variants', ())
    elif backend == 'dsh':
        spec = {**apply_choice(session, choice).config, 'harness': 'dsh'}
        supported = capabilities.dsh(spec, 'private').get('efforts') or ()
    elif backend == 'claude':
        supported = capabilities.claude({}, 'private')['efforts']
    else:
        supported = ()
    if effort not in supported:
        raise ValueError('unsupported_effort')
    choice.pop('_supported_efforts', None)
    choice.pop('thinking', None)
    choice['effort'] = effort
    return choice


async def _resolve_spawn_choice(store, session, *, target=None, model=None, harness=None, effort=None, reader):
    harness = harness.strip().lower() if isinstance(harness, str) and harness.strip() else None
    harness = 'opencode' if harness == 'oc' else harness
    model = model.strip() if isinstance(model, str) and model.strip() else None
    api = gemini_api_token(model)
    if api is not None:
        if restricted_model_scope(session):
            raise ValueError('model_unavailable')
        embedded_harness, token = api
        if harness not in (None, 'agy') or embedded_harness not in (None, 'agy'):
            raise ValueError('model_backend_mismatch')
        choices, _ = await reader.read('agy')
        return gemini_api_choice(token, choices)
    oc = re.match(r'^(?:oc|opencode)(?:[/:](.*))?$', model or '', re.I)
    if oc or (harness == 'opencode' and not (model or '').startswith('role:')):
        if harness and harness != 'opencode':
            raise ValueError('model_backend_mismatch')
        if restricted_model_scope(session):
            raise ValueError('model_unavailable')
        token = oc[1] if oc else model
        if not token:
            configured = default_harness_choice(store, session, target, 'opencode')
            token = configured['model']
            if configured.get('provider'):
                token = configured['provider'] + '/' + token
            choices, _ = await reader.read('opencode')
            choice = opencode_choice(token, choices)
            if configured.get('effort'):
                if configured['effort'] not in choice.get('opencode_variants', ()):
                    raise ValueError('unsupported_effort')
                choice['effort'] = configured['effort']
            return choice
        choices, _ = await reader.read('opencode')
        return opencode_choice(token, choices)
    if model and model.startswith('role:'):
        table = _routes(store)
        target = target or session.target
        spec, _, role = resolve_effective_model(table.data if table else session.config,
                                                target.platform, target.channel, override=model)
        if harness and harness != spec['harness']:
            raise ValueError('model_backend_mismatch')
        if spec['harness'] == 'opencode':
            token = spec['model']
            if spec.get('provider'):
                token = spec['provider'] + '/' + token
            selected = await _resolve_spawn_choice(store, session, target=target, model=token,
                                                   harness='opencode', reader=reader)
            if spec.get('effort'):
                if spec['effort'] not in selected.get('opencode_variants', ()):
                    raise ValueError('unsupported_effort')
                selected['effort'] = spec['effort']
            return {**as_choice(spec, 'explicit', role), **selected}
        if spec.get('provider') == GEMINI_API and restricted_model_scope(session):
            raise ValueError('model_unavailable')
        return as_choice(spec, 'explicit', role)
    if model:
        for sep in ('/', ':'):
            prefix, found, rest = model.partition(sep)
            if found and prefix.lower() in SUPPORTED_HARNESSES and rest.strip():
                if harness and harness != prefix.lower():
                    raise ValueError('model_backend_mismatch')
                harness = prefix.lower()
                model = rest.strip()
                break
        if harness is None and model.lower() in SUPPORTED_HARNESSES:
            harness, model = model.lower(), None
    if harness is not None and harness not in SUPPORTED_HARNESSES:
        raise ValueError('invalid_harness')
    if harness == 'claude' and model is not None:
        if not CLAUDE_MODEL_NAME.fullmatch(model):
            raise ValueError('invalid_model_name')
        base, embedded, compact = _effort_suffix(model)
        if embedded and not compact:
            choices, _ = await reader.read('claude')
            pool = {name: route for name, route in choices.items() if route.get('backend') == harness}
            matches = model_matches('claude/' + model, pool) or model_matches(model, pool)
            if not matches:
                if effort is not None and normalize_effort(effort) != embedded:
                    raise ValueError('conflicting_effort')
                choice = {**default_harness_choice(store, session, target, harness), 'model': base}
                return await _apply_spawn_effort(session, choice, embedded, reader=reader)
        return {**default_harness_choice(store, session, target, harness), 'model': model}
    if model is not None and MODEL_NAME.fullmatch(model) is None:
        raise ValueError('invalid_model_name')
    if model is None and harness is None:
        return None
    if model is None:
        choice = default_harness_choice(store, session, target, harness)
        if choice.get('provider') == GEMINI_API and restricted_model_scope(session):
            raise ValueError('model_unavailable')
        return choice
    if harness in (None, 'dsh'):
        canonical = _match_dsh_model(model)
        if canonical is not None:
            return {'backend': 'dsh', 'model': canonical}
    configured_codex = None
    if reader.injected is None:
        fast = _configured_choices(store, session, target)
        exact = model_matches(model, fast) if model.lower() in _SHORT_ALIAS_SHAPES else [name for name in fast if name.lower() == model.lower()]
        if len(exact) == 1:
            chosen = dict(fast[exact[0]])
            if chosen.get('provider') == GEMINI_API and restricted_model_scope(session):
                raise ValueError('model_unavailable')
            if harness and chosen.get('backend') != harness:
                raise ValueError('model_backend_mismatch')
            if chosen.get('backend') != 'codex' or chosen.get('effort') or not _codex_role_effort(session, store):
                return chosen
            # A configured ID can be selected even during a catalog outage.
            # When present in the catalog, use its validated effort without
            # replacing the configured provider or launch options.
            configured_codex = (chosen, exact[0])
    # OpenCode selectors have their own namespace above. They cannot be
    # matched by the unqualified alias resolver.
    choices, _ = await reader.read('codex' if configured_codex else harness or 'native')
    if configured_codex is not None:
        chosen, name = configured_codex
        entry = choices.get(name, {})
        if entry.get('backend') == 'codex' and entry.get('provider') == chosen.get('provider') and entry.get('effort'):
            return {**chosen, 'effort': entry['effort']}
        return dict(chosen)
    pool = ({name: route for name, route in choices.items() if route.get('backend') == harness}
            if harness else choices)
    matches, embedded = model_effort_matches(model, pool)
    if len(matches) == 1:
        choice = dict(pool[matches[0]])
        if embedded:
            if effort is not None and normalize_effort(effort) != embedded:
                raise ValueError('conflicting_effort')
            return await _apply_spawn_effort(session, choice, embedded, reader=reader)
        choice.pop('_supported_efforts', None)
        return choice
    if len(matches) > 1:
        raise ValueError('model_ambiguous')
    if harness:
        others, _ = await reader.read('native')
        if model_effort_matches(model, others)[0]:
            raise ValueError('model_backend_mismatch')
    raise ValueError('model_unavailable')


EFFORT_ABBREVS = {
    'low': 'l',
    'medium': 'm',
    'high': 'h',
    'xhigh': 'xh',
}

_EFFORT_SUFFIXES = sorted({**{level: level for level in (
    'none', 'minimal', 'low', 'medium', 'high', 'xhigh', 'max', 'ultra', 'persistent')},
    **{short: level for level, short in EFFORT_ABBREVS.items()}}.items(),
    key=lambda pair: len(pair[0]), reverse=True)


def _effort_suffix(token):
    for suffix, level in _EFFORT_SUFFIXES:
        if token.lower().endswith('-' + suffix):
            return token[:-len(suffix)-1], level, False
    for level, suffix in reversed(EFFORT_ABBREVS.items()):
        if token.lower().endswith(suffix):
            return token[:-len(suffix)], level, True
    return token, None, False


def model_effort_matches(requested, choices):
    """Preserve catalog names first, then resolve an explicit effort suffix."""
    matches = model_matches(requested, choices)
    if matches:
        return matches, None
    base, effort, compact = _effort_suffix(requested)
    if not effort:
        return [], None
    if not compact:
        return model_matches(base, choices), effort
    matches = []
    for name, route in choices.items():
        provider = route.get('provider')
        bare = name.removeprefix(provider + '/') if provider else name
        match = re.fullmatch(r'gpt-(\d+(?:\.\d+)*)-(.+)', bare.lower())
        if match:
            version, family = match.groups()
            alias = version + ''.join(part[0] for part in family.split('-') if part)
            if provider:
                alias = provider.lower() + '/' + alias
            if base.lower() == alias:
                matches.append(name)
    return matches, effort


def _forms(model, *, subscription_aliases=True):
    name = model.lower()
    short = re.sub(r'^(?:gpt|gemini|claude|deepseek)-', '', name)
    forms = [short] if short != name else []
    if name == DEFAULT_DSH_MODEL:
        forms.insert(0, 'dsh')
    elif re.fullmatch(r'gemini-pro-orchestrator(?:-argon)?', name):
        forms.extend(('orch-a', 'orch-argon', 'orchestrator-argon') if name.endswith('-argon')
                       else ('orch', 'orchestrator', 'orch-c', 'orch-carbon', 'orchestrator-carbon'))
    gpt_match = re.fullmatch(r'gpt-(\d+(?:\.\d+)*)-(.+)', name)
    if gpt_match:
        version, family = gpt_match.groups()
        compact_family = family.replace('-', '')
        family_abbr = ''.join(part[0] for part in family.split('-') if part)
        forms.extend([
            version + compact_family,
            version + family_abbr,
            short.rsplit('-', 1)[-1],
        ])
    elif re.match(r'^gpt-\d', name):
        forms.append(short.rsplit('-', 1)[-1])
    match = re.fullmatch(r'gemini-(\d+(?:\.\d+)*)-(.+)', name)
    if match:
        version, family = match.groups()
        billing = '-api' if family.endswith('-api') else ''
        if billing:
            family = family[:-len(billing)]
        candidate, _, suffix = family.rpartition('-')
        effort = suffix if subscription_aliases and suffix in EFFORT_ABBREVS else None
        if effort:
            family = candidate
        family_abbr = ''.join(part[0] for part in family.split('-') if part)
        stem = version + family_abbr
        forms.insert(0, stem + (EFFORT_ABBREVS[effort] if effort else '') + billing)
        if effort == 'medium':
            forms.insert(0, stem + billing)
    if name == 'gemini-flash-lite-latest':
        forms.extend(('fl-latest', 'fll'))
    if subscription_aliases:
        forms.extend(key for key, shape in _SHORT_ALIAS_SHAPES.items() if shape.fullmatch(name))
    return list(dict.fromkeys(forms))


def model_matches(requested, choices):
    """Exact ID, established alias, derived alias, then unique-name prefixes.

    Return all candidates on ambiguity; callers never choose one arbitrarily.
    Only canonical IDs present in the supplied live catalog can be returned.
    """
    token = requested.lower()
    oc = re.match(r'^(?:oc|opencode)[/:](.+)$', token)
    if oc:
        return _opencode_matches(oc[1], choices)[0]
    api = gemini_api_token(token)
    if api is not None and isinstance(choices, dict):
        harness, sub = api
        return _gemini_api_matches(sub, choices)[0] if harness in (None, 'agy') else []
    if isinstance(choices, dict):
        choices = {name: route for name, route in choices.items() if not isinstance(route, dict) or route.get('backend') != 'opencode'}
    exact = [name for name in choices if name.lower() == token]
    if exact:
        return exact
    if token in _SHORT_ALIAS_SHAPES:
        return [name for name in choices if _SHORT_ALIAS_SHAPES[token].fullmatch(name.lower())]
    aliases = [name for name in choices if token in _forms(name)]
    if aliases:
        return aliases
    if '/' in token and isinstance(choices, dict):
        qualifier, sub = token.split('/', 1)
        scoped = {}
        for name, route in choices.items():
            if isinstance(route, dict) and str(route.get('provider', '')).lower() == qualifier:
                bare = name.split('/', 1)[1] if name.lower().startswith(qualifier + '/') else name
                scoped.setdefault(bare, []).append(name)
        if sub and scoped:
            return [name for bare in model_matches(sub, scoped) for name in scoped[bare]]
    return [name for name in choices if any(value.startswith(token)
            for value in [name.lower(), re.sub(r'^(?:gpt|gemini|claude|deepseek)-', '', name.lower())])]


def _route_forms(name, route):
    if isinstance(route, dict) and route.get('backend') == 'opencode':
        prefix = name[:-len(route['model'])]
        return [prefix + alias for alias in _forms(route['model'])]
    provider = route.get('provider') if isinstance(route, dict) else None
    if provider == GEMINI_API:
        base = name.removesuffix(GEMINI_API_SUFFIX)
        return ['api/' + alias for alias in _forms(base, subscription_aliases=False)] + _forms(name)
    if provider and name.startswith(provider + '/'):
        return [provider + '/' + alias for alias in _forms(name.split('/', 1)[1])]
    return _forms(name)


def gemini_api_token(value):
    """Return (optional harness, token) for an explicit Gemini API selector."""
    if not value:
        return None
    match = re.fullmatch(r'(?:(\w+)[/:])?(?:api|gemini-api)[/:](.*)', value, re.I)
    if not match:
        return None
    harness, token = match.groups()
    harness = harness.lower() if harness else None
    # Leave native OpenCode provider/model syntax (including provider "api")
    # and unrelated qualified model IDs in their original namespaces.
    if harness and (harness not in SUPPORTED_HARNESSES or harness == 'opencode'):
        return None
    return harness, token


_API_EFFORT_SUFFIXES = sorted(
    ((suffix, effort) for effort, short in {**EFFORT_ABBREVS, 'max': 'max'}.items()
     for suffix in {effort, short, '-' + effort, '-' + short}),
    key=lambda pair: (-len(pair[0]), pair[0]),
)


def _gemini_api_matches(token, choices):
    token = token.lower().removesuffix(GEMINI_API_SUFFIX)
    pool = {name: name.lower().removesuffix(GEMINI_API_SUFFIX)
            for name, route in choices.items() if isinstance(route, dict)
            and route.get('backend') == 'agy' and route.get('provider') == GEMINI_API}

    def base_matches(value):
        exact = [name for name, bare in pool.items() if bare == value]
        if exact:
            return exact
        aliases = [name for name, bare in pool.items() if value in _forms(bare, subscription_aliases=False)]
        if aliases:
            return aliases
        return [name for name, bare in pool.items() if value and
                (bare.startswith(value) or bare.removeprefix('gemini-').startswith(value))]

    matches = base_matches(token)
    if matches:
        return matches, None
    for suffix, effort in _API_EFFORT_SUFFIXES:
        if token.endswith(suffix) and len(token) > len(suffix):
            matches = base_matches(token[:-len(suffix)].removesuffix(GEMINI_API_SUFFIX))
            if matches:
                return matches, effort
    return [], None


def gemini_api_choice(token, choices):
    matches, effort = _gemini_api_matches(token, choices)
    if len(matches) != 1:
        raise ValueError('model_ambiguous' if matches else 'model_unavailable')
    route = dict(choices[matches[0]])
    if effort:
        if route.get('thinking') is False:
            raise ValueError('unsupported_effort')
        route['effort'] = effort
    route.pop('thinking', None)  # Catalog capability, not a runtime setting.
    return route


def gemini_api_hint(aliases):
    examples = {alias for forms in aliases.values() for alias in forms if alias.startswith('api/')}
    if examples:
        hint = 'Gemini API（API 计费）：`api/<简写>` 用默认档，支持思考的模型可接 `xh` / `h` / `m` / `l`'
        return hint + ('（如 `api/4nxh`）。' if 'api/4n' in examples else '。')
    return None


def _opencode_matches(token, choices):
    pool = {name: route for name, route in choices.items() if route.get('backend') == 'opencode'}
    qualifier = None
    if '/' in token:
        first, rest = token.split('/', 1)
        if any(str(route.get('provider', '')).lower() == first.lower() for route in pool.values()):
            qualifier, token = first, rest
            pool = {name: route for name, route in pool.items() if str(route.get('provider', '')).lower() == qualifier.lower()}
    by_model = {}
    for name, route in pool.items():
        by_model.setdefault(route['model'], []).append(name)
    matches = model_matches(token, list(by_model))
    effort = None
    if not matches:
        for value, short in EFFORT_ABBREVS.items():
            for suffix in ('-' + value, short):
                if token.lower().endswith(suffix) and len(token) > len(suffix):
                    candidates = model_matches(token[:-len(suffix)], list(by_model))
                    if candidates:
                        matches, effort = candidates, value
                        break
            if matches:
                break
    return [name for model in matches for name in by_model[model]], effort


def opencode_selector(route):
    # A persisted route may outlive the catalog that established uniqueness.
    return route.get('selector') or '/'.join(filter(None, ('oc', route.get('provider'), route.get('model'))))


def opencode_choice(token, choices):
    matches, effort = _opencode_matches(token, choices)
    if len(matches) != 1:
        raise ValueError('model_ambiguous' if matches else 'model_unavailable')
    route = dict(choices[matches[0]])
    if effort:
        if effort not in route.get('opencode_variants', ()):
            raise ValueError('unsupported_effort')
        route['effort'] = effort
    return route


def model_shorthands(choices):
    """Only advertise aliases that resolve back to exactly this model."""
    return {name: [alias for alias in _route_forms(name, choices[name])
                   if alias not in ('list', 'reset') and alias != name.lower()
                   and model_matches(alias, choices) == [name]]
            for name in choices}


def _isolated_provider(primary, config):
    from azimuthd.harnesses.common.custom_provider import definition
    provider = definition(primary.get('provider'), config) if primary['harness'] in {'codex', 'dsh'} else None
    return provider if provider and provider.get('isolate_fallback') is True else None


def _same_pool(candidate, primary, definition):
    from azimuthd.harnesses.common.custom_provider import wire_apis
    wire = {'codex': 'responses', 'dsh': 'openai-completions'}.get(candidate['harness'])
    return candidate.get('provider') == primary.get('provider') and wire in wire_apis(definition)


def fallback_policy(config, primary, *, effective_candidate=None):
    """Resolve exactly one policy branch for execution and read-only inspection."""
    from azimuthd.harnesses.common.custom_provider import isolated_fallback, upstream_model_id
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
                from azimuthd.harnesses.common.availability import default_agy_model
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

    seen, fallbacks, rejected = {identity(primary)}, [], []
    for value in values:
        candidate, _ = resolve_spec(normalize_spec(value), roles)
        if isolated and not _same_pool(candidate, primary, entry):
            raise ValueError('local fallback crosses isolated provider pool')
        key = identity(candidate)
        if key not in seen:
            seen.add(key)
            if effective_candidate is not None:
                from azimuthd.core.edge.ports.harness_registry import assess_capabilities
                effective = effective_candidate(candidate)
                access, restricted = execution_scope(effective)
                required = effective.get('required_features') or ()
                decision = assess_capabilities({**effective, 'harness': candidate['harness']}, access, required)
                if (decision.status == 'deny' or decision.status == 'unknown'
                        and (restricted or explicit_credential_isolation(effective) or required)):
                    rejected.append({'harness': candidate['harness'], 'model': candidate['model'],
                                     'reason': decision.reason})
                    continue
            fallbacks.append({k: v for k, v in candidate.items() if k != 'fallbacks'})
    return {'source': source, 'fallbacks': fallbacks, 'isolated': isolated,
            **({'rejected': rejected} if rejected else {})}


async def validate_requested_choice(store, session, choice, catalog):
    """Resolve provider-specific model and effort syntax before a binding write."""
    effort_catalog = catalog
    if choice and choice.get('provider') == GEMINI_API and restricted_model_scope(session):
        return ControlResult(False, 'model_unavailable')
    if isinstance(choice, dict) and choice.get('backend') == 'opencode':
        choices, notes = await read_catalog(session, catalog, store=store, include_efforts=True)
        effort_catalog = lambda _: (choices, notes)
        try:
            token = str(choice.get('model', ''))
            if choice.get('provider'):
                token = str(choice['provider']) + '/' + token
            expected = opencode_choice(token, choices)
            if choice.get('effort') and choice['effort'] not in expected.get('opencode_variants', ()):
                raise ValueError('unsupported_effort')
        except ValueError as exc:
            return ControlResult(False, str(exc), {'notes': notes})
        choice = {**expected, **{k: choice[k] for k in ('effort', 'executable') if choice.get(k)}}
    elif choice and is_direct_dsh_choice(choice):
        canonical = _match_dsh_model(choice['model'])
        choice = {k: v for k, v in {**choice, 'backend': 'dsh', 'model': canonical}.items() if k != 'display_name'}
    elif isinstance(choice, dict) and is_direct_claude_choice(choice):
        model = choice.get('model')
        if not isinstance(model, str) or not CLAUDE_MODEL_NAME.fullmatch(model):
            return ControlResult(False, 'invalid_model_name')
        choice = {k: v for k, v in choice.items() if k != 'display_name'}
    else:
        choices, notes = await read_catalog(session, catalog, store=store, include_efforts=True)
        effort_catalog = lambda _: (choices, notes)
        choices = {**choices, **{k: v for k, v in dsh_catalog().items() if k not in choices}}
        key = (choice or {}).get('model')
        if key not in choices:
            return ControlResult(False, 'model_unavailable', {'notes': notes})
        expected = choices[key]
        if choice.get('backend') and choice['backend'] != expected['backend']:
            return ControlResult(False, 'model_backend_mismatch')
        if GEMINI_API in (expected.get('provider'), choice.get('provider')):
            if choice.get('provider', expected.get('provider')) != expected.get('provider'):
                return ControlResult(False, 'model_backend_mismatch')
            if choice.get('effort') and expected.get('thinking') is False:
                return ControlResult(False, 'unsupported_effort')
        choice = {**expected, **choice}
    if choice and choice.get('effort'):
        try:
            choice = await apply_spawn_effort(store, session, choice, choice['effort'],
                                              model=choice['model'], catalog=effort_catalog)
        except ValueError as exc:
            return ControlResult(False, str(exc))
    choice = {k: v for k, v in choice.items()
              if k not in ('display_name', 'thinking', '_supported_efforts')}
    return choice


def _identity(route, shared):
    harness = route.get('backend')
    model = route.get('model')
    pattern = CLAUDE_MODEL_NAME if harness == 'claude' else MODEL_NAME
    if harness not in SUPPORTED_HARNESSES or not isinstance(model, str) or not pattern.fullmatch(model):
        model = None
    if shared and (harness == 'opencode' or route.get('provider') not in (None, DEFAULT_DSH_PROVIDER)
                   or route.get('custom_provider') or route.get('upstream_model') or (model and '/' in model)):
        model = None
    return {'harness': harness if harness in SUPPORTED_HARNESSES else None, 'model': model}


def shared_catalog_entry(name, route):
    """Only project canonical IDs from routes that are visible on shared IM."""
    identity = _identity(route, True)
    model = identity['model']
    canonical = f'claude/{model}' if identity['harness'] == 'claude' else model
    return bool(model and name == canonical and not route.get('catalog_static_fallback'))


def display_selector(harness, name, model):
    token = model if harness == 'claude' else name
    return token, name if harness == 'opencode' else f'{harness}/{token}'


async def resolve_spawn_model_request(store, session, request, selected, catalog):
    req_model = request.model_name or selected['model']
    req_harness = selected.get('backend') if selected else None
    api = gemini_api_token(req_model)
    if api is not None:
        try:
            selected = await resolve_spawn_choice(store, session, target=request.target,
                model=req_model, harness=req_harness, catalog=catalog)
        except ValueError as exc:
            return ControlResult(False, str(exc))
        req_harness, req_model = 'agy', selected['model']
    elif re.match(r'^(?:oc|opencode)(?:[/:]|$)', req_model, re.I) or req_harness in ('oc', 'opencode'):
        if selected and selected.get('provider') and not request.model_name:
            req_model = selected['provider'] + '/' + req_model
        try:
            expected = await resolve_spawn_choice(store, session, target=request.target,
                model=req_model, harness=req_harness, catalog=catalog)
        except ValueError as exc:
            return ControlResult(False, str(exc))
        if selected and selected.get('effort'):
            if selected['effort'] not in expected.get('opencode_variants', ()):
                return ControlResult(False, 'unsupported_effort')
            expected['effort'] = selected['effort']
        selected = expected
        req_harness, req_model = 'opencode', selected['model']
    for sep in ('/', ':'):
        prefix, found, rest = req_model.partition(sep)
        if found and prefix.lower() in SUPPORTED_HARNESSES and rest.strip():
            if req_harness and req_harness != prefix.lower():
                return ControlResult(False, 'model_backend_mismatch')
            req_harness, req_model = prefix.lower(), rest.strip()
            break
    if req_harness is None and req_model.lower() in SUPPORTED_HARNESSES:
        selected = {**default_harness_choice(store, session, request.target, req_model.lower()), **(selected or {})}
    elif req_harness == 'opencode' or api is not None:
        pass  # Already resolved against the provider's catalog.
    elif req_harness == 'claude':
        try:
            expected = await resolve_spawn_choice(store, session, target=request.target,
                harness='claude', model=req_model, effort=(selected or {}).get('effort'), catalog=catalog)
        except ValueError as exc:
            return ControlResult(False, str(exc))
        selected = {**expected, **(selected or {})}
    elif req_harness in (None, 'dsh') and _match_dsh_model(req_model) is not None:
        canonical = _match_dsh_model(req_model)
        selected = {'backend': 'dsh', 'model': canonical, **(selected or {})}
    else:
        choices, notes = await read_catalog(session, catalog, store=store, include_efforts=True)
        pool = ({k: v for k, v in choices.items() if v.get('backend') == req_harness}
                if req_harness else choices)
        matches, embedded = model_effort_matches(req_model, pool)
        if len(matches) != 1:
            if req_harness and not matches and model_effort_matches(req_model, choices)[0]:
                return ControlResult(False, 'model_backend_mismatch')
            return ControlResult(False, 'model_ambiguous' if matches else 'model_unavailable',
                                 {'matches': matches, 'notes': notes, 'requested': request.model_name})
        expected = pool[matches[0]]
        if selected and selected.get('backend', expected['backend']) != expected['backend']:
            return ControlResult(False, 'model_backend_mismatch')
        selected = {**expected, **(selected or {}), 'model': expected['model']}
        if embedded:
            explicit_effort = (request.model_override or {}).get('effort')
            if explicit_effort and explicit_effort != embedded:
                return ControlResult(False, 'conflicting_effort')
            selected['effort'] = embedded
        if selected.get('effort'):
            try:
                selected = await apply_spawn_effort(store, session, selected, selected['effort'],
                                                    catalog=lambda _: (choices, notes))
            except ValueError as exc:
                return ControlResult(False, str(exc))
        if selected.get('provider') == GEMINI_API:
            if selected.get('effort') and expected.get('thinking') is False:
                return ControlResult(False, 'unsupported_effort')
            selected.pop('thinking', None)
    if selected.get('provider') == GEMINI_API and restricted_model_scope(session):
        return ControlResult(False, 'model_unavailable')
    selected = {k: v for k, v in selected.items() if k not in ('_supported_efforts', 'thinking')}
    return selected


def local_availability(spec, root):
    from pathlib import Path
    import shutil
    name = spec['harness']
    if name == 'mock':
        return 'local'
    loader = getattr(paths, f'resolve_{name}_executable', None)
    if not loader:
        return 'unverified'
    exe = spec.get('executable') or loader(root)
    if exe and shutil.which(exe):
        if name == 'codex' and spec['model'] != 'default':
            home = Path((root.get('codex_home') or Path.home()/'.codex'))
            cache = home/'models_cache.json'
            if cache.is_file() and not spec.get('provider'):
                try:
                    entries = json.loads(cache.read_text()).get('models', [])
                    if any(row.get('slug', row.get('model')) == spec['model'] for row in entries):
                        return 'listed in local model cache'
                    return 'not listed in local model cache'
                except (OSError, ValueError, TypeError, AttributeError):
                    pass
        return 'executable found; model access unverified'
    return 'executable unavailable'
