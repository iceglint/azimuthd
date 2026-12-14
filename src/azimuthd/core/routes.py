"""Unified declarative route table with fail-safe mtime_ns hot reload."""
from __future__ import annotations

from copy import deepcopy
from contextlib import contextmanager
import json
from pathlib import Path
from typing import Any

from .contracts import Session, Target, CortexError
from .model_roles import (normalize_roles, normalize_role_rules, normalize_spec, resolve_spec,
                          resolve_effective_model, normalize_fallback_policy)
from .route_view import RouteView
from .platform_registry import activate, adapters


def _empty_table() -> dict[str, Any]:
    return {
        'schema_version': 1,
        'defaults': {},
        'platforms': {},
    }


VALID_SCHEMA_VERSIONS = {1, 2, 3, 'v1', 'v2', '2026-11-03-cortex-routes-v1'}


def sync_preferred_agy_account(cfg, route):
    """Apply the current route policy, including removal of a stale override."""
    cfg.pop('preferred_agy_account', None)
    if route.get('preferred_agy_account') is not None:
        cfg['preferred_agy_account'] = route['preferred_agy_account']


def validate_routes_payload(raw: Any, *, root=None) -> dict[str, Any]:
    if not isinstance(raw, dict):
        raise ValueError('routes.json requires a JSON object')
    sv = raw.get('schema_version', 1)
    if not isinstance(sv, (int, str)) or type(sv) is bool or sv not in VALID_SCHEMA_VERSIONS:
        raise ValueError(f'routes.json unsupported schema_version={sv!r}')
    root = root or {}
    raw = deepcopy(raw)
    roles = normalize_roles(raw.get('model_roles', {}))
    raw.update(normalize_fallback_policy(raw, roles))
    if 'role_rules' in raw:
        for rule in normalize_role_rules(raw['role_rules']):
            resolve_spec('role:' + rule['role'], roles)

    def normalize_models(entry, harness='codex', *, target=False):
        if not isinstance(entry, dict):
            raise ValueError('route/default must be an object')
        effective_roles = roles
        if 'model_roles' in entry or 'role_rules' in entry:
            if not target:
                raise ValueError('role overrides and rules require a target route')
            if 'model_roles' in entry:
                effective_roles = normalize_roles(entry['model_roles'], roles)
                entry['model_roles'] = {name: effective_roles[name] for name in entry['model_roles']}
                if 'default' in entry['model_roles']:
                    entry['model_roles'].setdefault('coordinator', effective_roles['coordinator'])
            for rule in normalize_role_rules(entry.get('role_rules', [])):
                resolve_spec('role:' + rule['role'], effective_roles)
        if 'policy_packs' in entry or 'policy_pack_locale' in entry:
            from .instructions.policy_packs import resolve_policy_packs
            resolve_policy_packs(entry)
        if 'prompt_capabilities' in entry:
            from .instructions.policy_packs import GATES
            flags = entry['prompt_capabilities']
            if (not isinstance(flags, dict) or flags.keys() - (GATES | {'shared_management'})
                    or not all(type(v) is bool for v in flags.values())):
                raise ValueError('invalid prompt capability binding')

        if entry.get('model') is not None:
            value = normalize_spec(entry['model'], legacy=sv != 3, harness=harness, effort=entry.get('effort'))
            resolve_spec(value, effective_roles)
            entry['model'] = value
        if sv == 3 and 'effort' in entry:
            raise ValueError('effort belongs in the model object')
        if 'no_fallback' in entry and type(entry['no_fallback']) is not bool:
            raise ValueError('route no_fallback must be boolean')
        if 'fallbacks' in entry:
            entry['fallbacks'] = normalize_fallback_policy({'default_fallbacks': entry['fallbacks']}, effective_roles)['default_fallbacks']

    from .platform_registry import activate, adapters
    declarations = raw.get('platforms', {})
    if not isinstance(declarations, dict):
        raise ValueError('platforms must be an object')
    platforms = {}
    for name in set(raw) | set(declarations):
        adapter = activate(name)
        legacy = adapter.legacy_config_key if adapter else None
        if legacy and legacy in raw:
            if name not in declarations:
                declarations[name] = raw[legacy] or {}
            elif declarations[name] != raw[legacy]:
                raise ValueError(f'conflicting declarations for platform {name}')
    for name, spec in declarations.items():
        adapter = activate(name)
        if adapter is None or not isinstance(spec, dict):
            raise ValueError(f'invalid or unregistered platform: {name}')
        spec = adapter.validate_routes(spec) if adapter.validate_routes else dict(spec)
        routes = spec.get(adapter.route_collection, {})
        if (not isinstance(routes, dict)
                or (adapter.route_requires_workspace and
                    any(not isinstance(v, dict) or not v.get('workspace') for v in routes.values()))):
            if routes or adapter.route_collection in spec:
                raise ValueError(f'{name}.{adapter.route_collection} requires workspace entries')
        platforms[name] = spec
    defaults = raw.get('defaults') or {}
    if not isinstance(defaults, dict):
        raise ValueError('routes.json defaults must be an object')
    for platform, default in defaults.items():
        if activate(platform) and isinstance(default, dict):
            normalize_models(default)
    for platform, declaration in platforms.items():
        adapter = activate(platform)
        collection = declaration.get(adapter.route_collection) or {}
        if not isinstance(collection, dict):
            raise ValueError(f'{platform}.{adapter.route_collection} must be an object')
        default_route = declaration.get('default_workspace')
        if isinstance(default_route, dict):
            normalize_models(default_route, target=True)
        for entry in collection.values():
            normalize_models(entry, entry.get('agent') or 'codex', target=True)
    normalized_platforms = {}
    for name, spec in platforms.items():
        adapter = activate(name)
        normalize = adapter.normalize_routes if adapter else None
        normalized_platforms[name] = (normalize(spec, defaults, root, strict=sv == 3, roles=roles)
                                      if normalize else spec)
    platforms = normalized_platforms
    for name in platforms:
        adapter = activate(name)
        if adapter.validate_document:
            adapter.validate_document(platforms, defaults, root, schema_version=sv)
    return {
        **raw,
        'platforms': platforms,
        'schema_version': sv,
        'model_roles': roles,
        'defaults': defaults,
        **{adapter.legacy_config_key: platforms[name] for name in platforms
           if (adapter := activate(name)) and adapter.legacy_config_key},
    }


def _validate_agy_preference(entry):
    from .harness_registry import native_context
    if 'preferred_agy_account' in entry and not native_context().valid_account_id(entry['preferred_agy_account']):
        raise ValueError('preferred_agy_account must be a non-empty AGY account ID')




def canonical_document(raw, *, root=None):
    """Convert declaration shape without persisting inferred workspaces or aliases."""
    normalized = validate_routes_payload(raw, root=root)
    version = normalized['schema_version']
    from .platform_registry import adapters
    legacy_keys = {adapter.legacy_config_key for adapter in adapters(discover=True) if adapter.legacy_config_key}
    result = {k: deepcopy(v) for k, v in raw.items()
              if k not in legacy_keys | {'platforms', 'defaults', 'model_roles'}}
    result.update(schema_version=3, model_roles=normalized['model_roles'], defaults=normalized['defaults'],
                  default_fallbacks=normalized['default_fallbacks'])
    result['platforms'] = deepcopy(raw.get('platforms', {}))
    from .platform_registry import activate, adapters
    for name, normalized_section in normalized['platforms'].items():
        adapter = activate(name)
        if adapter.legacy_config_key and adapter.legacy_config_key in raw:
            result['platforms'].setdefault(name, deepcopy(raw[adapter.legacy_config_key]))
        table_key = adapter.route_collection
        for ident, entry in result['platforms'].get(name, {}).get(table_key, {}).items():
            norm = normalized_section[table_key][ident]
            if norm.get('model') is not None:
                entry['model'] = norm['model']
            entry.pop('effort', None)
            if 'model_roles' in norm:
                entry['model_roles'] = norm['model_roles']
            if adapter.canonicalize_route:
                adapter.canonicalize_route(entry, norm, ident)
        default = result['platforms'].get(name, {}).get('default_workspace')
        if isinstance(default, dict):
            default.update(normalized_section.get('default_workspace') or {})
            default.pop('effort', None)
    if version != 3:
        for default in result['defaults'].values():
            if isinstance(default, dict):
                default.pop('effort', None)
    return result


@contextmanager
def route_edit(path, root):
    """Stage a validated edit under the same lock as every other writer.

    Ordered IM controls can stage their durable receipt before committing the
    file; presentation errors then leave both the old routes and receipt intact.
    """
    from .atomic_config import write_json
    from .config_guard import check_file, config_lock, require_service_user

    path = Path(path)
    with config_lock(path):
        if path.exists() or path.is_symlink():
            check_file(path, require_service_user(path.parent))
            before = json.loads(path.read_text(encoding='utf-8'))
        else:
            before = {}
        after = before
        def stage(update):
            nonlocal after
            candidate = update(deepcopy(after))
            if not isinstance(candidate, dict) or candidate.get('schema_version') != 3:
                raise ValueError('route edits must write schema_version 3')
            checked = validate_routes_payload(candidate, root=root)
            after = candidate
            return checked
        yield stage
        if after != before:
            write_json(path, after)


def edit_routes(path, root, update):
    result = None
    def save(raw):
        nonlocal result
        result = update(raw)
        return result
    with route_edit(path, root) as stage:
        stage(save)
    return result


def set_route_model(raw, platform, channel, spec, *, root=None, workspace=None):
    from .platform_registry import activate, adapters
    adapter = activate(platform)
    if adapter is None:
        raise ValueError(f'unregistered Surface: {platform}')
    document = canonical_document(raw, root=root)
    section = document['platforms'].setdefault(platform, {})
    entries = section.setdefault(adapter.route_collection, {})
    if channel not in entries:
        if not adapter.create_missing_model_route:
            raise ValueError(f'unknown {platform} target')
        inherited = workspace or section.get('default_workspace') or document['defaults'].get(platform) or {}
        profile = {k: inherited[k] for k in ('workspace', 'codex_home', 'name') if inherited.get(k)}
        if not profile.get('workspace'):
            raise ValueError(f'unknown {platform} target and no workspace declared')
        entries[channel] = profile
    entry = entries[channel]
    if adapter.model_route_disabled and adapter.model_route_disabled(entry):
        raise ValueError(f'{platform} route cannot run a model')
    if spec is None:
        entry.pop('model', None)
    else:
        entry['model'] = normalize_spec(spec)
    return document


def generation_key(key: str, route: dict | None) -> str:
    generation = (route or {}).get('workspace_generation')
    return f'{key}:g:{generation}' if generation else key


def _validate_generation(entry):
    if 'workspace_generation' in entry:
        generation = entry['workspace_generation']
        if type(generation) is not int or generation <= 0:
            raise ValueError('workspace_generation must be a positive Unix second')
        if not entry.get('codex_home'):
            raise ValueError('workspace_generation requires an explicit codex_home')


class RouteTable:
    """Hot-reloadable route table backed by routes.json on disk.

    If a subsequent reload encounters malformed JSON or schema errors, the last
    validated table stays active and an incident is recorded if a Store is bound.
    """

    def __init__(self, path: str | Path, *, store=None, root=None):
        self.path = Path(path)
        self.store = store
        self.root = root or {}
        if store is not None:
            store.event_route_table = self
        self._mtime_ns: int | None = None
        self._identity = None
        self._data: dict[str, Any] = _empty_table()
        self._view = RouteView.compile(self._data)
        self.last_error: str | None = None
        self.reload(force=True)

    def reload(self, *, force: bool = False) -> bool:
        try:
            stat = self.path.stat()
        except FileNotFoundError:
            if self._mtime_ns is None:
                self._data = _empty_table()
            return False
        # Writers atomically replace routes.json. Fast successive writes can
        # share the same timestamp; the replacement still has a new inode.
        identity = (stat.st_dev, stat.st_ino, stat.st_mtime_ns, stat.st_ctime_ns, stat.st_size)
        if not force and self._identity == identity:
            return False
        try:
            parsed = validate_routes_payload(json.loads(self.path.read_text(encoding='utf-8')), root=self.root)
            view = RouteView.compile(parsed)
        except Exception as exc:
            self.last_error = str(exc)
            if self.store is not None:
                self.store.incident('routes-reload', {'code': 'routes_invalid', 'path': str(self.path), 'detail': str(exc)})
            if self._mtime_ns is None:
                raise
            return False
        self._data = parsed
        self._view = view
        self._mtime_ns = stat.st_mtime_ns
        self._identity = identity
        self.last_error = None
        if self.store is not None:
            self.store.resolved('routes-reload', {'functional_check': 'routes_valid', 'mtime_ns': self._mtime_ns})
        return True

    def reload_if_changed(self) -> bool:
        return self.reload(force=False)

    @property
    def data(self) -> dict[str, Any]:
        self.reload()
        return self._data

    @property
    def mtime_ns(self) -> int | None:
        self.reload()
        return self._mtime_ns

    @property
    def defaults(self) -> dict[str, Any]:
        return dict(self.data.get('defaults') or {})

    def route(self, platform: str, channel: str) -> dict | None:
        self.reload()
        return self._view.route(platform, channel)

    def model(self, platform, channel, **options):
        return resolve_effective_model(self.data, platform, channel, **options)

    def set_model(self, platform, channel, spec, *, workspace=None, stage=None):
        def update(raw):
            return set_route_model(raw, platform, channel, spec, root=self.root, workspace=workspace)
        if stage is not None:
            return resolve_effective_model(stage(update), platform, channel)
        edit_routes(self.path, self.root, update)
        self.reload(force=True)
        return self.model(platform, channel)

    def session_policy(self, platform, channel):
        """Resolved context and presentation settings; explicit false/[] are meaningful."""
        self.reload()
        return self._view.session_policy(platform, channel)

    def context_policy(self, platform, channel):
        """Return the compiled Surface context policy, including disabled vetoes."""
        self.reload()
        return self._view.context_policy(platform, channel)

    def entries(self, platform, *, enabled_only=True):
        """Declared routes, including disabled rows when requested by an editor."""
        self.reload()
        return self._view.declared_routes(platform, enabled_only=enabled_only)

    def declared_route(self, platform, channel):
        self.reload()
        return self._view.declared_route(platform, channel)

    def slack_context_policy(self, channel):
        """Read current route vetoes even for durable sessions in a disabled channel."""
        return self.context_policy('slack', channel)

    def slack_config(self) -> dict[str, Any]:
        return self.platform_config('slack')

    def platform_config(self, platform) -> dict[str, Any]:
        return dict(self.data.get(platform) or {})

    def slack_channels(self, *, enabled_only=True):
        return self.entries('slack', enabled_only=enabled_only)

    def slack_channel(self, channel_id, *, enabled_only=True):
        from .platform_registry import behavior
        return behavior('slack', 'legacy_route', self, channel_id, enabled_only)

    def qq_groups(self, scope=None, *, enabled_only=True):
        from .platform_registry import behavior
        return behavior('qq', 'legacy_groups', self, scope, enabled_only, default={})

    def qq_group(self, group_id):
        return self.route('qq', group_id)

    def qq_archive_only(self, group_id):
        from .platform_registry import behavior
        return behavior('qq', 'archive_only', self, group_id, default=False)

    def activity_groups(self):
        from .platform_registry import behavior
        return behavior('qq', 'activity_routes', self, default={})

    def summary(self):
        from .platform_registry import adapters, behavior
        result = {'path': str(self.path), 'mtime_ns': self._mtime_ns, 'last_error': self.last_error}
        for adapter in adapters(discover=True):
            result.update(behavior(adapter.name, 'route_summary', self, default={}))
        return result


class RouteBindings:
    """Compose platform-owned identity sources without importing their code."""
    def __init__(self,core,route_table,*,sources=None):
        self.core,self.routes,self.sources=core,route_table,sources or {}
    def resolve(self,target):
        source=self.sources.get(target.platform)
        return source.resolve(target) if source else None
    def refresh_turn_policy(self,session):
        refresh=getattr(self.sources.get(session.target.platform), 'refresh_turn_policy', None)
        return refresh(session) if refresh else session
    def template(self,target):
        source=self.sources.get(target.platform)
        factory=getattr(source,'template',None)
        return factory(target) if factory else self.resolve(target)
    def spawn_session(self,base,target,model=None):
        source=self.sources.get(target.platform)
        factory=getattr(source,'spawn_session',None)
        if factory:return factory(base,target,model)
        from .sessions import derive_session
        return derive_session(self.core,base,target,model,reuse_target=True)
    def spawn_lead_session(self,base,target,model=None):
        return self.sources[target.platform].spawn_lead_session(base,target,model)
    def catalog(self,query=''):
        rows=[];seen=set()
        for source in self.sources.values():
            for item in source.catalog(query):
                key=json.dumps(item['target'],sort_keys=True)
                if key not in seen:seen.add(key);rows.append(item)
        return rows
    def by_id(self,session_id):
        for source in self.sources.values():
            value=source.by_id(session_id)
            if value:return value
        return None
    def close(self):
        for source in self.sources.values():source.close()
class StoredBindings:
    def __init__(self,store,*,spawn=None):self.store,self.spawn=store,spawn
    def __call__(self,platform,channel,thread):
        exact=self.store.sessions_at(Target(platform,channel,thread))
        if len(exact)==1:return exact[0]
        roots=self.store.sessions_at(Target(platform,channel)) if thread is not None else exact
        if len(roots)!=1:raise CortexError('session_route_not_unique',f'{platform}:{channel}:{thread}',category='routing')
        base=roots[0]
        from .platform_registry import supports
        if not thread or (not supports(platform, 'native_thread_scope') and base.config.get('session_scope','channel')=='channel'):return base
        # Slack has native thread identity; a legacy channel scope must not
        # funnel a newly admitted topic into the channel conversation.
        return self.spawn_session(base,Target(platform,channel,thread))

    def resolve(self,target):return self(target.platform,target.channel,target.thread)

    def spawn_session(self,base,target,model=None):
        if self.spawn:return self.spawn(base,target,model)
        from .sessions import derive_session
        return derive_session(self.store,base,target,model,session_id=base.session_id+':thread:'+str(target.thread),reuse_target=True)
