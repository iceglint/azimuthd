"""Azimuthctl configuration commands backed by the Core route editor."""
import json
from copy import deepcopy
from pathlib import Path
import sqlite3
import shutil

from .model_roles import resolve_effective_model, resolve_spec, normalize_spec
from .platform_registry import activate, adapters, behavior
from .onboarding import _read, config_path, runtime_paths
from .routes import RouteTable, canonical_document, edit_routes, validate_routes_payload


def settings(args):
    path = config_path(args.config)
    root = _read(path)
    data, routes, _ = runtime_paths(path, root)
    return path, {**root, 'data_dir': str(data), 'state_dir': str(data)}, routes


def target(value):
    p, _, id = value.partition(':')
    if not id or activate(p) is None:
        raise ValueError('expected a registered Surface and target, e.g. surface:target')
    return p, id


def _entry(table, platform, id):
    return table.entries(platform, enabled_only=False).get(id)


def cli_spec(value):
    return normalize_spec(json.loads(value) if value.lstrip().startswith('{') else value)


def _availability(spec, root):
    from . import paths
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


def _status(data, root):
    roles = data['model_roles']
    result = []
    for role in sorted(roles):
        spec, _ = resolve_spec('role:' + role, roles)
        result.append({'role': role, 'declared': roles[role], 'effective': spec,
                       'source': 'model_roles:' + role, 'availability': _availability(spec, root),
                       'fallback_availability': [_availability(candidate, root) for candidate in spec.get('fallbacks', [])]})
    return result


def _explain(table, platform, id):
    entry = _entry(table, platform, id)
    if entry is None and not (table.defaults.get(platform) or {}).get('workspace'):
        raise ValueError('route not found')
    entry = entry or {}
    archived = bool(entry.get('archive_only'))
    model, source, role = table.model(platform, id) if not archived else (None, 'archive-only', None)
    return {'target': f'{platform}:{id}', 'enabled': entry.get('enabled', True),
            **{k: entry[k] for k in ('name','access','preset','workspace','session_mode') if k in entry},
            **behavior(platform, 'route_explain_fields', entry, default={}),
            **{k: entry[k] for k in ('preferred_agy_account',) if k in entry},
            'layers': {'route':entry.get('model'), 'platform':(table.defaults.get(platform) or {}).get('model'),
                       'global': table.data['model_roles']['default']},
            'effective': model, 'source': source, 'role': role}


def run(args):
    path, root, filename = settings(args)
    if args.command == 'route' and args.action == 'migrate-legacy':
        return migrate_command(args, path, root, filename)
    table = RouteTable(filename, root=root)
    if args.command == 'models':
        if args.action == 'set-role':
            def update(raw):
                doc = canonical_document(raw, root=root)
                doc['model_roles'][args.role] = cli_spec(args.spec)
                return doc
            edit_routes(filename, root, update)
        result = _status(table.data, root)
        if args.action == 'list':
            if args.live:
                import asyncio
                from .contracts import Session, Target
                from .model_selection import catalogs
                workspace = str(Path(root['data_dir']))
                roles = {r['effective']['harness']: r['effective'] for r in result}
                session = Session('models:list', Target('cli', 'local'), workspace, 'codex', None,
                                  {**root, 'harnesses': {**root.get('harnesses', {}), **roles}})
                models, notes = asyncio.run(catalogs(session))
                return {'models': models, 'notes': notes}
            specs = [r['effective'] for r in result]
            for platform in table.data.get('platforms', {}):
                for cid, entry in table.entries(platform, enabled_only=False).items():
                    if not entry.get('archive_only'):
                        specs.append(table.model(platform, cid)[0])
            unique = {(s['harness'], s['model'], s.get('provider'), s.get('effort')):s for s in specs}
            return {'models': list(unique.values())}
        return {'roles': result}
    if args.command == 'route':
        if args.action == 'list':
            return {'routes': [_explain(table, platform, key)
                               for platform in table.data.get('platforms', {})
                               for key in sorted(table.entries(platform, enabled_only=False))]}
        platform, id = target(args.target)
        if args.action == 'set-model':
            from .harness_registry import require_capabilities, access_level
            from .inspect_cli import capability_spec
            choice = None if args.spec == 'reset' else cli_spec(args.spec)
            document = deepcopy(table.data)
            adapter = activate(platform)
            candidate = document['platforms'][platform][adapter.route_collection].get(id)
            if choice is None and candidate:
                candidate.pop('model', None)
            effective = resolve_spec(choice, table.data['model_roles'])[0] if choice else resolve_effective_model(document, platform, id)[0]
            spec = capability_spec(root, table, effective, platform, id)
            require_capabilities(spec, access_level(spec), spec.get('required_features') or ())
            table.set_model(platform, id, choice)
        return _explain(table, platform, id)
    adapter = activate(args.command)
    return adapter.onboarding('route_command', args, root, filename)


def migrate_command(*args):
    from .route_migration import migrate_command as migrate
    return migrate(*args)


def doctor(root, data, path):
    from .route_migration import legacy_warnings
    warnings = legacy_warnings(root, data, path)
    for role in _status(data, root):
        if role['availability'] in ('executable unavailable', 'not listed in local model cache', 'unverified'):
            warnings.append(f"{role['role']}: {role['availability']}; run azimuthctl models status")
    return warnings


def register(sub):
    groups = {name: sub.add_parser(name, help=description) for name, description in (
        ('models', 'Inspect or edit configured model roles'), ('route', 'Inspect, edit or migrate platform routes'))}
    def action(group, name, help):
        children = commands.setdefault(group, groups[group].add_subparsers(dest='action', required=True)) if group not in commands else commands[group]
        parser = children.add_parser(name, help=help)
        parser.add_argument('--config', type=Path)
        parser.set_defaults(handler=run, json=True)
        return parser

    commands = {}
    action('models', 'status', 'Show effective roles and local availability evidence')
    action('models', 'list', 'List declared models, or query live catalogs').add_argument('--live', action='store_true')
    role = action('models', 'set-role', 'Change a role by name')
    role.add_argument('role')
    role.add_argument('spec')
    action('route', 'list', 'List configured Surface routes')
    action('route', 'show', 'Show declaration layers and effective model').add_argument('target')
    model = action('route', 'set-model', 'Set a model spec or reset to inheritance')
    model.add_argument('target')
    model.add_argument('spec')
    migrate = action('route', 'migrate-legacy', 'Make a read-only migration candidate and comparison')
    migrate.add_argument('--output', required=True, type=Path)
    migrate.add_argument('--audit-report', required=True, type=Path)
    migrate.add_argument('--markdown', type=Path)
    migrate.add_argument('--apply', action='store_true', help='Replace the configured route table in place')
    for adapter in adapters(discover=True):
        if adapter.onboarding:
            adapter.onboarding('route_options', action, groups, sub)
