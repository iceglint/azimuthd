"""Explicit CAS policy edits and behavior-only rollback."""
from copy import deepcopy
from dataclasses import asdict
import json
from pathlib import Path
import sqlite3

from .contracts import Target
from .live_policy import LivePolicy, PolicyWriter, PROTECTED, reject_protected
from .route_cli import settings, target


def _policy(root):
    if not root.get('live_policy_file'):
        raise ValueError('live_policy_file is not configured')
    return LivePolicy(root['live_policy_file'], platforms=root.get('live_policy_platforms', ()))


def _merge(block, patch):
    # JSON merge patch deletion and recursive object updates, RFC 7396.
    result = deepcopy(block)
    for key, value in patch.items():
        if value is None:
            result.pop(key, None)
        elif isinstance(value, dict):
            result[key] = _merge(result.get(key, {}) if isinstance(result.get(key), dict) else {}, value)
        else:
            result[key] = value
    return result


def behavior_rollback(current, historical):
    """Restore behavior while preserving current authority and observation grants."""
    result = deepcopy(historical)
    groups = result.setdefault('groups', {})
    for key in set(groups) | set(current.get('groups', {})):
        block = groups.setdefault(key, {})
        active = current.get('groups', {}).get(key, {})
        for protected in ('capabilities', 'observe', 'constraints'):
            block.pop(protected, None)
            if protected in active:
                block[protected] = deepcopy(active[protected])
    defaults = result.get('defaults', {})
    defaults.pop('constraints', None)
    if 'constraints' in current.get('defaults', {}):
        result.setdefault('defaults', {})['constraints'] = deepcopy(current['defaults']['constraints'])
    result['version'] = current['version'] + 1
    return result


def run(args):
    _, root, _ = settings(args)
    policy = _policy(root)
    if args.action == 'schema':
        from .spin_guard import DEFAULTS
        return {'fields': {name: asdict(declaration) for declarations in policy.declarations.values()
                           for name, declaration in declarations.items()},
                'inheritance': 'target > platform > global > default',
                'worker_spin_guard': DEFAULTS,
                'wide_scope': 'inheritable adapter fields, domains and worker_spin_guard',
                'protected': sorted(PROTECTED),
                'domains': 'defaults, platforms and groups: name -> tuning object',
                'constraints': 'defaults and groups: capability -> allowed values (server-only)',
                'patch_format': 'RFC 7396 JSON merge patch'}
    if args.action == 'explain':
        scope = Target(*target(args.target)) if args.target else None
        if args.domain:
            return policy.domain(args.domain, target=scope)
        if not scope:
            raise ValueError('target or --domain is required')
        return policy.explain(scope)
    patch = json.loads(args.patch) if args.action == 'patch' else None
    if patch is not None and not isinstance(patch, dict):
        raise ValueError('policy patch must be an object')
    if patch is not None:
        reject_protected(patch)
        for block in (patch.get('groups') or {}).values():
            if isinstance(block, dict) and {'model', 'effort'} & block.keys():
                raise ValueError('model and effort are configured through route set-model')
    db_path = root.get('db_path') or root.get('db') or Path(root['state_dir'])/'core.sqlite3'
    if args.dry_run:
        db = None
    else:
        db = sqlite3.connect(db_path, isolation_level=None)
    try:
        historical = None
        if args.action == 'rollback':
            with sqlite3.connect(Path(db_path).absolute().as_uri() + '?mode=ro', uri=True) as readonly:
                row = readonly.execute('SELECT document FROM live_policy_commits WHERE version=?', (args.version,)).fetchone()
                if row is None:
                    raise ValueError('policy rollback version not recorded')
                historical = json.loads(row[0])

        def mutate(prior):
            current = deepcopy(prior.value) if prior else {'version': 0, 'groups': {}}
            if historical is not None:
                result = behavior_rollback(current, historical)
            else:
                if 'version' in patch:
                    raise ValueError('version is assigned by CAS publication')
                result = _merge(current, patch)
                result["version"] = current["version"] + 1
            return json.dumps(result, ensure_ascii=False, allow_nan=False).encode()

        if args.dry_run:
            snapshot = policy.document.publish(mutate, expected_version=args.expected_version, dry_run=True)
            return {'dry_run': True, 'version': snapshot.version, 'document': snapshot.value}
        writer = PolicyWriter(policy, db)
        version = writer.publish_document(mutate, expected_version=args.expected_version)
        return {'version': version, 'action': args.action}
    finally:
        if db is not None:
            db.close()


def register(sub):
    parser = sub.add_parser('policy', help='Inspect or CAS-edit live behavior policy')
    actions = parser.add_subparsers(dest='action', required=True)
    for name in ('schema', 'explain', 'patch', 'rollback'):
        command = actions.add_parser(name)
        command.add_argument('--config', type=Path)
        command.add_argument('--json', action='store_true', default=True)
        command.set_defaults(handler=run)
        if name == 'explain':
            command.add_argument('target', nargs='?')
            command.add_argument('--domain')
        if name in {'patch', 'rollback'}:
            command.add_argument('--expected-version', type=int, required=True)
            command.add_argument('--dry-run', action='store_true')
        if name == 'patch':
            command.add_argument('patch', help='JSON merge patch for groups/defaults/platforms')
        if name == 'rollback':
            command.add_argument('version', type=int)
