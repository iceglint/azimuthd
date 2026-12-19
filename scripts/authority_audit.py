#!/usr/bin/env python3
"""Reject retired authorization mechanisms in Azimuthd production Python.

Run from any directory; no imports from the scanned tree, Git index, baseline
file or inline suppression. The same rules apply to the whole checkout and its
public projection. This is a structural regression check, not a proof that
every endpoint has the correct grant, target and lease checks.
"""

import argparse
import ast
from collections import defaultdict
from dataclasses import asdict, dataclass
import json
import os
from pathlib import Path
import re


ROOT = Path(__file__).resolve().parents[1]
AUDIENCE_BITS = {'public', 'semi_public'}
AUDIENCE_VARS = {'scope', 'audience', 'access', 'tier', 'trust_tier'}
AUDIENCE_CALLS = {'configured_field_access', 'field_access', 'access_level', 'Audience'}
ROUTE_MAPPING = re.compile(r'(?:cfg|config|route|entry|binding|session|live|field)(?:\b|_)', re.I)
OLD_SUBJECT_KEYS = {'private_owner_task', 'armed_principal', 'trust_lineage', 'c2c_provenance'}
RETIRED_SYMBOLS = {'TurnAccess', 'private_owner_task', 'execution_tier', 'access_for',
                   'MODEL_CATALOG_SERVICE', 'ServiceOperationDenied', 'turn_lineage'}
RETIRED_ENV_AND_WIRE = {
    'cortex_task_token', 'cortex_plugin_workspace', 'azimuth_public_session',
    'azimuth_semi_public_session', 'cortex_qq_forward_actors', 'cortex_qq_forward_sources',
    'x_cortex_task', 'x_cortex_service',
}
LEGACY_SUBJECT_SQL = re.compile(
    r'\b(?:where|and|or|on)\s+\(*\s*(?:[a-z_]+\.)?'
    r'(?:json_extract\s*\([^,]+,\s*[\"\']\$\.)?'
    r'(?:armed_principal|trust_lineage|c2c_provenance)(?:[\"\']\s*\))?\s*'
    r'(?:[<>=!]|\b(?:not\s+)?(?:in|is|like)\b)', re.I)
KEY_METHODS = {'get', 'setdefault', 'pop', '__getitem__', '__setitem__', '__contains__'}
SCOPES = (ast.Module, ast.ClassDef, ast.FunctionDef, ast.AsyncFunctionDef, ast.Lambda,
          ast.ListComp, ast.SetComp, ast.DictComp, ast.GeneratorExp)
SERVICE_SELECTORS = {'caller_service', 'service_name', 'service_id', 'caller_service_name'}
ACL_FIELDS = {'subjects', 'minted_by_lineage', 'target_routes_json', 'allowed_actions_json'}


@dataclass(frozen=True, order=True)
class Finding:
    path: str
    line: int
    column: int
    code: str
    message: str


def name(node):
    if isinstance(node, ast.arg):
        return node.arg
    if isinstance(node, ast.Name):
        return node.id
    if isinstance(node, ast.Attribute):
        return node.attr
    return ''


def items(node):
    if isinstance(node, (ast.Set, ast.List, ast.Tuple)):
        return node.elts
    if isinstance(node, ast.Dict):
        return [key for key in node.keys if key is not None]
    return ()


def key_access(node):
    if isinstance(node, ast.Subscript):
        return node.value, node.slice
    if isinstance(node, ast.Call) and isinstance(node.func, ast.Attribute):
        if node.func.attr in KEY_METHODS and node.args:
            return node.func.value, node.args[0]
    return None, None


class Source:
    def __init__(self, path, tree):
        self.path = path
        self.nodes = list(ast.walk(tree))
        self.parents = {kid: parent for parent in self.nodes for kid in ast.iter_child_nodes(parent)}
        self.bindings = defaultdict(list)
        for node in self.nodes:
            if isinstance(node, (ast.Assign, ast.AnnAssign, ast.NamedExpr)):
                targets = node.targets if isinstance(node, ast.Assign) else (node.target,)
                for target in targets:
                    if isinstance(target, ast.Name):
                        self.bindings[self.scope(node), target.id].append(node.value)
            elif isinstance(node, ast.arg):
                self.bindings[self.scope(node), node.arg].append(None)
            elif isinstance(node, (ast.Import, ast.ImportFrom)):
                for item in node.names:
                    self.bindings[self.scope(node), item.asname or item.name.split('.')[0]].append(None)

    def ancestors(self, node):
        while node in self.parents:
            node = self.parents[node]
            yield node

    def scope(self, node):
        return next((p for p in self.ancestors(node) if isinstance(p, SCOPES)), None)

    def resolve(self, node):
        """Follow simple single-binding aliases without traversing calls/imports."""
        visited = set()
        while isinstance(node, ast.Name) and node not in visited:
            visited.add(node)
            values = next((self.bindings[p, node.id] for p in self.ancestors(node)
                           if isinstance(p, SCOPES) and (p, node.id) in self.bindings), [])
            if len(values) != 1 or values[0] is None:
                break
            value = values[0]
            if value in self.ancestors(node) or (value.lineno, value.col_offset) >= (
                    node.lineno, node.col_offset):
                break
            node = value
        return node

    def literal(self, node):
        node = self.resolve(node)
        if isinstance(node, ast.Constant):
            return node.value
        if isinstance(node, ast.BinOp) and isinstance(node.op, ast.Add):
            lhs, rhs = self.literal(node.left), self.literal(node.right)
            if isinstance(lhs, str) and isinstance(rhs, str):
                return lhs + rhs
        return None

    def keys(self, node):
        if isinstance(node, ast.Name) and node.id in {'AUDIENCES', 'AUDIENCE_BITS'}:
            return set(AUDIENCE_BITS) | {'private'}
        node = self.resolve(node)
        if isinstance(node, ast.Name) and node.id in {'AUDIENCES', 'AUDIENCE_BITS'}:
            return set(AUDIENCE_BITS) | {'private'}
        if isinstance(node, ast.IfExp):
            return self.keys(node.body) | self.keys(node.orelse)
        if isinstance(node, ast.Call):
            fn = name(node.func)
            if fn in AUDIENCE_CALLS:
                return set(AUDIENCE_BITS) | {'private'}
            if fn in {'min', 'max'} and node.args:
                return set().union(*(self.keys(arg) for arg in node.args))
            if fn in {'set', 'frozenset', 'tuple', 'list'} and node.args:
                return self.keys(node.args[0])
        values = items(node)
        return {value for part in (values or (node,)) if isinstance(value := self.literal(part), str)}

    def _compared_with_audience(self, var_name, node):
        audience_literals = AUDIENCE_BITS | {'private'}
        for parent in self.ancestors(node):
            if isinstance(parent, ast.If):
                for sub in ast.walk(parent.test):
                    if isinstance(sub, ast.Compare):
                        operands = [sub.left, *sub.comparators]
                        if any(isinstance(op, ast.Name) and op.id == var_name for op in operands):
                            if any((self.keys(op) & audience_literals) for op in operands):
                                return True
            if isinstance(parent, SCOPES):
                break
        return False

    def legacy_boolean_keys(self, node):
        keys = self.keys(node) & AUDIENCE_BITS
        if not keys and isinstance(node, ast.Name):
            for parent in self.ancestors(node):
                if isinstance(parent, (ast.For, ast.AsyncFor)) and name(parent.target) == node.id:
                    return self.keys(parent.iter) & AUDIENCE_BITS
                if isinstance(parent, (ast.ListComp, ast.GeneratorExp, ast.SetComp, ast.DictComp)):
                    for generator in parent.generators:
                        if name(generator.target) == node.id:
                            return self.keys(generator.iter) & AUDIENCE_BITS
                if isinstance(parent, SCOPES):
                    break
        if not keys and isinstance(node, ast.Name):
            if node.id in AUDIENCE_VARS or self._compared_with_audience(node.id, node):
                parent = self.parents.get(node)
                # Flag dynamic boolean writes such as cfg[scope] = True / cfg.setdefault(scope, True).
                if isinstance(parent, ast.Subscript) and parent.slice is node and isinstance(parent.ctx, ast.Store):
                    stmt = self.parents.get(parent)
                    assigned = getattr(stmt, 'value', None)
                    if isinstance(assigned, ast.Constant) and type(assigned.value) is bool:
                        return set(AUDIENCE_BITS)
                if (isinstance(parent, ast.Call) and isinstance(parent.func, ast.Attribute)
                        and parent.func.attr in {'setdefault', '__setitem__'} and len(parent.args) >= 2
                        and parent.args[0] is node and isinstance(parent.args[1], ast.Constant)
                        and type(parent.args[1].value) is bool):
                    return set(AUDIENCE_BITS)
        return keys

    def migration_read(self, node):
        # Old persisted fields may only be interpreted by specific migration
        # functions. Keeping old SQLite columns/DDL alone grants nothing.
        scope = self.scope(node)
        while isinstance(scope, (ast.ListComp, ast.SetComp, ast.DictComp, ast.GeneratorExp)):
            scope = self.scope(scope)
        if (self.path, getattr(scope, 'name', '')) in MIGRATION_READERS:
            return True
        if (self.path == 'src/azimuthd/core/runtime/sessions/store.py'
                and getattr(scope, 'name', '') == '_migrate_schema'):
            # v20->v21 conversion only, not the rest of the Store migration
            # function and not any new migration that happens to copy an ACL.
            return any(isinstance(parent, ast.If)
                       and ast.unparse(parent.test) == 'not self._has_schema_version(21)'
                       for parent in self.ancestors(node) if parent is not scope)
        return False

    def is_guard(self, node):
        child = node
        for parent in self.ancestors(node):
            if (isinstance(parent, (ast.If, ast.IfExp, ast.While, ast.Assert)) and parent.test is child
                    or isinstance(parent, ast.comprehension) and child in parent.ifs
                    or isinstance(parent, ast.match_case) and parent.guard is child
                    or isinstance(parent, (ast.Compare, ast.BoolOp))
                    or isinstance(parent, ast.UnaryOp) and isinstance(parent.op, ast.Not)
                    or isinstance(parent, ast.Call) and name(parent.func) == 'bool'):
                return True
            if isinstance(parent, (ast.stmt, ast.Lambda)):
                break
            child = parent
        return False

    def old_subject_predicate(self, node, field):
        if field != 'c2c_provenance':
            return self.is_guard(node)
        # Copying provenance as audit metadata (if provenance: copy it) is
        # not an authority decision. Interpreting its values as roles is.
        return any(isinstance(parent, (ast.Compare, ast.Match))
                   for parent in self.ancestors(node) if not isinstance(parent, SCOPES))

    def service_value(self, node):
        if name(node) in SERVICE_SELECTORS:
            return True
        node = self.resolve(node)
        if name(node) in SERVICE_SELECTORS:
            return True
        _, key = key_access(node)
        if self.literal(key) in SERVICE_SELECTORS:
            return True
        if isinstance(node, ast.Attribute) and node.attr == 'name':
            return name(node.value) in {'service', 'service_identity', 'identity', 'principal'}
        if isinstance(node, ast.Call) and isinstance(node.func, ast.Attribute):
            if node.func.attr in {'removeprefix', 'partition', 'split'} and node.args:
                return self.literal(node.args[0]) in {'service:', ':'} and (
                    node.func.attr == 'removeprefix' or name(node.func.value) in {'principal', 'authority'})
        if isinstance(node, ast.IfExp):
            return self.service_value(node.body) or self.service_value(node.orelse)
        return False

    def fixed_service(self, node):
        # A constant (including a constant set), not a per-record selector.
        if any(value and value not in {'service', 'owner', 'human', 'unverified', 'collaborator'}
               for value in self.keys(node)):
            return True
        node = self.resolve(node)
        if items(node):
            return any(self.fixed_service(part) for part in items(node))
        return bool(re.fullmatch(r'(?:[A-Z][A-Z_]*_SERVICE(?:_NAME|_ID)?|SERVICE(?:_NAME|_ID)?)', name(node))
                    or isinstance(node, ast.Call) and name(node.func).endswith('_service') and not node.args)

    def credential_removal(self, node):
        """Dropping a stale value is not accepting or minting that credential."""
        parent = self.parents.get(node)
        if isinstance(parent, ast.Call):
            if name(parent.func) == 'discard_env' and len(parent.args) > 1 and parent.args[1] is node:
                return True
            if (isinstance(parent.func, ast.Attribute) and parent.func.attr == 'pop'
                    and name(parent.func.value) in {'env', 'environ'}
                    and parent.args and parent.args[0] is node):
                return True
        if isinstance(parent, (ast.Tuple, ast.List)):
            loop = self.parents.get(parent)
            if isinstance(loop, ast.For) and loop.iter is parent and len(loop.body) == 1 and not loop.orelse:
                statement = loop.body[0]
                if isinstance(statement, ast.Expr) and isinstance(statement.value, ast.Call):
                    call = statement.value
                    return (name(call.func) == 'discard_env' and len(call.args) == 2
                            and name(loop.target) == name(call.args[1]) != '')
        return False

    def findings(self):
        result = set()

        def emit(node, code, msg):
            result.add(Finding(self.path, node.lineno, node.col_offset + 1, code, msg))

        asset_module = any('asset' in p for p in self.path.split('/'))
        for node in self.nodes:
            label = getattr(node, 'name', '') if isinstance(node, (ast.alias, ast.ClassDef, ast.FunctionDef,
                                                                  ast.AsyncFunctionDef)) else name(node)
            if label in RETIRED_SYMBOLS or (label == 'owner' and isinstance(node, ast.Attribute)
                                            and name(node.value) in {'access', 'turn_access'}):
                emit(node, 'AG002', f'retired authority symbol {label}; consume the admitted TurnGrant')
            if label == 'TIERS' and ('host_plugins' in self.path.split('/') or
                                     isinstance(node, ast.alias) and node.name == 'TIERS'
                                     and (getattr(self.parents[node], 'module', '') or '').endswith('host_registry')):
                emit(node, 'AG004', 'plugin tier ACL; derive exposure from TurnGrant')
            if isinstance(node, ast.alias) and label == 'operation_allowed':
                module = getattr(self.parents[node], 'module', '') or ''
                if module.endswith('service_auth'):
                    emit(node, 'AG003', 'service HTTP operation allowlist; use delegated TurnGrant actions')
            if label == 'operation_allowed' and self.path.endswith('/authority/identity/service_auth.py'):
                emit(node, 'AG003', 'service HTTP operation allowlist; use delegated TurnGrant actions')

            if isinstance(node, (ast.Constant, ast.BinOp)):
                value = self.literal(node)
                if isinstance(value, str):
                    if (value.casefold().replace('-', '_') in RETIRED_ENV_AND_WIRE
                            and not self.credential_removal(node)):
                        emit(node, 'AG005', 'retired authorization environment/header; use the canonical grant protocol')
                    if value.rsplit('/', 1)[-1] == 'plugin-policy.json':
                        emit(node, 'AG004', 'retired plugin policy file; derive exposure from TurnGrant')

            container, key = key_access(node)
            field = self.literal(key)
            bits = self.legacy_boolean_keys(key) if key is not None else set()
            removed = (isinstance(node, ast.Call) and name(node.func) == 'pop'
                       and isinstance(self.parents.get(node), ast.Expr))
            if bits and not removed and not self.migration_read(node):
                # A keyed lookup used as opaque data (e.g. indexed bins) is
                # not a boolean route flag. Detect configuration access,
                # mapping accessors and explicit boolean subscript stores.
                parent = self.parents.get(node)
                assigned = getattr(parent, 'value', None)
                if (ROUTE_MAPPING.search(ast.unparse(container)) or isinstance(node, ast.Call)
                        or isinstance(node.ctx, ast.Store) and isinstance(assigned, ast.Constant)
                        and type(assigned.value) is bool):
                    emit(node, 'AG001', f'legacy {"/".join(sorted(bits))} flag; '
                                        'use Audience for disclosure, TurnGrant for authority')
            if isinstance(node, ast.Call) and any(kw.arg in AUDIENCE_BITS for kw in node.keywords):
                if name(node.func) == 'dict' or (isinstance(node.func, ast.Attribute)
                        and node.func.attr == 'update' and ROUTE_MAPPING.search(ast.unparse(node.func.value))):
                    emit(node, 'AG001', 'legacy audience flag write; use normalized Audience')
            if isinstance(node, ast.Dict) and any(self.literal(k) in AUDIENCE_BITS and
                    isinstance(v, ast.Constant) and type(v.value) is bool
                    for k, v in zip(node.keys, node.values) if k is not None):
                emit(node, 'AG001', 'legacy audience boolean in a mapping; use normalized Audience')
            if isinstance(field, str) and field in OLD_SUBJECT_KEYS and not self.migration_read(node):
                if self.old_subject_predicate(node, field):
                    emit(node, 'AG002', f'{field} used as an authority predicate; consume TurnGrant')
            if label in OLD_SUBJECT_KEYS - RETIRED_SYMBOLS and self.old_subject_predicate(node, label) and not self.migration_read(node):
                emit(node, 'AG002', f'{label} used as an authority predicate; consume TurnGrant')
            if isinstance(node, (ast.arg, ast.keyword)) and node.arg in RETIRED_ENV_AND_WIRE:
                emit(node, 'AG005', 'retired authorization environment/header; use the canonical grant protocol')

            # Service 'operations' is not the plugin method catalog.
            if field == 'operations' and (
                    self.path.endswith('/authority/identity/service_auth.py') or
                    name(container) in {'service_config', 'service_spec', 'registered_service'} or
                    isinstance(container, ast.Call) and name(container.func) == 'registered_service'):
                emit(node, 'AG003', 'service HTTP operation allowlist; use delegated TurnGrant actions')

            if isinstance(node, ast.Compare):
                operands = [node.left, *node.comparators]
                for lhs, op, rhs in zip(operands, node.ops, operands[1:]):
                    if (self.service_value(lhs) and self.fixed_service(rhs)
                            or self.service_value(rhs) and self.fixed_service(lhs)):
                        emit(node, 'AG003', 'concrete service identity used in a branch; delegate authority through TurnGrant')
                    if isinstance(op, (ast.In, ast.NotIn)) and not self.migration_read(node):
                        value = self.literal(lhs)
                        if value in AUDIENCE_BITS and name(rhs) in {'cfg', 'config', 'route', 'entry', 'binding'}:
                            emit(node, 'AG001', 'legacy audience flag membership; use the normalized audience')
            if isinstance(node, ast.Match) and self.service_value(node.subject):
                if any(self.fixed_service(pattern.value)
                       for case in node.cases for pattern in ast.walk(case.pattern)
                       if isinstance(pattern, ast.MatchValue)):
                    emit(node, 'AG003', 'concrete service identity used in a match; delegate through TurnGrant')

            asset_acl = (isinstance(field, str) and field in ACL_FIELDS
                         or asset_module and isinstance(node, ast.Dict) and self.keys(node) & ACL_FIELDS
                         or isinstance(node, ast.Constant) and isinstance(node.value, str)
                         and re.search(r'\b(?:minted_by_lineage|target_routes_json|allowed_actions_json)\b', node.value))
            if asset_acl and (asset_module or 'asset' in name(container).lower()):
                if not self.migration_read(node):
                    emit(node, 'AG006', 'parallel asset ACL/ledger; use grant asset scopes and the provider protocol')
            if isinstance(node, ast.Constant) and isinstance(node.value, str) and not self.migration_read(node):
                # A SQL authorization predicate is no less a predicate than Python.
                if (re.match(r'\s*(?:select|update|delete|with)\b', node.value, re.I)
                        and LEGACY_SUBJECT_SQL.search(node.value)):
                    emit(node, 'AG002', 'legacy subject predicate in SQL; use the verified grant binding')
        return sorted(result)


# Intentionally no wildcard, line-level ignore, or compatibility-file exemption.
# Add only a verified, narrow function that converts trusted historical inputs.
MIGRATION_READERS = frozenset({
    ('src/azimuthd/tools/process/route_metadata.py', 'migrate_route_access'),
    ('src/azimuthd/core/storage/task_authority.py', 'import_v21_obligations'),
})


def check_source(path, source):
    try:
        tree = ast.parse(source, filename=path)
    except SyntaxError as exc:
        return [Finding(path, exc.lineno or 1, exc.offset or 1, 'AG000', exc.msg)]
    return Source(path, tree).findings()


def production_files(root):
    """Walk shipped source and operational entrypoints, without requiring Git."""
    for directory in ('src', 'extensions', 'bin', 'deploy', 'tools', 'packages'):
        for base, dirs, files in os.walk(root / directory):
            dirs[:] = sorted(set(dirs) - {
                'test', 'tests', 'fixtures', '__pycache__', 'node_modules', 'dist', 'build', '.venv'})
            for filename in sorted(files):
                path = Path(base) / filename
                if not path.is_file() or filename.startswith('test_'):
                    continue
                if path.suffix == '.py':
                    yield path
                elif directory == 'bin':
                    with path.open('rb') as stream:
                        first = stream.readline(512)
                    if first.startswith(b'#!') and b'python' in first:
                        yield path



def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument('--root', type=Path, default=ROOT, help='full checkout or public source root')
    parser.add_argument('--json', action='store_true', help='emit structured diagnostics')
    args = parser.parse_args(argv)
    if not (args.root / 'src/azimuthd').is_dir():
        parser.error('--root must contain src/azimuthd')
    findings, count = [], 0
    for path in production_files(args.root):
        relative = path.relative_to(args.root).as_posix()
        findings.extend(check_source(relative, path.read_bytes()))
        count += 1
    findings.sort()
    if args.json:
        print(json.dumps({'files': count, 'findings': [asdict(f) for f in findings]}, indent=2))
    else:
        for f in findings:
            print(f'{f.path}:{f.line}:{f.column}: {f.code} {f.message}')
        print(f'authority audit: {count} production Python files, {len(findings)} findings')
    return int(bool(findings))


if __name__ == '__main__':
    raise SystemExit(main())
