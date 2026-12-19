#!/usr/bin/env python3
"""Audit a release tree without loading its adapters or any host configuration."""
import argparse
import ast
import base64
import csv
import hashlib
import io
import stat
import tarfile
import textwrap
import tomllib
import json
from pathlib import Path
import re
import subprocess
import sys
from zipfile import ZipFile


ROOT = Path(__file__).resolve().parents[1]
ADAPTERS = {'cortex_slack', 'cortex_qq', 'azimuthd.surfaces.slack', 'azimuthd.surfaces.qq'}
CORE = {'azimuthd_tools', 'cortex', 'cortex_harness', 'cortex_input', 'cortex_router',
        'azimuthd', 'azimuthd.core', 'azimuthd.harnesses', 'azimuthd.router', 'azimuthd.tools'}
OFFICIAL_PLUGINS = {'cortex_plugins', 'azimuthd.plugins'}
SOURCE_PACKAGES = {
    'azimuthd', 'azimuthd_tools', 'azimuthd_site', 'cortex', 'cortex_harness', 'cortex_im',
    'cortex_input', 'cortex_plugins', 'cortex_qq', 'cortex_router', 'cortex_slack',
}
PLATFORM_MIGRATION_ALLOWLIST = {
    'src/cortex/migration.py',
    'src/cortex/route_migration.py',
    'src/cortex/runtime/selector_migration.py',
}
_MIGRATION_RETIREMENT = re.compile(
    r'(?im)^\s*#.*\bRetire in v(?:0\.8\.0|1\.0\.0) when .+\.$'
)
PUBLIC_TREES = ('src', 'packages', 'deploy', 'docs', 'examples', '.github')
PUBLIC_TESTS = (
    'tests/integration/test_upgrade_rehearsal.py',
    'tests/core/test_router_policy.py',
    'tests/core/test_d3_model_policy.py',
    'tests/harnesses/test_native_audio_policy.py',
    'tests/surfaces/slack/test_slack_goal_canvas_links.py',
    'tests/core/test_context_idle_policy.py',
    'tests/contracts/test_live_policy_e2e.py',
    'tests/harnesses/test_bwrap_sandbox.py',
    'tests/core/test_d2_authority.py',
    'tests/core/test_d2_v4_sandbox.py',
    'tests/core/test_d2_v4_migration.py',
    'tests/harnesses/test_harness_conformance.py',
    'tests/core/test_im_inbound.py',
    'tests/core/test_route_view.py',
    'tests/core/test_surface_send_options.py',
    'tests/core/test_surface_custom_e2e.py',
    'tests/core/test_surface_spi.py',
    'tests/legacy/test_surface_spi_migration.py',
    'tests/harnesses/test_claude_harness.py',
    'tests/core/test_onboarding_and_mock.py',
    'tests/core/test_startup_plan.py',
    'tests/integration/test_web_service.py',
    'tests/core/test_hardening_contract.py',
    'tests/surfaces/slack/test_slack_member_roles.py',
    'tests/core/test_update.py',
    'tests/surfaces/qq/test_qq_local_gateway.py',
    'tests/core/test_installed_service.py',
    'tests/core/test_calibration.py',
    'tests/core/test_self_help.py',
    'tests/core/test_task_mcp_startup.py',
    'tests/integration/test_public_snapshot.py',
    'tests/core/test_render_runtime_and_plugin.py',
    'tests/core/test_policy_packs.py',
    'tests/plugins/test_preference_cli.py',
    'tests/core/test_events_sdk.py',
    'tests/support/event_support.py',
    'tests/core/test_event_combinators.py',
    'tests/core/test_event_waitpoints_latch.py',
    'tests/core/test_events_publisher_lost_and_health.py',
    'tests/core/test_events_sync_wait_yield.py',
    'tests/core/test_session_subscription_settlement.py',
    'tests/plugins/test_plugins_sdk.py',
    'tests/plugins/test_plugin_registry.py',
    'tests/plugins/test_example_plugins.py',
    'tests/core/test_wakeup_new_thread.py',
    'tests/plugins/test_deferred_revisit_plugin.py',
    'tests/core/test_bundled_cli_and_presets.py',
    'tests/tools/test_trace_v5.py',
    'tests/plugins/test_dreaming_engine.py',
    'tests/integration/test_release_audit.py',
    'tests/core/test_routes_v3.py',
    'tests/integration/test_release_security_boundaries.py',
    'tests/core/test_platform_registry.py',
    'tests/surfaces/slack/test_slack_listener_boundary.py',
    'tests/core/test_runtime_generation.py',
    'tests/integration/test_stage1_recovery.py',
    'tests/integration/test_stage1_router.py',
    'tests/integration/test_stage2a_gate.py',
    'tests/surfaces/qq/test_qq_public_filesystem_policy.py',
    'tests/integration/test_stage2b_probe.py',
    'tests/integration/test_stage2b_managed.py',
    'tests/integration/test_stage3a_boundaries.py',
)
PUBLIC_FILES = (
    'scripts/smoke_upgrade.py',
    'docs/upgrade-rehearsal.md',
    'docs/memory.md',
    'docs/model-router.md',
    'bin/azimuth-harness-ci-check',
    'bin/azimuthd-surface-verify',
    'bin/azimuth-claude-smoke',
    '.gitignore',
    '.dockerignore',
    'pyproject.toml',
    'LICENSE',
    'README.md',
    'README.zh.md',
    'llms.txt',
    'CONTRIBUTING.md',
    'SECURITY.md',
    'Dockerfile',
    'docker-compose.yml',
    'scripts/release_audit.py',
    'scripts/verify_publish_artifacts.py',
    'scripts/smoke_update.py',
    'scripts/smoke_install.py',
    'scripts/smoke_qq_wheel.py',
    'tests/fixtures/cortex/scope_app_server.py',
    'bin/cortex-task-mcp.py',
    'scripts/export_public_snapshot.py',
    'tests/support/suite_env.py',
    'tests/support/opencode_wire.py',
    *PUBLIC_TESTS,
)
_DIST_INFO = re.compile(r'azimuthd-[A-Za-z0-9_.+-]+\.dist-info')
# Optional release-specific vocabulary is supplied outside the exported tree.
_external_pattern_file = ROOT / "scripts/release-private-pattern.txt"
_PLACEHOLDER_AUTHOR = r"release@example\.invalid"
_generic = r"/home/[A-Za-z0-9_.-]+/|(?<![A-Z0-9])[TCUGDW]0C[A-Z0-9]{8}(?![A-Z0-9])"
_external_patterns = (_external_pattern_file.read_text(encoding="utf-8").strip()
                      if _external_pattern_file.is_file() else "")
PRIVATE = re.compile("|".join(filter(None, (_generic, _PLACEHOLDER_AUTHOR, _external_patterns))), re.I)


def uses_public_manifest(document):
    return (document['tool']['hatch']['build'].get('hooks', {})
            .get('custom', {}).get('path') == 'scripts/hatch_public_members.py')


def declared_members(document, target, *, manifest_text=None):
    if uses_public_manifest(document):
        from runpy import run_path
        if manifest_text is None:
            raise ValueError('public source manifest required')
        parser = run_path(str(ROOT / 'scripts/package_members.py'))['parse_manifest']
        return frozenset(parser(manifest_text, target))
    members = document['tool']['hatch']['build']['targets'][target]['only-include']
    if (not members or len(set(members)) != len(members)
            or any(Path(name).is_absolute() or Path(name).as_posix() != name
                   or any(part in {'.', '..'} for part in Path(name).parts)
                   or any(char in name for char in '*?[\\') for name in members)):
        raise ValueError(f'{target}: expected unique exact relative member paths')
    return frozenset(members)


def members_for(root, target='sdist'):
    document = tomllib.loads((root/'pyproject.toml').read_text())
    text = (root/'scripts/public-members.txt').read_text() if uses_public_manifest(document) else None
    return declared_members(document, target, manifest_text=text)


def public_path(path):
    return path.as_posix() in members_for(ROOT)


def regular_contents(root, members):
    result = {}
    for name in sorted(members):
        path = root / name
        if any(parent.is_symlink() for parent in (path, *path.parents) if parent.is_relative_to(root) and parent != root):
            raise ValueError(f'non-regular public member: {name}')
        result[name] = path.read_bytes()
    return result


def privacy_findings(rel, data):
    file = rel.as_posix()
    # The official example shares a name with a deployment label. Only its
    # own files, public guide links and fixture may use the plain name.
    review_example = "independent-" "review"
    portable = re.sub(r"^azimuthd-[^/]+/", "", file)
    official_example = portable in {
        "docs/writing-plugins.md", "docs/writing-plugins.zh.md",
        "examples/plugins/README.md", "tests/plugins/test_example_plugins.py",
    } or portable.startswith(f"examples/plugins/{review_example}/")

    example_member_paths = {
        f'examples/plugins/{review_example}/{leaf}'
        for leaf in ('PLUGIN.md', 'README.md', 'azimuth-' + review_example, 'plugin.json')
    }

    def private(value):
        return any(not official_example or match.group().lower() != review_example
                   for match in PRIVATE.finditer(value))

    issues = [dict(kind="privacy", file=file, line=0)] if private(file) else []
    issues.extend(dict(kind="privacy", file=file, line=n)
                  for n, line in enumerate(data.decode("utf-8", "replace").splitlines(), 1)
                  if private(line) and not (
                      (portable == 'pyproject.toml' and line.strip() in {
                          f'"{path}",' for path in example_member_paths
                      }) or (portable == 'scripts/public-members.txt' and line in example_member_paths)
                  ))
    return issues


def workflow_yaml_findings(rel, data):
    import yaml

    try:
        workflow = yaml.safe_load(data)
    except (yaml.YAMLError, ValueError) as exc:
        mark = getattr(exc, 'problem_mark', None)
        return [dict(kind='workflow_yaml_syntax', file=rel.as_posix(),
                     line=mark.line + 1 if mark is not None else 0)]
    if not isinstance(workflow, dict):
        return [dict(kind='workflow_yaml_not_mapping', file=rel.as_posix(), line=0)]
    return []


def _source_imports(node):
    """Return absolute source package names imported by one AST node."""
    if isinstance(node, ast.Import):
        candidates = [item.name for item in node.names]
    elif isinstance(node, ast.ImportFrom) and not node.level:
        candidates = [node.module or '']
    elif isinstance(node, ast.Call) and node.args and isinstance(node.args[0], ast.Constant):
        function = node.func
        name = function.id if isinstance(function, ast.Name) else function.attr if isinstance(function, ast.Attribute) else ''
        if name not in {'__import__', 'import_module'} or not isinstance(node.args[0].value, str):
            return ()
        candidates = [node.args[0].value]
    else:
        return ()
    return tuple(candidates)


def _platform_branch_nodes(tree):
    """Reject platform selection in control flow, comparisons and comprehensions."""
    nodes = []

    def platform_selector(expression):
        for part in ast.walk(expression):
            if isinstance(part, ast.Constant) and isinstance(part.value, (str, bytes)):
                value = part.value.decode('utf-8', errors='replace') if isinstance(part.value, bytes) else part.value
                if re.match(r'^(?:cortex[_.-])?(?:qq|slack)(?:$|[-_:.\s])', value, re.IGNORECASE):
                    return True
            name = part.id if isinstance(part, ast.Name) else part.attr if isinstance(part, ast.Attribute) else ''
            if re.match(r'^(?:qq|slack)(?:$|_)', name):
                return True
        return False

    for node in ast.walk(tree):
        expressions = []
        if isinstance(node, (ast.If, ast.IfExp, ast.While, ast.Assert)):
            expressions = [node.test]
        elif isinstance(node, (ast.Compare, ast.BoolOp)):
            expressions = [node]
        elif isinstance(node, ast.Dict):
            expressions = [key for key in node.keys if key is not None]
        elif isinstance(node, (ast.For, ast.AsyncFor)):
            expressions = [node.iter]
        elif isinstance(node, ast.comprehension):
            expressions = [node.iter, *node.ifs]
        elif isinstance(node, ast.Match):
            expressions = [case.pattern for case in node.cases]
        elif isinstance(node, ast.Subscript):
            expressions = [node.slice]
        elif isinstance(node, ast.Call):
            if isinstance(node.func, ast.Attribute) and node.func.attr in {'get', 'pop', 'setdefault'} and node.args:
                expressions = [node.args[0]]
            elif isinstance(node.func, ast.Name) and node.func.id in {'getattr', 'hasattr', 'setattr', 'delattr'} and len(node.args) >= 2:
                expressions = [node.args[1]]
        if any(platform_selector(expression) for expression in expressions):
            # comprehension nodes lack their own source coordinate.
            coordinate = getattr(node, 'lineno', None)
            if coordinate is not None:
                nodes.append(node)
            else:
                nodes.extend(expression for expression in expressions if hasattr(expression, 'lineno')
                             and platform_selector(expression))
    nodes.extend(_dict_dispatch_nodes(tree, platform_selector))
    return sorted({node.lineno: node for node in nodes}.values(), key=lambda node: node.lineno)


_DAG = {
    'tools': set(),
    'core': {'tools'},
    'router': {'core', 'tools'},
    'im': {'core', 'tools'},
    'surfaces': {'core', 'im', 'tools'},
    'harnesses': {'core', 'tools'},
    'plugins': {'core', 'tools'},
}
_CORE_PRIVATE = frozenset({
    'store', 'runner', 'turn_pipeline', 'service', 'service_workers',
    'runtime.sessions.store', 'runtime.turns.runner', 'runtime.turns.turn_pipeline',
    'host.composition.ledger', 'host.composition.worker', 'host.composition.service',
    'host.composition.service_workers',
})
_CUSTODY_SQL = re.compile(
    r'\b(?:from|join|into|update)\s+(main\.)?'
    r'(sessions|inbox|turns|outputs|deliveries|delivery_parts|wakeups|workers|imports|leases|incidents|calibration_drafts)\b',
    re.IGNORECASE,
)
_TRANSITION_SUPPORT = frozenset({'azimuthd._legacy'})
_SHIMS = SOURCE_PACKAGES - {'azimuthd', 'azimuthd_site'}


def _relative_targets(node, module, is_package):
    if isinstance(node, ast.ImportFrom):
        base = node.module or ''
        if node.level:
            package = module.split('.') if is_package else module.split('.')[:-1]
            if node.level > len(package):
                return ()
            base = '.'.join(filter(None, ('.'.join(package[:len(package) + 1 - node.level]), base)))
        return (base, *(f'{base}.{item.name}' for item in node.names if item.name != '*'))
    return _source_imports(node)


def _shim_is_thin(tree):
    body = tree.body[1:] if ast.get_docstring(tree) else tree.body
    if len(body) != 2 or not isinstance(body[0], ast.ImportFrom) or body[0].module != 'azimuthd._legacy':
        return False
    imports = [(item.name, item.asname) for item in body[0].names]
    stmt = body[1]
    if imports == [('package', None)] and isinstance(stmt, ast.Assign):
        if len(stmt.targets) != 1 or ast.unparse(stmt.targets[0]) != '(__getattr__, __dir__)':
            return False
        call = stmt.value
        helper = 'package'
    elif imports == [('forward', None)] and isinstance(stmt, ast.Expr):
        call = stmt.value
        helper = 'forward'
    else:
        return False
    return (isinstance(call, ast.Call) and isinstance(call.func, ast.Name) and call.func.id == helper
            and len(call.args) == 2 and not call.keywords
            and isinstance(call.args[0], ast.Name) and call.args[0].id == '__name__'
            and isinstance(call.args[1], ast.Constant) and isinstance(call.args[1].value, str)
            and call.args[1].value.split('.')[:1] == ['azimuthd']
            and call.args[1].value.split('.')[1:2] in ([layer] for layer in _DAG))


def _local_alias_scopes(scope, identifies, inherited=frozenset()):
    """Collect simple may-aliases within each scope without evaluating Python."""
    nested, nodes, bindings = [], [], {}
    pending = list(ast.iter_child_nodes(scope))
    while pending:
        node = pending.pop()
        if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef, ast.ClassDef, ast.Lambda)):
            nested.append(node)
            continue
        nodes.append(node)
        pending.extend(ast.iter_child_nodes(node))
        if isinstance(node, ast.Assign):
            targets, value = node.targets, node.value
        elif isinstance(node, ast.AnnAssign):
            targets, value = [node.target], node.value
        elif isinstance(node, ast.withitem):
            targets, value = [node.optional_vars], node.context_expr
        else:
            continue
        for target in targets:
            if isinstance(target, ast.Name):
                bindings.setdefault(target.id, []).append(value)
    shadowed = set(bindings)
    if isinstance(scope, (ast.FunctionDef, ast.AsyncFunctionDef, ast.Lambda)):
        shadowed.update(node.arg for node in ast.iter_child_nodes(scope.args) if isinstance(node, ast.arg))
    aliases = set(inherited) - shadowed
    while True:
        added = {name for name, values in bindings.items() if name not in aliases
                 and any(identifies(value, aliases) for value in values)}
        if not added:
            break
        aliases.update(added)
    yield nodes, bindings, aliases
    for node in nested:
        yield from _local_alias_scopes(node, identifies, aliases)


def _dict_dispatch_nodes(tree, selects_key):
    """A dynamic lookup in a locally visible table keyed by a concrete backend."""
    def table(node, aliases):
        return (isinstance(node, ast.Name) and node.id in aliases
                or isinstance(node, ast.Dict)
                and any(key is not None and selects_key(key) for key in node.keys))

    for nodes, _, aliases in _local_alias_scopes(tree, table):
        for node in nodes:
            if isinstance(node, ast.Subscript) and isinstance(node.ctx, ast.Load):
                mapping, key = node.value, node.slice
            elif (isinstance(node, ast.Call) and isinstance(node.func, ast.Attribute)
                  and node.func.attr == 'get' and node.args):
                mapping, key = node.func.value, node.args[0]
            else:
                continue
            if not isinstance(key, (ast.Constant, ast.Slice)) and table(mapping, aliases):
                yield node


def _harness_branch_nodes(tree):
    names = {'codex', 'agy', 'dsh', 'claude', 'opencode'}

    def harness_key(node):
        return isinstance(node, ast.Constant) and isinstance(node.value, str) and node.value in names

    for node in ast.walk(tree):
        if isinstance(node, ast.Constant) and node.value in (
                'dsh-web', 'dsh_web', 'dsh-plugin-azimuthd', 'agy_empty_terminal_response'):
            yield node
            continue
        if not isinstance(node, (ast.Compare, ast.Match)):
            continue
        parts = tuple(ast.walk(node))
        keys = {p.id if isinstance(p, ast.Name) else p.attr for p in parts if isinstance(p, (ast.Name, ast.Attribute))}
        selects_harness = any(key in {'backend', 'harness', 'provider', 'preferred_harness', 'primary'}
                               or key.endswith(('_backend', '_harness')) for key in keys)
        if selects_harness and any(harness_key(p) for p in parts):
            yield node
    yield from _dict_dispatch_nodes(tree, harness_key)


def _core_store_handle(node, aliases):
    if isinstance(node, ast.Name):
        return node.id in aliases
    if isinstance(node, ast.Call):
        func = node.func
        if isinstance(func, ast.Attribute) and func.attr == 'cursor':
            return _core_store_handle(func.value, aliases)
        if node.args and (isinstance(func, ast.Name) and func.id == 'closing'
                          or isinstance(func, ast.Attribute) and func.attr == 'closing'
                          and isinstance(func.value, ast.Name) and func.value.id == 'contextlib'):
            return _core_store_handle(node.args[0], aliases)
    if not isinstance(node, ast.Attribute) or node.attr != 'db':
        return False
    owner = node.value
    return (isinstance(owner, ast.Name) and owner.id in {'store', 'core'}
            or isinstance(owner, ast.Attribute) and owner.attr in {'store', 'core'})


def _custody_sql_nodes(tree):
    """Recognize Core-Store SQL via connections, cursors and their local aliases.

    Match actual Core table names, not a Surface's own tables or connections
    to historical platform databases of a different schema.
    """
    for nodes, bindings, aliases in _local_alias_scopes(tree, _core_store_handle):
        for node in nodes:
            if (isinstance(node, ast.Call) and isinstance(node.func, ast.Attribute)
                    and node.func.attr in {'execute', 'executemany', 'executescript'} and node.args):
                bound_core = _core_store_handle(node.func.value, aliases)
                statement = node.args[0]
                fragments = bindings.get(statement.id, ()) if isinstance(statement, ast.Name) else (statement,)
                for fragment in fragments:
                    if fragment is None:
                        continue
                    sql = ' '.join(part.value for part in ast.walk(fragment)
                                   if isinstance(part, ast.Constant) and isinstance(part.value, str))
                    for match in _CUSTODY_SQL.finditer(sql):
                        if bound_core or match.group(1):
                            yield node.lineno, match.group(2).lower()


def _canonical_findings(tree, rel):
    name = rel.as_posix()
    module = '.'.join(rel.with_suffix('').parts[1:]).removesuffix('.__init__')
    parts = module.split('.')
    layer = parts[1] if len(parts) > 1 else None
    for node in ast.walk(tree):
        for target in set(_relative_targets(node, module, rel.name == '__init__.py')):
            head, _, remainder = target.partition('.')
            dependency, _, symbol = remainder.partition('.')
            if head in _SHIMS or head == 'azimuthd_site' or target in _TRANSITION_SUPPORT:
                yield dict(kind='dependency_dag', file=name, line=node.lineno, target=target)
            elif head != 'azimuthd' or not dependency:
                continue
            elif layer != dependency and dependency not in _DAG.get(layer, ()):
                yield dict(kind='dependency_dag', file=name, line=node.lineno, target=target)
            elif (layer in {'surfaces', 'harnesses', 'plugins'} and dependency == 'core'
                  and any(symbol == entry or symbol.startswith(entry + '.') for entry in _CORE_PRIVATE)):
                yield dict(kind='core_spi_boundary', file=name, line=node.lineno, target=target)
            elif (layer == dependency == 'surfaces' and len(parts) > 2
                  and parts[2] in {'slack', 'qq'} and symbol.partition('.')[0] in ({'slack', 'qq'} - {parts[2]})):
                yield dict(kind='dependency_dag', file=name, line=node.lineno, target=target)
    if layer == 'core' and name not in PLATFORM_MIGRATION_ALLOWLIST:
        for node in _platform_branch_nodes(tree):
            yield dict(kind='core_surface_branch', file=name, line=node.lineno)
        for node in ast.walk(tree):
            if isinstance(node, ast.Constant) and node.value in ('CORTEX_SLACKCTL', 'AZIMUTH_SLACKCTL', 'slackctl'):
                yield dict(kind='core_surface_branch', file=name, line=node.lineno)
        for node in _harness_branch_nodes(tree):
            yield dict(kind='core_harness_branch', file=name, line=node.lineno)
    elif layer in {'im', 'surfaces', 'harnesses', 'plugins'}:
        for line, table in _custody_sql_nodes(tree):
            yield dict(kind='core_spi_sql', file=name, line=line, target=table)


def architecture_findings(root, members):
    """Enforce the release package DAG and Core's platform-neutral branches."""
    findings = []
    core_denied = {'cortex_im', 'cortex_qq', 'cortex_slack', 'cortex_plugins', 'azimuthd_site'}
    # Architecture also covers source omitted from the release manifest.
    sources = set(members) | {path.relative_to(root).as_posix()
                              for path in (root / 'src').rglob('*.py')}
    canonical_layout = any(path.startswith('src/azimuthd/') for path in sources)
    observed_shims = {}
    for name in sorted(sources):
        rel = Path(name)
        if len(rel.parts) < 3 or rel.parts[0] != 'src' or rel.suffix != '.py':
            continue
        package = rel.parts[1]
        path = root / rel
        if not path.is_file():
            continue
        try:
            source = path.read_text(encoding='utf-8')
            tree = ast.parse(source, filename=name)
        except (OSError, SyntaxError) as exc:
            if canonical_layout:
                findings.append(dict(kind='source_unreadable', file=name, line=getattr(exc, 'lineno', 0)))
            continue
        if canonical_layout:
            if package == 'azimuthd' and name != 'src/azimuthd/_legacy.py':
                findings.extend(_canonical_findings(tree, rel))
            elif package in _SHIMS:
                if not _shim_is_thin(tree):
                    findings.append(dict(kind='compatibility_shim', file=name, line=1))
                else:
                    module = '.'.join(rel.with_suffix('').parts[1:]).removesuffix('.__init__')
                    observed_shims[module] = tree.body[-1].value.args[1].value
            continue

        for node in ast.walk(tree):
            for target in _source_imports(node):
                target = target.partition('.')[0]
                denied = (
                    package == 'cortex' and target in core_denied
                    or package in {'cortex_im', 'cortex_plugins'}
                    and target in SOURCE_PACKAGES - {'cortex', package}
                    or package == 'cortex_router' and target in SOURCE_PACKAGES - {'cortex_router', 'cortex'}
                )
                if denied:
                    findings.append(dict(kind='dependency_dag', file=name,
                                         line=getattr(node, 'lineno', 0), target=target))

        if _package(rel) not in {'cortex', 'azimuthd.core'} or name in PLATFORM_MIGRATION_ALLOWLIST:
            continue
        for node in _platform_branch_nodes(tree):
            findings.append(dict(kind='core_surface_branch', file=name, line=node.lineno))

    if canonical_layout:
        manifest = 'src/azimuthd/core/edge/ports/_compat_selectors.json'
        try:
            manifest_path = root / manifest
            if not manifest_path.exists():
                manifest_path = root / 'src/azimuthd/core/_compat_selectors.json'
            declared_shims = json.loads(manifest_path.read_text(encoding='utf-8'))
        except (OSError, ValueError):
            declared_shims = None
        declared = declared_shims if isinstance(declared_shims, dict) else {}
        legacy = {old: new for old, new in declared.items() if not old.startswith('azimuthd.')}
        aliases = {old: new for old, new in declared.items() if old.startswith('azimuthd.')}
        # Persisted selectors are independent of physical Python shims.
        # In a pre-transition tree that still ships shims, verify agreement too.
        if observed_shims:
            for module in sorted(legacy.keys() | observed_shims.keys()):
                if legacy.get(module) != observed_shims.get(module):
                    findings.append(dict(kind='selector_shim_mismatch', file=manifest, line=1, target=module))
        if not isinstance(declared_shims, dict) and not observed_shims:
            findings.append(dict(kind='selector_shim_mismatch', file=manifest, line=1))
        for module, target in sorted((aliases if observed_shims else declared).items()):
            path = root.joinpath('src', *str(target).split('.'))
            if (not isinstance(target, str) or target in declared or not target.startswith('azimuthd.')
                    or not (path.with_suffix('.py').is_file() or (path / '__init__.py').is_file())):
                findings.append(dict(kind='selector_alias_invalid', file=manifest, line=1, target=module))

    for name in sorted(PLATFORM_MIGRATION_ALLOWLIST & sources):
        try:
            source = (root / name).read_text(encoding='utf-8')
        except OSError:
            continue
        if source.startswith('"""Azimuthd 0.8 compatibility'):
            continue
        if not _MIGRATION_RETIREMENT.search(source):
            findings.append(dict(kind='migration_retirement_missing', file=name, line=1))
    return sorted(findings, key=lambda item: (item['file'], item['line'], item['kind'], item.get('target', ''))) if canonical_layout else findings


def import_closure_findings(root, members):
    """Check local imports against the manifest, including lazy/relative imports."""
    findings = []
    source_root = root / 'src'
    local_packages = SOURCE_PACKAGES - {'azimuthd_site'}
    for name in sorted(members):
        path = Path(name)
        if not name.startswith('src/') or path.suffix != '.py' or not (root / path).is_file():
            continue
        module = '.'.join(path.with_suffix('').parts[1:])
        package = module.rpartition('.')[0]
        if path.name == '__init__.py':
            package = package or module
        try:
            tree = ast.parse((root / path).read_bytes(), filename=name)
        except SyntaxError:
            continue  # The main source audit reports the syntax error.
        for node in ast.walk(tree):
            targets = []
            if isinstance(node, ast.Import):
                targets = [alias.name for alias in node.names]
            elif isinstance(node, ast.ImportFrom):
                base = node.module or ''
                if node.level:
                    parent = package.split('.')[:len(package.split('.')) - node.level + 1]
                    base = '.'.join((*parent, *((base,) if base else ())))
                targets = [base]
                # A from-import may name an exported value or a submodule.
                # Only known files can distinguish the latter statically.
                for alias in node.names:
                    child = base + '.' + alias.name
                    child_path = source_root.joinpath(*child.split('.'))
                    if child_path.with_suffix('.py').is_file() or (child_path / '__init__.py').is_file():
                        targets.append(child)
            elif (isinstance(node, ast.Call) and node.args
                  and isinstance(node.args[0], ast.Constant) and isinstance(node.args[0].value, str)):
                function = node.func
                function_name = function.id if isinstance(function, ast.Name) else getattr(function, 'attr', '')
                if function_name in {'import_module', '__import__'}:
                    targets = [node.args[0].value]
            elif (isinstance(node, ast.Call) and len(node.args) == 2
                  and _call_name(node.func) in {'package', 'forward'}
                  and isinstance(node.args[1], ast.Constant) and isinstance(node.args[1].value, str)
                  and path.parts[1].startswith(('cortex', 'azimuthd_tools'))):
                targets = [node.args[1].value]
            for target in sorted(set(targets)):
                if target.partition('.')[0] not in local_packages:
                    continue
                relative = Path('src', *target.split('.'))
                module_path = relative.with_suffix('.py')
                expected = module_path if (root / module_path).is_file() else relative / '__init__.py'
                if expected.as_posix() not in members:
                    findings.append(dict(kind='unshipped_import', file=name, line=node.lineno,
                                         target=target))
    return findings


_LOCAL_MODULE = re.compile(r'(?:cortex|azimuthd)(?:_\w+)?$')
_TEST_MODULE = re.compile(r'(?:test_\w+|tests)$')
_CODE_IMPORT = re.compile(r'(?m)^\s*(?:from\s+\S+\s+import\s|import\s+)|\b(?:import_module|__import__)\(')


def _import_nodes(tree, offset=0):
    for node in ast.walk(tree):
        if isinstance(node, (ast.Import, ast.ImportFrom, ast.Call)):
            yield node, node.lineno + offset


def _call_name(node):
    if isinstance(node, ast.Name):
        return node.id
    return node.attr if isinstance(node, ast.Attribute) else ''


def _python_fragments(tree):
    """Yield parseable literal Python (e.g. subprocess -c, exec, fixture source)."""
    for node in ast.walk(tree):
        if (isinstance(node, ast.Constant) and isinstance(node.value, str)
                and _CODE_IMPORT.search(node.value)):
            try:
                yield ast.parse(textwrap.dedent(node.value)), node.lineno - 1
            except SyntaxError:
                continue  # Prose or a fragment requiring runtime interpolation.


def test_import_findings(root, members):
    """Resolve project-owned imports without importing candidate code."""
    src_modules = {name[4:-3].replace('/', '.').removesuffix('.__init__')
                   for name in members if name.startswith('src/') and name.endswith('.py')}
    test_modules = {name[:-3].replace('/', '.').removesuffix('.__init__')
                    for name in members if name.startswith('tests/') and name.endswith('.py')}
    test_dirs = {module.rpartition('.')[0] for module in test_modules}
    test_dirs |= {part for module in test_dirs for part in (module, module.rpartition('.')[0]) if part}
    findings = set()
    for name in sorted(members):
        if not name.startswith('tests/') or not name.endswith('.py') or not (root / name).is_file():
            continue
        try:
            tree = ast.parse((root / name).read_bytes(), filename=name)
        except SyntaxError as exc:
            findings.add(('test_syntax', name, exc.lineno or 0, ''))
            continue
        package = name.rpartition('/')[0].replace('/', '.')

        def resolve(target):
            head = target.partition('.')[0]
            if _LOCAL_MODULE.fullmatch(head):
                return target in src_modules
            if head == 'tests':
                return target in test_modules or target in test_dirs
            if (_TEST_MODULE.fullmatch(head) or f'{package}.{head}' in test_modules
                    or (root / name).parent.joinpath(head + '.py').is_file()):
                return any(f'{prefix}.{target}' in test_modules for prefix in test_dirs)
            # Absolute stdlib and third-party imports are not manifest members.
            return True

        for fragment, offset in [(tree, 0), *_python_fragments(tree)]:
            for node, line in _import_nodes(fragment, offset):
                targets = []
                if isinstance(node, ast.Import):
                    targets = [alias.name for alias in node.names]
                elif isinstance(node, ast.ImportFrom):
                    base = node.module or ''
                    if node.level:
                        if offset and not (base.startswith('test_') or any(a.name.startswith('test_') for a in node.names)):
                            continue  # Literal Python may be written into a synthetic package.
                        parts = package.split('.')
                        if node.level > len(parts):
                            findings.add(('unshipped_test_import', name, line, '.' * node.level + base))
                            continue
                        base = '.'.join(filter(None, (*parts[:len(parts) + 1 - node.level], base)))
                    targets = [base]
                    for alias in node.names:
                        child = f'{base}.{alias.name}'
                        # A from-import can also name an attribute. For a test
                        # namespace (no __init__) only submodules can resolve.
                        for stem in ('src/', ''):
                            leaf = root / stem / child.replace('.', '/')
                            if leaf.with_suffix('.py').is_file() or (leaf / '__init__.py').is_file():
                                targets.append(child)
                                break
                        else:
                            if alias.name != '*' and base in test_dirs and (alias.name.startswith('test_') or base not in test_modules):
                                targets.append(child)
                elif (isinstance(node, ast.Call) and node.args and _call_name(node.func) in {'import_module', '__import__'}
                      and isinstance(node.args[0], ast.Constant) and isinstance(node.args[0].value, str)):
                    targets = [node.args[0].value]
                for target in targets:
                    if not resolve(target):
                        findings.add(('unshipped_test_import', name, line, target))
    return [dict(kind=kind, file=name, line=line, target=target)
            for kind, name, line, target in sorted(findings)]


_MODULE_REF = re.compile(
    r'(?<![\w.-])python(?:[23](?:\.\d+)?)?(?:\s+-[A-Za-z]+)*\s+-m\s+'
    r'((?:cortex|azimuthd)(?:_\w+)?(?:\.\w+)*)\b'
)
_CLI_REF = re.compile(
    r'(?<![\w/.-])(?P<path>bin/)?(?P<command>(?:cortex|azimuthd?|gpu)-[\w-]+(?:\.py)?)'
    r'(?![\w/-]|\.\w|[:*])'
)


# These are explicit source-layout probes, not promises to ship wrappers.
# Each call either tests existence before use or resolves an installed equivalent.
_SOURCE_PROBES = {
    ('src/azimuthd/surfaces/qq/product/bindings.py', 'bin/' + 'cortex-task'),
}
_EXAMPLE_GUIDES = {'docs/writing-plugins.md', 'docs/writing-plugins.zh.md'}


def _cli_context(name, line, hit):
    target = hit[0]
    if target.endswith('-') or target.startswith('bin/') or name.startswith(('README', 'docs/')):
        return not target.endswith('-')
    before, after = line[:hit.start()], line[hit.end():]
    # Distinguish names of services, markers, cache keys and log prefixes
    # from invocations: command position, inline docs, CLI strings and argv.
    if name == 'src/azimuthd/core/events/scheduling/wakeups.py' and target == 'cortex-' 'workers' and after.startswith(chr(96) + ' via '):
        return False  # The module docstring names a service, not a command.
    if before.endswith('[') and not after.startswith(("'", '"')):
        return False
    return (not before.strip() or before.endswith('`')
            or bool(re.search(r'(?:command=|[;&|]\s*|(?:sudo|exec|env)\s+|\[\s*[\"\'])$', before))
            or bool(re.match(r'\s+(?:--?\w|[a-z][\w-]*(?:\s|$|[\"\']))', after)
                    and before.endswith(("'", '"', '`'))))


def entrypoint_findings(root, members):
    project = tomllib.loads((root / 'pyproject.toml').read_text()) if (root / 'pyproject.toml').is_file() else {}
    scripts = set(project.get('project', {}).get('scripts', {}))
    # Cargo's default binary is the package name, built from src/main.rs.
    # Its source ships in the snapshot and sdist, not as a wheel console script.
    for name in members:
        if Path(name).name != 'Cargo.toml':
            continue
        if (Path(name).parent / 'src/main.rs').as_posix() not in members or not (root / name).is_file():
            continue
        package = tomllib.loads((root / name).read_text()).get('package', {})
        if package.get('autobins', True) and package.get('name'):
            scripts.add(package['name'])
    example_commands = {Path(name).name for name in members if name.startswith('examples/plugins/')}
    findings = set()
    for name in sorted(members):
        if not name.startswith(('src/', 'docs/', 'deploy/', 'bin/', 'scripts/', 'README')):
            continue
        try:
            data = (root / name).read_text(encoding='utf-8')
        except (FileNotFoundError, UnicodeDecodeError):
            continue
        texts = [(data, 0)]
        if name.endswith('.py'):
            try:
                tree = ast.parse(data, filename=name)
            except SyntaxError:
                pass  # Syntax is reported by the source audit.
            else:
                # Python folds adjacent literals. Also scan their rendered text
                # (including escapes in prompt and help strings).
                texts.extend((node.value, node.lineno - 1) for node in ast.walk(tree)
                             if isinstance(node, ast.Constant) and isinstance(node.value, str)
                             and node.value not in data and any(c.isspace() for c in node.value))
        for content, offset in texts:
            for line_no, line in enumerate(content.splitlines(), 1 + offset):
                for hit in _MODULE_REF.finditer(line):
                    target = hit[1]
                    module = 'src/' + target.replace('.', '/')
                    if module + '.py' not in members and module + '/__main__.py' not in members:
                        findings.add((name, line_no, target))
                for hit in _CLI_REF.finditer(line):
                    target = hit[0]
                    if not _cli_context(name, line, hit) or (name, target) in _SOURCE_PROBES:
                        continue
                    if name in _EXAMPLE_GUIDES and target in example_commands:
                        continue
                    if hit['path'] and target in members:
                        continue
                    if not hit['path'] and hit['command'] in scripts:
                        continue
                    findings.add((name, line_no, target))
    return [dict(kind='unshipped_entrypoint', file=name, line=line, target=target)
            for name, line, target in sorted(findings)]


def _package(rel):
    parts = rel.parts
    if len(parts) > 3 and parts[1] == 'azimuthd':
        depth = 4 if parts[2:4] in {('surfaces', 'qq'), ('surfaces', 'slack')} else 3
        return '.'.join(parts[1:depth])
    return parts[1] if len(parts) > 1 else None


def audit(root, scope='all', exclude_qq=False):
    findings = []
    members = members_for(root)
    for tree in (*PUBLIC_TREES, ''):
        if scope != 'all' and tree != 'src':
            continue
        for name in sorted(members):
            rel = Path(name)
            if (rel.parts[0] if rel.parts[0] in PUBLIC_TREES else '') != tree:
                continue
            file = root / rel
            if any(parent.is_symlink() for parent in (file, *file.parents) if parent.is_relative_to(root) and parent != root):
                findings.append(dict(kind='non_regular', file=name, line=0))
                continue
            if not file.is_file():
                findings.append(dict(kind='missing', file=name, line=0))
                continue
            pkg = _package(rel) if tree == 'src' else None
            if scope == 'core' and pkg not in CORE or scope in ('slack','qq') and pkg not in {'cortex_'+scope, 'azimuthd.surfaces.'+scope}:
                continue
            data = file.read_bytes()
            if not (exclude_qq and pkg in {'cortex_qq', 'azimuthd.surfaces.qq'}):
                findings.extend(privacy_findings(rel, data))
            if rel.parent == Path('.github/workflows') and rel.suffix in {'.yml', '.yaml'}:
                findings.extend(workflow_yaml_findings(rel, data))
            if file.suffix != '.py' or tree != 'src':
                continue
            try:
                syntax = ast.parse(data, filename=str(rel))
            except SyntaxError as exc:
                findings.append(dict(kind='syntax', file=str(rel), line=exc.lineno))
                continue
            for node in ast.walk(syntax):
                if isinstance(node, ast.ImportFrom) and not node.level:
                    names = [node.module]
                elif isinstance(node, ast.Import):
                    names = [n.name for n in node.names]
                else:
                    continue
                for name in names:
                    target = _package(Path('src', *name.split('.'), 'module.py'))
                    if pkg in SOURCE_PACKAGES - {'azimuthd'} and target.startswith('azimuthd.'):
                        continue  # Forwarding shims are checked by the layout audit.
                    if ((target in ADAPTERS and target != pkg) or target == 'azimuthd_site'
                        or (target in OFFICIAL_PLUGINS and pkg not in OFFICIAL_PLUGINS)
                        or (pkg in OFFICIAL_PLUGINS and target in CORE - {
                            'cortex', *('azimuthd.' + layer for layer in _DAG['plugins']),
                        })):
                        findings.append(dict(kind='import', file=str(rel), line=node.lineno, target=name))
    if scope in {'all', 'core'}:
        findings.extend(architecture_findings(root, members))
    if scope == 'all':
        findings.extend(import_closure_findings(root, members))
        findings.extend(test_import_findings(root, members))
        findings.extend(entrypoint_findings(root, members))
    if scope == 'all' and root == ROOT:
        for name in sorted(set(PUBLIC_FILES) - members):
            findings.append(dict(kind='unregistered_public_file', file=name, line=0))
        wheel_sources = members_for(root, 'wheel')
        for name in sorted(wheel_sources ^ {n for n in members if n.startswith('src/')}):
            findings.append(dict(kind='wheel_source_manifest_mismatch', file=name, line=0))
    return findings


def archive_members(path, kind):
    files, issues, names = {}, [], set()

    def allowed(name, regular, directory):
        raw = name.rstrip('/') if directory else name
        parts = raw.split('/')
        if (not raw or any(part in {'', '.', '..'} for part in parts) or '\\' in raw
                or any(ord(char) < 32 for char in raw) or ':' in parts[0]):
            issues.append({'kind': f'{kind}_unsafe_entry', 'file': name})
            return False
        if raw in names:
            issues.append({'kind': f'{kind}_duplicate_entry', 'file': name})
            return False
        names.add(raw)
        if not (regular or directory):
            issues.append({'kind': f'{kind}_unsafe_entry', 'file': name})
            return False
        return regular

    if kind == 'wheel':
        with ZipFile(path) as archive:
            for item in archive.infolist():
                mode = stat.S_IFMT(item.external_attr >> 16)
                directory = item.is_dir() and mode in {0, stat.S_IFDIR}
                if allowed(item.orig_filename, not item.is_dir() and mode in {0, stat.S_IFREG}, directory):
                    files[item.filename] = archive.read(item)
    else:
        with tarfile.open(path, 'r:gz') as archive:
            for item in archive:
                if allowed(item.name, item.isreg(), item.isdir()):
                    with archive.extractfile(item) as source:
                        files[item.name] = source.read()
    return files, issues


def same_members(expected, actual, kind):
    return ([{'kind': f'{kind}_missing_entry', 'file': name} for name in sorted(expected.keys() - actual.keys())]
            + [{'kind': f'{kind}_unexpected_entry', 'file': name} for name in sorted(actual.keys() - expected.keys())]
            + [{'kind': f'{kind}_content_mismatch', 'file': name}
               for name in sorted(expected.keys() & actual.keys()) if expected[name] != actual[name]])


def public_contents(root):
    return regular_contents(root, members_for(root))


def verify_wheel(root, path, exclude_qq=False):
    files, findings = archive_members(path, 'wheel')
    expected = {name.removeprefix('src/'): data for name, data in
                regular_contents(root, members_for(root, 'wheel')).items()}
    actual, metadata = {}, {}
    for name, data in files.items():
        top, _, rest = name.partition('/')
        if not (exclude_qq and name.startswith(('cortex_qq/', 'azimuthd/surfaces/qq/'))):
            findings.extend(privacy_findings(Path(name), data if rest != 'RECORD' else b''))
        if _DIST_INFO.fullmatch(top):
            metadata[name] = data
        else:
            actual[name] = data
    if exclude_qq:
        expected = {name: data for name, data in expected.items() if not name.startswith(('cortex_qq/', 'azimuthd/surfaces/qq/'))}
        actual = {name: data for name, data in actual.items() if not name.startswith(('cortex_qq/', 'azimuthd/surfaces/qq/'))}
    findings.extend(same_members(expected, actual, 'wheel'))

    dist_dirs = {name.split('/')[0] for name in metadata}
    for dist in dist_dirs:
        allowed = {'METADATA', 'WHEEL', 'entry_points.txt', 'licenses/LICENSE', 'RECORD'}
        name_set = {name.removeprefix(dist + '/') for name in metadata if name.startswith(dist + '/')}
        for name in name_set ^ allowed:
            findings.append({'kind': 'wheel_metadata_members', 'file': f'{dist}/{name}'})
        if (root/'LICENSE').is_file() and metadata.get(dist + '/licenses/LICENSE') != (root/'LICENSE').read_bytes():
            findings.append({'kind': 'wheel_content_mismatch', 'file': f'{dist}/licenses/LICENSE'})
    record_paths = [name for name in metadata if name.endswith('/RECORD')]
    if len(dist_dirs) != 1 or len(record_paths) != 1:
        findings.append({'kind': 'wheel_record_missing', 'file': str(path)})
        return findings
    record_path = record_paths[0]
    try:
        listed = set()
        for name, digest, length in csv.reader(io.StringIO(files[record_path].decode('utf-8'))):
            data = files[name]
            if name in listed:
                raise ValueError('duplicate record')
            listed.add(name)
            checksum = base64.urlsafe_b64encode(hashlib.sha256(data).digest()).decode().rstrip('=')
            want = ('', '') if name == record_path else (f'sha256={checksum}', str(len(data)))
            if (digest, length) != want:
                raise ValueError('incorrect member digest or size')
        if listed != files.keys():
            raise ValueError('incomplete record')
    except (KeyError, UnicodeError, ValueError, csv.Error):
        findings.append({'kind': 'wheel_invalid_record', 'file': record_path})
    return findings


def verify_tarball(root, path, *, npm=False, sdist=False):
    kind = 'npm' if npm else 'sdist' if sdist else 'source_tar'
    files, findings = archive_members(path, kind)
    if npm:
        package = root / 'packages/dsh-plugin-azimuthd'
        prefix = 'package/'
        manifest = json.loads((package / 'package.json').read_bytes())
        declared = (*manifest['files'], 'package.json')
        expected = {prefix + name: data for name, data in regular_contents(package, declared).items()}
        manifest_path = prefix + 'package.json'
        if manifest_path in files:
            try:
                files[manifest_path] = expected[manifest_path] if json.loads(files[manifest_path]) == manifest else files[manifest_path]
            except (ValueError, UnicodeError):
                pass
    else:
        version = tomllib.loads((root/'pyproject.toml').read_text())['project']['version']
        prefix = f'azimuthd-{version}/'
        expected = {prefix + name: data for name, data in public_contents(root).items()}
        if sdist:
            # Hatchling adds this file; the publisher validates Name and Version.
            metadata = prefix + 'PKG-INFO'
            expected[metadata] = files.get(metadata, b"")
    for name, data in files.items():
        findings.extend(privacy_findings(Path(name), data))
    findings.extend(same_members(expected, files, kind))
    return findings


def import_smoke(root):
    code = """
import importlib, sys
class Block:
    def find_spec(self, fullname, *args):
        if fullname.startswith(('azimuthd.surfaces.slack', 'azimuthd.surfaces.qq')) or fullname.split('.')[0] in ('cortex_slack','cortex_qq','slack_sdk'):
            raise RuntimeError('unexpected adapter import: '+fullname)
sys.meta_path.insert(0,Block())
sys.path.insert(0,sys.argv[1])
for name in ('azimuthd.core','azimuthd.core.host.composition.route_bindings',
             'azimuthd.core.custody.outbox.delivery','azimuthd.core.events.scheduling.unified',
             'azimuthd.core.edge.ports.platform_registry','azimuthd.core.cognition.projection.continuity',
             'azimuthd.core.cognition.projection.context_rebuild'):
    importlib.import_module(name)
"""
    proc = subprocess.run([sys.executable, '-I', '-B', '-c', code, str(root/'src')], capture_output=True, text=True)
    return [{'kind':'isolated_import', 'detail':proc.stderr.strip()}] if proc.returncode else []


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--scope', choices=('all','core','slack','qq'), default='all')
    parser.add_argument('--exclude-qq', action='store_true')
    parser.add_argument("--wheel", type=Path, help="Also verify packaged data against this source tree")
    parser.add_argument('--tarball', type=Path, help='Verify a source archive against the public tree')
    parser.add_argument("--sdist", type=Path, help="Verify a Python source distribution against the public tree")
    parser.add_argument('--npm', type=Path, help='Verify a DSH npm archive against the public tree')
    parser.add_argument('--json', action='store_true')
    parser.add_argument('--candidate', type=Path,
                        help='Statically audit a candidate checkout without importing its code')
    parser.add_argument('--architecture-only', action='store_true', help='Run the standard-library AST architecture gate')
    parser.add_argument('--entrypoints-only', action='store_true', help='Only check public command and module references')
    args = parser.parse_args()
    root = args.candidate.resolve(strict=True) if args.candidate else ROOT
    if args.architecture_only:
        issues = architecture_findings(root, members_for(root))
    elif args.entrypoints_only:
        issues = entrypoint_findings(root, members_for(root))
    else:
        issues = audit(root, args.scope, args.exclude_qq)
    if not (args.candidate or args.entrypoints_only or args.architecture_only):
        issues.extend(import_smoke(root))
    if args.wheel:
        issues.extend(verify_wheel(root, args.wheel, args.exclude_qq))
    if args.tarball:
        issues.extend(verify_tarball(root, args.tarball))
    if args.sdist:
        issues.extend(verify_tarball(root, args.sdist, sdist=True))
    if args.npm:
        issues.extend(verify_tarball(root, args.npm, npm=True))
    if args.json:
        print(json.dumps({'ok':not issues, 'findings':issues}))
    else:
        for issue in issues:
            print(' '.join(str(v) for v in issue.values()))
        print(f'{len(issues)} findings')
    sys.exit(int(bool(issues)))
