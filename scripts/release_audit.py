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
import tomllib
import json
from pathlib import Path
import re
import subprocess
import sys
from zipfile import ZipFile

import yaml

ROOT = Path(__file__).resolve().parents[1]
ADAPTERS = {'cortex_slack', 'cortex_qq'}
CORE = {'azimuthd_tools', 'cortex', 'cortex_harness', 'cortex_input', 'cortex_router'}
OFFICIAL_PLUGINS = 'cortex_plugins'
SOURCE_PACKAGES = {
    'azimuthd_tools', 'azimuthd_site', 'cortex', 'cortex_harness', 'cortex_im',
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
    'test_upgrade_rehearsal.py',
    'test_router_policy.py',
    "test_slack_goal_canvas_links.py",
    'test_context_idle_policy.py',
    'contracts/test_live_policy_e2e.py',
    'test_bwrap_sandbox.py',
    'test_harness_conformance.py',
    'test_im_inbound.py',
    'test_route_view.py',
    'test_surface_send_options.py',
    'test_surface_custom_e2e.py',
    'test_surface_spi.py',
    'test_surface_spi_migration.py',
    'test_claude_harness.py',
    'test_onboarding_and_mock.py',
    "test_startup_plan.py",
    "test_web_service.py",
    'test_hardening_contract.py',
    "test_slack_member_roles.py",
    'test_update.py',
    'test_qq_local_gateway.py',
    'test_installed_service.py',
    'test_calibration.py',
    'test_self_help.py',
    'test_task_mcp_startup.py',
    'test_public_snapshot.py',
    'test_render_runtime_and_plugin.py',
    'test_policy_packs.py',
    'test_preference_cli.py',
    'test_events_sdk.py',
    'test_plugins_sdk.py',
    'test_plugin_registry.py',
    'test_example_plugins.py',
    'test_wakeup_new_thread.py',
    'test_deferred_revisit_plugin.py',
    'test_bundled_cli_and_presets.py',
    'test_trace_v5.py',
    'test_dreaming_engine.py',
    'test_release_audit.py',
    'test_routes_v3.py',
    'test_release_security_boundaries.py',
    'test_platform_registry.py',
    'test_slack_listener_boundary.py',
    'test_runtime_generation.py',
    'test_stage1_recovery.py',
    'test_stage1_router.py',
    'test_stage2a_gate.py',
    'test_qq_public_filesystem_policy.py',
    'test_stage2b_probe.py',
    'test_stage2b_managed.py',
    'test_stage3a_boundaries.py',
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
    'tests/cortex/fixtures/scope_app_server.py',
    'bin/cortex-task-mcp.py',
    'scripts/export_public_snapshot.py',
    'tests/cortex/conftest.py',
    'tests/cortex/opencode_wire.py',
    *(f'tests/cortex/{name}' for name in PUBLIC_TESTS),
)
_DIST_INFO = re.compile(r'azimuthd-[A-Za-z0-9_.+-]+\.dist-info')
# Optional release-specific vocabulary is supplied outside the exported tree.
_external_pattern_file = ROOT / "scripts/release-private-pattern.txt"
_PLACEHOLDER_AUTHOR = r"release@example\.invalid"
_generic = r"/home/[A-Za-z0-9_.-]+/|(?<![A-Z0-9])[TCU]0C[A-Z0-9]{8}(?![A-Z0-9])"
_external_patterns = (_external_pattern_file.read_text(encoding="utf-8").strip()
                      if _external_pattern_file.is_file() else "")
PRIVATE = re.compile("|".join(filter(None, (_generic, _PLACEHOLDER_AUTHOR, _external_patterns))), re.I)


def declared_members(document, target):
    members = document['tool']['hatch']['build']['targets'][target]['only-include']
    if (not members or len(set(members)) != len(members)
            or any(Path(name).is_absolute() or Path(name).as_posix() != name
                   or any(part in {'.', '..'} for part in Path(name).parts)
                   or any(char in name for char in '*?[\\') for name in members)):
        raise ValueError(f'{target}: expected unique exact relative member paths')
    return frozenset(members)


def members_for(root, target='sdist'):
    return declared_members(tomllib.loads((root/'pyproject.toml').read_text()), target)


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
        "examples/plugins/README.md", "tests/cortex/test_example_plugins.py",
    } or portable.startswith(f"examples/plugins/{review_example}/")

    def private(value):
        return any(not official_example or match.group().lower() != review_example
                   for match in PRIVATE.finditer(value))

    issues = [dict(kind="privacy", file=file, line=0)] if private(file) else []
    issues.extend(dict(kind="privacy", file=file, line=n)
                  for n, line in enumerate(data.decode("utf-8", "replace").splitlines(), 1)
                  if private(line) and not (
                      portable == 'pyproject.toml' and line.strip() in {
                          f'"examples/plugins/{review_example}/{leaf}",'
                          for leaf in ('PLUGIN.md', 'README.md', 'azimuth-' + review_example, 'plugin.json')
                      }))
    return issues


def workflow_yaml_findings(rel, data):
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
    return tuple(name.partition('.')[0] for name in candidates)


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
        if any(platform_selector(expression) for expression in expressions):
            # comprehension nodes lack their own source coordinate.
            coordinate = getattr(node, 'lineno', None)
            if coordinate is not None:
                nodes.append(node)
            else:
                nodes.extend(expression for expression in expressions if hasattr(expression, 'lineno')
                             and platform_selector(expression))
    return sorted({node.lineno: node for node in nodes}.values(), key=lambda node: node.lineno)


def architecture_findings(root, members):
    """Enforce the release package DAG and Core's platform-neutral branches."""
    findings = []
    core_denied = {'cortex_im', 'cortex_qq', 'cortex_slack', 'cortex_plugins', 'azimuthd_site'}
    # Architecture also covers source omitted from the release manifest.
    sources = set(members) | {path.relative_to(root).as_posix()
                              for path in (root / 'src').rglob('*.py')}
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
        except (OSError, SyntaxError):
            continue

        for node in ast.walk(tree):
            for target in _source_imports(node):
                denied = (
                    package == 'cortex' and target in core_denied
                    or package in {'cortex_im', 'cortex_plugins'}
                    and target in SOURCE_PACKAGES - {'cortex', package}
                    or package == 'cortex_router' and target in SOURCE_PACKAGES - {'cortex_router', 'cortex'}
                )
                if denied:
                    findings.append(dict(kind='dependency_dag', file=name,
                                         line=getattr(node, 'lineno', 0), target=target))

        if package != 'cortex' or name in PLATFORM_MIGRATION_ALLOWLIST:
            continue
        for node in _platform_branch_nodes(tree):
            findings.append(dict(kind='core_surface_branch', file=name, line=node.lineno))

    for name in sorted(PLATFORM_MIGRATION_ALLOWLIST & sources):
        try:
            source = (root / name).read_text(encoding='utf-8')
        except OSError:
            continue
        if not _MIGRATION_RETIREMENT.search(source):
            findings.append(dict(kind='migration_retirement_missing', file=name, line=1))
    return findings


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
            pkg = rel.parts[1] if tree == 'src' else None
            if scope == 'core' and pkg not in CORE or scope in ('slack','qq') and pkg != 'cortex_'+scope:
                continue
            data = file.read_bytes()
            if not (exclude_qq and pkg == 'cortex_qq'):
                findings.extend(privacy_findings(rel, data))
            if rel.parent == Path('.github/workflows') and rel.suffix in {'.yml', '.yaml'}:
                findings.extend(workflow_yaml_findings(rel, data))
            if file.suffix != '.py' or pkg not in CORE | ADAPTERS | {OFFICIAL_PLUGINS}:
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
                    target = name.partition('.')[0]
                    if ((target in ADAPTERS and target != pkg) or target == 'azimuthd_site'
                        or (target == OFFICIAL_PLUGINS and pkg != OFFICIAL_PLUGINS)
                        or (pkg == OFFICIAL_PLUGINS and target in CORE - {'cortex'})):
                        findings.append(dict(kind='import', file=str(rel), line=node.lineno, target=name))
    if scope in {'all', 'core'}:
        findings.extend(architecture_findings(root, members))
    if scope == 'all':
        findings.extend(import_closure_findings(root, members))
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
        if not (exclude_qq and top == 'cortex_qq'):
            findings.extend(privacy_findings(Path(name), data if rest != 'RECORD' else b''))
        if _DIST_INFO.fullmatch(top):
            metadata[name] = data
        else:
            actual[name] = data
    if exclude_qq:
        expected = {name: data for name, data in expected.items() if not name.startswith('cortex_qq/')}
        actual = {name: data for name, data in actual.items() if not name.startswith('cortex_qq/')}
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
        if fullname.split('.')[0] in ('cortex_slack','cortex_qq','slack_sdk'):
            raise RuntimeError('unexpected adapter import: '+fullname)
sys.meta_path.insert(0,Block())
sys.path.insert(0,sys.argv[1])
for name in ('cortex','cortex.routes','cortex.egress.delivery','cortex.scheduling.unified','cortex.platform_registry',
             'cortex.continuity','cortex.context_rebuild'):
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
    args = parser.parse_args()
    root = args.candidate.resolve(strict=True) if args.candidate else ROOT
    issues = audit(root, args.scope, args.exclude_qq)
    if not args.candidate:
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
