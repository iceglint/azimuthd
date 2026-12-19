"""Core invariants and advisory reading-order checks, on canonical source."""
import ast
from importlib.util import resolve_name
from pathlib import Path
import re

from azimuthd.core.edge.ports.harness_registry import HarnessRegistration
from azimuthd.core.edge.ports.platform_registry import PolicyField, SurfaceAdapter


ROOT = Path(__file__).resolve().parents[2]
SRC = ROOT / 'src'
CORE = SRC / 'azimuthd/core'
BOUNDARIES = (
    'policy/routes/hot_document.py',
    'policy/routes/live_policy.py',
    'edge/ports/harness_registry.py',
    'host/lifecycle/inspect_cli.py',
    'host/lifecycle/policy_cli.py',
)
SURFACE_PREFIXES = ('cortex_qq', 'cortex_slack', 'azimuthd.surfaces.qq', 'azimuthd.surfaces.slack')


def _import_targets(node, package):
    if isinstance(node, ast.Import):
        return [item.name for item in node.names]
    if isinstance(node, ast.ImportFrom):
        base = resolve_name('.' * node.level + (node.module or ''), package)
        return [f'{base}.{item.name}' for item in node.names]
    return []


def test_old_positional_constructors():
    field = PolicyField({'type':'boolean'})
    assert field.inheritable is False
    assert SurfaceAdapter('legacy',None).inspect_target is None
    assert HarnessRegistration(lambda:None,None,None,False).capabilities is None


def test_architecture_map_links_to_canonical_source():
    """The orientation page must still lead readers to the live entrypoints."""
    text = (ROOT / 'ARCHITECTURE.md').read_text(encoding='utf-8')
    links = set(re.findall(r'\]\(([^()\s]+)\)', text))
    required = {
        'docs/architecture-contract.md',
        'src/azimuthd/core/edge/ports/platform_registry.py',
        'src/azimuthd/core/edge/ports/harness_registry.py',
        'src/azimuthd/core/policy/routes/hot_document.py',
        'src/azimuthd/core/policy/routes/live_policy.py',
    }
    assert required <= links, sorted(required - links)
    for link in sorted(links):
        path = link.partition('#')[0]
        if path and '://' not in path:
            assert (ROOT / path).is_file(), link


def test_new_core_boundaries_have_no_platform_imports():
    errors = []
    for relative in BOUNDARIES:
        path = CORE / relative
        package = '.'.join(path.parent.relative_to(SRC).parts)
        for node in ast.walk(ast.parse(path.read_bytes(), filename=str(path))):
            for target in _import_targets(node, package):
                if any(target == prefix or target.startswith(prefix + '.') for prefix in SURFACE_PREFIXES):
                    errors.append(f'{path.relative_to(ROOT)}:{node.lineno}: imports {target}')
    assert not errors, '\n'.join(errors)


def test_inspection_does_not_construct_store():
    path = CORE / 'host/lifecycle/inspect_cli.py'
    nodes = list(ast.walk(ast.parse(path.read_bytes(), filename=str(path))))
    store_names = {'Store'} | {
        item.asname for node in nodes if isinstance(node, ast.ImportFrom)
        for item in node.names if item.name == 'Store' and item.asname
    }
    for node in nodes:
        if isinstance(node, ast.Call):
            func = node.func
            assert not (
                isinstance(func, ast.Name) and func.id in store_names
                or isinstance(func, ast.Attribute) and func.attr == 'Store'
            ), f'{path.relative_to(ROOT)}:{node.lineno}: inspection constructs Store'


def test_core_subdomains_follow_the_declared_dependency_order():
    """Reject a reverse edge at its source, including imports in function bodies."""
    paths = {
        '.'.join(path.relative_to(SRC).with_suffix('').parts).removesuffix('.__init__'): path
        for path in CORE.rglob('*.py')
    }
    # The SQLite Store itself is under runtime/sessions. Its transactions
    # receive host hooks; locating it here does not add a second Store owner.
    order = {name: index for index, name in enumerate(
        'ports policy capabilities runtime authority custody events cognition http host'.split()
    )}

    def role(module):
        parts = module.split('.')
        if len(parts) < 3:
            return None
        return parts[3] if parts[2] == 'edge' and len(parts) > 3 else parts[2]

    errors = []
    for module, path in paths.items():
        domain = role(module)
        if domain not in order:
            continue
        package = module if path.name == '__init__.py' else module.rpartition('.')[0]
        for node in ast.walk(ast.parse(path.read_bytes())):
            for target in _import_targets(node, package):
                while target and target not in paths:
                    target = target.rpartition('.')[0]
                destination = role(target)
                if destination in order and order[destination] > order[domain]:
                    errors.append(f'{path.relative_to(SRC)}:{node.lineno}: {domain} imports {destination} ({target})')
    assert not errors, '\n'.join(errors)


def test_store_constructor_business_hooks_only_shrink():
    path = CORE / 'runtime/sessions/store.py'
    module = ast.parse(path.read_bytes(), filename=str(path))
    store = next(node for node in module.body if isinstance(node, ast.ClassDef) and node.name == 'Store')
    args = next(
        node.args for node in store.body if isinstance(node, ast.FunctionDef) and node.name == '__init__'
    )
    # These are the five remaining business seams on e70a29cb, not allowable
    # extension names. Remove a hook from this tuple in the same change that
    # removes it from Store, so it cannot be silently reintroduced later.
    legacy_hooks = ('events', 'authority', 'admission', 'submit_output', 'notice')
    actual = (
        tuple(arg.arg for arg in args.posonlyargs),
        tuple(arg.arg for arg in args.args),
        args.vararg.arg if args.vararg else None,
        tuple(arg.arg for arg in args.kwonlyargs),
        args.kwarg.arg if args.kwarg else None,
    )
    sqlite_positional = ('self', 'path')
    sqlite_keyword = ('timeout',)
    expected = ((), sqlite_positional, None, legacy_hooks + sqlite_keyword, None)
    assert actual == expected, (
        'Store must not gain constructor seams (including *args/**kwargs). '
        'Retire removed hooks from the baseline in the same change; document a genuine SQLite '
        f'infrastructure parameter separately. Expected {expected!r}, found {actual!r}.'
    )


# Wave 1's integrated reading-order baseline. Revisit when the architecture
# changes; line counts and positions are review signals, not limits.
# Each value: physical lines, primary entry lines, locally defined stage lines.
STEPDOWN_BASELINE = {
    'custody/inbox/dispatch.py': (
        514, {'Dispatcher.run': 36, 'Dispatcher.tick': 44},
        {'Dispatcher._collect_finished_jobs': 78},
    ),
    'runtime/sessions/pool.py': (
        953, {'WorkerPool.run': 64, 'WorkerPool.acquire': 89, 'WorkerPool.retire_idle': 144},
        {'WorkerPool._reattach': 393},
    ),
    'runtime/turns/turn_pipeline.py': (1283, {'run': 31}, {'_prepare_turn': 927}),
    'custody/outbox/delivery.py': (
        913, {'Delivery.run': 43, 'Delivery.once': 66}, {'Delivery._checkpoint': 660},
    ),
    'edge/http/api.py': (224, {'build_app': 35}, {'_ledger_writer': 166}),
    'events/scheduling/wakeups.py': (
        1281, {'WakeupSupervisor.run': 66, 'WakeupSupervisor.once': 71},
        {'WakeupSupervisor._evaluate_timer_row': 117},
    ),
}

# Only observed omissions, not an inventory of Core. Drop items when cured.
MISSING_PURPOSE_BASELINE = {
    'authority/grants/files/authority.py',
    'authority/grants/files/transport.py',
    'capabilities/media/rendering/service_assets/app.py',
    'capabilities/media/rendering/service_assets/client.py',
    'capabilities/plugins/plugins/cli.py',
    'capabilities/plugins/plugins/isolation.py',
    'capabilities/plugins/plugins/registry.py',
    'cognition/state/profile_storage.py',
    'edge/ports/credentials.py',
    'events/bus/routing.py',
    'events/scheduling/calendar.py',
    'events/scheduling/models.py',
    'events/scheduling/port.py',
    'events/scheduling/service.py',
    'events/scheduling/task_trigger.py',
    'host/lifecycle/event_cli.py',
    'runtime/sessions/resource_context.py',
    'runtime/turns/environment.py',
}


def _flow_lines(tree):
    """Module functions and direct class methods, not imports, types or nested closures."""
    functions = (ast.FunctionDef, ast.AsyncFunctionDef)
    lines = {node.name: node.lineno for node in tree.body if isinstance(node, functions)}
    for node in tree.body:
        if isinstance(node, ast.ClassDef):
            lines.update({
                f'{node.name}.{method.name}': method.lineno
                for method in node.body if isinstance(method, functions)
            })
    return lines


def _structure_changes(core):
    seen = set()
    for path in sorted(core.rglob('*.py')):
        relative = path.relative_to(core).as_posix()
        seen.add(relative)
        source = path.read_bytes()
        tree = ast.parse(source, filename=str(path))
        if (path.name != '__init__.py' and relative not in MISSING_PURPOSE_BASELINE
                and not (ast.get_docstring(tree) or '').strip()):
            yield f'{relative}: no module purpose docstring; check whether its responsibility is clear'
        baseline = STEPDOWN_BASELINE.get(relative)
        if baseline is None:
            continue
        old_size, entries, stages = baseline
        size = len(source.splitlines())
        if size > old_size:
            yield f'{relative}: grew from {old_size} to {size} lines; check cohesion'
        lines = _flow_lines(tree)
        for name in entries.keys() | stages.keys():
            if name not in lines:
                yield f'{relative}: {name} moved or renamed; check the entry/stage map'
        for entry, old_line in entries.items():
            if entry not in lines:
                continue
            line = lines[entry]
            if line > old_line:
                yield f'{relative}:{line}: {entry} moved down from line {old_line}; read the first screen'
            for stage, old_stage in stages.items():
                if stage in lines and old_line < old_stage and lines[stage] < line:
                    yield f'{relative}:{line}: {entry} now follows stage {stage} (line {lines[stage]})'
    for relative in sorted(STEPDOWN_BASELINE.keys() - seen):
        yield f'{relative}: exemplar moved; check the entry/stage map'


def test_core_stepdown_advisory(capsys):
    findings = sorted(_structure_changes(CORE))
    if findings:
        # Print even for a passing test; warnings-as-errors must not turn
        # line positions, file size or inferred purpose into CI failures.
        with capsys.disabled():
            print('\nCore structure (review only):\n  ' + '\n  '.join(findings))


def test_transport_and_cli_cold_start_never_loads_the_web_stack():
    import subprocess
    import sys

    entries = (
        'azimuthd.core.edge.http.task_mcp',
        'azimuthd.core.host.lifecycle.task_cli',
        'azimuthd.core.host.lifecycle.cli_entry',
        'azimuthd.core.edge.ports.contracts',
        'azimuthd.core.runtime.sessions.store',
        'azimuthd.core.host.composition.ledger',
        'azimuthd.core.custody.inbox',
        'azimuthd.core.custody.outbox',
        'azimuthd.core.edge.http.surface_protocol',
        'azimuthd.surfaces.source.wire',
        'azimuthd.surfaces.qq.source.listener',
        'azimuthd.surfaces.slack.source.listener',
        'azimuthd.surfaces.slack.product.native_host',
        'azimuthd.router.service.daemon',
    )
    program = """
import importlib, importlib.abc, sys
forbidden = {'fastapi', 'starlette', 'uvicorn'}
attempted = []
class NoWeb(importlib.abc.MetaPathFinder):
    def find_spec(self, fullname, path=None, target=None):
        if fullname.split('.')[0] in forbidden:
            attempted.append(fullname)
            raise ModuleNotFoundError(fullname)
sys.meta_path.insert(0, NoWeb())
importlib.import_module(sys.argv[1])
assert not attempted, attempted
assert not (forbidden & sys.modules.keys())
"""
    for name in entries:
        result = subprocess.run([sys.executable, '-c', program, name], cwd=ROOT,
                                capture_output=True, text=True, timeout=15)
        assert result.returncode == 0, (name, result.stderr)
