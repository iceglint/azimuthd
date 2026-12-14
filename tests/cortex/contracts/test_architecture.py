"""Thin dependency and old-constructor guards tied to the published SPI."""
import ast
from pathlib import Path

from cortex.harness_registry import HarnessRegistration
from cortex.platform_registry import PolicyField, SurfaceAdapter


def test_old_positional_constructors_and_architecture_map():
    field = PolicyField({'type':'boolean'})
    assert field.inheritable is False
    assert SurfaceAdapter('legacy',None).inspect_target is None
    assert HarnessRegistration(lambda:None,None,None,False).capabilities is None
    root = Path(__file__).resolve().parents[3]
    text = (root/'ARCHITECTURE.md').read_text()
    assert 80 <= len(text.splitlines()) <= 110
    for entry in ('src/azimuthd/core/hot_document.py','src/azimuthd/core/live_policy.py','src/azimuthd/core/harness_registry.py',
                  'src/azimuthd/core/platform_registry.py','docs/cortex/architecture-contract.md'):
        assert (root/entry).is_file()


def test_new_core_boundaries_have_no_platform_imports_or_writable_inspection():
    root = Path(__file__).resolve().parents[3]
    for filename in ('hot_document.py','live_policy.py','harness_registry.py','inspect_cli.py','policy_cli.py'):
        tree = ast.parse((root/'src/cortex'/filename).read_text())
        for node in ast.walk(tree):
            if isinstance(node, ast.ImportFrom):
                assert (node.module or '').split('.')[0] not in {'cortex_slack','cortex_qq'}
            if filename == 'inspect_cli.py' and isinstance(node, ast.Call) and isinstance(node.func, ast.Name):
                assert node.func.id != 'Store'
