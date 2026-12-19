"""Freeze a venv package transaction and retain exactly the changed rollback wheels."""
from dataclasses import dataclass
import importlib.metadata as metadata
import json
from pathlib import Path
import sys

from packaging.utils import canonicalize_name
from packaging.version import Version

from azimuthd.core.host.lifecycle.update.install import run, target_spec


class TransactionUnavailable(ValueError):
    pass


def local_inventory():
    prefix = Path(sys.prefix).resolve()
    return {canonicalize_name(d.metadata['Name']): d.version for d in metadata.distributions()
            if d.metadata.get('Name') and Path(d.locate_file('')).resolve().is_relative_to(prefix)}


def pip(python, *args):
    return [python, '-m', 'pip', '--disable-pip-version-check', '--no-input', *args]


def require(argv):
    proc = run(argv)
    if proc.returncode:
        raise TransactionUnavailable('installer transaction preflight failed')
    return proc


def pip_inventory(python):
    report = require(pip(python, 'list', '--local', '--format=json')).stdout
    return {canonicalize_name(i['name']): i['version'] for i in json.loads(report)}


@dataclass
class VenvTransaction:
    python: str
    install_wheels: list[Path]
    rollback_wheels: list[Path]
    additions: list[str]
    inventory: dict[str, str]

    @classmethod
    def prepare(cls, folder, install, version, index):
        python = sys.executable
        root = Path(folder)
        pending, previous = root / 'new', root / 'previous'
        pending.mkdir()
        previous.mkdir()
        report = root / 'install.json'
        require(pip(python, 'install', '--upgrade', '--index-url', index,
                    '--dry-run', '--report', str(report), target_spec(install, version)))
        plan = json.loads(report.read_text())['install']
        affected = {canonicalize_name(row['metadata']['name']): str(Version(row['metadata']['version']))
                    for row in plan}
        inventory = local_inventory()
        if affected.get('azimuthd') != str(Version(version)) or 'azimuthd' not in inventory:
            raise TransactionUnavailable('installer did not resolve the exact target')
        replacements = [f'{key}=={value}' for key, value in affected.items()]
        rollback = [f'{key}=={inventory[key]}' for key in affected if key in inventory]
        # Don't run a source build during mutation. Local wheels also prevent
        # the resolver from choosing a different dependency set on its second run.
        require(pip(python, 'wheel', '--no-deps', '--index-url', index,
                    '--wheel-dir', str(pending), *replacements))
        require(pip(python, 'download', '--no-deps', '--only-binary=:all:', '--index-url', index,
                    '--dest', str(previous), *rollback))
        new, old = sorted(pending.glob('*.whl')), sorted(previous.glob('*.whl'))
        if len(new) != len(replacements) or len(old) != len(rollback):
            raise TransactionUnavailable('incomplete update or rollback wheel set')
        return cls(python, new, old, sorted(affected.keys() - inventory.keys()), inventory)

    def apply(self):
        return run(pip(self.python, 'install', '--no-index', '--no-deps', '--upgrade',
                       *map(str, self.install_wheels))).returncode == 0

    def restore(self):
        if self.additions and run(pip(self.python, 'uninstall', '-y', *self.additions)).returncode:
            return False
        return (run(pip(self.python, 'install', '--no-index', '--no-deps', '--force-reinstall',
                        *map(str, self.rollback_wheels))).returncode == 0 and
                pip_inventory(self.python) == self.inventory)


def interpreter_inventory(python):
    # Works in old releases and virtual environments without pip installed.
    probe = """import importlib.metadata as m,json,sys
from pathlib import Path
root=Path(sys.prefix).resolve()
print(json.dumps({d.metadata['Name']:d.version for d in m.distributions()
 if d.metadata.get('Name') and Path(d.locate_file('')).resolve().is_relative_to(root)}))"""
    result = require([python, '-c', probe])
    return {canonicalize_name(name): version for name, version in json.loads(result.stdout).items()}


def dependency_failures(installation, python):
    if installation.method == 'uv_tool':
        argv = ['uv', 'pip', 'check', '--python', python]
    elif installation.method == 'pipx':
        argv = ['pipx', 'runpip', 'azimuthd', 'check']
    else:
        argv = pip(python, 'check')
    p = run(argv, timeout=30)
    if p.returncode not in (0, 1):
        raise TransactionUnavailable('dependency verifier failed')
    if p.returncode == 1 and not (p.stdout.strip() or p.stderr.strip()):
        raise TransactionUnavailable('dependency verifier gave no diagnostics')
    return set((p.stdout if p.stdout.strip() else p.stderr).splitlines()) if p.returncode else set()
