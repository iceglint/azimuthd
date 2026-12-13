"""Recognize installer ownership and express an exact-version transaction."""
from dataclasses import dataclass
import importlib.metadata as metadata
import json
import os
from pathlib import Path
import shutil
import subprocess
import sys
import sysconfig
import time

from packaging.requirements import Requirement

from .config import PROFILE
from .catalog import NPM_PACKAGE, select, stable

PACKAGE = 'azimuthd'
SUPPORTED = {'venv', 'uv_tool', 'pipx'}


@dataclass(frozen=True)
class Installation:
    method: str
    version: str
    extras: tuple = ()


def _extras(dist, raw):
    # Wheel metadata records available extras, not the extras requested by pip.
    # Keep extras whose direct optional dependencies are installed or whose
    # platform is explicitly enabled. Don't infer meta-extras such as dev/all.
    offered = set(dist.metadata.get_all('Provides-Extra') or ())
    selected = set()
    groups = {}
    for declaration in dist.requires or ():
        req = Requirement(declaration)
        if req.marker is None:
            continue
        for extra in offered - {'all', 'test', 'dev', 'cli'}:
            if not req.marker.evaluate({'extra': extra}) or req.marker.evaluate({'extra': ''}):
                continue
            if req.name == PACKAGE:
                continue
            try:
                dependency = metadata.distribution(req.name)
                owned = Path(dependency.locate_file('')).resolve().is_relative_to(Path(sys.prefix).resolve())
                present = owned and req.specifier.contains(dependency.version, prereleases=True)
            except metadata.PackageNotFoundError:
                present = False
            groups.setdefault(extra, []).append(present)
    selected.update(extra for extra, present in groups.items() if all(present))
    # Init uses routes.json, so use its enabled platform bindings too.
    platforms = raw.get('platforms') or {}
    from ..platform_registry import adapters
    selected.update(set(platforms) & offered)
    selected.update(adapter.name for adapter in adapters(discover=True)
                    if adapter.legacy_config_key and raw.get(adapter.legacy_config_key) and adapter.name in offered)
    return tuple(sorted(selected))


def detect_install_method(raw):
    from .. import __version__
    try:
        dist = metadata.distribution(PACKAGE)
        direct = json.loads(dist.read_text('direct_url.json') or '{}')
    except (metadata.PackageNotFoundError, ValueError, OSError):
        dist, direct = None, {}
    prefix = Path(sys.prefix)
    if raw.get('checkout') or dist is None or direct.get('dir_info', {}).get('editable'):
        return Installation('git_checkout', __version__)
    # A distribution from a different environment (e.g. PYTHONPATH) is not
    # evidence that the running interpreter owns this package.
    site_root = Path(dist.locate_file('')).resolve()
    from .. import __file__ as runtime_file
    if not site_root.is_relative_to(prefix.resolve()) or not Path(runtime_file).resolve().is_relative_to(site_root):
        return Installation('git_checkout', __version__)
    if Path('/.dockerenv').exists() or os.environ.get('AZIMUTHD_CONTAINER') == '1':
        return Installation('docker', dist.version)
    if sys.prefix == sys.base_prefix:
        return Installation('system_managed', dist.version)
    site = Path(sysconfig.get_path('purelib'))
    if not site.is_dir() or not site.stat().st_mode & 0o222 or not os.access(site, os.W_OK):
        return Installation('unwritable', dist.version)
    reported = 'venv'
    if (prefix / 'uv-receipt.toml').is_file():
        reported = 'uv_tool' if shutil.which('uv') else 'installer_unavailable'
        import tomllib
        receipt = tomllib.loads((prefix / 'uv-receipt.toml').read_text())
        requested = (receipt.get('tool') or {}).get('requirements') or []
        extras = {e for r in requested if isinstance(r, dict) and r.get('name') == PACKAGE
                  for e in (r.get('extras') or ())}
    elif (prefix / 'pipx_metadata.json').is_file():
        reported = 'pipx' if shutil.which('pipx') else 'installer_unavailable'
        main = json.loads((prefix / 'pipx_metadata.json').read_text()).get('main_package') or {}
        extras = set(main.get('extras') or ())
        if main.get('package_or_url'):
            try:
                extras.update(Requirement(main['package_or_url']).extras)
            except ValueError:
                # An installation from a path or direct archive isn't
                # necessarily safe to replace with the public package name.
                return Installation('installer_unavailable', dist.version)
    elif 'pipx' in prefix.parts or prefix.parent.name == 'tools' and 'uv' in prefix.parts:
        return Installation('installer_unavailable', dist.version)
    else:
        extras = set()
    return Installation(reported, dist.version, tuple(sorted(set(_extras(dist, raw)) | extras)))


def target_spec(install, version):
    if stable(version) is None:
        raise ValueError('expected a stable release version')
    extra = '[' + ','.join(install.extras) + ']' if install.extras else ''
    return f'{PACKAGE}{extra}=={version}'


def manager_argv(install, version, index, *, constraints=None):
    spec = target_spec(install, version)
    if install.method == 'uv_tool':
        return ['uv', 'tool', 'install', '--force', '--index-url', index,
                *(['--constraints', str(constraints)] if constraints else []), spec]
    if install.method == 'pipx':
        import shlex
        return ['pipx', 'install', '--force', '--index-url', index,
                *(['--pip-args', '-c ' + shlex.quote(str(constraints))] if constraints else []), spec]
    return [sys.executable, '-m', 'pip', 'install', '--disable-pip-version-check', '--no-input',
            '--upgrade', '--index-url', index, spec]


def run(argv, *, timeout=120, env=None):
    env = dict(env or os.environ)
    # Never validate or modify a source tree via the launcher's import path.
    env.pop('PYTHONPATH', None)
    env['PYTHONNOUSERSITE'] = '1'
    return subprocess.run(argv, cwd='/', env=env, timeout=timeout, capture_output=True, text=True)


def profiles(policy, raw):
    from ..paths import resolve_dsh_home
    root = (resolve_dsh_home(raw) / 'profiles').resolve()
    names = (p.name for p in root.iterdir()) if policy.dsh_profiles == 'auto' and root.is_dir() else (
        () if policy.dsh_profiles == 'auto' else policy.dsh_profiles)
    for name in sorted(set(names)):
        folder = root / name
        if not PROFILE.fullmatch(name) or name.lower() == 'desktop' or folder.resolve() != folder:
            continue
        try:
            package = json.loads((folder / 'package.json').read_text())
            if not any(NPM_PACKAGE in (package.get(field) or {}) for field in ('dependencies', 'devDependencies')):
                continue
            installed = json.loads((folder / 'node_modules' / NPM_PACKAGE / 'package.json').read_text())['version']
            if stable(installed, npm=True):
                yield name, installed, folder
        except (KeyError, OSError, ValueError, TypeError, AttributeError):
            continue


def sync_plugin(ctx, state, target):
    from ..files import atomic_write_json
    from ..paths import resolve_dsh_executable, resolve_dsh_home
    from .engine import lock
    dsh = resolve_dsh_executable(ctx.raw)
    results = []
    for name, _, folder in profiles(ctx.policy, ctx.raw):
        with lock(folder / '.azimuthd-update.lock') as owned:
            if not owned:
                results.append({'profile': name, 'status': 'locked'})
                continue
            current = next((v for p, v, _ in profiles(ctx.policy, ctx.raw) if p == name), None)
            if current is None:
                continue
            status_file = folder / '.azimuthd-update.json'
            try:
                profile_state = json.loads(status_file.read_text())
            except FileNotFoundError:
                profile_state = {}
            failures = profile_state.setdefault('failed', {})
            allowed = [v for v in state.get('npm_versions', []) if v not in failures]
            version = select([target], current, ctx.policy.scope, npm=True) if target in allowed else None
            version = version or select(allowed, current, ctx.policy.scope, npm=True)
            if not version:
                continue
            retry = profile_state.setdefault('retry', {})
            now = int(time.time() * 1000)
            if retry.get(version, 0) > now:
                results.append({'profile': name, 'target': version, 'status': 'retry_later'})
                continue
            retry.pop(version, None)
            try:
                proc = run([dsh, 'plugin', '--profile', name, 'add', NPM_PACKAGE + '@' + version],
                           env={**os.environ, 'npm_config_registry': ctx.policy.npm,
                                'NPM_CONFIG_REGISTRY': ctx.policy.npm, 'DSH_HOME': str(resolve_dsh_home(ctx.raw))})
                verified = any(p == name and v == version for p, v, _ in profiles(ctx.policy, ctx.raw))
                status = ('retry_later' if proc.returncode else 'updated' if verified else 'failed')
            except (OSError, subprocess.SubprocessError):
                status = 'retry_later'
            if status == 'failed':
                failures[version] = now
            if status == 'retry_later':
                retry[version] = now + 300_000
            atomic_write_json(status_file, {**profile_state, 'status': status, 'target': version},
                              mode=0o600, preserve_mode=False)
            results.append({'profile': name, 'previous': current, 'target': version, 'status': status})
    return results


def manager_owns_prefix(install, prefix=None):
    if install.method == 'venv':
        return True
    prefix = Path(prefix or sys.prefix).resolve()
    probe = (['uv', 'tool', 'dir'] if install.method == 'uv_tool' else
             ['pipx', 'environment', '--value', 'PIPX_LOCAL_VENVS'])
    try:
        result = run(probe, timeout=10)
        root = result.stdout.strip()
        return (result.returncode == 0 and root and Path(root).is_absolute() and
                (Path(root) / PACKAGE).resolve() == prefix)
    except (OSError, subprocess.SubprocessError):
        return False
