"""Synchronize existing native plugin profiles after a successful Azimuthd update."""
import json
import os
import subprocess
import time
from types import SimpleNamespace

from azimuthd.core.host.lifecycle.update.catalog import select, stable
from azimuthd.core.host.lifecycle.update.config import PROFILE

NPM_PACKAGE = 'dsh-plugin-azimuthd'


def profiles(policy, raw):
    from azimuthd.core.edge.ports.paths import resolve_dsh_home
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


def sync_plugin(ctx, state, target, *, run, lock):
    from azimuthd.core.authority.grants.files import atomic_write_json
    from azimuthd.core.edge.ports.paths import resolve_dsh_executable, resolve_dsh_home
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


def _post_update(ctx, state, target, *, sync):
    if ctx.policy.sync_dsh_plugin:
        try:
            state['dsh'] = sync(ctx, state, target)
        except (OSError, ValueError):
            state['dsh'] = [{'status': 'failed'}]


def _registry_url(policy):
    return policy.npm + '/' + NPM_PACKAGE


UPDATE_ADAPTER = SimpleNamespace(package=NPM_PACKAGE, registry_url=_registry_url,
                                 profiles=profiles, sync_plugin=sync_plugin, post_update=_post_update)
