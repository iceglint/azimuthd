"""Update transaction: protect admissions, back up, install, verify, recover."""
from contextlib import closing, contextmanager, nullcontext
import fcntl
import json
import os
from pathlib import Path
import sqlite3
import subprocess
import sys
import tempfile
import time

from packaging.version import Version

from azimuthd.core.authority.grants.files import atomic_write_json
from azimuthd.core.edge.ports.harness_registry import update_adapter
from azimuthd.core.host.lifecycle.update.catalog import refresh, select, stable
from azimuthd.core.host.lifecycle.update.config import Context, no_check, no_install
from azimuthd.core.host.lifecycle.update.gate import admission_path, process_birth, restart_marker
from azimuthd.core.host.lifecycle.update.install import SUPPORTED, Installation, detect_install_method, manager_argv, run, sync_plugin, manager_owns_prefix
from azimuthd.core.host.lifecycle.update.transaction import dependency_failures, interpreter_inventory, local_inventory, VenvTransaction, TransactionUnavailable

STATUS_FIELDS = ('last_check_at', 'latest_pypi', 'latest_npm', 'last_attempt_at', 'last_result',
                 'failed_versions', 'restart_state', 'dsh')
ADVICE = {'git_checkout': 'Update the checkout with Git or azimuthctl deploy.',
          'docker': 'Pull a newer container image.',
          'system_managed': 'Use an isolated uv tool, pipx or virtual environment.',
          'unwritable': 'Update with the account that owns the installation.',
          'installer_unavailable': 'Use the tool manager that created this environment.'}


def load_state(ctx):
    try:
        data = json.loads((ctx.state / 'update-state.json').read_text())
        if not isinstance(data, dict):
            raise ValueError('expected an update state object')
        return data
    except FileNotFoundError:
        return {}


def save_state(ctx, state):
    atomic_write_json(ctx.state / 'update-state.json', state, mode=0o600, preserve_mode=False)


@contextmanager
def lock(path):
    fd = os.open(path, os.O_RDWR | os.O_CREAT | os.O_NOFOLLOW, 0o600)
    with os.fdopen(fd, 'r+') as handle:
        try:
            fcntl.flock(handle, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            yield False
        else:
            yield True


def _sqlite(db, *, writable=False):
    return closing(sqlite3.connect(Path(db).resolve().as_uri() + ('?mode=rw' if writable else '?mode=ro'),
                                   uri=True, timeout=2))


def busy(db, *, barrier=False):
    if not db.is_file():
        return False
    with _sqlite(db, writable=barrier) as conn:
        # Wait for any claim that passed its lock check before the updater
        # acquired the barrier. All later claims see the updater's flock.
        conn.execute('BEGIN IMMEDIATE' if barrier else 'BEGIN')
        tables = {r[0] for r in conn.execute("SELECT name FROM sqlite_master WHERE type='table'")}
        return any(table in tables and conn.execute(sql).fetchone() for table, sql in (
            ('turns', "SELECT 1 FROM turns WHERE state IN ('running','presenting') LIMIT 1"),
            ('deliveries', "SELECT 1 FROM deliveries WHERE state IN ('sending','retrying') LIMIT 1")))


def backup(ctx, target):
    if not ctx.db.is_file():
        return None
    directory = ctx.state / 'backups'
    directory.mkdir(mode=0o700, exist_ok=True)
    final = directory / f'core.sqlite3.pre-{target}.bak'
    fd, temp = tempfile.mkstemp(dir=directory)
    os.close(fd)
    try:
        deadline = time.monotonic() + 60

        def progress(*_):
            if time.monotonic() > deadline:
                raise TimeoutError('SQLite backup timed out')

        with _sqlite(ctx.db) as source, closing(sqlite3.connect(temp)) as dest:
            source.backup(dest, pages=128, progress=progress)
        os.replace(temp, final)
    finally:
        Path(temp).unlink(missing_ok=True)
    for old in sorted(directory.glob('core.sqlite3.pre-*.bak'),
                      key=lambda p: p.stat().st_mtime_ns, reverse=True)[3:]:
        old.unlink()
    return final


def _route_config(ctx):
    from azimuthd.core.host.lifecycle.onboarding import runtime_paths
    raw = dict(ctx.raw)
    _, routes, _ = runtime_paths(ctx.path, raw)
    try:
        mapping = json.loads(routes.read_text())
        from azimuthd.core.edge.ports.platform_registry import adapters
        raw['platforms'] = set(mapping.get('platforms') or {})
        raw['platforms'].update(adapter.name for adapter in adapters(discover=True)
                                if adapter.legacy_config_key and mapping.get(adapter.legacy_config_key))
    except (OSError, ValueError, AttributeError):
        pass
    return raw


def view(ctx, privacy='private', *, state=None, installation=None):
    if privacy == 'public':
        return {'status': 'unavailable_in_public'}
    state = load_state(ctx) if state is None else state
    p = ctx.policy
    result = {key: state.get(key) for key in STATUS_FIELDS}
    result.update(mode='auto' if p.enabled else 'notify' if p.notify else 'off',
                  scope=p.scope, check_interval_hours=p.check_interval_hours,
                  restart_policy=p.restart_policy, sync_dsh_plugin=p.sync_dsh_plugin,
                  check_status='disabled_by_env' if no_check() else state.get('check_result', 'not_checked'),
                  installation_disabled=no_install() or no_check())
    if privacy == 'private':
        install = installation or detect_install_method(_route_config(ctx))
        from azimuthd.core import __version__
        result.update(current=__version__, installed_version=install.version,
                      install_method=install.method, guidance=ADVICE.get(install.method),
                      extras=list(install.extras), mode=result['mode'])
    else:
        from azimuthd.core import __version__
        result['current'] = __version__
        for key in ('failed_versions', 'dsh'):
            result.pop(key)
    from azimuthd.core.host.lifecycle.update.requests import latest
    result['last_request'] = latest(ctx).get('status')
    result['available'] = select(state.get('pypi_versions', ()),
                                 result.get('installed_version', result['current']), p.scope)
    return result


def check(ctx, *, force=False, privacy='private'):
    if no_check():
        return view(ctx, privacy) | {'status': 'disabled_by_env'}
    ctx.state.mkdir(parents=True, exist_ok=True, mode=0o700)
    with lock(ctx.state / 'update.lock') as owned:
        if not owned:
            return view(ctx, privacy) | {'status': 'locked'}
        state = load_state(ctx)
        before = state.get('last_check_at')
        status = refresh(ctx, state, force=force)
        if state.get('last_check_at') != before:
            save_state(ctx, state)
        return view(ctx, privacy, state=state) | {'status': status}


def _version(python):
    proc = run([python, '-m', 'azimuthd.core.host.lifecycle.cli', '--version'], timeout=30)
    return proc.stdout.strip() if not proc.returncode else None


def _doctor(python, ctx):
    proc = run([python, '-m', 'azimuthd.core.host.lifecycle.cli', 'doctor', '--config', str(ctx.path), '--json'], timeout=45,
               env={**os.environ, 'AZIMUTHD_NO_UPDATE_CHECK': '1'})
    doc = json.loads(proc.stdout)
    failures = {c['id'] for c in doc['checks'] if c['status'] == 'fail'}
    if proc.returncode not in (0, 1) or (proc.returncode != 0 and not failures):
        raise ValueError('doctor did not complete')
    return failures


def _restart_command(ctx, *, source_pid=None):
    if ctx.policy.restart_policy != 'idle':
        return None
    if ctx.policy.restart_command:
        return ctx.policy.restart_command
    user = False
    unit = None
    if source_pid and os.environ.get('INVOCATION_ID'):
        try:
            for line in Path(f'/proc/{source_pid}/cgroup').read_text().splitlines():
                parts = line.split('/')
                user = any(part.startswith('user@') and part.endswith('.service') for part in parts)
                end = parts[-1]
                if end.endswith('.service') and not end.startswith('user@') and 'supervisor' not in end.lower():
                    unit = end
                    break
        except OSError:
            pass
    units = ctx.policy.systemd_units or ([unit] if unit else [])
    return ['systemctl', *(['--user'] if user else []), 'restart', *units] if units else None


def _restart(ctx, state, source_pid):
    command = _restart_command(ctx, source_pid=source_pid)
    if not command or no_install() or no_check():
        state['restart_state'] = 'pending_manual_restart'
    else:
        # The configured argv must perform the restart in the foreground.
        # Keep the claim lock until it really exits, and leave the old process
        # identity as a durable gate if stopping the unit also kills us.
        state['restart_state'] = 'restart_requested'
        save_state(ctx, state)
        marker = restart_marker(ctx.db)
        owners = {source_pid: process_birth(source_pid)} if source_pid else {}
        if command[0] == 'systemctl' and 'restart' in command:
            try:
                split = command.index('restart')
                status = run([*command[:split], 'show', '--property=MainPID', '--value', *command[split+1:]],
                             timeout=10)
                if not status.returncode:
                    for pid in status.stdout.split():
                        if pid.isdigit() and int(pid) > 1:
                            owners[int(pid)] = process_birth(pid)
            except (OSError, subprocess.SubprocessError):
                pass
        if ctx.db.is_file() and any(owners.values()):
            atomic_write_json(marker, owners, mode=0o600, preserve_mode=False)
        try:
            child = subprocess.Popen(command, start_new_session=True, stdin=subprocess.DEVNULL,
                                     stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
            if child.wait():
                state['restart_state'] = 'restart_failed'
        except OSError:
            state['restart_state'] = 'restart_failed'
        finally:
            marker.unlink(missing_ok=True)


def _incident(ctx, target, reason, restored):
    if ctx.db.is_file():
        from azimuthd.core.host.composition.ledger import Store
        with closing(Store(ctx.db)) as store:
            store.incident('auto_update', {'code': reason, 'target': target, 'restored': restored})


def _apply(ctx, state, install, target, index, source_pid):
    backup(ctx, target)
    python = sys.executable
    baseline = _doctor(python, ctx)
    baseline_dependencies = dependency_failures(install, python)
    before = local_inventory()
    with tempfile.TemporaryDirectory(prefix='update-rollback-', dir=ctx.state) as tmp:
        transaction = None
        if install.method == 'venv':
            try:
                transaction = VenvTransaction.prepare(tmp, install, target, index)
            except TransactionUnavailable:
                return 'rollback_artifact_unavailable'
        constraints = Path(tmp) / 'constraints.txt'
        constraints.write_text(''.join(f'{name}=={version}\n' for name, version in sorted(before.items())))
        if no_install() or no_check():
            return 'disabled_by_env'
        state.update(last_attempt_at=time.time(), last_result='installing')
        save_state(ctx, state)
        phase = 'install_failed'
        try:
            applied = (transaction.apply() if transaction else
                       run(manager_argv(install, target, index)).returncode == 0)
            if not applied:
                raise RuntimeError(phase)
            phase = 'verification_failed'
            if (_version(python) != str(Version(target)) or _doctor(python, ctx) - baseline or
                    dependency_failures(install, python) - baseline_dependencies):
                raise RuntimeError(phase)
        except (OSError, subprocess.SubprocessError, RuntimeError, ValueError, KeyError, TypeError):
            try:
                restored = (transaction.restore() if transaction else
                            manager_owns_prefix(install) and run(manager_argv(
                                install, install.version, index, constraints=constraints)).returncode == 0)
                if restored and not transaction:
                    returned = interpreter_inventory(python)
                    restored = all(returned.get(name) == version for name, version in before.items())
                restored = (restored and _version(python) == str(Version(install.version))
                            and not (_doctor(python, ctx) - baseline)
                            and not (dependency_failures(install, python) - baseline_dependencies))
            except (OSError, subprocess.SubprocessError, ValueError, KeyError, TypeError):
                restored = False
            state.setdefault('failed_versions', {})[target] = {'at': time.time(), 'reason': phase}
            state['last_result'] = 'rolled_back' if restored else 'rollback_failed'
            save_state(ctx, state)
            _incident(ctx, target, phase, restored)
            return state['last_result']
    state['last_result'] = 'updated'
    if not no_install() and not no_check():
        update_adapter().post_update(ctx, state, target, sync=sync_plugin)
    _restart(ctx, state, source_pid)
    return 'updated'


def update(ctx, *, automatic=False, dry=False, force=False, requested=None, source_pid=None):
    if no_install() or no_check():
        return {'status': 'disabled_by_env'}
    if automatic and not ctx.policy.enabled:
        return {'status': 'automatic_disabled'}
    install = detect_install_method(_route_config(ctx))
    if install.method not in SUPPORTED:
        return {'status': 'unsupported_installation', 'install_method': install.method,
                'guidance': ADVICE.get(install.method)}

    def plan(state):
        choices = state.get('pypi_versions', ())
        failed = state.get('failed_versions', {})
        if requested is not None:
            choices = [requested] if requested in choices else []
        target = select(choices, install.version, ctx.policy.scope, excluded=() if force else failed)
        if target:
            return target, 'planned'
        if select(choices, install.version, ctx.policy.scope):
            return None, 'blocked_failed_version'
        return None, 'requested_version_unavailable' if requested else 'up_to_date'

    if dry:
        state = load_state(ctx)
        refresh(ctx, state, force=True)
        target, reason = plan(state)
        if not manager_owns_prefix(install):
            return {'status': 'installer_target_mismatch', 'install_method': install.method}
        return {'status': 'planned' if target else reason, 'target': target, 'current': install.version,
                'install_method': install.method, 'extras': list(install.extras),
                'busy': busy(ctx.db), 'verification': ['version', 'doctor', 'dependencies'],
                'rollback': 'staged affected wheels' if install.method == 'venv' else 'installer with previous dependency constraints', 'restart_policy': ctx.policy.restart_policy,
                'sync_dsh_plugin': ctx.policy.sync_dsh_plugin,
                'install_argv': manager_argv(install, target, ctx.policy.pypi[1]) if target else None}

    ctx.state.mkdir(parents=True, exist_ok=True, mode=0o700)
    with lock(ctx.state / 'update.lock') as owned:
        if not owned:
            return {'status': 'locked'}
        # Config can change while the scheduler launches the subprocess.
        ctx = Context.load(ctx.path)
        if automatic and not ctx.policy.enabled:
            return {'status': 'automatic_disabled'}
        state = load_state(ctx)
        refresh(ctx, state, force=not automatic, automatic=automatic)
        target, reason = plan(state)
        if not target:
            if state.get('check_result') in ('offline', 'partial') and not state.get('pypi_versions'):
                reason = 'registry_unavailable'
            state['last_result'] = reason
            save_state(ctx, state)
            return {'status': reason, 'current': install.version}
        save_state(ctx, state)
        root = Path(sys.prefix) if install.method == 'venv' else Path(sys.prefix).parent
        with lock(root / '.azimuthd-update.lock') as package_lock:
            if not package_lock:
                return {'status': 'locked'}
            if not manager_owns_prefix(install):
                return {'status': 'installer_target_mismatch', 'install_method': install.method}
            if _version(sys.executable) != str(Version(install.version)):
                return {'status': 'installation_changed'}
            barrier = lock(admission_path(ctx.db)) if ctx.db.is_file() else nullcontext(True)
            with barrier as admitted:
                if not admitted or busy(ctx.db, barrier=True):
                    state['last_result'] = 'deferred_busy'
                    save_state(ctx, state)
                    return {'status': 'deferred_busy', 'target': target}
                try:
                    result = _apply(ctx, state, install, target, ctx.policy.pypi[1], source_pid)
                except (OSError, sqlite3.Error, subprocess.SubprocessError, ValueError, TypeError, KeyError):
                    result = 'update_precondition_failed'
                state['last_result'] = result
                save_state(ctx, state)
    return {'status': result, 'previous': install.version, 'target': target,
            **({'restart_state': state.get('restart_state'), 'dsh': state.get('dsh', [])}
               if result == 'updated' else {})}
