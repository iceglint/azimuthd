"""Publisher-only extended checks, outside the receiver kernel contract.

Preserve the already-loaded core guard; optional document-only checks and
snapshot/compatibility inspection belong to this independently released helper.
"""
from contextlib import closing
import json,os,sqlite3,stat
from pathlib import Path
from azimuthd.tools.process.config_guard import ConfigGuardError, require_service_user, check_file, VERSION

def configuration_health(cfg, root, *, check_session_bindings=True):
    """No Slack calls, repairs, session allocation, or recovering DB constructors.

    The default remains the complete check required by mutations and dispatch.
    An incident publisher may explicitly check documents only when the business
    database is unavailable; that result does not verify runtime bindings.
    """
    from azimuthd.surfaces.slack.product.ops.reply_modes import load_modes
    from azimuthd.surfaces.slack.product.ops.session_policies import load_policies
    from azimuthd.surfaces.slack.product.ops.workspace_routes import load_routes, default_profile, identity
    root = Path(root)
    uid = require_service_user(root)
    paths = {
        'reply_modes': Path(cfg.get('reply_modes_file', root / 'reply-modes-v2.json')),
        'session_policies': Path(cfg.get('session_policies_file', root / 'session-policies.json')),
        'workspace_routes': Path(cfg['workspace_routes_file']),
    }
    files = {}
    documents = {}
    loaders = {'reply_modes': load_modes, 'session_policies': load_policies,
               'workspace_routes': load_routes}
    for name, path in paths.items():
        try:
            metadata = check_file(path, uid)
            # Parse and validate as the service user; a root read is insufficient.
            documents[name] = loaders[name](path)
        except ConfigGuardError:
            raise
        except (OSError, ValueError, TypeError, KeyError) as exc:
            raise ConfigGuardError('configuration_unavailable', path=str(path),
                                   cause=type(exc).__name__) from None
        if not os.access(path.parent, os.W_OK | os.X_OK):
            raise ConfigGuardError('config_directory_not_writable', path=str(path.parent))
        lock = path.with_suffix('.lock')
        if lock.exists():
            check_file(lock, uid)
            with lock.open('r+'):
                pass
        files[name] = {'path': str(path), 'uid': metadata.st_uid,
                       'mode': oct(stat.S_IMODE(metadata.st_mode)), 'readable': True}
    modes = documents['reply_modes']
    routes = documents['workspace_routes']['channels']
    # load_routes already validates every path. Reuse this invocation's snapshot
    # for every session, rather than reparsing all routes for each binding.
    # Nothing is cached across checks: configuration changes apply next time.
    base = default_profile(cfg)
    homes = {}
    for candidate in [base, *routes.values()]:
        prior = homes.setdefault(candidate['codex_home'], candidate['workspace'])
        if prior != candidate['workspace']:
            raise ValueError('one Codex home cannot back different workspace directories')
    checked = 0 if check_session_bindings else None
    database = Path(cfg.get('state_database', root / 'state.sqlite3'))
    if check_session_bindings and database.exists():
        with closing(sqlite3.connect(f'file:{database}?mode=ro', uri=True)) as db:
            tables = {r[0] for r in db.execute("select name from sqlite_master where type='table'")}
            if 'session_runtimes' in tables:
                for conversation, workspace, home in db.execute(
                        'select conversation,workspace,codex_home from session_runtimes'):
                    parts = conversation.split(':')
                    if len(parts) < 3 or parts[0] != cfg['team_id']:
                        raise ConfigGuardError('invalid_session_binding')
                    expected = identity(routes.get(parts[1], base))
                    if (workspace, home) != expected:
                        # A compatibility symlink after an atomic directory
                        # rename changes spelling, not the bound directories.
                        try:
                            same = all(Path(actual).samefile(wanted)
                                       for actual, wanted in zip((workspace, home), expected))
                        except (OSError, ValueError, TypeError):
                            same = False
                        if not same:
                            raise ConfigGuardError('session_workspace_mismatch', channel=parts[1])
                    checked += 1
    return {'ok': True, 'version': VERSION, 'verified_uid': uid, 'files': files,
            'reply_default': modes['default'], 'registered_workspace_channels': len(routes),
            'session_bindings_checked': checked}


def mutate_guarded_config(path, mutate, *, readback_error='configuration readback mismatch',
                          lock_fn=None, write_fn=None):
    """Apply ``mutate(cfg)`` under ``config_lock`` with pre/post health and readback verification."""
    if lock_fn is None:
        from azimuthd.tools.process.config_guard import config_lock as lock_fn
    if write_fn is None:
        from azimuthd.tools.process.atomic_config import write_json as write_fn
    path = Path(path)
    with lock_fn(path):
        cfg = json.loads(path.read_text())
        configuration_health(cfg, path.parent)
        mutate(cfg)
        write_fn(path, cfg)
        actual = json.loads(path.read_text())
        if actual != cfg:
            raise ValueError(readback_error)
        return actual, configuration_health(actual, path.parent)


def flush_pending_service_incidents(pending_dir, *, config=None, on_error=None):
    """Deliver queued ``*.json`` service incident payloads and unlink confirmed files."""
    errors = []
    for path in Path(pending_dir).glob('*.json'):
        try:
            from azimuthd.surfaces.slack.product.incident_hooks import callback
            report_service = callback(config or {}, 'report')
            if not report_service:
                break
            report_service(**json.loads(path.read_text()))
            path.unlink(missing_ok=True)
        except Exception as exc:
            errors.append({'error': type(exc).__name__, 'pending': path.name})
            if on_error is not None:
                on_error(path, exc)
    return errors


def emit_durable_service_incident(ledger, pending_dir, filename, data, *,
                                  runtime_root=None, write_fn=None, flush_fn=None, config=None):
    """Persist one bounded incident payload to ``pending_dir`` (live runtime DB only) and flush."""
    if runtime_root is None:
        from azimuthd.surfaces.slack.product.runtime_paths import RUNTIME_ROOT as runtime_root
    if write_fn is None:
        from azimuthd.tools.process.atomic_config import write_json as write_fn
    database = ledger.db.execute('pragma database_list').fetchone()[2]
    if not database or Path(database).resolve().parent != Path(runtime_root).resolve():
        return
    from azimuthd.core.capabilities.plugins.extensions import ExtensionError
    from azimuthd.surfaces.slack.product.incident_hooks import callback
    try:
        report_service = callback(config or {}, 'report')
    except ExtensionError as exc:
        ledger.audit('extension.unavailable', {'component': 'slack.incidents', 'error': str(exc)})
        return
    if not report_service:
        return
    path = Path(pending_dir) / filename
    try:
        path.parent.mkdir(parents=True, exist_ok=True, mode=0o700)
        write_fn(path, data)
    except OSError:
        report_service(**data)
        return
    if flush_fn is not None:
        flush_fn()
    else:
        flush_pending_service_incidents(pending_dir, config=config)
