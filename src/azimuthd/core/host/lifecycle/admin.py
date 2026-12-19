"""Idempotent local service enrollment and read-only functional inspection."""
from azimuthd.core.edge.ports import paths
import argparse
import json
import os
from pathlib import Path
import pwd
import subprocess
import tempfile

from azimuthd.core.cognition.state.profile_storage import config_lock, write_json


from azimuthd.core.capabilities.plugins.plugin_registry import call


def retired_units(config):
    return (*config.get('retired_companion_units', ()),
            *call(config, 'retired_core_units', default=()))


def migrate_services(path):
    """Idempotently migrate active principals from legacy `companions` to canonical `services`."""
    removed = []
    migrated = []
    with config_lock(path):
        cfg = json.loads(path.read_text())
        retired_principals = call(cfg, 'retired_service_principals', default=())
        legacy = cfg.get('companions')
        services = dict(cfg.get('services') or {})
        changed = False
        if isinstance(legacy, dict):
            for name, spec in legacy.items():
                if name in retired_principals:
                    removed.append(name)
                    continue
                if name not in services:
                    services[name] = spec
                    migrated.append(name)
            del cfg['companions']
            changed = True
        for retired in retired_principals:
            if retired in services:
                del services[retired]
                if retired not in removed:
                    removed.append(retired)
                changed = True
        if changed:
            cfg['services'] = services
            write_json(path, cfg)
    return {'services': sorted(services), 'migrated': sorted(migrated), 'removed': sorted(removed)}


def retire_legacy_units(path):
    "Idempotently strip retired companion units from Core and Slack configs before Core cutover.\n\n    Removing them alongside stopping the daemons keeps an older rollback generation's\n    `azimuthd.core.host.lifecycle.cli deploy` from failing on stopped auxiliary units or reviving them via\n    legacy Slack `consumer_units` supervision.\n    "
    core_removed = []
    with config_lock(path):
        cfg = json.loads(path.read_text())
        changed = False
        aux = cfg.get('auxiliary_units')
        if isinstance(aux, dict):
            for unit in retired_units(cfg):
                if unit in aux:
                    del aux[unit]
                    core_removed.append(unit)
                    changed = True
            if core_removed:
                retired = cfg.setdefault('retired_companion_units', [])
                if isinstance(retired, list):
                    for unit in core_removed:
                        if unit not in retired:
                            retired.append(unit)
        if changed:
            write_json(path, cfg)

    from azimuthd.core.edge.ports.platform_registry import lifecycle
    result = {'core_removed': core_removed}
    for contribution in lifecycle('retire_units', cfg):
        result.update(contribution)
    return result


BOUNDED_STOP_UNITS = (
    'cortex-router.service',
    'cortex-message.service',
    'cortex-workers.service',
)
NEEDRESTART_SNIPPET = (
    '# Azimuthd services manage their own zero-downtime\n'
    '# rollouts, durable listeners, and detached cortex-session-* worker units.\n'
    '$nrconf{override_rc}->{qr(^cortex-.*\\.service$)} = 0;\n'
)


def _install_unit(text,destination):
    with tempfile.NamedTemporaryFile(mode='w') as stream:
        stream.write(text);stream.flush()
        subprocess.run(['sudo','-n','install','-m','644',stream.name,str(destination)],check=True)


def decouple_host_unit_text(text, *, stop_timeout=None, strip_after=None):
    """Strip cross-unit stop ordering coupling and optionally bound TimeoutStopSec."""
    if strip_after is None:
        from azimuthd.core.edge.ports.platform_registry import lifecycle
        strip_after = ('cortex-message.service', *(unit for units in lifecycle('stop_order_units') for unit in units))
    lines=[];section=None;saw_stop_timeout=False;service_end=None
    for line in text.splitlines(keepends=True):
        stripped=line.strip()
        if stripped.startswith('[') and stripped.endswith(']'):
            if section=='[Service]' and service_end is None:
                service_end=len(lines)
            section=stripped
        if section=='[Unit]' and line.startswith('After='):
            units=[u for u in stripped.partition('=')[2].split() if u not in strip_after]
            if not units:continue
            line='After='+' '.join(units)+('\n' if line.endswith('\n') else '')
        elif section=='[Service]' and stop_timeout is not None and line.startswith('TimeoutStopSec='):
            saw_stop_timeout=True
            line=f'TimeoutStopSec={stop_timeout}'+('\n' if line.endswith('\n') else '')
        lines.append(line)
    if stop_timeout is not None and not saw_stop_timeout and any(l.strip()=='[Service]' for l in lines):
        insert_at=len(lines) if service_end is None else service_end
        while insert_at>0 and lines[insert_at-1].strip()=='':
            insert_at-=1
        lines.insert(insert_at,f'TimeoutStopSec={stop_timeout}\n')
    return ''.join(lines)


def schedule_unit_text(text):
    """Keep local queue admission independent of Message shutdown ordering."""
    return decouple_host_unit_text(text, stop_timeout=None, strip_after=('cortex-message.service',))


def prepare_schedule_unit(path=None):
    """Repair the existing scheduler unit only; never start or restart it."""
    from azimuthd.core.edge.ports.platform_registry import lifecycle
    results = lifecycle('prepare_schedule_unit', path)
    if not results:
        raise ValueError('no Surface schedule unit configured')
    return results[0]


def prepare_host_units(
    systemd_dir=Path('/etc/systemd/system'),
    needrestart_dir=Path('/etc/needrestart/conf.d'),
    stop_timeout=60,
    config=None,
):
    """Decouple Cortex After= ordering, bound non-consumer stop timeouts, and install needrestart exemption."""
    changed=[]
    checked=[]
    from azimuthd.core.edge.ports.platform_registry import lifecycle
    surface_units = tuple(unit for spec in lifecycle('deployment', {})
                          for key in ('host_units', 'source_units') for unit in spec.get(key, ()))
    for unit in (*BOUNDED_STOP_UNITS, *surface_units):
        target=systemd_dir/unit
        if not target.is_file():continue
        checked.append(unit)
        original=target.read_text()
        updated=decouple_host_unit_text(original,stop_timeout=stop_timeout)
        if updated!=original:
            _install_unit(updated,target)
            changed.append(unit)
        if target.read_text()!=updated:raise RuntimeError(f'unit readback mismatch: {target}')

    needrestart_changed=False
    needrestart_path=None
    if needrestart_dir is not None and needrestart_dir.is_dir():
        needrestart_path=needrestart_dir/'90-cortex-controller.conf'
        snippet=call(config, 'needrestart_core_snippet', default=NEEDRESTART_SNIPPET)
        current=needrestart_path.read_text() if needrestart_path.is_file() else None
        if current!=snippet:
            _install_unit(snippet,needrestart_path)
            needrestart_changed=True
        if needrestart_path.read_text()!=snippet:
            raise RuntimeError('needrestart snippet readback mismatch')
    subprocess.run(['sudo','-n','systemctl','daemon-reload'],check=True)
    return {
        'checked_units':checked,
        'changed_units':changed,
        'needrestart_file':str(needrestart_path) if needrestart_path else None,
        'needrestart_changed':needrestart_changed,
        'restarted_units':[],
    }


def verify_core(path, commit):
    """Reuse normal deploy dependency/PID validation for promotion, read-only."""
    from azimuthd.core.host.lifecycle.cli import unit_changed, unit_health, unit_runtime
    cfg=json.loads(path.read_text())
    if subprocess.run(['git','-C',cfg['checkout'],'diff','--quiet','HEAD','--','src']).returncode:
        return {'ok':False,'reason':'runtime source does not match its Git generation'}
    checks={}
    from azimuthd.core.edge.ports.platform_registry import lifecycle
    for unit in (
        'cortex-message.service',
        'cortex-workers.service',
        *(unit for units in lifecycle('recovery_units') for unit in units),
    ):
        health=unit_health(cfg,unit);runtime=unit_runtime(unit)
        loaded=(health.get('loaded_generation') or {}).get('git_commit')
        checks[unit]=bool(loaded and not (health.get('loaded_generation') or {}).get('worktree_dirty')
            and not unit_changed(cfg,unit,loaded,commit)
            and str(health.get('pid'))==runtime.get('MainPID')
            and runtime.get('ActiveState')=='active')
    return {'ok':all(checks.values()),'units':checks,'git_commit':commit}


def watchdog_source_status(checkout, commit):
    """Compare installed recovery code to the selected Git blob, not the checker's source."""
    script = checkout.state_dir / 'bootstrap/watchdog.py'
    for path in ('src/azimuthd/core/host/lifecycle/watchdog.py', 'src/azimuthd/core/runtime/watchdog.py',
                 'src/azimuthd/core/companion/watchdog.py'):
        source = checkout.git('rev-parse', '--verify', f'{commit}:{path}', check=False)
        if not source.returncode:
            break
    else:
        return {'state': 'source_unavailable', 'installed': str(script)}
    expected = source.stdout.strip()
    template = checkout.git('show', f'{commit}:{path}').stdout
    if 'SURFACE_RECOVERY_SOURCES = None' in template:
        from azimuthd.core.edge.ports.platform_registry import lifecycle
        hooks = []
        for path in lifecycle('watchdog_source_path'):
            hook = checkout.git('show', f'{commit}:{path}', check=False)
            if hook.returncode and '/product/' in path:  # Before the surface layout migration.
                hook = checkout.git('show', f"{commit}:{path.replace('/product/', '/', 1)}", check=False)
            if hook.returncode:
                return {'state': 'source_unavailable', 'installed': str(script), 'missing': path}
            hooks.append(hook.stdout)
        expected_source = template.replace('SURFACE_RECOVERY_SOURCES = None',
                                           'SURFACE_RECOVERY_SOURCES = ' + repr(tuple(hooks)), 1)
        expected = subprocess.check_output(['git', 'hash-object', '--stdin'],
                                           input=expected_source, text=True).strip()
    if not script.is_file():
        return {'state': 'not_installed', 'installed': str(script), 'expected_blob': expected}
    actual = checkout.git('hash-object', '--no-filters', str(script)).stdout.strip()
    return {'state': 'current' if actual == expected else 'drifted', 'installed': str(script),
            'expected_blob': expected, 'installed_blob': actual}


def prepare_watchdog(path):
    """Install independent recovery code and timer definitions, without starting.

    Future watchdog updates use this same idempotent entry. Ordinary Core
    deployments do not rewrite the recovery program they may need to undo.
    """
    from azimuthd.tools.process.config_guard import check_file, require_service_user
    from azimuthd.core.host.lifecycle import watchdog
    cfg=json.loads(path.read_text())
    state_dir=Path(cfg['state_dir'])
    uid=require_service_user(state_dir)
    check_file(path.resolve(),uid)
    account=pwd.getpwuid(uid)
    root=state_dir/'bootstrap';root.mkdir(mode=0o700,exist_ok=True)
    script=root/'watchdog.py'
    source=watchdog.standalone_source()
    # No import from the mutable checkout is needed to execute this script.
    # Same-directory atomic replacement also makes maintenance safe for a timer.
    fd,name=tempfile.mkstemp(prefix='.watchdog-',dir=root)
    try:
        with os.fdopen(fd,'w') as stream:stream.write(source)
        os.chmod(name,0o600);os.replace(name,script)
    finally:Path(name).unlink(missing_ok=True)
    repo=Path(__file__).resolve().parents[5]
    commit=subprocess.check_output(['git','-C',str(repo),'rev-parse','HEAD'],text=True).strip()
    values={'python':cfg.get('python') or paths.resolve_python_executable(),
        'script':str(script),'config':str(path.resolve()),'state_dir':cfg['state_dir'],'commit':commit,
        'service_user':account.pw_name,'service_group':account.pw_gid,'service_home':account.pw_dir,
        'interval':cfg.get('watchdog_interval_seconds',30)}
    for name in ('cortex-watchdog.service','cortex-watchdog.timer'):
        text=(repo/'deploy/azimuthd'/(name+'.example')).read_text().format(**values)
        _install_unit(text,Path('/etc/systemd/system')/name)
    subprocess.run(['sudo','-n','systemctl','daemon-reload'],check=True)
    if script.read_text()!=source:raise RuntimeError('watchdog source readback mismatch')
    return {'installed':str(script),'git_commit':commit,'source_equal':True,'timer_started':False}


def main(argv=None):
    from azimuthd.core.edge.http.service_client import DEFAULT_CONFIG
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('operation',choices=['enroll','migrate-services','retire-legacy-units','prepare-host-units','prepare-schedule-unit','prepare-watchdog','check-watchdog','verify-core'])
    parser.add_argument('--config',type=Path,default=Path(DEFAULT_CONFIG))
    parser.add_argument('--commit',default='HEAD')
    args=parser.parse_args(argv)
    if args.operation=='enroll':
        from azimuthd.core.capabilities.plugins.plugin_registry import resolve
        enroll = resolve(json.loads(args.config.read_text()), 'enroll_services')
        if enroll is None:
            parser.error('no service enrollment plugin configured')
        value=enroll(args.config)
    elif args.operation=='migrate-services':value=migrate_services(args.config)
    elif args.operation=='retire-legacy-units':value=retire_legacy_units(args.config)
    elif args.operation=='prepare-host-units':
        cfg=json.loads(args.config.read_text()) if args.config.is_file() else {}
        value=prepare_host_units(stop_timeout=cfg.get('host_unit_stop_timeout_seconds',60), config=cfg)
    elif args.operation=='prepare-watchdog':value=prepare_watchdog(args.config)
    elif args.operation=='check-watchdog':
        from azimuthd.core.runtime.sessions.generation import Checkout
        cfg=json.loads(args.config.read_text())
        value=watchdog_source_status(Checkout(cfg['checkout'],cfg['state_dir']),args.commit)
    elif args.operation=='verify-core':value=verify_core(args.config,args.commit)
    elif args.operation=='prepare-schedule-unit':
        value=prepare_schedule_unit()
        # Retry a previous manager-reload failure even if the file is already
        # corrected. Reloading unit definitions does not restart the services.
        subprocess.run(['sudo','-n','systemctl','daemon-reload'],check=True)
    print(json.dumps(value,ensure_ascii=False))
    if args.operation=='check-watchdog' and value['state']!='current':
        raise SystemExit(1)


if __name__=='__main__':main()
