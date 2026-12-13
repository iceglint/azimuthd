"""Compile onboarding routes and supervise the existing independent services."""
from __future__ import annotations

from contextlib import closing
from dataclasses import asdict, dataclass
import fcntl
import importlib.util
import json
import math
import os
from pathlib import Path
import signal
import sqlite3
import subprocess
import sys
import time

import httpx

from .atomic_config import write_json
from .components import load

PRESETS = {
    'personal': ('Personal Workbench', 'private'),
    'collaboration': ('Collaborator / Light Room', 'semi_public'),
    'community': ('Stateful Public Community', 'public'),
    'fleet': ('Shared-Service Public Fleet', 'public'),
    'frontback': ('Frontback Dual-Layer Workbench', 'public'),
}


def routes_for(args, routing, config, workspace, data):
    """Let each selected Surface project its own route schema."""
    from .platform_registry import activate
    for platform in routing['platforms']:
        adapter = activate(platform)
        if adapter and adapter.onboarding:
            adapter.onboarding('routes_for', args, routing, config, workspace, data)


@dataclass(frozen=True)
class Component:
    name: str
    depends_on: tuple[str, ...] = ()
    platform: str | None = None
    optional: bool = False
    external: bool = False
    requires_setup: tuple[str, ...] = ()


def compile_plan(config, routes):
    from .platform_registry import activate
    selected = {}
    additions = []
    core_setup = []
    for name, spec in routes.get('platforms', {}).items():
        adapter = activate(name)
        if adapter and adapter.up:
            plan = adapter.up('components', config, routes)
            if plan is None:
                continue
            additions.extend(plan.get('components', ()))
            core_setup.extend(plan.get('core_setup', ()))
        selected[name] = spec
    components = [Component('core', requires_setup=tuple(core_setup)), Component('workers', ('core',))]
    if config.get('renderer_enabled') is not False or config.get('renderer_url'):
        components.append(Component('renderer', optional=True, external=bool(config.get('renderer_url'))))
    components.extend(additions)
    preset = config.get('onboarding_preset', 'personal')
    return {'preset': preset, 'name': PRESETS[preset][0], 'platforms': list(selected),
            'components': [asdict(component) for component in components]}


UP_MODE = ('Foreground integration runner: exited components are not restarted. '
           'For long-running production use, use systemd units with Restart=on-failure.')


def setup_problem(component, path, config, routes):
    from .platform_registry import activate
    platform = component['platform']
    if platform:
        adapter = activate(platform)
        if adapter is None:
            return f'Install the {platform} Surface in this environment.'
        if adapter.up:
            return adapter.up('setup_problem', component, path, config, routes)
    if component['name'] == 'renderer' and not component['external']:
        from .rendering.runtime import inspect, runtime_dir
        if not inspect(runtime_dir(config))['ready']:
            return 'Plain text is available. For rich images, install azimuthd[rendering] and run azimuthctl render setup.'
    return None


def _snapshot(data, name, pid=None, *, freshness=15):
    from .onboarding import _read
    try:
        record = _read(data / f'{name}-health.json')
        heartbeat = time.time() - float(record['heartbeat'])
        if pid is not None and record['pid'] != pid:
            return {}
        if type(record['pid']) is not int or record['pid'] <= 0:
            return {}
        os.kill(record['pid'], 0)
        return {**record, "fresh": 0 <= heartbeat <= freshness}
    except (OSError, KeyError, ValueError, TypeError, OverflowError):
        return {}


def _health(url):
    try:
        with httpx.Client(trust_env=False, timeout=0.75) as client:
            response = client.get(url.rstrip('/') + '/health')
            response.raise_for_status()
            value = response.json()
            return value if isinstance(value, dict) else {}
    except (httpx.HTTPError, ValueError):
        return {}


def _receipts(db, platform, channels, since):
    if not db.is_file() or not channels:
        return set()
    marks = ','.join('?' for _ in channels)
    # Providers may return a single native ID or a positive readback for every
    # native segment (QQ message_id, Slack ts). A queue ACK proves neither.
    query = f'''SELECT DISTINCT json_extract(d.target,'$.channel') FROM deliveries d
        WHERE d.state='delivered' AND d.created >= ?
          AND json_extract(d.target,'$.platform')=?
          AND json_extract(d.target,'$.channel') IN ({marks})
          AND EXISTS (SELECT 1 FROM delivery_parts p WHERE p.delivery_id=d.delivery_id)
          AND NOT EXISTS (SELECT 1 FROM delivery_parts p WHERE p.delivery_id=d.delivery_id AND
              (p.state!='delivered' OR coalesce(json_extract(p.receipt,'$.confirmed'),0)!=1
              OR (coalesce(json_extract(p.receipt,'$.message_id'),json_extract(p.receipt,'$.ts'),'')=''
                  AND (coalesce(json_array_length(p.receipt,'$.messages'),0)=0
                       OR EXISTS (SELECT 1 FROM json_each(p.receipt,'$.messages') m
                           WHERE coalesce(json_extract(m.value,'$.message_id'),json_extract(m.value,'$.ts'),'')='')))))
        '''
    try:
        with closing(sqlite3.connect(db.as_uri() + '?mode=ro', uri=True, timeout=0.5)) as conn:
            return {r[0] for r in conn.execute(query, (since, platform, *channels))}
    except sqlite3.Error:
        return set()


def observe(path, config, routes, plan, *, supervised=None, since=None):
    from .onboarding import runtime_paths, _read
    from .platform_registry import activate
    from .rendering.runtime import healthy, managed_url

    data, _, _ = runtime_paths(path, config)
    config = {**config, 'data_dir': str(data)}
    providers = config.get('providers', {})
    try:
        if since is None:
            since = _read(data / 'startup-run.json')['started_at']
        if type(since) not in (int, float) or not math.isfinite(since) or since <= 0:
            since = None
    except (OSError, ValueError, KeyError, TypeError, OverflowError):
        since = None
    problems = {c['name']: setup_problem(c, path, config, routes) for c in plan['components']}
    rows = []
    for component in plan['components']:
        name, platform = component['name'], component['platform']
        process = (supervised or {}).get(name)
        pid = process.pid if process and process.poll() is None else None
        issue = problems[name]
        actionable = bool(issue)
        awaiting_setup = [n for n in component['requires_setup'] if problems.get(n)]
        if not issue and awaiting_setup and not pid:
            issue = 'Waiting for setup: ' + ', '.join(awaiting_setup) + '.'
        state = {}
        if issue and not pid:
            ready = False
        elif name == 'core':
            state = _health(config.get('api_url') or config.get('api_base_url') or 'http://127.0.0.1:18184')
            ready = state.get('ok') is True and (supervised is None or pid is not None and state.get('pid') == pid)
        elif platform and (adapter := activate(platform)) and adapter.up:
            state, ready = adapter.up('observe', component, config, data, pid, supervised)
        elif name == 'renderer':
            url = config.get('renderer_url') if component['external'] else managed_url(config)
            ready = bool(url and healthy(url, local=not component['external'])) and (
                supervised is None or component['external'] or pid is not None)
        elif name == 'dsh-web':
            from .web_service import web_url
            from types import SimpleNamespace
            try:
                web_url(SimpleNamespace(config=path, profile=None, json=False))
                ready = pid is not None if supervised is not None else True
            except ValueError:
                ready = False
        else:
            state = _snapshot(data, name, pid) if supervised is None or pid is not None else {}
            ready = bool(state.get('fresh') and (
                state.get('running')))
        if process and process.poll() is not None:
            issue = f'Process exited ({process.returncode}); up will not restart it. Inspect startup-logs/{name}.log.'
            actionable = True
        connected = state.get('platform_connected')
        if connected is False and (pid or ready or state.get('pid')) and not issue:
            issue = state.get('connection_issue')
        if not ready and not issue:
            issue = f'{name} not ready; run azimuthctl up or inspect startup-logs/{name}.log.'
        rows.append({'component': name, 'pid': pid or state.get('pid'), 'process_started': bool(pid or state.get('pid') or ready),
                     'ready': bool(ready), 'platform_connected': connected, 'optional': component['optional'],
                     'next_step': issue, 'actionable': actionable, 'setup_ready': not problems[name] and not awaiting_setup})
    targets = {}
    for platform, spec in routes.get('platforms', {}).items():
        adapter = activate(platform)
        targets[platform] = spec.get(adapter.route_collection if adapter else 'routes', {})
    db = path.parent / (config.get('db') or config.get('db_path') or data / 'core.sqlite3')
    platform_states = {}
    for platform in plan.get('platforms', []):
        relevant = [r for c, r in zip(plan['components'], rows, strict=True) if c['platform'] == platform]
        connected = next((r['platform_connected'] for r in relevant if r['platform_connected'] is not None), None)
        channels = sorted(str(k) for k, v in targets.get(platform, {}).items() if v.get('enabled', True))
        verified = _receipts(db, platform, channels, since) if since is not None else set()
        platform_states[platform] = dict(
            process_started=all(r['process_started'] for r in [*rows[:2], *relevant]),
            platform_connected=connected,
            delivery_verified=bool(channels) and all(c in verified for c in channels),
            delivery_by_channel={c: c in verified for c in channels},
        )
    first = first_failure(rows)
    return {'components': rows, 'platform_states': platform_states, 'first_failure': first}


def first_failure(rows):
    pending = [r for r in rows if r['next_step'] and not r['optional']]
    return next((r for r in pending if r['actionable']), pending[0] if pending else None)


def _command(name, path):
    from .platform_registry import adapters
    for adapter in adapters(discover=True):
        command = adapter.up('command', name) if adapter.up else None
        if command:
            return [sys.executable, '-m', *command, '--config', str(path)]
    command = (('cortex.cli', 'render', 'serve') if name == 'renderer' else
               ('cortex.runtime.daemon', 'message' if name == 'core' else name))
    return [sys.executable, '-m', *command, '--config', str(path)]


def _print_status(report):
    for platform, info in report['platform_states'].items():
        connected = info['platform_connected']
        yes_no = lambda v: 'yes' if v else 'no'
        print(f'{platform}: process started={yes_no(info["process_started"])}; '
              f'platform connected={"n/a" if connected is None else yes_no(connected)}; '
              f'delivery verified={yes_no(info["delivery_verified"])}', flush=True)
    if first := report['first_failure']:
        print(f'{first["component"]}: {first["next_step"]}', flush=True)
    for item in report['components']:
        if item['optional'] and item['next_step']:
            print(f'{item["component"]}: {item["next_step"]}', flush=True)


def up(args):
    from .onboarding import config_path, _read, runtime_paths
    from .routes import validate_routes_payload

    path = config_path(args.config)
    cfg = _read(path)
    data, route_path, _ = runtime_paths(path, cfg)
    cfg = {**cfg, 'state_dir': str(data), 'data_dir': str(data)}
    routes = validate_routes_payload(_read(route_path), root=cfg)
    plan = compile_plan(cfg, routes)
    from .web_service import PATCH, web_command, web_config
    web = web_config(cfg)
    with_web = getattr(args, 'with_web', False)
    if with_web:
        plan['components'].append(asdict(Component('dsh-web', ('core',), optional=True)))
    if args.plan:
        return {'startup_plan': plan}
    if not cfg.get('onboarding_preset'):
        raise ValueError('up expects an installation created by azimuthctl init; keep existing deployments under their current service manager.')
    if cfg.get('checkout'):
        raise ValueError('up manages installed packages; keep checkout deployments under their current service manager')
    from .config_guard import check_file, require_service_user
    uid = require_service_user(data)
    if data.stat().st_mode & 0o022:
        raise ValueError('data directory is group- or world-writable')
    for file in (path, route_path):
        check_file(file, uid)
    children, retired, previous = {}, set(), None
    since = time.time()
    logs = data / 'startup-logs'
    logs.mkdir(mode=0o700, exist_ok=True)
    if logs.is_symlink() or logs.stat().st_mode & 0o077:
        raise ValueError('startup-logs must be a private directory')
    with (data / 'startup.lock').open('a+') as lock:
        try:
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            raise ValueError('azimuthctl up already manages this installation') from None
        old_handler = signal.getsignal(signal.SIGTERM)
        def terminate(signum, frame):
            raise KeyboardInterrupt
        signal.signal(signal.SIGTERM, terminate)
        try:
            print(UP_MODE, file=sys.stderr, flush=True)
            patch = data / 'dsh-web-daemon.patch.yml'
            if with_web:
                patch.write_text(PATCH, encoding='utf-8')
            write_json(data / 'startup-run.json', {'started_at': since, 'pid': os.getpid()})
            while True:
                report = observe(path, cfg, routes, plan, supervised=children, since=since)
                rows = {r['component']: r for r in report['components']}
                ready = {name for name, row in rows.items() if row['ready']}
                for component in plan['components']:
                    name = component['name']
                    if component['external'] or name in children or name in retired or not set(component['depends_on']) <= ready:
                        continue
                    if not rows[name]['setup_ready']:
                        continue
                    # Do not attach to or replace an independently started service.
                    existing = observe(path, cfg, routes,
                                       {'components': [{**component, 'requires_setup': ()}]},
                                       since=since)['components'][0]
                    if existing['ready']:
                        retired.add(name)
                        continue
                    fd = os.open(logs / f'{name}.log', os.O_WRONLY | os.O_CREAT | os.O_APPEND | os.O_NOFOLLOW, 0o600)
                    with os.fdopen(fd, 'ab') as log:
                        command = web_command(cfg, patch) if name == 'dsh-web' else _command(name, path)
                        env = os.environ.copy()
                        if name == 'dsh-web':
                            env['CORTEX_DATA_DIR'] = str(data)
                            if web.get('dsh_home'):
                                env['DSH_HOME'] = web['dsh_home']
                        children[name] = subprocess.Popen(command, start_new_session=True, env=env,
                                                          stdin=subprocess.DEVNULL, stdout=log, stderr=subprocess.STDOUT)
                for row in report['components']:
                    name = row['component']
                    if (name in children and children[name].poll() is not None
                            and (previous is None or not any(
                                r['component'] == name and r['next_step'] == row['next_step']
                                for r in previous['components']))):
                        print(f'{name}: {row["next_step"]}', file=sys.stderr, flush=True)
                    if row['component'] in retired:
                        row['next_step'] = 'Already running outside this supervisor; stop it there before using up.'
                        row['actionable'] = True
                report['first_failure'] = first_failure(report['components'])
                if previous != report:
                    if args.json:
                        print(json.dumps(report, ensure_ascii=False), flush=True)
                    else:
                        _print_status(report)
                    previous = report
                if children and all(p.poll() is not None for p in children.values()) and not ready:
                    return {'status': 'failed', **report}
                time.sleep(1)
        except KeyboardInterrupt:
            return None
        finally:
            signal.signal(signal.SIGTERM, old_handler)
            for p in reversed(tuple(children.values())):
                if p.poll() is None:
                    p.terminate()
            deadline = time.monotonic() + 12
            for p in children.values():
                try:
                    p.wait(timeout=max(0.1, deadline-time.monotonic()))
                except subprocess.TimeoutExpired:
                    os.killpg(p.pid, signal.SIGKILL)
                    p.wait()
