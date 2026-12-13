"""Portable setup and read-only diagnostics (no service start or login)."""
from __future__ import annotations

import json
import os
from pathlib import Path
import shlex
import shutil
import stat
import sys
from urllib.parse import urlsplit

import httpx

from . import __version__, plugin_registry
from .atomic_config import write_json
from .config_guard import check_file, config_lock, require_service_user
from .instructions.policy_packs import resolve_policy_packs
from .paths import resolve_cortex_config_path, resolve_dsh_executable
from .routes import validate_routes_payload
from .platform_registry import activate, adapters, supports, names as surface_names

API_URL = 'http://127.0.0.1:18184'
PLATFORMS = surface_names()
HARNESSES = ('mock', 'dsh', 'codex', 'agy', 'claude')


def _absolute(path):
    return Path(os.path.abspath(Path(path).expanduser()))


def _read(path):
    value = json.loads(path.read_text(encoding='utf-8'))
    if not isinstance(value, dict):
        raise ValueError(f'{path.name} must contain a JSON object')
    return value


def config_path(explicit=None):
    path = resolve_cortex_config_path(explicit)
    if not explicit and not path.exists() and not any(
        os.environ.get(k) for k in ('CORTEX_CONFIG', 'CORTEX_DATA_DIR', 'CORTEX_STATE_DIR')
    ):
        local = Path('cortex-data/config.json')
        if local.is_file():
            path = local
    return _absolute(path)


def runtime_paths(path, config):
    def resolve(value):
        return _absolute(path.parent / value)

    data = resolve(config.get('data_dir') or config.get('state_dir') or path.parent)
    routes = resolve(config.get('routes_path') or config.get('routes_file') or data / 'routes.json')
    dreaming = resolve(config['dreaming_config']) if config.get('dreaming_config') else None
    return data, routes, dreaming


def _url(url):
    parsed = urlsplit(url)
    if (parsed.scheme not in ('http', 'https') or not parsed.hostname
            or parsed.username is not None or parsed.query or parsed.fragment):
        raise ValueError('expected an HTTP(S) API URL without credentials, query or fragment')
    _ = parsed.port
    return url.rstrip('/')


def _selection(values):
    if not values:
        return ['general']
    values = list(dict.fromkeys(values))
    if len(values) == 1 and values[0] in ('default', 'all', 'none'):
        return values[0]
    if any(v in ('default', 'all', 'none') for v in values):
        raise ValueError('use all, default or none alone, or pass a list of pack IDs')
    resolve_policy_packs({'policy_packs': values})
    return values


def _bundled_catalog():
    from .plugins.registry import Registry

    return Registry.scan().catalog([("local", "private")])


def initialize(args):
    from .plugins import projection
    data = _absolute(args.data_dir or os.environ.get('CORTEX_DATA_DIR') or './cortex-data')
    workspace = _absolute(args.workspace or data / 'workspace')
    path, routes = data / 'config.json', data / 'routes.json'
    platforms = list(dict.fromkeys(args.platform or ['mock']))
    harness = args.harness or ('dsh' if args.dsh_executable else
                               'codex' if all(supports(p, 'interactive_commands') for p in platforms) else 'mock')
    dsh = args.dsh_executable or shutil.which(resolve_dsh_executable())
    if dsh and os.sep in dsh:
        dsh = str(_absolute(dsh))
    policy = _selection(args.policy_pack)
    api = _url(args.api_url)
    parsed = urlsplit(api)
    db = str(data / 'core.sqlite3')
    config = {
        'data_dir': str(data), 'db': db, 'routes_path': str(routes), 'api_url': api,
        'preferred_harness': harness, 'harnesses': {harness: {}},
        'bundled_plugin_projection': not args.no_bundled,
        # Compatibility with the existing Core service configuration.
        'state_dir': str(data), 'db_path': db, 'routes_file': str(routes),
        'api_base_url': api,
        'admin_token_file': str(data / 'admin.token'),
        'host': '127.0.0.1',
        'port': (parsed.port or 80) if parsed.scheme == 'http' and parsed.hostname == '127.0.0.1' else 18184,
    }
    if getattr(args, 'auto_update', False):
        config['auto_update'] = True
    if dsh:
        config['dsh_executable'] = dsh
        config['harnesses']['dsh'] = {'executable': dsh}
    from .model_roles import DEFAULT_ROLES
    model = {'harness': harness, 'model': getattr(args, 'model', None) or 'default'}
    if getattr(args, 'effort', None):
        model['effort'] = args.effort
    routing = {
        'schema_version': 3,
        'model_roles': {**DEFAULT_ROLES, 'default': model},
        'defaults': {'workspace_root': str(data / 'workspaces'), 'workspace': str(workspace), 'policy_packs': policy, 'preferred_harness': harness},
        'platforms': {
            p: ({'routes': {'local': {'workspace': str(workspace)}}}
                if p in ('mock', 'cli') else {(activate(p).route_collection if activate(p) else 'routes'): {}})
            for p in platforms
        },
    }
    files = {routes: routing, path: config}
    identity = {'team_id': args.team_id or 'local', 'owner_user_id': args.owner_user_id or 'owner'}
    if os.environ.get('AZIMUTHD_PLUGINS') == 'none':
        config['plugins_enabled'] = False
    setup = plugin_registry.Setup(args, config, data, workspace, files, identity)
    for provision in plugin_registry.callbacks(config, 'initialize'):
        provision(setup)
    team, owner = identity['team_id'], identity['owner_user_id']
    opt = '--config ' + shlex.quote(str(path))
    for platform in platforms:
        adapter = activate(platform)
        if adapter and adapter.onboarding:
            adapter.onboarding('initialize', setup, harness, db)
    from .startup import compile_plan, routes_for
    config['onboarding_preset'] = args.preset
    if args.without_renderer:
        config['renderer_enabled'] = False
    routes_for(args, routing, config, workspace, data)
    normalized = validate_routes_payload(routing, root=config)
    plan = compile_plan(config, normalized)
    catalog = None if args.no_bundled else _bundled_catalog()
    def preflight():
        if data.is_symlink() or (data.exists() and not data.is_dir()):
            raise ValueError('data directory must be a real directory')
        if data.exists():
            uid = require_service_user(data)
            if stat.S_IMODE(data.stat().st_mode) != 0o700 and any(data.iterdir()):
                raise ValueError('existing nonempty data directory must have mode 0700')
            for file in files:
                if file.exists() or file.is_symlink():
                    if not args.force:
                        raise FileExistsError(f'{file} exists; use --force to replace generated files')
                    check_file(file, uid)
        for validate_plugin in setup.preflight:
            validate_plugin()
        if workspace.exists() and not workspace.is_dir():
            raise ValueError('workspace must be a directory')

    if not args.dry_run:
        preflight()
        data.mkdir(mode=0o700, parents=True, exist_ok=True)
        data.chmod(0o700)
        with config_lock(path):
            preflight()
            workspace.mkdir(parents=True, exist_ok=True)
            for platform in platforms:
                adapter = activate(platform)
                if adapter and adapter.onboarding:
                    adapter.onboarding('prepare_files', setup)
            if catalog is not None:
                dest = projection.directory(workspace)
                if dest.exists():
                    if not projection.verify(workspace, catalog):
                        raise ValueError('existing plugin projection differs; use --no-bundled to preserve it, '
                                         'or explicitly refresh it with azimuthctl plugins sync')
                else:
                    projection.sync(workspace, catalog)
            from .events.registration import ensure_credential
            ensure_credential(data / 'admin.token', require_service_user(data))
            for activate_plugin in setup.activate:
                activate_plugin()
            for file, content in files.items():
                if file.exists():
                    file.chmod(0o600)
                if file == routes:
                    from .routes import edit_routes
                    edit_routes(routes, config, lambda _: content)
                else:
                    write_json(file, content)
                file.chmod(0o600)
    next_steps = []
    for platform in platforms:
        adapter = activate(platform)
        if adapter and adapter.onboarding:
            next_steps.extend(adapter.onboarding('next_steps', setup) or ())
    next_steps += [f'azimuthctl doctor {opt}', f'azimuthctl up {opt}', *setup.next_steps]
    if set(platforms) & {'mock', 'cli'}:
        command = f'azimuthctl chat {opt}'
        next_steps.append(command + (' --harness mock' if harness not in ('mock', 'dsh', 'claude') else '') + ' --once ping')
    return {
        'ok': True, 'dry_run': args.dry_run, 'data_dir': str(data), 'config_path': str(path),
        'routes_path': str(routes), **setup.results,
        'workspace': str(workspace), 'preferred_harness': harness, 'dsh_executable': dsh,
        'platforms': platforms, 'policy_packs': policy,
        'created_files': [] if args.dry_run else [str(p) for p in (*files, *setup.extra_created)],
        'next_steps': next_steps, 'startup_plan': plan,
    }


def diagnose(args):
    path = config_path(args.config)
    checks = []

    def add(id, status, detail):
        checks.append(dict(id=id, status=status, detail=str(detail)))

    import yaml

    def check(id, fn):
        try:
            detail = fn()
        except (OSError, RuntimeError, ValueError, TypeError, yaml.YAMLError) as exc:
            add(id, 'fail', exc)
        else:
            add(id, 'pass', detail)

    def unavailable(id):
        add(id, 'warn', 'requires a readable configuration')

    add('python_version', 'pass' if sys.version_info >= (3, 11) else 'fail', sys.version.split()[0])
    cfg, data, preferred, startup_plan, startup_state = None, None, None, None, None
    platforms = []
    try:
        cfg = _read(path)
        data, routes, _ = runtime_paths(path, cfg)
        preferred = getattr(args, 'harness', None) or cfg.get('preferred_harness') or 'mock'
        add('config_file', 'pass', path)
    except (OSError, ValueError, TypeError) as exc:
        cfg = None
        add('config_file', 'fail', exc)

    raw_api = args.api_url or (cfg or {}).get('api_url') or (cfg or {}).get('api_base_url') or API_URL
    api, reachable = str(raw_api), False
    try:
        api = _url(api)
        with httpx.Client(trust_env=False, timeout=2) as client:
            response = client.get(api + '/health')
        reachable = True
        health = response.json()
        healthy = response.is_success and isinstance(health, dict) and health.get('ok') is True
        add('api_health', 'pass' if healthy else 'fail', f'HTTP {response.status_code}; ok={healthy}')
    except httpx.TransportError:
        add('api_health', 'warn', 'API did not respond (allowed for offline CLI use)')
    except (ValueError, TypeError, httpx.InvalidURL):
        add('api_health', 'fail', 'invalid API URL or health response')

    if cfg is None:
        unavailable("render_service")
    else:
        from .rendering.cli import diagnostics
        render_status, render_detail = diagnostics({**cfg, "data_dir": str(data)})
        add("render_service", render_status, render_detail)

    if cfg is None:
        for id in ('config_permissions', 'routes_schema', 'model_routes', 'harness_executable', 'policy_packs', 'plugin_projection'):
            unavailable(id)
    else:
        if 'dsh_web' in cfg:
            from .web_service import web_config
            check('dsh_web', lambda: (web_config(cfg), 'valid')[1])
        def permissions():
            uid = require_service_user(data)
            if data.stat().st_mode & 0o022:
                raise ValueError('data directory is group- or world-writable')
            for file in (path, routes):
                check_file(file, uid)
            return 'service owner and configuration write permissions verified'

        def read_routes():
            raw = _read(routes)
            value = validate_routes_payload(raw, root={**cfg, 'data_dir': str(data)})
            platforms.extend(value.get('platforms', {}))
            return value

        route_data = None
        check('config_permissions', permissions)
        try:
            route_data = read_routes()
            add('routes_schema', 'pass', f'schema {route_data["schema_version"]}')
            from .route_cli import doctor as route_doctor
            for warning in route_doctor(cfg, route_data, path):
                add('model_routes', 'warn', warning)
        except (OSError, ValueError, TypeError) as exc:
            add('routes_schema', 'fail', exc)

        def harness():
            from .paths import resolve_agy_executable, resolve_codex_executable
            resolvers = {'dsh': resolve_dsh_executable, 'codex': resolve_codex_executable, 'agy': resolve_agy_executable}
            if preferred == 'mock':
                return 'built-in mock harness'
            if preferred == 'claude':
                from cortex_harness.claude_config import claude_command, claude_config
                command = claude_command(claude_config(cfg))
            elif preferred not in resolvers:
                raise ValueError(f'unsupported harness: {preferred}')
            else:
                spec = (cfg.get('harnesses') or {}).get(preferred) or {}
                command = spec.get('executable') or resolvers[preferred](cfg)
            if not shutil.which(command):
                raise ValueError(f'{preferred} executable is not on PATH or is not executable: {command}')
            return command

        check('harness_executable', harness)
        if preferred == 'dsh':
            def dsh_credentials():
                from cortex_harness.common import load_env_value
                from cortex_harness.dsh_provider import configured_key_file, provider, route_provider
                route = (cfg.get('harnesses') or {}).get('dsh') or {}
                effective = {**cfg, **(route_data or {}).get('defaults', {})}
                spec = provider(route_provider(effective), effective)
                env = {**os.environ, **(effective.get('environment') or {}), **(route.get('environment') or {})}
                file = configured_key_file(spec, effective) or spec.default_key_file
                if env.get(spec.api_key_env, '').strip() or load_env_value(file, spec.api_key_env):
                    return f'{spec.api_key_env} is configured (not tested against the endpoint)'
                raise ValueError(f'DSH headless mode needs {spec.api_key_env}; web login alone is not enough. '
                                 f'Set {spec.api_key_env} in the service environment'
                                 + (f' or add {spec.api_key_env}=... to {file} (mode 0600).' if file else '.'))
            check('dsh_credentials', dsh_credentials)

        from cortex_harness.custom_provider import cleartext_diagnostics
        def provider_warnings(node, inherited):
            effective = {**inherited, **node}
            env = {**os.environ, **(effective.get('environment') or {})}
            for warning in cleartext_diagnostics(effective, env):
                yield warning
            for key, value in node.items():
                if key not in {'environment', 'custom_providers'} and isinstance(value, dict):
                    yield from provider_warnings(value, effective)
        try:
            for warning in dict.fromkeys(provider_warnings(route_data or {}, cfg)):
                add('custom_provider_transport', 'warn', warning)
        except (OSError, TypeError, ValueError):
            add('custom_provider_transport', 'warn', 'Could not inspect a custom provider definition')

        if preferred == 'claude':
            def claude_auth():
                from cortex_harness.claude_config import (
                    claude_config, claude_environment, claude_keys, require_claude_auth,
                )
                options = claude_config(cfg)
                env = claude_environment(options)
                if claude_keys(env):
                    route = 'custom Anthropic-compatible endpoint' if env.get('ANTHROPIC_BASE_URL') else 'Anthropic endpoint'
                    return f'{route}: credential source configured (no live API call)'
                require_claude_auth(options, env)
                return 'Claude CLI reports a local login (no live API call)'

            check('claude_auth', claude_auth)
        if route_data is not None:
            from .startup import compile_plan, observe
            startup_plan = compile_plan(cfg, route_data)
            startup_state = observe(path, {**cfg, 'api_url': api}, route_data, startup_plan)
        if route_data is None:
            add('policy_packs', 'warn', 'requires a valid routes file')
        else:
            def packs():
                from .instructions.policy_packs import render_policy_packs

                def inspect(route):
                    if isinstance(route, dict):
                        if 'policy_packs' in route:
                            render_policy_packs(resolve_policy_packs(route))
                        for key, value in route.items():
                            if key != 'policy_packs':
                                inspect(value)

                inspect(route_data)
                return 'route policy selections resolve to bundled packs'

            check('policy_packs', packs)
        if cfg.get('bundled_plugin_projection'):
            from .plugins.projection import verify

            def plugins():
                workspace = (route_data or {}).get('defaults', {}).get('workspace')
                if not workspace or not verify(path.parent / workspace, _bundled_catalog()):
                    raise ValueError('bundled plugin projection missing or different; check workspace plugin cards')
                return 'bundled plugin index and cards verified'
            check('plugin_projection', plugins)
        else:
            add('plugin_projection', 'pass', 'not managed by init')
        for platform in platforms:
            surface = activate(platform)
            if surface and surface.doctor:
                for name, inspect in surface.doctor(cfg, path, data).items():
                    check(name, inspect)
        for diagnostic in plugin_registry.callbacks(cfg, 'doctor'):
            for name, inspect in diagnostic(cfg, path, data).items():
                check(name, inspect)

    if cfg is None:
        unavailable('update_status')
    else:
        from .update.cli import doctor_update
        try:
            status, detail = doctor_update(path)
        except (OSError, ValueError, TypeError) as exc:
            status, detail = 'fail', str(exc)
        add('update_status', status, detail)
    order = ('update_status', 'python_version', 'config_file', 'config_permissions', 'routes_schema', 'model_routes', 'harness_executable',
             'dsh_credentials', 'custom_provider_transport', 'claude_auth', 'api_health', 'render_service', 'policy_packs', 'plugin_projection')
    checks.sort(key=lambda c: order.index(c['id']) if c['id'] in order else len(order))
    ok = all(c['status'] != 'fail' for c in checks)
    first_failure = (startup_state or {}).get('first_failure')
    setup_issues = [
        {'component': row['component'], 'next_step': row['next_step']}
        for row in (startup_state or {}).get('components', ())
        if not row['optional'] and not row['setup_ready']
    ]
    live_next_step = (first_failure['next_step'] if first_failure else
                      'Fix the failed configuration checks and rerun doctor.' if not ok else
                      'Check the platform connection and confirm a reply in your target group or channel.')
    return dict(ok=ok, version=__version__,
                ready_for_live=bool(ok and startup_state and not first_failure and not setup_issues),
                live_next_step=live_next_step, setup_issues=setup_issues,
                config_path=str(path), data_dir=str(data) if data else None, api_url=api,
                api_reachable=reachable, preferred_harness=preferred, platforms=platforms, checks=checks,
                startup_plan=startup_plan, startup_state=startup_state)


def register(sub, config=None):
    from .startup import PRESETS as STARTUP_PRESETS, up
    init = sub.add_parser('init', help='Generate a portable Cortex configuration')
    init.add_argument('--data-dir', type=Path)
    init.add_argument('--workspace', type=Path)
    init.add_argument('--preset', choices=STARTUP_PRESETS, default='personal',
                      help='Choose a scenario: ' + '; '.join(f'{k}: {v[0]}' for k, v in STARTUP_PRESETS.items()))
    init.add_argument('--shared-service', type=Path, help='Existing read-only service directory for fleet or frontback')
    init.add_argument('--without-renderer', action='store_true', help='Use readable text without an image renderer')

    init.add_argument('--platform', choices=PLATFORMS, action='append')
    init.add_argument('--harness', choices=HARNESSES)
    init.add_argument('--model', help='Default model ID for the selected harness')
    init.add_argument('--effort', help='Default reasoning effort')
    init.add_argument('--dsh-executable')
    init.add_argument('--policy-pack', action='append')
    init.add_argument('--team-id', help='Identity of the profile registry workspace (default: local)')
    init.add_argument('--owner-user-id', help='Owner identity for the profile registry (default: owner)')
    for adapter in adapters(discover=True):
        if adapter.onboarding:
            adapter.onboarding('init_options', init)
    for register_options in plugin_registry.callbacks(config, 'init_options'):
        register_options(init)
    init.add_argument('--auto-update', action='store_true', help='opt into stable package updates')
    init.add_argument('--no-bundled', action='store_true', help='do not project the official local CLI tools')
    init.add_argument('--api-url', default=API_URL)
    init.add_argument('--dry-run', action='store_true')
    init.add_argument('--force', action='store_true')
    init.add_argument('--json', action='store_true')
    init.set_defaults(handler=initialize)
    doctor = sub.add_parser('doctor', help='Check configuration, runtime and API health')
    doctor.add_argument('--config', type=Path)
    doctor.add_argument('--api-url')
    doctor.add_argument('--harness', choices=HARNESSES)
    doctor.add_argument('--json', action='store_true')
    doctor.set_defaults(handler=diagnose)
    startup = sub.add_parser('up', help='Start and supervise the components selected at init')
    startup.add_argument('--config', type=Path)
    startup.add_argument('--plan', action='store_true', help='Show the startup plan without starting anything')
    startup.add_argument('--with-web', action='store_true', help='Run DSH Web alongside the foreground components')
    startup.add_argument('--json', action='store_true')
    startup.set_defaults(handler=up)

    from .voice.cli import register as register_voice
    register_voice(sub)
