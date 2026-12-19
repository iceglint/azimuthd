"""Operator entrypoints for local account and gateway configuration."""
from __future__ import annotations

from azimuthd.harnesses.common.execution import scoped_credentials
import os
from pathlib import Path
import shlex
import shutil
import sys

from azimuthd.tools.process.atomic_config import write_json
from azimuthd.tools.process.config_guard import config_lock
from azimuthd.core.host.lifecycle.route_cli import settings
from azimuthd.core.policy.routes.routes import RouteTable, edit_routes, sync_preferred_agy_account
from azimuthd.core.edge.ports import paths

from azimuthd.harnesses.common import providers
from azimuthd.harnesses.common.auth_accounts import Accounts, BASES, KEYS, NATIVE, CredentialError, account_ids, check_id, private_bytes, validate_native
from azimuthd.harnesses.common.credential_binder import native_file


def executable(cfg, harness):
    if harness == 'opencode':
        from azimuthd.harnesses.opencode.opencode_profile import executable as command
        return command(cfg)
    resolver = getattr(paths, 'resolve_' + harness + '_executable')
    nested = (cfg.get('harnesses') or {}).get(harness) or {}
    return nested.get('executable') or resolver(cfg)


def auth_routes(root, filename):
    if not filename.is_file():
        return
    table = RouteTable(filename, root=root)
    from azimuthd.core.policy.routes.route_view import RouteView
    for platform, surface in RouteView.compile(table.data).surfaces.items():
        for target, facts in (*surface.entries.items(), ('*', surface.fallback)):
            if facts.route is None or facts.route.get('archive_only'):
                continue
            model = table.model(platform, target)[0]
            defaults = table.defaults
            route = table.route(platform, target) or {}
            effective = {**root, **defaults, **(defaults.get(platform) or {}), **route}
            sync_preferred_agy_account(effective, table.session_policy(platform, target))
            yield platform, target, model, effective


def discover(path, cfg):
    cli = shlex.join(['azimuthctl', 'auth'])
    flags = '--config ' + shlex.quote(str(path))
    env = {**os.environ, **(cfg.get('environment') or {})}
    results = []
    accounts = Accounts(cfg)
    for harness in sorted(NATIVE.keys() | KEYS.keys()):
        source = native_file(cfg, harness)
        ready = False
        existing = None
        if source:
            try:
                native = private_bytes(source)
                validate_native(native, harness)
                ready = True
            except CredentialError:
                pass
            else:
                existing = accounts.matching_native(harness, native)
        installed = bool(shutil.which(executable(cfg, harness)))
        cmds = []
        if harness in NATIVE:
            if existing:
                cmds.append(f'{cli} status {flags}')
            elif ready:
                cmds.append(f'{cli} import {harness} --account {harness}-local --from {shlex.quote(str(source))} {flags}')
            elif installed:
                cmds.append(f'{cli} login {harness} {flags}')
        found = [name for name in KEYS.get(harness, ()) if env.get(name)]
        cmds.extend(f'{cli} set-key {harness}-key --harness {harness} --env {name} {flags}' for name in found)
        results.append({'harness': harness, 'installed': installed, 'native_login_file': ready,
                        'key_env': found, 'commands': cmds,
                        **({'existing_account': existing} if existing else {})})
    return {'harnesses': results, 'base_url_env': [name for name in BASES if env.get(name)]}


def onboarding_credentials(path, cfg, harness, selection=None, *, interactive=False, dry_run=False):
    """Discover once and hand onboarding an explicit binding, without any network request."""
    report = discover(path, cfg)
    current = next((row for row in report['harnesses'] if row['harness'] == harness), None)
    if not current:
        return report, None
    choices = {key: ('env', key) for key in current['key_env']}
    if current['native_login_file']:
        choices['native'] = ('native', native_file(cfg, harness))
    if dry_run:
        return report, None
    if selection is None and interactive and choices:
        selection = input(f'发现 {harness} 本机登录（{", ".join(choices)}）；选一项导入并绑定到本机，回车跳过：').strip()
    if not selection:
        return report, None
    try:
        method, source = choices[selection]
    except KeyError:
        raise CredentialError('selected login was not discovered; run azimuthctl auth discover') from None
    ident = (current.get('existing_account') if method == 'native' else None) or harness + '-local'
    return report, (ident, method, source)


def store_discovered(cfg, harness, prepared):
    ident, method, source = prepared
    accounts = Accounts(cfg)
    if method == 'native':
        raw = private_bytes(source)
        validate_native(raw, harness)
        if existing := accounts.matching_native(harness, raw):
            return existing
        try:
            accounts.store(ident, harness, native=raw)
        except CredentialError:
            if existing := accounts.matching_native(harness, raw):
                return existing
            raise
    else:
        accounts.store(ident, harness, env=source)
    return ident


def _read_input(path, *, private=False):
    try:
        return (sys.stdin.buffer.read() if path == 'stdin' else
                private_bytes(Path(path).expanduser()) if private else Path(path).expanduser().read_bytes())
    except OSError:
        raise CredentialError('could not read the credential input') from None


def _probe_account(cfg, ident, row, route_choices, env):
    """Probe only destinations explicitly assigned to this credential."""
    from azimuthd.harnesses.common.provider_runtime import endpoint_for
    checks = []
    endpoints = []
    for binder, binding in route_choices:
        choice = providers.selected(binder.cfg, row['harness'])
        if choice:
            endpoint = endpoint_for(binder.cfg, row['harness'], binder.env, choice,
                                    route_key=binding.data if isinstance(binding.data, str) else None)
            if endpoint not in endpoints:
                endpoints.append(endpoint)
                checks.append((choice[0], endpoint))
    # A provider's explicit account reference is authority to use this key at
    # that endpoint, even when there is not yet a Surface route using it.
    if row['method'] != 'native':
        for name, definition in providers.definitions(cfg).items():
            if definition.get('account') != ident:
                continue
            protocol = providers.PROTOCOLS[row['harness']]
            if protocol not in definition['protocols']:
                protocol = definition['protocols'][0]
            endpoint = providers.resolve(cfg, definition, protocol, env)
            if endpoint not in endpoints:
                endpoints.append(endpoint)
                checks.append((name, endpoint))
    if not checks:
        return {'ok': None, 'state': 'inconclusive',
                'detail': 'no authorized upstream probe for this credential; local readiness is not remote authentication'}
    rows = [{'provider': name, 'protocol': endpoint.protocol, **providers.probe(endpoint)}
            for name, endpoint in checks]
    ok = all(result['ok'] for result in rows)
    return {'ok': ok, 'state': 'upstream_auth_ok' if ok else 'upstream_check_failed', 'checks': rows}


def status(cfg, routes, *, probe=False):
    from azimuthd.core.edge.ports.contracts import Target
    from azimuthd.harnesses.common.credential_binder import CredentialBinder
    accounts = Accounts(cfg)
    bindings = {}
    active = {}
    for surface, target, model, route in auth_routes(cfg, routes):
        ids = account_ids(route)
        if not ids and route.get('preferred_agy_account'):
            ids = (route['preferred_agy_account'],)
        label = f'{surface}:{target}'
        for ident in ids:
            bindings.setdefault(ident, []).append(label)
        from azimuthd.harnesses.common.credential_binder import attempt_configs
        for candidate in attempt_configs({**route, **model}, model['harness']):
            binder = CredentialBinder(candidate, model['harness'])
            try:
                binding = binder.check(target=Target(surface, target))
                if binding.method == 'native':
                    binder.codex_policy()
            except (ValueError, OSError):
                continue  # doctor reports route failures; never probe a guessed identity.
            if binding.account:
                active.setdefault(binding.account, []).append((label, binder, binding))
    env = {**os.environ, **(cfg.get('environment') or {})}
    rows = []
    for ident, row in sorted(accounts.read().items()):
        route_choices = active.get(ident, ())
        item = {'id': ident, 'harness': row['harness'], 'method': row['method'],
                'source': row['source'], 'routes': bindings.pop(ident, []),
                'active_routes': [label for label, _, _ in route_choices],
                'probe': {'ok': None, 'state': 'not_run'}}
        try:
            if not route_choices:
                accounts.read_source(ident, row, env)
            item['ready'] = True
            if probe:
                item['probe'] = _probe_account(cfg, ident, row,
                                               [(binder, binding) for _, binder, binding in route_choices], env)
        except (OSError, ValueError) as exc:
            item.update(ready=False, detail=str(exc) if isinstance(exc, ValueError) else 'credential is unreadable')
        rows.append(item)
    return {'accounts': rows, 'unregistered_bindings': bindings,
            **({'status': 'failed'} if probe and any(row.get('probe', {}).get('ok') is False or not row['ready']
                                                     for row in rows) else {})}


def bind_accounts(cfg, routes, ids, *, target_label=None, archetype=None, defaults_scope=None, pool=False):
    """Share the atomic binding operation between CLI and the owner-only IM entry."""
    from azimuthd.core.edge.ports.platform_registry import activate
    from azimuthd.core.host.lifecycle.route_cli import target
    from azimuthd.core.policy.routes.route_view import RouteView
    if sum(value is not None for value in (target_label, archetype, defaults_scope)) != 1:
        raise CredentialError('choose one target, archetype or defaults scope')
    assignment = {'account_pool': list(ids)} if pool else {'account': ids[0]}
    identities = account_ids(assignment)
    accounts = Accounts(cfg).read()
    if any(ident not in accounts for ident in identities):
        raise CredentialError('unknown account')
    if len({accounts[ident]['harness'] for ident in identities}) != 1:
        raise CredentialError('the members of an account pool must use the same Harness')
    if target_label:
        platform, channel = target(target_label)
        adapter = activate(platform)

    def update(raw):
        if target_label:
            section = (raw.get('platforms') or {}).get(platform)
            if section is None and adapter.legacy_config_key:
                section = raw.get(adapter.legacy_config_key)
            row = ((section or {}).get(adapter.route_collection) or {}).get(channel)
            if channel == '*':
                row = (section or {}).get('default_workspace')
        elif archetype:
            row = (raw.get('archetypes') or {}).get(archetype)
        else:
            modern = any(key in raw for key in ('archetypes', 'common_defaults', 'platform_defaults'))
            if defaults_scope == 'global':
                row = raw.setdefault('common_defaults' if modern else 'defaults', {})
            else:
                if activate(defaults_scope) is None:
                    raise CredentialError('unknown platform defaults scope')
                row = raw.setdefault('platform_defaults' if modern else 'defaults', {}).setdefault(defaults_scope, {})
            old = RouteView.compile(raw, root=cfg)
        if not isinstance(row, dict):
            raise CredentialError('target route or archetype does not exist')
        row.pop('account_pool', None)
        row.pop('account', None)
        row.update(assignment)
        if defaults_scope:
            fresh = RouteView.compile(raw, root=cfg)
            for surface, current in fresh.surfaces.items():
                before = old.surfaces[surface]
                for ident, facts in (*current.entries.items(), ('*', current.fallback)):
                    if facts.route and scoped_credentials(facts.route):
                        prior = before.fallback if ident == '*' else before.entries.get(ident)
                        if prior is None or account_ids(prior.policy) != account_ids(facts.policy):
                            raise CredentialError('defaults would change a scoped route credential; bind that route or archetype explicitly')
        return raw

    edit_routes(routes, cfg, update)
    return {**assignment, 'scope': target_label or archetype or defaults_scope}


def auth(args):
    try:
        path, cfg, routes = settings(args)
    except FileNotFoundError:
        if args.action not in ('discover', 'status') or args.config:
            raise
        from azimuthd.core.host.lifecycle.onboarding import config_path
        path = config_path()
        cfg = {'state_dir': str(paths.resolve_state_dir())}
        routes = Path(cfg['state_dir']) / 'routes.json'
    registry = Accounts(cfg)
    if args.action == 'discover':
        return discover(path, cfg)
    if args.action == 'status':
        return status(cfg, routes, probe=args.probe)
    if args.action == 'migrate-legacy':
        from azimuthd.harnesses.common.account_migration import migrate
        return migrate(cfg, routes, apply=args.apply)
    if args.action == 'remove':
        registry.remove(args.id)
        return {'removed': args.id}
    if args.action == 'login':
        from azimuthd.harnesses.common.login import terminal_login
        ident = args.account or args.harness
        terminal_login(cfg, args.harness, ident)
        return {'account': ident, 'harness': args.harness}
    if args.action == 'import':
        registry.store(args.account, args.harness, native=_read_input(args.source))
        return {'account': args.account, 'harness': args.harness}
    if args.action == 'bind':
        if bool(args.id) == bool(args.pool):
            raise CredentialError('provide an account ID or --pool ID [ID ...]')
        result = bind_accounts(cfg, routes, args.pool or [args.id], pool=bool(args.pool),
                               target_label=args.target, archetype=args.archetype, defaults_scope=args.defaults)
        if args.target:
            result['route'] = args.target
        return result
    row = registry.read().get(check_id(args.id), {})
    harness = args.harness or row.get('harness')
    if harness is None and args.env:
        harness = next((h for h, names in KEYS.items() if args.env in names), None)
    harness = harness or cfg.get('preferred_harness')
    if harness not in KEYS:
        raise ValueError('select an API-key Harness with --harness')
    if args.env:
        registry.store(args.id, harness, env=args.env)
    else:
        if args.stdin:
            raw = _read_input('stdin')
        elif args.file:
            raw = _read_input(args.file, private=True)
            # Support either one raw value or one NAME=value line, without shell interpretation.
            name, marker, value = raw.partition(b'=')
            if marker and name.decode('ascii', 'ignore') in (*KEYS[harness], 'AZIMUTH_ACCOUNT_KEY'):
                raw = value
        else:
            from getpass import getpass
            if not sys.stdin.isatty():
                raise ValueError('use --stdin, --file or --env for noninteractive input')
            raw = getpass('API key: ').encode()
        registry.store(args.id, harness, key=raw)
    return {'account': args.id, 'harness': harness}


def provider(args):
    path, cfg, _ = settings(args)
    if args.action == 'list':
        modern = providers.definitions(cfg)
        from azimuthd.harnesses.common.custom_provider import definitions as legacy
        rows = [{'id': name, 'protocols': entry['protocols'], 'auth': entry.get('auth', 'bearer'),
                 'source': 'providers'} for name, entry in sorted(modern.items())]
        rows.extend({'id': name, 'source': 'custom_providers'} for name in sorted(legacy(cfg).keys() - modern.keys()))
        if ((cfg.get('harnesses') or {}).get('claude') or {}).get('base_url'):
            rows.append({'id': 'legacy-claude', 'source': 'harnesses.claude.base_url'})
        return {'providers': rows}
    if args.action == 'test':
        entry = providers.definitions(cfg).get(args.id)
        if not entry:
            raise ValueError('unknown unified provider')
        protocols = [args.protocol] if args.protocol else entry['protocols']
        if set(protocols) - set(entry['protocols']):
            raise ValueError('protocol is not configured for this provider')
        env = {**os.environ, **(cfg.get('environment') or {})}
        results = [{'protocol': p, **providers.probe(providers.resolve(cfg, entry, p, env))} for p in protocols]
        return {'provider': args.id, 'checks': results,
                'status': 'ok' if all(check['ok'] for check in results) else 'failed'}
    if args.action == 'add':
        if not args.base_url or not args.protocol:
            if not sys.stdin.isatty():
                raise ValueError('provide --base-url and --protocol in noninteractive use')
            args.base_url = args.base_url or input('Gateway base URL: ').strip()
            args.protocol = args.protocol or [input('Protocol: ').strip()]
        headers = {}
        for line in args.header:
            name, sep, value = line.partition('=')
            if not sep or name in headers:
                raise ValueError('expected a distinct NAME=VALUE for each --header')
            headers[name] = value
        entry = {'base_url': args.base_url, 'protocols': args.protocol, 'auth': args.auth,
                 **({'headers': headers} if headers else {}),
                 **({'direct_no_proxy': True} if args.direct_no_proxy else {}),
                 **({'models': args.model} if args.model else {})}
        for key in ('api_key_env', 'account', 'ca_bundle'):
            if value := getattr(args, key):
                entry[key] = value
        providers.validate(args.id, entry)
    with config_lock(path):
        from azimuthd.core.host.lifecycle.onboarding import read_setup_document
        raw = read_setup_document(path)
        catalog = raw.setdefault('providers', {})
        if args.action == 'add':
            if args.id in catalog:
                raise ValueError('provider ID already exists; remove it before replacing it')
            catalog[args.id] = entry
        else:
            if args.id not in providers.definitions(raw):
                raise ValueError('unknown unified provider')
            del catalog[args.id]
        write_json(path, raw)
    return {'provider': args.id, 'action': args.action}


def register(sub):
    def group(name, help, handler):
        parser = sub.add_parser(name, help=help)
        commands = parser.add_subparsers(dest='action', required=True)
        def command(action, help):
            p = commands.add_parser(action, help=help)
            p.add_argument('--config', type=Path)
            p.add_argument('--json', action='store_true')
            p.set_defaults(handler=handler)
            return p
        return command

    command = group('auth', 'Discover and manage Harness accounts', auth)
    command('discover', 'Read local CLI and environment readiness without network')
    command('status', 'Show redacted account readiness and route bindings').add_argument('--probe', action='store_true')
    command('remove', 'Remove an account and its managed credential files').add_argument('id')
    p = command('login', 'Run native login in an isolated credential staging directory')
    p.add_argument('harness', choices=NATIVE)
    p.add_argument('--account')
    p = command('import', 'Import a native credential JSON file')
    p.add_argument('harness', choices=NATIVE)
    p.add_argument('--account', required=True)
    p.add_argument('--from', dest='source', required=True, help='Path or stdin')
    p = command('set-key', 'Save a private key file or environment variable reference')
    p.add_argument('id')
    p.add_argument('--harness', choices=KEYS)
    source = p.add_mutually_exclusive_group()
    source.add_argument('--env', metavar='VAR')
    source.add_argument('--file', metavar='PATH')
    source.add_argument('--stdin', action='store_true')
    p = command('bind', 'Bind an account or ordered pool to a route, archetype or defaults')
    p.add_argument('id', nargs='?')
    p.add_argument('--pool', nargs='+', metavar='ID')
    scope = p.add_mutually_exclusive_group(required=True)
    scope.add_argument('--target', help='Surface and route ID, e.g. cli:local')
    scope.add_argument('--archetype', help='Existing route archetype')
    scope.add_argument('--defaults', metavar='global|PLATFORM', help='Global or registered platform defaults')
    migrate = command('migrate-legacy', 'Preview migration from legacy AGY bindings without changing credentials')
    mode = migrate.add_mutually_exclusive_group()
    mode.add_argument('--dry-run', dest='apply', action='store_false')
    mode.add_argument('--apply', action='store_true', help='Prepare managed slots and atomically switch routes')
    migrate.set_defaults(apply=False)

    command = group('provider', 'Manage model gateways and test endpoint connectivity', provider)
    command('list', 'List model gateways (without resolved credentials)')
    command('remove', 'Remove a unified gateway declaration').add_argument('id')
    p = command('test', 'Probe a gateway model-list endpoint explicitly')
    p.add_argument('id')
    p.add_argument('--protocol', choices=sorted(set(providers.PROTOCOLS.values())))
    p = command('add', 'Create a gateway declaration without writing secrets to configuration')
    p.add_argument('id')
    p.add_argument('--base-url')
    p.add_argument('--protocol', action='append', choices=sorted(set(providers.PROTOCOLS.values())))
    p.add_argument('--auth', choices=providers.AUTH, default='bearer')
    source = p.add_mutually_exclusive_group()
    source.add_argument('--api-key-env')
    source.add_argument('--account')
    p.add_argument('--header', action='append', default=[], metavar='NAME=VALUE')
    p.add_argument('--model', action='append')
    p.add_argument('--direct-no-proxy', action='store_true')
    p.add_argument('--ca-bundle')


def runtime_port():
    from types import SimpleNamespace
    from azimuthd.harnesses.common.credential_binder import (CredentialBinder, bind_session, check_route,
        mount_session, explain_attempts, fast_endpoint, open_session, check_purposes, attempt_configs, scoped)
    from azimuthd.harnesses.common.structured_transport import run_account_structured
    def managed_recognizer(session, backend, fallback):
        from azimuthd.harnesses.common.managed_audio import ManagedRecognizer
        return ManagedRecognizer(session, backend, fallback)

    def host_account(cfg, ident, harness, *, native=False):
        """Read an explicitly assigned host-only account for a fixed transport."""
        registry = Accounts(cfg)
        row = registry.read().get(check_id(ident))
        if not row or row['harness'] != harness or (row['method'] == 'native') != native:
            raise CredentialError('configured host account does not match its transport')
        return registry.read_source(ident, row, {**os.environ, **(cfg.get('environment') or {})})

    def fast_http_accounts(cfg, target, environ):
        """Yield authorized official DeepSeek credentials, or an unbound legacy attempt."""
        for attempt in attempt_configs(cfg, 'dsh', 'fast_role'):
            if not attempt.get('account'):
                yield None
                continue
            binder = CredentialBinder(attempt, 'dsh', environ=environ)
            try:
                if providers.selected(binder.cfg, 'dsh'):
                    continue  # The official HTTP transport is not a gateway client.
                binding = binder.check(legacy=False, target=target)
                endpoint = fast_endpoint(binder.cfg, binding.account) if scoped(binder.cfg) else None
            except (CredentialError, OSError):
                continue
            yield binding.data, endpoint

    def audio_key_environment(cfg, target):
        from azimuthd.harnesses.common.managed_audio import audio_key_environment
        return audio_key_environment(cfg, target)

    return SimpleNamespace(register=register, definitions=providers.definitions, account_ids=account_ids,
                           bind_session=bind_session, check_route=check_route, mount_session=mount_session,
                           explain_attempts=explain_attempts, open_attempt=open_session, run_structured=run_account_structured,
                           check_purposes=check_purposes, attempt_configs=attempt_configs, scoped=scoped,
                           managed_recognizer=managed_recognizer,
                           fast_http_accounts=fast_http_accounts, audio_key_environment=audio_key_environment,
                           host_account=host_account,
                           onboarding=onboarding_credentials, store_discovered=store_discovered)
