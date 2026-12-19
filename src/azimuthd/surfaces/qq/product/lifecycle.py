"""Surface-owned onboarding and service lifecycle integration."""
from pathlib import Path
import os
import importlib.util


def initialize(setup, harness, db):
    return None


def prepare_files(setup):
    return None


def next_steps(setup):
    return ['Complete the QQ bridge, bot and group settings if not supplied at init; see docs/qq-adapter.md.']

def routes_for(args, routing, config, workspace, data):
    from azimuthd.core.host.lifecycle.startup import PRESETS
    preset = args.preset
    platforms = routing['platforms']
    qq = platforms['qq']
    ids = args.qq_group_id or []
    if any(not name.isascii() or not name.isdigit() for name in ids + (args.qq_backoffice_group_id or [])):
        raise ValueError('QQ group IDs must contain digits only')
    back = args.qq_backoffice_group_id or []
    owner = args.qq_owner_id or args.owner_user_id
    collaborators = args.qq_collaborator_id or []
    if collaborators and (preset != 'collaboration' or not owner):
        raise ValueError('QQ collaborators require the collaboration preset and a QQ owner.')
    for value in filter(None, (owner, args.qq_bot_id, *collaborators)):
        if not value.isascii() or not value.isdigit():
            raise ValueError('QQ bot, owner and collaborator IDs must be numeric; use --qq-owner-id with Slack.')

    if back and (preset != 'frontback' or set(back) & set(ids)):
        raise ValueError('Back-office groups require frontback and must differ from audience groups')
    if preset == 'frontback' and ids and not back and not ('slack' in platforms and args.slack_channel_id):
        raise ValueError('Choose a private back office with --qq-backoffice-group-id or --slack-channel-id')
    provider = {
        'factory': 'azimuthd.surfaces.qq.product.provider:create_provider',
        'binding_factory': 'azimuthd.surfaces.qq.product.bindings:create_bindings',
        'base_url': f'http://127.0.0.1:{args.qq_gateway_port}',
        'local_gateway': {'port': args.qq_gateway_port},
    }
    for key, value in (('bot_user_id', args.qq_bot_id), ('owner_user_id', owner),
                       ('onebot_token_file', args.onebot_token_file)):
        if value:
            provider[key] = str(Path(value).expanduser().absolute()) if key.endswith('_file') else value
    for key, value in (('onebot_http_url', args.onebot_http_url), ('onebot_ws_url', args.onebot_ws_url)):
        if value:
            provider['local_gateway'][key] = value
    qq['groups'] = {}
    if preset in ('fleet', 'frontback') and args.shared_service:
        routing['defaults'].setdefault('qq', {})['service_packs'] = {'shared': str(Path(args.shared_service).expanduser().resolve())}
    if preset == 'fleet' and ids and not args.shared_service:
        raise ValueError('Choose an existing shared service directory with --shared-service')
    for group in dict.fromkeys([*ids, *back]):
        access = 'private' if group in back else PRESETS[preset][1]
        route = {'access': access, 'announce_tool_reuse': False}
        if access == 'private' and (args.workspace or group in back):
            route['workspace'] = str(workspace)
        if access == 'semi_public' and collaborators:
            route['authorized_senders'] = list(dict.fromkeys([owner, *collaborators]))
        if access == 'public':
            if args.shared_service and preset in ('fleet', 'frontback'):
                route['service_pack'] = 'shared'
            if preset == 'frontback':
                # Start with an empty public authority ceiling. Deployment
                # may opt into individual managed actions after review.
                route['managed_capabilities'] = {}
                route['audience_context'] = {'path': str(data / 'audience-behavior'),
                                             'scope': f'group:{group}', 'common_scope': 'common', 'key': 'guidance'}
        qq['groups'][group] = route
    config.setdefault('providers', {})['qq'] = provider



def setup_problem(component, path, config, routes):
    from azimuthd.core.edge.ports.components import load
    provider = config.get('providers', {}).get('qq', {})
    if importlib.util.find_spec('websockets') is None:
        return 'Install azimuthd[qq] in this environment.'
    if not provider.get('base_url') or not provider.get('bot_user_id'):
        return 'Set the QQ bot ID and bridge endpoint; see the QQ setup guide.'
    if not provider.get('owner_user_id') and not config.get('qq_owner_user_id'):
        return 'Set the QQ owner ID with --owner-user-id at init.'
    if not any(r.get('enabled', True) for r in routes.get('qq', {}).get('groups', {}).values()):
        return 'Choose a QQ group (azimuthctl qq add-group); the bot must already be a member.'
    # A configured token file is required even when the gateway runs
    # externally. A local tokenless loopback test remains supported.
    local = provider.get('local_gateway', {})
    from azimuthd.tools.process.config_guard import check_file
    for field, source in (('onebot_token_file', local.get('onebot_token_file') or provider.get('onebot_token_file')),
                          ('local_gateway.token_file', local.get('token_file'))):
        if not source:
            continue
        try:
            token_path = path.parent / source
            if check_file(token_path, os.geteuid()).st_mode & 0o077:
                raise ValueError('use mode 0600')
            if not token_path.read_text(encoding='utf-8').strip():
                raise ValueError('token file is empty')
        except (OSError, ValueError, TypeError):
            return f'QQ {field} is missing, unreadable, empty, or not private. Set a readable mode-0600 token file and rerun doctor.'
    if 'local_gateway' in provider:
        settings = load('azimuthd.surfaces.qq.gateway.local_gateway:Settings')
        try:
            settings.load(path)
        except (OSError, ValueError, TypeError) as exc:
            return f'Check the OneBot endpoints and bridge token file; rerun doctor. {exc}'
    return None


def init_options(init):
    init.add_argument('--qq-group-id', action='append', help='QQ group to serve (repeat for multiple groups)')
    init.add_argument('--qq-backoffice-group-id', action='append', help='Private back-office group for frontback')
    init.add_argument('--qq-bot-id', help='QQ bot account number')
    init.add_argument('--qq-owner-id', help='QQ owner account number when Slack has a different owner ID')
    init.add_argument('--qq-collaborator-id', action='append', help='Allow a QQ collaborator without granting owner rights (repeatable)')
    init.add_argument('--onebot-http-url', help='OneBot HTTP server URL')
    init.add_argument('--onebot-ws-url', help='OneBot forward WebSocket URL')
    init.add_argument('--onebot-token-file', help='Owner-only file containing the bridge access token')
    init.add_argument('--qq-gateway-port', type=int, default=9088)


def components(config, routes):
    from azimuthd.core.host.lifecycle.startup import Component
    section = routes.get('platforms', {}).get('qq', routes.get('qq', {}))
    groups = [route for route in section.get('groups', {}).values() if route.get('enabled', True)]
    provider = config.get('providers', {}).get('qq', {})
    if not provider and not section.get('groups'):
        return None
    scopes = sorted({'public' if route.get('access', route.get('scope')) == 'public'
                     or route.get('scope') == 'public' else 'private' for route in groups}) or ['private']
    return {'components': [Component('qq-gateway', platform='qq', external='local_gateway' not in provider),
                           *(Component(f'qq-{scope}', ('core', 'qq-gateway'), platform='qq') for scope in scopes)]}


def observe(component, config, data, pid, supervised):
    from azimuthd.core.host.lifecycle.startup import _health
    name = component['name']
    if name == 'qq-gateway':
        url = config.get('providers', {}).get('qq', {}).get('base_url', 'http://127.0.0.1:9088')
    else:
        scope = name.split('-')[1]
        url = 'http://' + config.get(f'qq_{scope}_bind', f"127.0.0.1:{18185 if scope == 'private' else 18186}")
    state = _health(url)
    ready = state.get('status') == 'ok' and (component['external'] or supervised is None
                                            or pid is not None and state.get('pid') == pid)
    if name == 'qq-gateway':
        state['platform_connected'] = bool(ready and state.get('onebot_ws_connected') is True)
        state['connection_issue'] = 'Check the OneBot HTTP/forward WebSocket addresses and bridge authentication.'
    return state, ready


def command(name):
    return ('azimuthd.surfaces.qq.gateway.local_gateway',) if name == 'qq-gateway' else None


def doctor(config, path, data):
    # Startup's setup check owns credential errors so offline doctor can report
    # them alongside the exact component that needs attention.
    return {'qq_surface': lambda: 'QQ lifecycle registered; component setup is reported in startup_state'}


def route_command(*args):
    from azimuthd.surfaces.qq.product.route_cli import run
    return run(*args)


def route_options(action, groups, sub):
    from azimuthd.surfaces.qq.product.route_cli import register
    groups['qq'] = sub.add_parser('qq', help='Discover or configure QQ groups')
    register(action)


SERVICES = {
    'qq-private': 'azimuthd.surfaces.qq.product.native_host:run_private',
    'qq-public': 'azimuthd.surfaces.qq.product.native_host:run_public',
    'activity': 'azimuthd.surfaces.qq.product.proactive:run_activity_service',
}


def cli_options(sub):
    from azimuthd.core.host.lifecycle.cli import _load_pinned_config
    from azimuthd.core.edge.ports.components import load
    import asyncio

    def run(args):
        config = _load_pinned_config(args.config)
        entrypoint = config.get('entrypoints', {}).get(args.command) or SERVICES[args.command]
        return asyncio.run(load(entrypoint)(config, host_config=None))

    for name in SERVICES:
        parser = sub.add_parser(name)
        parser.add_argument('--config', required=True, type=Path)
        parser.set_defaults(handler=run)


def send_options(parser):
    parser.add_argument('--qq-forward', '--forward', dest='qq_forward', action='store_true', help='Compress QQ display parts into one merged-forward card')
    parser.add_argument('--forward-source', default=None, help='Optional QQ forward card header/source label')
    parser.add_argument('--forward-summary', default=None, help='Optional QQ forward card footer summary')
    parser.add_argument('--forward-prompt', default=None, help='Optional QQ forward chat-list preview prompt')
    parser.add_argument('--forward-news', action='append', default=None, help='Optional QQ forward outer preview line (repeatable)')


def send_payload(args, payload):
    if args.qq_forward:
        payload['qq_forward'] = True
    metadata = {key: getattr(args, 'forward_' + key) for key in ('source', 'summary', 'prompt')
                if getattr(args, 'forward_' + key) is not None}
    if args.forward_news:
        metadata['news'] = list(args.forward_news)
    if metadata:
        payload['qq_forward'] = True
        payload['qq_forward_meta'] = {**(payload.get('qq_forward_meta') or {}), **metadata}


def services():
    return SERVICES


def unit_entries(name):
    return ('azimuthd.surfaces.listener_cli', 'azimuthd.surfaces.qq.source.listener') if name == 'qq-listener' else None


def dependency_transition(before, after, entries):
    from azimuthd.core.host.lifecycle.input_transition import listener_entry_groups, source_package_paths
    groups = listener_entry_groups(before, after, entries, 'qq')
    if groups is None:
        return None
    old_entries, new_entries = groups
    paths = before.closure(old_entries) | after.closure(new_entries)
    return source_package_paths(before, after, paths)


def deployment(config):
    return {
        'source_units': ('cortex-qq-listener.service',),
        'host_units': ('cortex-qq-private.service', 'cortex-qq-public.service', 'cortex-activity.service'),
        'router_groups': {'cortex-qq-private.service': 'qq-private', 'cortex-qq-public.service': 'qq-public'},
        'peripheral_units': ('cortex-activity.service',),
        'http_health': {f'cortex-qq-{scope}.service': 'http://' + config.get(f'qq_{scope}_bind', f'127.0.0.1:{port}') + '/health'
                        for scope, port in (('private', 18185), ('public', 18186))},
    }


def health_targets(config):
    return tuple(deployment(config)['http_health'].items())


def legacy_group_platform():
    return 'qq'


def task_cli_options(sub, json_args):
    sub.add_parser('qq-groups', help='Discover gateway groups as the verified QQ owner on a non-public route')
    json_args(sub.add_parser('qq-route-preview', help='Preview add-group/set-mode and check approval_required'))
    apply_qq = sub.add_parser('qq-route-apply', help='Apply a QQ route preview; wait for owner approval only when required')
    apply_qq.add_argument('preview_id')
    for name in ('qq-groups', 'qq-route-preview', 'qq-route-apply'):
        sub.choices[name].set_defaults(surface_handler=task_cli)


def task_cli(args, request):
    from azimuthd.core.host.lifecycle.task_cli import payload
    prefix = '/v1/'
    cmd = args.command
    if cmd == 'qq-groups':
        return request(prefix + 'qq/groups')
    if cmd == 'qq-route-preview':
        return request(prefix + 'qq/groups/preview', method='POST', body=payload(args))
    if cmd == 'qq-route-apply':
        return request(prefix + 'qq/groups/apply', method='POST', body={'preview_id': args.preview_id})


def scheduler_jobs(scheduler):
    from azimuthd.surfaces.qq.product.scheduler import jobs
    return jobs(scheduler)


def watchdog_source():
    return Path(__file__).with_name('watchdog.py').read_text()


def watchdog_source_path():
    return 'src/' + __package__.replace('.', '/') + '/watchdog.py'


def stop_order_units():
    return ('cortex-qq-public.service',)


def recovery_units():
    from azimuthd.surfaces.qq.product.watchdog import units
    return units()


def execution_modules():
    return (b'qq_agent_controller.cli', b'azimuthd.surfaces.qq.standalone.cli')
