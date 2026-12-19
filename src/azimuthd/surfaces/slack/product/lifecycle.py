"""Surface-owned onboarding and service lifecycle integration."""
from pathlib import Path
import os
import importlib.util


def prepare_files(setup):
    from azimuthd.tools.process.config_guard import require_service_user
    directory = setup.data / 'slack-adapter'
    if directory.is_symlink():
        raise ValueError('Slack config directory must not be a symlink')
    directory.mkdir(mode=0o700, exist_ok=True)
    require_service_user(directory)


def next_steps(setup):
    from azimuthd.core.host.lifecycle.onboarding import _absolute
    import shlex
    credential_file = _absolute(setup.args.slack_credential_file or setup.data / 'slack.env')
    return [
        'Install a Slack app with Socket Mode and invite it to the selected channel.',
        f'Put SLACK_BOT_TOKEN and SLACK_APP_TOKEN in {shlex.quote(str(credential_file))} (mode 0600).',
    ]

def routes_for(args, routing, config, workspace, data):
    from azimuthd.core.host.lifecycle.startup import PRESETS
    preset = args.preset
    platforms = routing['platforms']
    public = PRESETS[preset][1] == 'public'
    if public and 'slack' in platforms and (preset != 'frontback' or 'qq' not in platforms):
        raise ValueError('Public isolation is available on QQ; for a Slack back office select both Slack and QQ with frontback.')
    if 'slack' in platforms and args.slack_channel_id:
        platforms['slack']['channels'][args.slack_channel_id] = {
            'workspace': str(workspace), 'access': 'semi_public' if preset == 'collaboration' else 'private',
            'announce_tool_reuse': False,
        }



def initialize(setup, harness, db):
    from azimuthd.core.host.lifecycle.onboarding import _absolute
    args, config, data, workspace, files, identity = (setup.args, setup.config, setup.data, setup.workspace, setup.files, setup.identity)
    team, owner = identity['team_id'], identity['owner_user_id']
    slack_path = data / 'slack-adapter' / 'config.json'
    credential_file = _absolute(args.slack_credential_file or data / 'slack.env')
    channel = args.slack_channel_id or 'REPLACE_WITH_SLACK_CHANNEL_ID'
    slack = {'team_id': team, 'bot_user_id': args.slack_bot_user_id or 'REPLACE_WITH_SLACK_BOT_USER_ID',
             'owner_user_id': owner, 'channel_id': channel, 'credential_file': str(credential_file),
             'workspace': str(workspace), 'codex_home': str(data / 'codex-home'),
             'cortex_db': db, 'preferred_harness': harness,
             'allow_joined_channels': False, 'channel_members_enabled': args.preset == 'collaboration'}
    slack.update({key: value for key, value in identity.items() if key not in slack})
    if 'plugins_enabled' in config:
        slack['plugins_enabled'] = config['plugins_enabled']
    config.setdefault('providers', {})['slack'] = {
        'factory': 'azimuthd.surfaces.slack.transport.provider:create_provider',
        'binding_factory': 'azimuthd.surfaces.slack.product.bindings:create_bindings',
        'config_file': str(slack_path), 'credential_file': str(credential_file), 'team_id': team}
    files[slack_path] = slack


def setup_problem(component, path, config, routes):
    from azimuthd.core.edge.ports.components import load
    provider = config.get('providers', {}).get('slack', {})
    if importlib.util.find_spec('slack_sdk') is None:
        return 'Install azimuthd[slack] in this environment.'
    preflight = load('azimuthd.surfaces.slack.product.settings:preflight')
    try:
        preflight(config)
    except (OSError, ValueError, KeyError) as exc:
        return f'Complete the Slack app IDs and token file; rerun doctor. {exc}'
    return None


def init_options(init):
    init.add_argument('--slack-bot-user-id', help='Bot user ID from Slack auth.test')
    init.add_argument('--slack-channel-id', help='Slack channel to serve')
    init.add_argument('--slack-credential-file', type=Path, help='Slack token dotenv (default: DATA/slack.env)')


def components(config, routes):
    from azimuthd.core.host.lifecycle.startup import Component
    section = routes.get('platforms', {}).get('slack', routes.get('slack', {}))
    if 'slack' not in config.get('providers', {}) and not section.get('channels'):
        return None
    return {'core_setup': ('slack-listener',),
            'components': [Component('slack-listener', platform='slack'), Component('slack', ('core',), platform='slack')]}


def observe(component, config, data, pid, supervised):
    from azimuthd.core.host.lifecycle.startup import _snapshot
    name = component['name']
    from azimuthd.surfaces.slack.source.listener import HEALTH_MAX_AGE_SECONDS
    state = _snapshot(data, name, pid, freshness=HEALTH_MAX_AGE_SECONDS if name == 'slack-listener' else 15) if supervised is None or pid is not None else {}
    ready = bool(state.get('fresh') and (state.get('running') or name == 'slack' and not state.get('failed_loops')))
    if name == 'slack-listener':
        state['platform_connected'] = bool(ready and state.get('socket_connected') is True)
        state['connection_issue'] = 'Check Slack Socket Mode, network and credentials; the listener can reconnect.'
    return state, ready


def command(name):
    return ('azimuthd.surfaces.listener_cli', 'slack') if name == 'slack-listener' else None


def doctor(config, path, data):
    return {'slack_surface': lambda: 'Slack lifecycle registered; component setup is reported in startup_state'}


def cli_options(sub):
    parser = sub.add_parser('slack')
    parser.add_argument('--config', required=True, type=Path)
    parser.add_argument('--host-config', type=Path)
    parser.set_defaults(handler=run_cli)


def run_cli(args):
    import asyncio
    from azimuthd.core.host.lifecycle.cli import _load_pinned_config
    from azimuthd.core.edge.ports.components import load
    config = _load_pinned_config(args.config)
    entrypoint = config.get('entrypoints', {}).get('slack') or services()['slack']
    return asyncio.run(load(entrypoint)(config, host_config=args.host_config))


def services():
    return {'slack': 'azimuthd.surfaces.slack.product.service:run'}


def unit_entries(name):
    if name == 'slack-listener':
        return ('azimuthd.surfaces.listener_cli', 'azimuthd.surfaces.slack.source.listener')
    if name == 'slack-schedule':
        return ('azimuthd.core.host.lifecycle.daemon', 'azimuthd.surfaces.slack.product.automation.schedule_service')
    return None


def deployment(config):
    return {'source_units': ('cortex-slack-listener.service',),
            'host_units': ('cortex-slack.service',), 'peripheral_units': ('cortex-slack.service',)}


def retire_units(cfg):
    import json
    from azimuthd.tools.process.atomic_config import write_json
    from azimuthd.tools.process.config_guard import config_lock
    retired_consumer_keys = ('learning', 'feed', 'cases')
    slack_paths = []
    slack_cfg_block = (cfg.get('providers') or {}).get('slack') or {}
    for key in ('config_file', 'legacy_config'):
        raw = slack_cfg_block.get(key)
        if raw and Path(raw).is_file() and str(Path(raw).resolve()) not in slack_paths:
            slack_paths.append(str(Path(raw).resolve()))
    slack_removed = {}
    for raw in slack_paths:
        sp = Path(raw)
        with config_lock(sp):
            scfg = json.loads(sp.read_text())
            consumers = scfg.get('consumer_units')
            removed = []
            if isinstance(consumers, dict):
                for key in retired_consumer_keys:
                    if key in consumers:
                        del consumers[key]
                        removed.append(key)
                if removed:
                    if not consumers:
                        del scfg['consumer_units']
                    write_json(sp, scfg)
                    slack_removed[raw] = removed
    return {'slack_removed': slack_removed}







def dependency_transition(before, after, entries):
    from azimuthd.core.host.lifecycle.input_transition import listener_entry_groups, source_package_paths
    groups = listener_entry_groups(before, after, entries, 'slack')
    if groups is None:
        return None
    old_entries, new_entries = groups
    from azimuthd.surfaces.slack.source.listener_transition import equivalent_extraction
    paths = equivalent_extraction(before, after, old_entries) if old_entries == new_entries else None
    if paths is None:
        paths = before.closure(old_entries) | after.closure(new_entries)
    return source_package_paths(before, after, paths)


def watchdog_source():
    return Path(__file__).with_name('watchdog.py').read_text()


def watchdog_source_path():
    return 'src/' + __package__.replace('.', '/') + '/watchdog.py'


def recovery_units():
    from azimuthd.surfaces.slack.product.watchdog import units
    return units()


def prepare_schedule_unit(path=None):
    from azimuthd.core.host.lifecycle.admin import _install_unit, schedule_unit_text
    path = path or Path('/etc/systemd/system/cortex-slack-schedule.service')
    original = path.read_text()
    updated = schedule_unit_text(original).replace('-m azimuthd.surfaces.slack.consumers schedule',
                                                  '-m azimuthd.surfaces.slack.product.automation.schedule_service')
    if updated != original:
        _install_unit(updated, path)
    if path.read_text() != updated:
        raise RuntimeError('scheduler unit readback mismatch')
    return {'unit': str(path), 'changed': updated != original}


def history_text(text):
    if 'Slack context:' in text and 'User message:' in text:
        return text.split('User message:', 1)[1]
    return None
