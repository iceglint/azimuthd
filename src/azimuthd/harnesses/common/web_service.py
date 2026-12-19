"""Standalone user-service rendering and DSH Web runtime discovery."""
from __future__ import annotations

from azimuthd.tools.process.environment import env_value, mirror_env
import argparse
import json
import os
from pathlib import Path
import re
import shutil
import stat
import subprocess
import sys
from types import SimpleNamespace
from urllib.parse import urlsplit

from azimuthd.core.host.lifecycle.onboarding import config_path, read_setup_document, runtime_paths
from azimuthd.core.edge.ports.paths import resolve_dsh_executable

PATCH = """- id: web-runtime
  config:
    openBrowser: !!js ctx.webStartup.openBrowser
    printUrl: false
    publicUrl: !!js ctx.webStartup.publicUrl
    surfaceContext: true
"""


def web_config(config):
    value = config.get('dsh_web', {})
    if not isinstance(value, dict):
        raise ValueError('dsh_web must be an object')
    unknown = set(value) - {'enabled', 'profile', 'dsh_executable', 'dsh_home', 'host', 'port', 'public_url', 'trusted_hosts'}
    if unknown:
        raise ValueError('unknown dsh_web fields: ' + ', '.join(sorted(unknown)))
    result = {'enabled': False, 'profile': 'web', 'dsh_executable': 'dsh',
              'host': '127.0.0.1', 'port': 3080, 'trusted_hosts': [], **value}
    if type(result['enabled']) is not bool:
        raise ValueError('dsh_web.enabled must be a boolean')
    if not isinstance(result['profile'], str) or not re.fullmatch(r'[A-Za-z0-9][A-Za-z0-9_.-]*', result['profile']):
        raise ValueError('dsh_web.profile must be a simple profile name')
    for key in ('dsh_executable', 'dsh_home'):
        if key in result and (not isinstance(result[key], str) or not result[key].strip() or '\n' in result[key]):
            raise ValueError(f'dsh_web.{key} must be a nonempty path')
    if not isinstance(result['host'], str) or not result['host'].strip() or any(c.isspace() for c in result['host']):
        raise ValueError('dsh_web.host must be a nonempty hostname or IP address')
    if type(result['port']) is not int or not 0 <= result['port'] <= 65535:
        raise ValueError('dsh_web.port must be an integer from 0 to 65535')
    if 'public_url' in result:
        url = urlsplit(result['public_url']) if isinstance(result['public_url'], str) else None
        if not url or url.scheme not in ('http', 'https') or not url.hostname or url.username or url.query or url.fragment:
            raise ValueError('dsh_web.public_url must be an HTTP(S) URL without credentials or query')
        _ = url.port
    if (not isinstance(result['trusted_hosts'], list) or
            any(not isinstance(host, str) or not host or any(c in host for c in '/?#@ \n') for host in result['trusted_hosts'])):
        raise ValueError('dsh_web.trusted_hosts must be a list of authorities')
    return result


def web_command(config, patch):
    web = web_config(config)
    executable = shutil.which(web['dsh_executable']) or web['dsh_executable']
    cmd = [executable, '--profile', web['profile'], '--patch', str(patch), '--no-open',
           '--host', web['host'], '--port', str(web['port'])]
    if web.get('public_url'):
        cmd += ['--public-url', web['public_url']]
    for host in web['trusted_hosts']:
        cmd += ['--trusted-host', host]
    return cmd


def _quote(value):
    # systemd command syntax supports double quotes and backslash escapes.
    return json.dumps(str(value).replace('%', '%%'), ensure_ascii=False)


def render(path, config):
    web = web_config(config)
    data, _, _ = runtime_paths(path, config)
    patch = data / 'dsh-web-daemon.patch.yml'
    def unit(description, command, after='', environment=()):
        env = ''.join(f'Environment={_quote(item)}\n' for item in environment)
        return (f'[Unit]\nDescription={description}\n{after}\n[Service]\nType=simple\n{env}'
                f'ExecStart={" ".join(_quote(arg) for arg in command)}\nRestart=on-failure\n'
                '[Install]\nWantedBy=default.target\n')
    units = {
        'azimuthd-core.service': unit('Azimuthd Core', [sys.executable, '-m', 'azimuthd.core.host.lifecycle.cli', 'serve', '--config', path]),
        'azimuthd-workers.service': unit('Azimuthd workers', [sys.executable, '-m', 'azimuthd.core.host.lifecycle.daemon', 'workers', '--config', path],
                                         'After=azimuthd-core.service'),
    }
    if web['enabled']:
        values = {}
        mirror_env(values, 'AZIMUTH_DATA_DIR', str(data))
        env = [f'{key}={value}' for key, value in values.items()]
        if web.get('dsh_home'):
            env.append(f'DSH_HOME={web["dsh_home"]}')
        units['azimuthd-dsh-web.service'] = unit('DSH Web', web_command(config, patch), environment=env)
    return units, patch


def _linger():
    result = subprocess.run(['loginctl', 'show-user', str(os.getuid()), '-p', 'Linger', '--value'],
                            capture_output=True, text=True, check=False)
    return result.stdout.strip() if result.returncode == 0 else 'unknown'


def service(args):
    path = config_path(args.config)
    config = read_setup_document(path)
    units, patch = render(path, config)
    if args.action == 'render':
        return {'units': units, 'patch_path': str(patch), 'patch': PATCH if web_config(config)['enabled'] else None}
    linger = _linger()
    names = list(units)
    if args.action == 'status':
        result = subprocess.run(['systemctl', '--user', 'show', *names, '--property=Id,LoadState,ActiveState,SubState'],
                                capture_output=True, text=True, check=False)
        return {'linger': linger, 'units': result.stdout, 'error': result.stderr, 'returncode': result.returncode}
    unit_dir = Path(os.environ.get('XDG_CONFIG_HOME', Path.home() / '.config')) / 'systemd/user'
    if args.action == 'install':
        unit_dir.mkdir(parents=True, exist_ok=True)
        if web_config(config)['enabled']:
            patch.parent.mkdir(parents=True, exist_ok=True)
            patch.write_text(PATCH, encoding='utf-8')
        else:
            old_web = unit_dir / 'azimuthd-dsh-web.service'
            if old_web.is_file():
                subprocess.run(['systemctl', '--user', 'disable', '--now', old_web.name], check=True)
                old_web.unlink()
        for name, content in units.items():
            (unit_dir / name).write_text(content, encoding='utf-8')
        subprocess.run(['systemctl', '--user', 'daemon-reload'], check=True)
        subprocess.run(['systemctl', '--user', 'enable', '--now', *names], check=True)
    else:
        # Disable the optional unit as well when the configuration was changed.
        names = ['azimuthd-core.service', 'azimuthd-workers.service', 'azimuthd-dsh-web.service']
        existing = [name for name in names if (unit_dir / name).is_file()]
        if existing:
            subprocess.run(['systemctl', '--user', 'disable', '--now', *existing], check=True)
            for name in existing:
                (unit_dir / name).unlink()
            subprocess.run(['systemctl', '--user', 'daemon-reload'], check=True)
    return {'action': args.action, 'units': names, 'linger': linger}


def process_start_time(pid):
    raw = Path(f'/proc/{pid}/stat').read_text(encoding='utf-8')
    # The comm field may itself contain spaces or parentheses.
    fields = raw[raw.rfind(')') + 2:].split()
    if fields[0] == 'Z':
        raise ValueError('Web process has exited')
    return fields[19]


def web_url(args):
    path = config_path(args.config)
    config = read_setup_document(path)
    web = web_config(config)
    profile = args.profile or web['profile']
    web_config({'dsh_web': {'profile': profile}})
    data, _, _ = runtime_paths(path, config)
    if args.config is None and env_value('AZIMUTH_DATA_DIR'):
        data = Path(env_value('AZIMUTH_DATA_DIR')).expanduser().absolute()
    file = data / f'dsh-web-{profile}.runtime.json'
    try:
        fd = os.open(file, os.O_RDONLY | os.O_NOFOLLOW)
        with os.fdopen(fd, 'r', encoding='utf-8') as stream:
            info = os.fstat(stream.fileno())
            if not stat.S_ISREG(info.st_mode) or stat.S_IMODE(info.st_mode) != 0o600 or info.st_uid != os.getuid():
                raise ValueError('runtime file must be owner-owned and mode 0600')
            record = json.load(stream)
        if not isinstance(record, dict):
            raise ValueError('invalid Web runtime file')
        pid = record['pid']
        if (type(pid) is not int or pid <= 0 or record['profile'] != profile
                or str(record['process_start_time']) != process_start_time(pid)):
            raise ValueError('runtime file is stale or belongs to a different process')
        url = record['authenticated_url']
        if not isinstance(url, str) or urlsplit(url).scheme not in ('http', 'https') or not urlsplit(url).hostname:
            raise ValueError('invalid authenticated URL in runtime file')
    except (OSError, KeyError, TypeError, IndexError, json.JSONDecodeError) as exc:
        raise ValueError('Web runtime unavailable or stale; start the configured Web profile') from exc
    return {'profile': profile, 'authenticated_url': url} if args.json else url


def register(sub):
    command = sub.add_parser('web-url', help='Show the current authenticated DSH Web URL')
    command.add_argument('--config', type=Path)
    command.add_argument('--profile')
    command.add_argument('--json', action='store_true')
    command.set_defaults(handler=web_url)


def service_main(argv):
    parser = argparse.ArgumentParser(prog='azimuthctl service')
    parser.add_argument('action', choices=('render', 'install', 'uninstall', 'status'))
    parser.add_argument('--config', type=Path)
    args = parser.parse_args(argv)
    try:
        print(json.dumps(service(args), ensure_ascii=False, indent=2))
    except (ValueError, OSError, subprocess.CalledProcessError) as exc:
        parser.exit(1, f'service: {exc}\n')


def _configured_checks(config):
    return (('dsh_web', lambda: (web_config(config), 'valid')[1]),) if 'dsh_web' in config else ()


def _foreground_component(config, enabled):
    web_config(config)
    return ('dsh-web',) if enabled else ()


def _patch_path(data):
    return data / 'dsh-web-daemon.patch.yml'


def _prepare_foreground(data):
    _patch_path(data).write_text(PATCH, encoding='utf-8')


def _foreground_launch(component, config, data, env):
    if component != 'dsh-web':
        return None
    web = web_config(config)
    mirror_env(env, 'AZIMUTH_DATA_DIR', str(data))
    if web.get('dsh_home'):
        env['DSH_HOME'] = web['dsh_home']
    return web_command(config, _patch_path(data))


def _foreground_observation(component, path, pid, supervised):
    if component != 'dsh-web':
        return None
    try:
        web_url(SimpleNamespace(config=path, profile=None, json=False))
        return supervised is None or pid is not None
    except ValueError:
        return False


def _trusted_principal(config, surface):
    web = config.get('dsh_web', {})
    return web.get('enabled') is True and surface == (web.get('surface_name') or 'dsh-web')


def _initialize_harness(args, *, interactive):
    harness = args.harness or ('dsh' if args.dsh_executable else 'codex' if interactive else 'mock')
    dsh = args.dsh_executable or shutil.which(resolve_dsh_executable())
    if dsh and os.sep in dsh:
        dsh = str(Path(os.path.abspath(Path(dsh).expanduser())))
    launch_options = {'dsh_executable': dsh, 'harnesses': {'dsh': {'executable': dsh}}} if dsh else {}
    return harness, launch_options, {'dsh_executable': dsh}


def _register_init_options(init):
    init.add_argument('--dsh-executable')


def _register_foreground_options(startup):
    startup.add_argument('--with-web', action='store_true', help='Run DSH Web alongside the foreground components')


STANDALONE_SERVICE = SimpleNamespace(
    cli=service_main, register=register, config_checks=_configured_checks,
    foreground_components=_foreground_component, prepare_foreground=_prepare_foreground,
    foreground_launch=_foreground_launch, foreground_observation=_foreground_observation,
    trusted_principal=_trusted_principal,
    harness_choices=('mock', 'dsh', 'codex', 'agy', 'claude', 'opencode'),
    initialize_harness=_initialize_harness, register_init_options=_register_init_options,
    register_foreground_options=_register_foreground_options,
)
