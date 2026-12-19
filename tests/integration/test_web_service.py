import json
import os
import shutil
import subprocess
import socket
import sys
import time
from types import SimpleNamespace

import pytest

from azimuthd.core.host.lifecycle.cli import main
from azimuthd.harnesses.common.web_service import PATCH, process_start_time, render, web_config, web_url


def test_web_configuration_and_render(tmp_path):
    path = tmp_path / 'config.json'
    config = {'data_dir': str(tmp_path), 'dsh_web': {'enabled': True, 'profile': 'web',
              'dsh_executable': '/opt/dsh', 'dsh_home': '/my dsh', 'port': 3081,
              'public_url': 'https://example.org/', 'trusted_hosts': ['example.org']}}
    units, patch = render(path, config)
    assert set(units) == {'azimuthd-core.service', 'azimuthd-workers.service', 'azimuthd-dsh-web.service'}
    unit = units['azimuthd-dsh-web.service']
    assert '--no-open' in unit and '--patch' in unit and str(patch) in unit
    assert '--trusted-host' in unit and 'DSH_HOME=/my dsh' in unit
    assert 'printUrl: false' in PATCH and 'publicUrl: !!js ctx.webStartup.publicUrl' in PATCH
    assert web_config({'dsh_web': {'host': '0.0.0.0'}})['host'] == '0.0.0.0'
    assert web_config({'dsh_web': {'host': 'localhost'}})['host'] == 'localhost'
    for bad in ({'profile': '../web'}, {'port': True}, {'enabled': 'yes'}, {'host': ''},
                {'trusted_hosts': ['example.org/path']}, {'public_url': 'https://example.org/?token=secret'}):
        with pytest.raises(ValueError):
            web_config({'dsh_web': bad})


def test_runtime_url_requires_private_file_and_live_process_generation(tmp_path):
    path = tmp_path / 'config.json'
    path.write_text(json.dumps({'data_dir': str(tmp_path)}))
    runtime = tmp_path / 'dsh-web-web.runtime.json'
    record = {'pid': os.getpid(), 'process_start_time': process_start_time(os.getpid()),
              'instance_id': 'instance', 'profile': 'web', 'advertised_url': 'https://example.org/',
              'authenticated_url': 'https://example.org/?token=fixture'}
    runtime.write_text(json.dumps(record))
    runtime.chmod(0o600)
    args = SimpleNamespace(config=path, profile=None, json=False)
    assert web_url(args) == record['authenticated_url']
    runtime.chmod(0o644)
    with pytest.raises(ValueError, match='0600'):
        web_url(args)
    runtime.chmod(0o600)
    record['process_start_time'] = '0'
    runtime.write_text(json.dumps(record))
    with pytest.raises(ValueError, match='stale'):
        web_url(args)
    record['pid'] = 99999999
    runtime.write_text(json.dumps(record))
    with pytest.raises(ValueError, match='stale'):
        web_url(args)


def test_service_render_and_status_use_selected_config(tmp_path, monkeypatch, capsys):
    path = tmp_path / 'config.json'
    path.write_text(json.dumps({'data_dir': str(tmp_path), 'dsh_web': {'enabled': True}}))
    main(['service', 'render', '--config', str(path)])
    rendered = json.loads(capsys.readouterr().out)
    assert 'printUrl: false' in rendered['patch']
    calls = []
    def run(command, **kwargs):
        calls.append(command)
        return SimpleNamespace(returncode=0, stdout='yes' if command[0] == 'loginctl' else 'ActiveState=active', stderr='')
    monkeypatch.setattr('azimuthd.harnesses.common.web_service.subprocess.run', run)
    main(['service', 'status', '--config', str(path)])
    status = json.loads(capsys.readouterr().out)
    assert status['linger'] == 'yes' and 'ActiveState=active' in status['units']
    assert calls[0][0] == 'loginctl' and calls[1][:2] == ['systemctl', '--user']


def test_service_install_and_uninstall_are_scoped_to_user_directory(tmp_path, monkeypatch, capsys):
    config = tmp_path / 'config.json'
    config.write_text(json.dumps({'data_dir': str(tmp_path), 'dsh_web': {'enabled': True}}))
    monkeypatch.setenv('XDG_CONFIG_HOME', str(tmp_path / 'xdg'))
    calls = []
    def run(command, **kwargs):
        calls.append(command)
        return SimpleNamespace(returncode=0, stdout='yes', stderr='')
    monkeypatch.setattr('azimuthd.harnesses.common.web_service.subprocess.run', run)
    main(['service', 'install', '--config', str(config)])
    capsys.readouterr()
    units = tmp_path / 'xdg' / 'systemd' / 'user'
    assert (units / 'azimuthd-dsh-web.service').is_file()
    assert (tmp_path / 'dsh-web-daemon.patch.yml').read_text() == PATCH
    assert any(command[2:4] == ['enable', '--now'] for command in calls if command[0] == 'systemctl')
    config.write_text(json.dumps({'data_dir': str(tmp_path), 'dsh_web': {'enabled': False}}))
    main(['service', 'install', '--config', str(config)])
    capsys.readouterr()
    assert not (units / 'azimuthd-dsh-web.service').exists()
    assert ['systemctl', '--user', 'disable', '--now', 'azimuthd-dsh-web.service'] in calls
    main(['service', 'uninstall', '--config', str(config)])
    capsys.readouterr()
    assert not list(units.glob('azimuthd-*.service'))
    assert any(command[2:4] == ['disable', '--now'] for command in calls if command[0] == 'systemctl')


def test_generated_units_are_accepted_by_systemd_analyze(tmp_path):
    executable = shutil.which('systemd-analyze')
    if not executable:
        pytest.skip('systemd-analyze is not installed')
    units, _ = render(tmp_path / 'config.json', {'data_dir': str(tmp_path),
                      'dsh_web': {'enabled': True, 'dsh_executable': sys.executable}})
    paths = []
    for name, content in units.items():
        path = tmp_path / name
        path.write_text(content)
        paths.append(str(path))
    result = subprocess.run([executable, 'verify', *paths], capture_output=True, text=True)
    assert result.returncode == 0, result.stderr


def test_real_dsh_composes_overlay_when_available(tmp_path):
    executable = os.environ.get('DSH_TEST_EXECUTABLE')
    if not executable:
        pytest.skip('DSH_TEST_EXECUTABLE is not configured')
    patch = tmp_path / 'web.patch.yml'
    patch.write_text(PATCH)
    result = subprocess.run([executable, '--profile', 'web', '--patch', str(patch), '--dump-config'],
                            env={**os.environ, 'DSH_HOME': str(tmp_path / 'dsh'), 'CORTEX_DATA_DIR': str(tmp_path)},
                            capture_output=True, text=True, check=True)
    assert 'printUrl: false' in result.stdout


def test_real_dsh_web_starts_without_logging_credential_when_available(tmp_path):
    executable = os.environ.get('DSH_TEST_EXECUTABLE')
    if not executable:
        pytest.skip('DSH_TEST_EXECUTABLE is not configured')
    patch = tmp_path / 'web.patch.yml'
    patch.write_text(PATCH)
    with socket.socket() as probe:
        probe.bind(('127.0.0.1', 0))
        port = probe.getsockname()[1]
    log = tmp_path / 'web.log'
    with log.open('w+') as output:
        process = subprocess.Popen([executable, '--profile', 'web', '--patch', str(patch), '--no-open',
                                    '--host', '127.0.0.1', '--port', str(port)],
                                   env={**os.environ, 'DSH_HOME': str(tmp_path / 'dsh'), 'CORTEX_DATA_DIR': str(tmp_path)},
                                   stdout=output, stderr=subprocess.STDOUT)
        try:
            deadline = time.monotonic() + 30
            while time.monotonic() < deadline:
                if process.poll() is not None:
                    break
                try:
                    with socket.create_connection(('127.0.0.1', port), timeout=0.2):
                        break
                except OSError:
                    time.sleep(0.2)
            else:
                pytest.fail('DSH Web did not start')
            assert process.poll() is None, log.read_text()
        finally:
            process.terminate()
            process.wait(timeout=10)
        assert '?token=' not in log.read_text()


def test_foreground_up_starts_and_stops_real_web_when_available(tmp_path):
    executable = os.environ.get('DSH_TEST_EXECUTABLE')
    if not executable:
        pytest.skip('DSH_TEST_EXECUTABLE is not configured')
    def free_port():
        with socket.socket() as sock:
            sock.bind(('127.0.0.1', 0))
            return sock.getsockname()[1]
    api_port, web_port = free_port(), free_port()
    data = tmp_path / 'data'
    env = {**os.environ, 'CORTEX_DATA_DIR': str(data), 'DSH_HOME': str(tmp_path / 'dsh')}
    subprocess.run([sys.executable, '-m', 'azimuthd.core.host.lifecycle.cli', 'init', '--data-dir', str(data),
                    '--api-url', f'http://127.0.0.1:{api_port}', '--without-renderer'],
                   env=env, stdout=subprocess.DEVNULL, check=True)
    config = data / 'config.json'
    cfg = json.loads(config.read_text())
    cfg['dsh_web'] = {'enabled': True, 'dsh_executable': executable, 'port': web_port}
    config.write_text(json.dumps(cfg))
    output = tmp_path / 'up.log'
    with output.open('w+') as log:
        process = subprocess.Popen([sys.executable, '-m', 'azimuthd.core.host.lifecycle.cli', 'up', '--config', str(config), '--with-web'],
                                   env=env, stdout=log, stderr=subprocess.STDOUT)
        try:
            deadline = time.monotonic() + 45
            while time.monotonic() < deadline:
                if process.poll() is not None:
                    pytest.fail(f'up exited early: {output.read_text()}')
                try:
                    with socket.create_connection(('127.0.0.1', web_port), timeout=0.2):
                        break
                except OSError:
                    time.sleep(0.2)
            else:
                pytest.fail(f'Web did not start: {output.read_text()}')
        finally:
            process.terminate()
            process.wait(timeout=20)
    with pytest.raises(OSError):
        socket.create_connection(('127.0.0.1', web_port), timeout=0.2)
    assert '?token=' not in (data / 'startup-logs' / 'dsh-web.log').read_text()
