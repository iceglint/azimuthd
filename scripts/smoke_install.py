#!/usr/bin/env python3
"""Verify first-run commands and newly shipped dependencies from an installed wheel."""
import argparse
import asyncio
from contextlib import closing
from importlib import import_module
from importlib.util import find_spec
from importlib.metadata import version
import json
import os
from pathlib import Path
import sqlite3
import subprocess
import sys


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--output', type=Path, required=True)
    args = parser.parse_args()
    output = args.output.resolve()
    output.mkdir(parents=True, exist_ok=True)
    modules = (
        'azimuthd.core', 'azimuthd.core.runtime.sessions.native_mcp_config', 'azimuthd.core.runtime.sessions.session_instructions',
        'azimuthd.core.edge.ports.native_progress', 'azimuthd.core.runtime.sessions.memory_events',
        'azimuthd.surfaces.slack.product.config_path',
    )
    origins = {}
    for name in modules:
        path = Path(import_module(name).__file__).resolve()
        assert path.is_relative_to(Path(sys.prefix).resolve()), (name, path, sys.prefix)
        origins[name] = str(path)

    for name in ('cortex', 'cortex_harness', 'cortex_im', 'cortex_input', 'cortex_plugins',
                 'cortex_qq', 'cortex_router', 'cortex_slack', 'azimuthd_tools', 'azimuthd_site'):
        assert find_spec(name) is None, name
    tool_env = {key: value for key, value in os.environ.items()
                if not key.startswith(('AZIMUTH_', 'CORTEX_')) and key != 'PYTHONPATH'}
    bindir = Path(sys.executable).parent
    for tool in ('code-view', 'data-peek', 'run-compact', 'ro-sql', 'safe-rm', 'doc-view',
                 'trace-view', 'trace-search', 'md-render'):
        for name in (tool, 'azimuth-' + tool):
            result = subprocess.run([str(bindir / name), '--help'], capture_output=True, text=True, env=tool_env)
            assert result.returncode == 0 and 'usage:' in (result.stdout + result.stderr).lower(), (name, result)
    for name in ('azimuthctl', 'cortexctl'):
        result = subprocess.run([str(bindir / name), '--version'], capture_output=True, text=True, env=tool_env)
        assert result.returncode == 0 and version('azimuthd') in result.stdout and 'DeprecationWarning' not in result.stdout
    for name in ('azimuth-task', 'cortex-task'):
        result = subprocess.run([str(bindir / name), '--help'], capture_output=True, text=True, env=tool_env)
        assert result.returncode == 0 and 'usage:' in result.stdout.lower(), (name, result)
        assert 'delegate' in result.stdout and 'standing-grant' not in result.stdout + result.stderr, (name, result)

    for selection in ('default', 'none'):
        env = {key: value for key, value in os.environ.items()
               if not key.startswith(('AZIMUTH_', 'CORTEX_'))}
        env.update(AZIMUTHD_NO_UPDATE_CHECK='1', AZIMUTHD_NO_AUTO_UPDATE='1')
        env.pop('PYTHONPATH', None)
        env.pop('AZIMUTHD_PLUGINS', None)
        if selection == 'none':
            env['AZIMUTHD_PLUGINS'] = selection
        state = output / selection

        def command(*arguments):
            result = subprocess.run([sys.executable, '-I', '-m', 'azimuthd.core.host.lifecycle.cli', *map(str, arguments)],
                                    cwd=output, env=env, capture_output=True, text=True)
            assert result.returncode == 0, (arguments, result.stdout, result.stderr)
            return json.loads(result.stdout)

        options = ['--enable-dreaming'] if selection == 'default' else []
        command('init', '--data-dir', state, '--force', *options, '--json')
        result = command('chat', '--config', state / 'config.json', '--once', 'ping', '--json')
        assert result['ok'] and result['text'] == 'Mock (policy packs active): ping', result
        assert result['receipts'] and all(receipt['confirmed'] for receipt in result['receipts']), result
        with closing(sqlite3.connect(state / 'core.sqlite3')) as db:
            for table, column, identifier in (
                ('turns', 'turn_id', result['turn_id']),
                ('inbox', 'turn_id', result['turn_id']),
                ('deliveries', 'delivery_id', result['delivery_id']),
            ):
                rows = db.execute(f'SELECT state FROM {table} WHERE {column}=?', (identifier,)).fetchall()
                assert rows and all(row[0] == ('delivered' if table == 'deliveries' else 'completed')
                                    for row in rows), (table, rows)
        (output / f'{selection}-chat.json').write_text(json.dumps(result, ensure_ascii=False, indent=2) + '\n')

    # Exercise account onboarding from the installed CLI without an upstream
    # provider or hand-edited route JSON. The Mock calls above prove delivery.
    fixture = output / 'fixture-dsh'
    fixture.write_text('#!/bin/sh\nprintf "fixture-dsh\\n"\n')
    fixture.chmod(0o700)
    state = output / 'managed-auth'
    key = 'fixture-credential-never-print'
    env['DEEPSEEK_API_KEY'] = key
    command('init', '--platform', 'cli', '--harness', 'dsh', '--dsh-executable', fixture,
            '--data-dir', state, '--api-url', 'http://127.0.0.1:1', '--import-login', 'DEEPSEEK_API_KEY', '--json')
    settings = ('--config', state / 'config.json', '--json')
    discovery = command('auth', 'discover', *settings)
    auth = command('auth', 'status', *settings)
    command('auth', 'bind', 'dsh-local', '--target', 'cli:local', *settings)
    assert any(row['id'] == 'dsh-local' and row['ready'] and row['routes'] == ['cli:local']
               for row in auth['accounts']), auth
    verification = command('policy', 'verify', *settings)
    assert verification['ok'] and 'accounts' in verification['checks'], verification
    plan = command('up', '--plan', *settings)
    evidence = {'discover': discovery, 'status': auth, 'verify': verification, 'startup_plan': plan}
    assert key not in json.dumps(evidence)
    (output / 'managed-auth-results.json').write_text(json.dumps(evidence, indent=2) + '\n')

    from azimuthd.core.edge.ports.contracts import Session, Target
    from azimuthd.core.runtime.sessions.native_mcp_config import normalize_session_mcp
    from azimuthd.core.runtime.sessions.session_instructions import SessionInstructions
    from azimuthd.core.host.composition.ledger import Store
    from azimuthd.harnesses.common.custom_provider import codex_launch_command
    from azimuthd.core.runtime.sessions.memory_events import MemoryEventWake
    from azimuthd.surfaces.slack.product.config_path import config_path

    assert codex_launch_command({'plugins_enabled': False, 'codex_executable': 'example-codex'}, {}) == [
        'example-codex', 'app-server']
    assert codex_launch_command({'codex_prefix': ['custom-codex', '--flag']}, {}) == [
        'custom-codex', '--flag', 'app-server']
    spec = {'name': 'custom', 'command': 'example-mcp', 'args': ['--flag']}
    data = {'config': {'plugins_enabled': False, 'native_mcp_servers': [spec]}}
    assert normalize_session_mcp(data) is data
    assert config_path({'config_file': 'example.json'}) == Path('example.json')
    session = Session('storage', Target('cli', 'local'), str(output), config={'base_instructions': 'prompt ' * 512})
    with closing(Store(output / 'storage.db')) as store:
        store.db.execute('UPDATE instruction_storage SET active=1')
        store.put_session(session)
        assert store.session(session.session_id) == session
        assert SessionInstructions(store.db).active()

    async def memory_fallback():
        watcher = MemoryEventWake(asyncio.Event())
        try:
            watcher.watch(output / 'absent-memory.events')
            await watcher.wait(.001)
        finally:
            watcher.close()

    asyncio.run(memory_fallback())
    print(json.dumps({'ok': True, 'modules': origins, 'plugin_modes': ['default', 'none']}, indent=2))


if __name__ == '__main__':
    main()
