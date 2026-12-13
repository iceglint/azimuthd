#!/usr/bin/env python3
"""Verify first-run commands and newly shipped dependencies from an installed wheel."""
import argparse
import asyncio
from contextlib import closing
from importlib import import_module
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
        'cortex', 'cortex.native_mcp_config', 'cortex.session_instructions',
        'cortex.egress.native_progress', 'cortex.runtime.memory_events',
        'cortex_slack.config_path',
    )
    origins = {}
    for name in modules:
        path = Path(import_module(name).__file__).resolve()
        assert path.is_relative_to(Path(sys.prefix).resolve()), (name, path, sys.prefix)
        origins[name] = str(path)

    for selection in ('default', 'none'):
        env = {**os.environ, 'AZIMUTHD_NO_UPDATE_CHECK': '1', 'AZIMUTHD_NO_AUTO_UPDATE': '1'}
        env.pop('PYTHONPATH', None)
        env.pop('AZIMUTHD_PLUGINS', None)
        if selection == 'none':
            env['AZIMUTHD_PLUGINS'] = selection
        state = output / selection

        def command(*arguments):
            result = subprocess.run([sys.executable, '-I', '-m', 'cortex.cli', *map(str, arguments)],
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

    from cortex.contracts import Session, Target
    from cortex.native_mcp_config import normalize_session_mcp
    from cortex.session_instructions import SessionInstructions
    from cortex.store import Store
    from cortex_harness.custom_provider import codex_launch_command
    from cortex.runtime.memory_events import MemoryEventWake
    from cortex_slack.config_path import config_path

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
