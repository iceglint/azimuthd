"""Behavior of the 0.8 transitional surface and the open session metadata."""
import os
from pathlib import Path
import sqlite3
import subprocess
import sys
from contextlib import closing
from dataclasses import replace

import httpx
import pytest

from azimuthd.core.api import create_app
from azimuthd.core.contracts import Part, Session, Target
from azimuthd.core.egress import Delivery
from azimuthd.core.store import Store
from azimuthd.core.wakeups import arm_wakeup
from azimuthd.tools.environment import env_value


def test_environment_precedence_does_not_treat_empty_as_unset():
    assert env_value('AZIMUTH_SAMPLE', environ={'CORTEX_SAMPLE': 'old'}) == 'old'
    assert env_value('CORTEX_SAMPLE', environ={'CORTEX_SAMPLE': 'old', 'AZIMUTH_SAMPLE': ''}) == ''
    assert env_value('AZIMUTH_SAMPLE', 'default', environ={}) == 'default'


def test_environment_aliases_reach_existing_launch_and_context_boundaries(monkeypatch):
    from azimuthd.core.plugins.policy import is_public_or_bridge_context
    from azimuthd.core.update import scheduler

    assert is_public_or_bridge_context({'AZIMUTH_PUBLIC_SESSION': '1'})
    assert is_public_or_bridge_context({'CORTEX_SEMI_PUBLIC_SESSION': '1'})
    assert not is_public_or_bridge_context({
        'AZIMUTH_PLUGIN_WORKSPACE': '', 'CORTEX_PLUGIN_WORKSPACE': '/legacy',
    })
    keys = [prefix + suffix for prefix in ('AZIMUTH_', 'CORTEX_')
            for suffix in ('TASK_TOKEN', 'SESSION_ID', 'SERVICE_TOKEN')]
    for key in keys:
        monkeypatch.setenv(key, 'discard-this')
    monkeypatch.setenv('AZIMUTH_DATA_DIR', '/keep')
    monkeypatch.setattr(scheduler.subprocess, 'Popen', lambda *args, env, **kwargs: env)
    env = scheduler.launch(type('Context', (), {'path': 'config.json'})())
    assert not env.keys() & set(keys)
    assert env['AZIMUTH_DATA_DIR'] == '/keep'


def test_legacy_and_canonical_imports_and_cli_in_fresh_python(tmp_path):
    paths = Path(__file__).resolve().parents[2] / 'src'
    if not paths.is_dir():
        pytest.fail('source layout required')
    env = {**os.environ, 'PYTHONPATH': str(paths), 'PYTHONWARNINGS': 'default::DeprecationWarning'}
    imports = subprocess.run(
        [sys.executable, '-c', 'import sys; from azimuthd.core.components import load; '
         'assert load("cortex.cli:main") is load("azimuthd.core.cli:main"); '
         'assert "cortex.cli" not in sys.modules; '
         'from cortex import __version__; import cortex.store as old; '
         'from azimuthd.core import store; from azimuthd import core; '
         'assert old is store; assert __version__ == core.__version__'],
        env=env, cwd=tmp_path, capture_output=True, text=True, check=True)
    assert 'DeprecationWarning' in imports.stderr and imports.stdout == ''
    commands = [subprocess.run([sys.executable, '-m', name, '--version'], cwd=tmp_path, env=env,
                               capture_output=True, text=True, check=True)
                for name in ('azimuthd.core.cli', 'cortex.cli')]
    assert commands[0].stdout == commands[1].stdout and commands[0].stdout.rstrip()
    assert 'DeprecationWarning' in commands[1].stderr


def remove_d2_schema(db):
    db.execute('DROP INDEX sessions_authority_grant')
    for table, fields in [('sessions', ('trust_lineage','authority_origin','authority_grant','authority_readonly')),
                          ('inbox', ('trust_lineage',)), ('turns', ('trust_lineage','owner_input'))]:
        for field in fields:
            db.execute(f'ALTER TABLE {table} DROP COLUMN {field}')
    for table in ('grants','standing_grants','approvals'):
        db.execute(f'DROP TABLE {table}')
    db.execute('DELETE FROM cortex_schema WHERE version=18')


async def test_migrate_v16_and_read_runtime_with_legacy_alias(tmp_path):
    path = tmp_path / 'core.sqlite3'
    parent = Session('lead', Target('mock', 'room'), str(tmp_path), 'mock', config={'public': True})
    child = Session('worker', Target('mock', 'private'), str(tmp_path), 'mock',
                    config={'parent_session_id': 'lead'})
    with closing(Store(path)) as store:
        for session in (parent, child):
            store.put_session(session)
        # Re-create the v16 layout, retaining the existing ledger rows.
        store.db.execute('DROP INDEX sessions_mission_id')
        remove_d2_schema(store.db)
        for field in ('session_role', 'mission_id', 'execution_phase'):
            store.db.execute(f'ALTER TABLE sessions DROP COLUMN {field}')
        store.db.execute('DELETE FROM cortex_schema WHERE version>=17')
        store.db.execute("UPDATE sessions SET data=json_remove(data, '$.mission_id', '$.session_role', '$.execution_phase')")
    with closing(Store(path)) as store:
        assert store.session('worker') == child
        child = replace(child, session_role='custom role', mission_id='mission/1', execution_phase='试行')
        store.put_session(child)
        store.put_session(replace(parent, mission_id=child.mission_id))
        store.ingest('worker', 'input', (Part('text', text='ping'),))
        active = store.take_box('worker')
        wakeup = arm_wakeup(store, 'worker', request_key='check', kind='timer', spec={'delay_seconds': 60, 'message': 'wake'})
        own = store.issue_lease('worker', 'private-task')
        public = store.issue_lease('lead', 'public-task')
        app = create_app(store, Delivery(store, {}), run_delivery=False)
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url='http://127.0.0.1') as client:
            async def related(prefix, token, **params):
                return await client.get(prefix + '/sessions/related', headers={'x-cortex-task': token}, params=params)

            for filters in ({'parent_session_id': 'lead'}, {'mission_id': 'mission/1'}):
                canonical = await related('/v1', own, **filters)
                legacy = await related('/cortex/v1', own, **filters)
                assert canonical.status_code == legacy.status_code == 200
                assert canonical.json() == legacy.json()
                row = next(entry for entry in canonical.json()['sessions'] if entry['session_id'] == 'worker')
                assert row['session_role'] == 'custom role' and row['execution_phase'] == '试行'
                assert row['active_turn']['turn_id'] == active.turn_id
                assert [entry['wakeup_id'] for entry in row['wakeups']] == [wakeup['wakeup_id']]
            assert (await related('/v1', 'invalid', mission_id='mission/1')).status_code == 401
            visible = await related('/v1', public, mission_id='mission/1')
            assert [row['session_id'] for row in visible.json()['sessions']] == ['lead']
            assert not visible.json()['sessions'][0]['wakeups']
            assert (await related('/v1', own)).status_code == 422

    with closing(sqlite3.connect(path)) as db:
        assert db.execute('SELECT session_role,mission_id,execution_phase FROM sessions WHERE session_id=?',
                          ('worker',)).fetchone() == ('custom role', 'mission/1', '试行')
    with closing(Store(path)) as store:
        assert store.session('worker') == child
        store.put_session(replace(child, mission_id=None))
        assert store.db.execute("SELECT mission_id FROM sessions WHERE session_id='worker'").fetchone()[0] is None


def test_milestone_type_is_opaque_to_event_ledger(tmp_path):
    from azimuthd.core.events import publish

    with closing(Store(tmp_path / 'event-db.sqlite3')) as store:
        publish(store, source='fixture', event_id='proof', type='mission.milestone',
                subject='open-id', payload={'phase': 'arbitrary'})
        assert store.db.execute("SELECT type FROM events WHERE event_id='proof'").fetchone()[0] == 'mission.milestone'
        assert store.db.execute('SELECT count(*) FROM inbox').fetchone()[0] == 0
