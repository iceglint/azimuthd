"""Behavior of the 0.8 transitional surface and the open session metadata."""
import json
import os
from pathlib import Path
import sqlite3
import subprocess
import sys
from contextlib import closing
from dataclasses import asdict, replace

import httpx
import pytest

from azimuthd.core.host.composition.message_app import create_app
from azimuthd.core.edge.ports.contracts import Part, Session, Target
from azimuthd.core.custody.outbox import Delivery
from azimuthd.core.host.composition.ledger import Store
from azimuthd.core.runtime.sessions.store_queries import conversation_admission_history
from azimuthd.tools.process.environment import env_value


def test_environment_precedence_does_not_treat_empty_as_unset():
    assert env_value('AZIMUTH_SAMPLE', environ={'CORTEX_SAMPLE': 'old'}) == 'old'
    assert env_value('CORTEX_SAMPLE', environ={'CORTEX_SAMPLE': 'old', 'AZIMUTH_SAMPLE': ''}) == ''
    assert env_value('AZIMUTH_SAMPLE', 'default', environ={}) == 'default'


def test_task_credential_has_no_legacy_environment_fallback():
    assert env_value('AZIMUTH_TASK_TOKEN', environ={'CORTEX_TASK_TOKEN': 'legacy-only'}) is None
    assert env_value('AZIMUTH_TASK_TOKEN', environ={
        'AZIMUTH_TASK_TOKEN': '', 'CORTEX_TASK_TOKEN': 'legacy-only'}) == ''
    assert env_value('AZIMUTH_TASK_TOKEN', environ={'AZIMUTH_TASK_TOKEN': 'current'}) == 'current'


def test_detached_updater_scrubs_both_generations_of_task_environment(monkeypatch):
    from azimuthd.core.host.lifecycle.update import scheduler

    keys = [prefix + suffix for prefix in ('AZIMUTH_', 'CORTEX_')
            for suffix in ('TASK_TOKEN', 'SESSION_ID', 'SERVICE_TOKEN')]
    for key in keys:
        monkeypatch.setenv(key, 'discard-this')
    monkeypatch.setenv('AZIMUTH_DATA_DIR', '/keep')
    monkeypatch.setattr(scheduler.subprocess, 'Popen', lambda *args, env, **kwargs: env)
    env = scheduler.launch(type('Context', (), {'path': 'config.json'})())
    assert not env.keys() & set(keys)
    assert env['AZIMUTH_DATA_DIR'] == '/keep'


def test_selector_compat_and_canonical_cli_in_fresh_python(tmp_path):
    paths = Path(__file__).resolve().parents[2] / 'src'
    if not paths.is_dir():
        pytest.fail('source layout required')
    env = {**os.environ, 'PYTHONPATH': str(paths), 'PYTHONWARNINGS': 'default::DeprecationWarning'}
    imports = subprocess.run(
        [sys.executable, '-c', 'import sys; from azimuthd.core.edge.ports.components import load; '
         'assert load("cortex.cli:main") is load("azimuthd.core.host.lifecycle.cli:main"); '
         'assert "cortex.cli" not in sys.modules; '
         'from azimuthd.core import __version__; assert __version__'],
        env=env, cwd=tmp_path, capture_output=True, text=True, check=True)
    assert (imports.stdout, imports.stderr) == ('', '')
    command = subprocess.run([sys.executable, '-m', 'azimuthd.core.host.lifecycle.cli', '--version'],
                             cwd=tmp_path, env=env, capture_output=True, text=True, check=True)
    assert command.stdout.rstrip()


def remove_d2_schema(db):
    """Compatibility fixture helper used by the other synthetic-upgrade suites."""
    db.execute('DROP INDEX sessions_authority_grant')
    for table, fields in [('sessions', ('trust_lineage', 'authority_origin', 'authority_grant', 'authority_readonly')),
                          ('inbox', ('trust_lineage',)), ('turns', ('trust_lineage', 'owner_input'))]:
        for field in fields:
            db.execute(f'ALTER TABLE {table} DROP COLUMN {field}')
    for table in ('grants', 'standing_grants', 'obligation_grants', 'turn_grants'):
        db.execute(f'DROP TABLE {table}')
    db.execute('DELETE FROM cortex_schema WHERE version>=18')


async def test_migrate_v16_and_read_runtime_with_legacy_alias(tmp_path):
    path = tmp_path / 'core.sqlite3'
    rollback = tmp_path / 'v16-before-upgrade.sqlite3'
    parent = Session('lead', Target('mock', 'room'), str(tmp_path), 'mock', config={'public': True})
    child = Session('worker', Target('mock', 'private'), str(tmp_path), 'mock',
                    config={'parent_session_id': 'lead'})
    with closing(sqlite3.connect(path)) as db, closing(sqlite3.connect(rollback)) as snapshot:
        db.executescript(Path(__file__).with_name('v16-ledger.sql').read_text(encoding='utf-8'))
        for session in (parent, child):
            wire = asdict(session)
            for field in ('session_role', 'mission_id', 'execution_phase'):
                wire.pop(field)
            db.execute('INSERT INTO sessions(session_id,data) VALUES(?,?)',
                       (session.session_id, json.dumps(wire)))
        db.execute("""INSERT INTO turns(turn_id,session_id,box_id,state,native_session_id,started,finished)
                      VALUES('historic-turn','worker','historic-box','completed','historical-native',1,2)""")
        db.execute("""INSERT INTO inbox(item_id,session_id,source_key,kind,mode,parts,state,turn_id,created)
                      VALUES('historic-input','worker','original-ref','user','steer',?,'completed','historic-turn',1)""",
                   (json.dumps([asdict(Part('text', text='旧会话原文'))]),))
        db.commit()
        assert db.execute('SELECT max(version) FROM cortex_schema').fetchone() == (16,)
        db.backup(snapshot)
    with closing(Store(path)) as store:
        assert store.session('worker') == child
        parent = replace(parent, config={'access': 'public'})
        assert store.session('lead') == parent
        assert store.db.execute('SELECT max(version) FROM cortex_schema').fetchone()[0] == store.schema_version
        [historical] = conversation_admission_history(path, 'worker')
        assert tuple(historical[key] for key in ('item_id', 'source_key', 'state', 'native_session_id')) == (
            'historic-input', 'original-ref', 'completed', 'historical-native')
        with pytest.raises(PermissionError, match='task_lease_inactive'):
            store.issue_lease('worker', 'historic-turn')
        child = replace(child, session_role='custom role', mission_id='mission/1', execution_phase='试行')
        store.put_session(child)
        store.put_session(replace(parent, mission_id=child.mission_id))
        store.plugin_config = {'authority_policy': {'aliases': {'mock:fixture-owner': 'owner'}}}

        def start(session_id):
            store.ingest(session_id, 'input', (Part('text', text='ping'),), actor='fixture-owner')
            box = store.take_box(session_id)
            return box, store.issue_lease(session_id, box.turn_id)

        active, own = start('worker')
        _, public = start('lead')
        app = create_app(store, Delivery(store, {}), run_delivery=False)
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url='http://127.0.0.1') as client:
            armed = await client.post('/v1/wakeups', headers={'X-Azimuth-Task': own}, json={
                'request_key': 'check', 'kind': 'timer',
                'spec': {'delay_seconds': 60, 'message': 'wake'},
            })
            assert armed.status_code == 201, armed.text
            wakeup = armed.json()

            async def related(prefix, token, **params):
                return await client.get(prefix + '/sessions/related', headers={'X-Azimuth-Task': token}, params=params)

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
            assert visible.status_code == 403, visible.text
            assert visible.json()['detail']['code'] == 'task_capability_denied'
            old_only = await client.get('/cortex/v1/sessions/related',
                                        headers={'X-Cortex-Task': own}, params={'mission_id': 'mission/1'})
            assert old_only.status_code == 401
            assert (await related('/v1', own)).status_code == 422

    # The pre-upgrade rollback copy keeps the old schema and wire bytes, not current indexes.
    with closing(sqlite3.connect(f'file:{rollback}?mode=ro', uri=True)) as db:
        assert db.execute('SELECT max(version) FROM cortex_schema').fetchone() == (16,)
        assert db.execute("SELECT session_id, json_extract(data,'$.config.public') FROM sessions "
                          "ORDER BY session_id").fetchall() == [('lead', 1), ('worker', None)]
        assert not db.execute("SELECT 1 FROM sqlite_schema WHERE name='turn_grants'").fetchone()
        saved, = db.execute("SELECT parts FROM inbox WHERE item_id='historic-input'").fetchone()
        assert json.loads(saved)[0]['text'] == '旧会话原文'
    with closing(sqlite3.connect(path)) as db:
        assert db.execute('SELECT session_role,mission_id,execution_phase FROM sessions WHERE session_id=?',
                          ('worker',)).fetchone() == ('custom role', 'mission/1', '试行')
    with closing(Store(path)) as store:
        assert store.session('worker') == child
        store.put_session(replace(child, mission_id=None))
        assert store.db.execute("SELECT mission_id FROM sessions WHERE session_id='worker'").fetchone()[0] is None


def test_milestone_type_is_opaque_to_event_ledger(tmp_path):
    from azimuthd.core.events.bus import publish

    with closing(Store(tmp_path / 'event-db.sqlite3')) as store:
        publish(store, source='fixture', event_id='proof', type='mission.milestone',
                subject='open-id', payload={'phase': 'arbitrary'})
        assert store.db.execute("SELECT type FROM events WHERE event_id='proof'").fetchone()[0] == 'mission.milestone'
        assert store.db.execute('SELECT count(*) FROM inbox').fetchone()[0] == 0
