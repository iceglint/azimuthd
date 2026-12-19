import sqlite3
import time

import pytest

from azimuthd.core.edge.ports.contracts import Part, Session, Target
from azimuthd.core.host.composition.worker_dispatch import Dispatcher
from azimuthd.core.host.composition.ledger import Store


def test_v12_upgrade_preserves_turn_and_is_idempotent(tmp_path):
    path = tmp_path / 'core.db'
    store = Store(path)
    store.put_session(Session('s', Target('test', 'c'), str(tmp_path)))
    store.ingest('s', 'input', (Part('text', text='hello'),))
    turn = store.take_box('s')
    store.close()
    with sqlite3.connect(path) as db:
        from test_wave0_compat import remove_d2_schema
        remove_d2_schema(db)
        db.execute('DELETE FROM cortex_schema WHERE version>=13')
        db.execute('DROP INDEX turns_attached_reconcile')
        db.execute('DROP TABLE native_leases')
        for column in ('owner_mode', 'owner_surface', 'origin_marker', 'lease_expires',
                       'native_turn_key', 'surface_instance_id'):
            db.execute(f'ALTER TABLE turns DROP COLUMN {column}')
    for _ in range(2):
        store = Store(path)
        row = store.active_turn('s')
        assert row['turn_id'] == turn.turn_id
        assert row['owner_mode'] == 'core_driven'
        assert row['native_turn_key'] is None
        assert store.db.execute('SELECT count(*) FROM inbox').fetchone()[0] == 1
        assert store.db.execute('SELECT count(*) FROM cortex_schema WHERE version=13').fetchone()[0] == 1
        store.close()


@pytest.mark.asyncio
async def test_expired_attached_turn_keeps_ownership_and_input(tmp_path):
    class Pool:
        async def acquire(self, *args, **kwargs):
            raise AssertionError('surface session entered the worker pool')

        async def retire_idle(self):
            pass

    store = Store(tmp_path / 'core.db')
    session = Session('s', Target('test', 'c'), str(tmp_path))
    store.put_session(session)
    item = store.ingest('s', 'input', (Part('text', text='hello'),))
    box = store.take_box('s')
    store.put_session(Session('s', session.target, session.workspace,
                              config={'execution_owner': 'surface'}))
    store.db.execute("UPDATE turns SET owner_mode='attached',lease_expires=? WHERE turn_id=?",
                     (time.time() - 1, box.turn_id))
    token = store.issue_lease('s', box.turn_id)
    await Dispatcher(store, Pool()).tick()
    assert store.active_turn('s')['turn_id'] == box.turn_id
    assert store.db.execute('SELECT active FROM leases WHERE token=?', (token,)).fetchone()[0] == 0
    assert store.db.execute('SELECT state FROM inbox WHERE item_id=?', (item,)).fetchone()[0] == 'staged'
    assert store.session('s').config['execution_owner'] == 'surface'
    store.close()
