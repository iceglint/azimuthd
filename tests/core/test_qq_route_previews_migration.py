"""Upgrade historical preview storage through the normal Store entry point."""
from contextlib import closing

import pytest

from azimuthd.core.edge.ports.contracts import Part, Session, Target
from azimuthd.core.host.composition.ledger import Store


class V25Store(Store):
    schema_version = 25


@pytest.mark.parametrize('missing_table', [True, False])
def test_v25_preview_upgrade_preserves_data_and_reopens_without_writes(tmp_path, missing_table):
    path = tmp_path / 'core.db'
    with closing(V25Store(path)) as old:
        old.put_session(Session('qq:13', Target('qq', '13'), str(tmp_path)))
        item = old.ingest('qq:13', 'qq:13:1', [Part('text', text='saved input')], actor='99')
        if missing_table:
            old.db.execute('DROP TABLE qq_route_previews')
        else:
            old.db.execute('INSERT INTO qq_route_previews VALUES(?,?,?,?,?,?)',
                           ('qq:13', '99', 'saved-preview', 'saved-turn', 1, '{"saved":true}'))
        session = tuple(old.db.execute('SELECT * FROM sessions').fetchone())
        inbox = tuple(old.db.execute('SELECT * FROM inbox WHERE item_id=?', (item,)).fetchone())
        versions = {row[0] for row in old.db.execute('SELECT version FROM cortex_schema')}
        assert max(versions) == 25

    with closing(Store(path)) as upgraded:
        assert {row[0] for row in upgraded.db.execute('SELECT version FROM cortex_schema')} == versions | {26}
        assert tuple(upgraded.db.execute('SELECT * FROM sessions').fetchone()) == session
        assert tuple(upgraded.db.execute('SELECT * FROM inbox WHERE item_id=?', (item,)).fetchone()) == inbox
        previews = [tuple(row) for row in upgraded.db.execute('SELECT * FROM qq_route_previews')]
        assert previews == ([] if missing_table else [
            ('qq:13', '99', 'saved-preview', 'saved-turn', 1, '{"saved":true}')])
        if missing_table:
            upgraded.db.execute('INSERT INTO qq_route_previews VALUES(?,?,?,?,?,?)',
                                ('qq:13', '99', 'new-preview', 'new-turn', 2, '{}'))
        dump = tuple(upgraded.db.iterdump())

    with closing(Store(path)) as reopened:
        assert reopened.db.total_changes == 0
        assert tuple(reopened.db.iterdump()) == dump
        assert reopened.db.execute('PRAGMA integrity_check').fetchone()[0] == 'ok'
        assert not reopened.db.execute('PRAGMA foreign_key_check').fetchall()
