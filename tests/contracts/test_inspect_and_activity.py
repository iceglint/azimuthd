"""Real consumers and read-only inspection retain separate applied facts."""
from dataclasses import replace
import json
from pathlib import Path
import sqlite3
import time

import pytest

from azimuthd.core.edge.ports.contracts import Session, Target
from azimuthd.core.policy.routes.document_consumption import process_identity
from azimuthd.core.policy.routes.hot_document import DocumentReceipt
from azimuthd.core.host.lifecycle.inspect_cli import actual_receipts, target_facts
from azimuthd.core.host.composition.ledger import Store
from azimuthd.surfaces.qq.product.activity import QQActivity


def test_multiple_consumers_and_zero_diagnostic_writes(tmp_path, monkeypatch):
    from azimuthd.core.host.lifecycle import inspect_cli
    now = time.time()
    receipts = [DocumentReceipt('policy', process_identity()+':A', 'new', 'core', 5, 'v5', now),
                DocumentReceipt('policy', process_identity()+':B', 'new', 'slack', 4, 'v4', now, 'validation_failed','failed'),
                DocumentReceipt('policy', process_identity()+':C', 'old', 'qq', 5, 'v5', now),
                DocumentReceipt('policy', process_identity()+':D', 'new', 'turn', 4, 'v4', now, status='mixed')]
    actual = actual_receipts(receipts, expected_digest='v5', generations={'new'}, now=now)
    assert [row['state'] for row in actual['consumers']] == ['applied','failed','unknown','mixed']
    assert actual['state'] == 'unknown'
    store = Store(tmp_path/'core.db')
    store.put_session(Session('s',Target('mock','room'),str(tmp_path),'mock'))
    routes = tmp_path/'routes.json'
    routes.write_text(json.dumps({'schema_version':3, 'model_roles':{'default':{'harness':'mock','model':'default'}},
                                 'defaults':{},'platforms':{}}))
    root = {'state_dir':str(tmp_path),'db_path':str(store.path)}
    def forbidden(*args, **kwargs):
        raise AssertionError('diagnostic mutated business state')
    monkeypatch.setattr(Store, 'incident', forbidden)
    monkeypatch.setattr(Store, 'resolved', forbidden)
    before = store.db.total_changes
    result = target_facts(root, routes, 'mock', 'room')
    assert result['actual']['state'] == 'unknown'
    assert store.db.total_changes == before
    assert not (tmp_path/'document-receipts').exists()


@pytest.mark.parametrize('workers', [False, True])
def test_inspect_keeps_active_turns_with_legacy_worker_schema(workers):
    from azimuthd.core.host.lifecycle.inspect_cli import _sessions
    db = sqlite3.connect(':memory:')
    db.row_factory = sqlite3.Row
    db.execute('CREATE TABLE sessions(session_id TEXT, data TEXT)')
    db.execute('CREATE TABLE turns(session_id TEXT, turn_id TEXT, state TEXT)')
    if workers:
        db.execute('CREATE TABLE workers(session_id TEXT, state TEXT, generation TEXT)')
    db.execute('INSERT INTO sessions VALUES(?,?)', ('s', json.dumps({
        'target': {'platform': 'mock', 'channel': 'room'}, 'harness': 'codex'})))
    db.execute("INSERT INTO turns VALUES('s','turn','running')")
    try:
        rows = _sessions(db, 'mock', 'room')
        assert len(rows) == 1 and rows[0]['turn_id'] == 'turn'
        assert rows[0]['pipeline_generation'] is None
    finally:
        db.close()


def test_live_process_receipt_without_optional_health_sidecar():
    receipt = DocumentReceipt('policy', process_identity()+':core', 'new', 'core', 1, 'v1', time.time())
    assert actual_receipts([receipt], process_generations={})['state'] == 'applied'
    identity = process_identity()
    assert actual_receipts([receipt], process_generations={identity: {'old'}})['state'] == 'unknown'


async def test_qq_legacy_373_milestone_survives_hot_change_and_disconnect(tmp_path):
    policy_path = tmp_path/'policy.json'
    policy_path.write_text(json.dumps({'version':1,'groups':{'qq:1':{'qq.status_emoji':{'executing':999}}}}))
    store = Store(tmp_path/'core.db')
    session = Session('s',Target('qq','1'),str(tmp_path))
    store.put_session(session)
    calls = []
    class Provider:
        async def set_reaction(self, anchor, emoji, **kwargs):
            calls.append((emoji,kwargs.get('set_reaction',True)))
    activity = QQActivity(store,Provider(),{'1':{}},model_config={
        'live_policy_file':str(policy_path),'live_policy_platforms':['qq']})
    saved = {'active':[373], 'converged':True}
    async def checkpoint(values):
        saved.update(values)
    row = {'source_key':'qq:message:123','turn_id':'turn','item_id':'input'}
    await activity.project(session,row,'running',saved,checkpoint)
    assert saved['executing'] is True and saved['active'] == [999]
    assert (999,True) in calls and (373,False) in calls
    activity.hub.turns.clear()
    policy_path.write_text(json.dumps({'version':2,'groups':{'qq:1':{'qq.status_emoji':{'executing':998}}}}))
    await activity.project(session,row,'running',saved,checkpoint)
    assert saved['executing'] is True and saved['active'] == [998]
    await activity.project(session,row,'completed',saved,checkpoint)
    assert saved['active'] == [] and activity.settled(session,row,'completed',saved)
