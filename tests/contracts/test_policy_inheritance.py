"""Inheritance and behavior rollback preserve target authority."""
from copy import deepcopy
import json
import sqlite3

import pytest

from azimuthd.core.edge.ports.contracts import Target
from azimuthd.core.policy.routes.hot_document import DocumentReceipt, read_receipts, write_receipt
from azimuthd.core.policy.routes.live_policy import LivePolicy, OriginLease, PolicyWriter
from azimuthd.core.host.lifecycle.policy_cli import behavior_rollback


def test_inheritance_false_missing_and_protected_fields(tmp_path):
    path = tmp_path/'policy.json'
    policy = LivePolicy(path, platforms=['slack', 'qq'])
    data = {'version': 1, 'groups': {'slack:C': {'slack.card_char_budget': 100}},
            'defaults': {'slack.card_char_budget': 200},
            'platforms': {'slack': {'slack.card_char_budget': 150}}}
    path.write_text(json.dumps(data))
    result = policy.explain(Target('slack', 'C'))
    assert result['values']['slack.card_char_budget'] == 100
    assert result['sources']['slack.card_char_budget'] == 'target'
    assert policy.explain(Target('slack', 'other'))['values']['slack.card_char_budget'] == 150
    for name in ('model', 'effort', 'notice_projection', 'capabilities', 'observe', 'workspace'):
        bad = deepcopy(data)
        bad['version'] += 1
        bad['defaults'][name] = False
        path.write_text(json.dumps(bad))
        assert policy.explain(Target('slack', 'C'))['current'] is False


def test_rollback_never_revives_revoked_authority(tmp_path):
    policy = LivePolicy(tmp_path/'policy.json')
    db = sqlite3.connect(':memory:', isolation_level=None)
    writer = PolicyWriter(policy, db)
    grants = {'qq:room': {'require_mention': True, 'observe': {'enabled': True},
                              'capabilities': {'owner': {'human': ['display']}}}}
    # Legacy documents remain readable; rollback must not resurrect grants.
    policy.path.write_text(json.dumps({'version': 1, 'groups': grants}))
    old = deepcopy(policy.document.read_state()[0].value)
    writer.publish({'qq:room': {'require_mention': False}}, expected_version=1)
    current = deepcopy(policy.document.read_state()[0].value)
    rollback = behavior_rollback(current, old)
    writer.publish_document(lambda _: json.dumps(rollback).encode(), expected_version=2)
    assert policy.behavior(Target('qq','room')) == {'require_mention': True}
    with pytest.raises(PermissionError):
        policy.require(OriginLease('owner','qq','room','human',('display',)), 'display')
    assert policy.document.read_state()[0].version == 3


def test_receipt_failure_is_nonblocking_and_error_is_sanitized(tmp_path):
    receipt = DocumentReceipt('policy','instance','generation','consumer',1,'abc',1,
                              'Authorization: private-secret', 'failed')
    assert write_receipt(tmp_path/'receipt.json', receipt)
    assert 'private-secret' not in (tmp_path/'receipt.json').read_text()
    assert read_receipts(tmp_path)[0].last_error == 'document_apply_failed'
    assert not write_receipt(tmp_path/'receipt.json'/'impossible.json', receipt)
