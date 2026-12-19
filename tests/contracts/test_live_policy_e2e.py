"""Normal CLI edits through a retained Slack consumer to actual rendered payloads."""
import json

from azimuthd.core.host.lifecycle.cli import main
from azimuthd.core.edge.ports.contracts import Session, Target
from azimuthd.core.host.composition.ledger import Store
from azimuthd.surfaces.slack.product.activity import SlackActivity


class SlackWire:
    def __init__(self):
        self.calls = []

    async def call(self, method, **payload):
        self.calls.append((method, payload))
        return {'ts': '1.0001'}


async def test_explain_patch_consume_inspect_rollback(tmp_path, capsys):
    policy = tmp_path/'policy.json'
    policy.write_text(json.dumps({'version': 1, 'groups': {}}))
    config = tmp_path/'config.json'
    root = {'state_dir': str(tmp_path), 'live_policy_file': str(policy),
            'live_policy_platforms': ['slack'], '_loaded_generation': 'isolated-e2e'}
    config.write_text(json.dumps(root))
    (tmp_path/'routes.json').write_text(json.dumps({'platforms': {'slack': {'channels': {'C': {'workspace': str(tmp_path)}}}}}))

    def command(*args):
        main([*args, '--config', str(config), *(['--json'] if args[0] == 'inspect' else [])])
        return json.loads(capsys.readouterr().out)

    store = Store(tmp_path/'core.sqlite3')
    target = Target('slack', 'C', 'thread')
    session = Session('policy-e2e', target, str(tmp_path), 'mock')
    store.put_session(session)
    wire = SlackWire()
    activity = SlackActivity(store, wire, model_config=root)
    # Exercise the same retained consumer before and after publication.
    activity.hub.turns[('policy-e2e', 'turn')] = {
        'session_id': 'policy-e2e', 'turn_id': 'turn',
        'tools': [{'phase': 'running', 'title': 'A' * 600, 'name': 'tool'}],
        'commentary': None, 'provider_retry': None}
    # Supply the ordinary target lookup without creating a model turn.
    store.db.execute("INSERT INTO turns(turn_id,session_id,box_id,state,started,target) VALUES(?,?,?,?,?,?)",
                     ('turn', session.session_id, 'box', 'running', 1,
                      json.dumps({'platform': 'slack', 'channel': 'C', 'thread': 'thread'})))
    try:
        explained = command('policy', 'explain', 'slack:C')
        assert explained['version'] == 1 and explained['values']['slack.card_char_budget'] == 3000
        await activity.present_current()
        assert command('inspect', 'target', 'slack:C')['actual']['state'] == 'applied'
        original = wire.calls[-1][1]
        patch = json.dumps({'groups': {'slack:C': {'slack.card_char_budget': 120,
                                                  'slack.status_emoji': {'running': 'rocket'}}}})
        assert command('policy', 'patch', patch, '--expected-version', '1')['version'] == 2
        activity.card_due.clear()
        await activity.present_current()
        assert activity._emoji(session, 'running') == 'rocket'
        actual = command('inspect', 'target', 'slack:C')
        assert actual['actual']['state'] == 'applied'
        assert {row['applied_version'] for row in actual['actual']['consumers']} == {2}
        changed = wire.calls[-1][1]
        assert changed != original
        assert len(json.dumps(changed)) < len(json.dumps(original))
        assert command('policy', 'rollback', '1', '--expected-version', '2')['version'] == 3
        activity.card_due.clear()
        await activity.present_current()
        assert activity._emoji(session, 'running') == 'eyes'
        assert {key: wire.calls[-1][1][key] for key in ('text', 'blocks')} == {
            key: original[key] for key in ('text', 'blocks')}
        facts = command('inspect', 'target', 'slack:C')
        assert facts['actual']['state'] == 'applied'
        assert {row['applied_version'] for row in facts['actual']['consumers']} == {3}
    finally:
        store.close()


def test_first_projection_failure_recovers_history_after_restart_and_cli_rollback(tmp_path, monkeypatch, capsys):
    import sqlite3
    import pytest
    from azimuthd.core.policy.routes.live_policy import LivePolicy, PolicyWriter, PolicyProjectionPending

    path = tmp_path/'policy.json'
    path.write_text(json.dumps({'version': 1, 'groups': {'slack:C': {'notice_projection': 'local_only'}}}))
    db = sqlite3.connect(tmp_path/'core.sqlite3')
    writer = PolicyWriter(LivePolicy(path), db)
    def failed(snapshot):
        raise sqlite3.OperationalError('injected first projection failure')
    monkeypatch.setattr(writer, '_project', failed)
    with pytest.raises(PolicyProjectionPending):
        writer.publish({'slack:C': {'notice_projection': 'user_summary'}}, expected_version=1)
    assert json.loads(path.read_text())['version'] == 2
    assert db.execute('SELECT count(*) FROM live_policy_commits').fetchone()[0] == 0
    db.close()
    # Rebuild both writer and connection to model process restart.
    db = sqlite3.connect(tmp_path/'core.sqlite3')
    restarted = PolicyWriter(LivePolicy(path), db)
    assert restarted.reconcile() == 2
    assert restarted.reconcile() == 2
    assert db.execute('SELECT version FROM live_policy_commits ORDER BY version').fetchall() == [(1,), (2,)]
    assert list(tmp_path.glob('policy.json.pending-*.json')) == []
    db.close()
    config = tmp_path/'config.json'
    config.write_text(json.dumps({'state_dir': str(tmp_path), 'live_policy_file': str(path)}))
    (tmp_path/'routes.json').write_text(json.dumps({'platforms': {'slack': {'channels': {
        'C': {'workspace': str(tmp_path)}}}}}))
    main(['policy', 'rollback', '1', '--expected-version', '2', '--config', str(config)])
    assert json.loads(capsys.readouterr().out)['version'] == 3
    assert json.loads(path.read_text()) == {'version': 3, 'groups': {'slack:C': {'notice_projection': 'local_only'}}}
    assert list(tmp_path.glob('policy.json.pending-*.json')) == []
