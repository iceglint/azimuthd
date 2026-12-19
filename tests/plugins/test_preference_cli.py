import json
import os
import subprocess
import sys

import pytest

from azimuthd.core.host.lifecycle import cli
from azimuthd.plugins.dreaming.local_runner import LocalDreamingRunner
from azimuthd.core.cognition.state.memory_domain import Address, Edit, Plan, PreferenceTransaction
from azimuthd.plugins.preferences import cli as preference_cli, profiles
from azimuthd.plugins.preferences.cold_ledger import ProfileLedger, empty_ledger, rule_key


def call(capsys, root, *args):
    cli.main(['pref', *args, '--root', str(root), '--json'])
    return json.loads(capsys.readouterr().out)


def _plan(scope, key, value):
    return Plan((Edit(Address(scope, key), value),))


def test_transaction_api_provenance_and_legacy(tmp_path):
    tx = PreferenceTransaction(tmp_path, scopes=('shared',))
    assert tx.commit([_plan('shared', 'x', 4)], expected_revision=0, reason='seed') == 1
    assert 'source' not in tx._snapshot(1)['audit']
    runner = LocalDreamingRunner(tx, writable=('shared',))
    assert runner.apply([_plan('shared', 'x', 5)], event_key='run:1', expected_revision=1) == 2
    assert runner.apply([], event_key='run:1', expected_revision=1) == 2
    assert tx._snapshot(2)['audit']['source'] == 'dreaming'
    assert runner.apply([_plan('shared', 'y', 6)], event_key='turn:2', expected_revision=2,
                        source='immediate', actor='speaker') == 3
    assert tx.rollback(2, expected_revision=3, source='backend', actor='operator') == 4
    assert tx.snapshot('shared')[1] == {'x': 5}
    assert tx._snapshot(4)['audit']['addresses'] == [{'scope': 'shared', 'key': 'y'}]
    tx.export_audit()
    markdown = (tmp_path / 'preference-changelog.md').read_text()
    assert 'source: legacy' in markdown and 'source: dreaming' in markdown
    assert 'source: immediate · actor: speaker' in markdown and 'source: backend · actor: operator' in markdown
    with pytest.raises(ValueError, match='source must be'):
        tx.commit([], expected_revision=4, reason='invalid', source='legacy')
    assert tx.snapshot('shared')[0] == 4


def test_domain_installs_cli_workflow(tmp_path, capsys):
    root = tmp_path / 'memory'
    tx = PreferenceTransaction(root, scopes=('common', 'group:alpha'))
    tx.commit([_plan('common', 'format', {'text': 'old', 'status': 'active'}),
               _plan('group:alpha', 'output', 'short')], expected_revision=0, reason='import')
    found = call(capsys, tmp_path, 'status', '--scope', 'common', '--source', 'legacy')
    assert found['action'] == 'list' and found['entries'][0]['text'] == 'old'
    result = call(capsys, root, 'set', '--scope', 'common', '--key', 'format', '--text', 'new\n[暂定]',
                  '--source', 'immediate', '--actor', 'A', '--why', 'example')
    assert result['change']['source'] == 'immediate'
    assert tx.snapshot('common')[1]['format']['text'] == 'new\n[暂定]'
    entry, = call(capsys, root, 'show', 'example')['entries']
    assert entry['provisional'] and entry['actor'] == 'A' and entry['updated_at']
    assert entry['cold_history'][0]['value']['text'] == 'old'
    assert call(capsys, root, 'remove', '--key', 'output')['change']['source'] == 'backend'
    assert call(capsys, root, 'show', 'output')['entries'][0]['status'] == 'revoked'
    assert call(capsys, root, 'rollback', '--to', '1', '--scope', 'group:alpha', '--key', 'output')['revision'] == 4
    assert tx.snapshot('group:alpha')[1]['output'] == 'short'
    assert call(capsys, root, 'show', 'output')['entries'][0]['source'] == 'legacy'
    assert call(capsys, root, 'rollback', '--to', '1')['revision'] == 5
    assert tx.snapshot('common')[1]['format']['text'] == 'old'
    assert [r['revision'] for r in call(capsys, root, 'history', '--limit', '2')['history']] == [5, 4]
    call(capsys, root, 'set', '--key', 'typed', '--scope', 'common', '--value-json', '{"id":1,"facts":2}')
    assert call(capsys, root, 'show', 'typed')['entries'][0]['value'] == {'id': 1, 'facts': 2}


def test_domain_selection_and_member_envelope(tmp_path, capsys):
    scope, key = '["mock","sandbox","person"]', '["detail",""]'
    root = tmp_path / 'member-preferences'
    tx = PreferenceTransaction(root, scopes=(scope,))
    tx.commit([_plan(scope, key, {'status': 'confirmed', 'value': 2})], expected_revision=0, reason='seed')
    tx2 = PreferenceTransaction(tmp_path / 'memory', scopes=('common',))
    tx2.commit([_plan('common', 'body', 'short')], expected_revision=0, reason='seed')
    with pytest.raises(SystemExit):
        call(capsys, tmp_path, 'list')
    assert 'multiple preference stores' in capsys.readouterr().err
    call(capsys, root, 'set', '--scopes', scope, '--key', key, '--value-json', '3')
    assert tx.snapshot(scope)[1][key] == {'status': 'confirmed', 'value': 3}
    with pytest.raises(SystemExit):
        call(capsys, root, 'rollback', '--to', '1', '--scope', scope)
    assert 'needs --key' in capsys.readouterr().err


def legacy_fixture(tmp_path, *, channel='C123'):
    hot = {
        'schema_version': 1, 'revision': 1, 'team_id': 'test-team', 'owner_user_id': 'test-owner',
        'profiles': {channel: {'name': 'sample', 'aliases': ['studio'], 'tags': ['work']}},
        'global': [{'id': 'one', 'text': 'unclassified', 'sources': ['import']}],
        'tags': {'work': {'priority': 0, 'blocks': [{'id': 'one', 'text': 'prior text', 'sources': ['ref']}] }},
        'channels': {channel: [{'id': 'two', 'text': 'a test rule', 'sources': ['immediate:turn:sample']}]},
    }
    cold = empty_ledger(1)
    cold['cards'][rule_key('tag', 'work', 'one')] = {
        'status': 'active', 'facts': [{'ref': 'dreaming:run:prior'}],
        'why': 'prior reason', 'premise': {'kind': 'provisional'},
    }
    path = tmp_path / 'profile-preferences.json'
    path.write_text(json.dumps(hot))
    path.with_name('profile-preferences-cold.json').write_text(json.dumps(cold))
    path.with_name('preference-changelog.jsonl').write_text('{"revision":1,"action":"import"}\n')
    return path


def test_legacy_round_trip_and_runtime_schema(tmp_path, capsys):
    path = legacy_fixture(tmp_path)
    result = call(capsys, path, 'list')
    assert [r['source'] for r in result['entries']] == ['legacy', 'dreaming', 'immediate']
    assert call(capsys, path, 'list', '--scope', 'channel:studio')['entries'][0]['id'] == 'two'
    assert call(capsys, path, 'list', '--source', 'dreaming')['entries'][0]['provisional']
    change = call(capsys, tmp_path, 'set', '--key', 'one', '--text', 'Line one\nLine two',
                  '--layer', 'tag', '--target', 'work', '--actor', 'local test', '--why', 'manual')
    assert change['revision'] == 2 and change['change']['source'] == 'backend'
    block, = profiles.load(path)['tags']['work']['blocks']
    assert set(block) == {'id', 'text', 'sources'} and block['sources'] == ['backend:cli:local test']
    pack = profiles.resolve_preferences('studio', path=path)
    assert 'Line one' in pack['text'] and 'Line two' in pack['text']
    entry, = call(capsys, path, 'show', 'line two')['entries']
    assert entry['why'] == 'manual' and entry['actor'] == 'local test' and entry['updated_at']
    assert entry['cold_history'][0]['value']['text'] == 'prior text'
    with pytest.raises(SystemExit):
        call(capsys, path, 'remove', '--key', 'one')
    assert 'ambiguous' in capsys.readouterr().err
    call(capsys, path, 'remove', '--key', 'one', '--scope', 'tag:work', '--source', 'immediate')
    assert [r['scope'] for r in call(capsys, path, 'list')['entries']] == ['global', 'channel:C123']
    assert call(capsys, path, 'show', 'one', '--scope', 'tag:work')['entries'][0]['status'] == 'revoked'
    call(capsys, path, 'rollback', '--key', 'one', '--scope', 'tag:work', '--to', '2', '--why', 'undo deletion')
    assert profiles.load(path)['tags']['work']['blocks'] == [block]
    call(capsys, path, 'rollback', '--to', '1')
    assert profiles.load(path)['revision'] == 5
    assert profiles.load(path)['tags']['work']['blocks'][0]['text'] == 'prior text'
    history = call(capsys, path, 'history', '--limit', '5')['history']
    assert [r['source'] for r in history] == ['backend', 'backend', 'immediate', 'backend', 'legacy']


def test_legacy_external_channel_id_and_recovery(tmp_path, capsys, monkeypatch):
    path = legacy_fixture(tmp_path, channel='adapter-room')
    store = ProfileLedger(path)
    from azimuthd.plugins.preferences import cold_ledger
    write_json = cold_ledger.write_json

    def interrupt(path_to_write, data):
        if path_to_write == path:
            raise OSError('simulated power loss')
        return write_json(path_to_write, data)

    with monkeypatch.context() as patch:
        patch.setattr(cold_ledger, 'write_json', interrupt)
        with pytest.raises(SystemExit):
            call(capsys, path, 'set', '--scope', 'channel:adapter-room', '--key', 'two', '--text', 'prepared')
    assert 'simulated power loss' in capsys.readouterr().err
    assert store.pending.exists() and json.loads(path.read_text())['revision'] == 1
    assert call(capsys, path, 'set', '--scope', 'channel:adapter-room', '--key', 'two', '--text', 'final')['revision'] == 3
    assert not store.pending.exists()
    assert [r['revision'] for r in call(capsys, path, 'history')['history']] == [3, 2, 1]
    assert call(capsys, path, 'show', 'two')['entries'][0]['cold_history'][-1]['value']['text'] == 'prepared'
    path.chmod(0o660)
    with pytest.raises(SystemExit):
        call(capsys, path, 'set', '--key', 'two', '--text', 'must not reach the journal')
    assert 'unsafe_config_permissions' in capsys.readouterr().err
    assert not store.pending.exists() and json.loads(path.read_text())['revision'] == 3


def test_high_revision_profile_round_trip(tmp_path, capsys):
    path = legacy_fixture(tmp_path)
    hot = json.loads(path.read_text())
    hot['revision'] = 1183
    path.write_text(json.dumps(hot))
    cold_path = path.with_name('profile-preferences-cold.json')
    cold = json.loads(cold_path.read_text())
    cold['hot_revision'] = 1183
    cold_path.write_text(json.dumps(cold))
    assert call(capsys, path, 'set', '--scope', 'tag:work', '--key', 'one',
                '--text', 'changed', '--why', 'synthetic')['revision'] == 1184
    entry, = call(capsys, path, 'show', 'changed')['entries']
    assert entry['cold_history'][0]['value']['text'] == 'prior text'
    assert call(capsys, path, 'rollback', '--to', '1183')['revision'] == 1185
    entry, = call(capsys, path, 'show', 'prior text')['entries']
    assert entry['text'] == 'prior text'
    assert json.loads(cold_path.read_text())['hot_revision'] == 1185


def test_high_revision_profile_installed_cli(tmp_path):
    installed = os.environ.get('AZIMUTH_TEST_INSTALLED_PATH')
    if not installed:
        pytest.skip('installed wheel path was not supplied')
    path = legacy_fixture(tmp_path)
    hot = json.loads(path.read_text())
    hot['revision'] = 1183
    path.write_text(json.dumps(hot))
    cold_path = path.with_name('profile-preferences-cold.json')
    cold = json.loads(cold_path.read_text())
    cold['hot_revision'] = 1183
    cold_path.write_text(json.dumps(cold))
    env = {**os.environ, 'PYTHONPATH': installed}

    def run(*args):
        result = subprocess.run([sys.executable, '-m', 'azimuthd.core.host.lifecycle.cli', 'pref', *args,
                                 '--root', str(path), '--json'], cwd=tmp_path,
                                env=env, text=True, capture_output=True, check=True)
        return json.loads(result.stdout)

    assert run('set', '--scope', 'tag:work', '--key', 'one', '--text', 'changed')['revision'] == 1184
    assert run('show', 'changed')['entries'][0]['cold_history'][0]['value']['text'] == 'prior text'
    assert run('rollback', '--to', '1183')['revision'] == 1185
    assert run('show', 'prior text')['entries'][0]['text'] == 'prior text'
    assert json.loads(cold_path.read_text())['hot_revision'] == 1185


def test_human_text_and_argument_help(tmp_path, capsys):
    legacy_fixture(tmp_path)
    cli.main(['pref', '--root', str(tmp_path), 'status'])
    shown = capsys.readouterr().out
    assert '[即时记录]' in shown and '[dreaming]' in shown and '[历史导入]' in shown and '[暂定]' in shown
    with pytest.raises(SystemExit) as stopped:
        cli.main(['pref', 'set', '--help'])
    assert stopped.value.code == 0
    assert '--source {immediate,dreaming,backend}' in capsys.readouterr().out


def test_four_axis_profile_values_survive_write_remove_and_rollback(tmp_path, capsys):
    path = legacy_fixture(tmp_path)
    meta = {'tier': 'index', 'trigger': 'Planning', 'roles': ['lead'], 'feature_gate': 'dev'}
    change = call(capsys, path, 'set', '--scope', 'global', '--key', 'one', '--text', 'Full original',
                  '--projection-json', json.dumps(meta))
    assert change['revision'] == 2
    call(capsys, path, 'set', '--scope', 'global', '--key', 'one', '--text', 'Revised original')
    current, = profiles.load(path)['global']
    assert profiles.projection_fields(current) == meta
    call(capsys, path, 'remove', '--scope', 'global', '--key', 'one')
    call(capsys, path, 'rollback', '--scope', 'global', '--key', 'one', '--to', '3')
    assert profiles.load(path)['global'] == [current]
    _, cold, *_ = ProfileLedger(path).read()
    assert profiles.projection_fields(cold['cards'][rule_key('global', None, 'one')]) == meta


@pytest.mark.parametrize('method', ['cli', 'dreaming'])
def test_whole_rollback_preserves_later_revocation(tmp_path, capsys, method):
    from azimuthd.plugins.preferences import cold_ledger
    path = legacy_fixture(tmp_path)
    ledger = ProfileLedger(path)
    key = rule_key('global', None, 'one')
    cold_ledger.save_dreaming_backup(path, ledger.backups, label='pre-test')
    call(capsys, path, 'remove', '--scope', 'global', '--key', 'one')
    removed_hot, removed_cold, *_ = ledger.read()
    assert removed_cold['cards'][key]['status'] == 'revoked'

    if method == 'cli':
        call(capsys, path, 'rollback', '--to', '1')
    else:
        cold_ledger.rollback_to_revision(path, 1, backup_dir=ledger.backups)

    hot, cold, *_ = ledger.read()
    assert hot['revision'] == cold['hot_revision'] == 3
    assert hot['global'] == [] and hot['rule_history'][key] == removed_hot['rule_history'][key]
    assert cold['cards'][key] == removed_cold['cards'][key]
    assert hot['tags']['work']['blocks'][0]['id'] == 'one'  # Same ID, different layer.
    projected, _ = profiles.model_view(profiles.resolve_preferences('studio', path=path))
    assert not any(b['id'] == 'one' for layer in projected['layers'] if layer['scope'] == 'global'
                   for b in layer['blocks'])

    call(capsys, path, 'rollback', '--scope', 'global', '--key', 'one', '--to', '1')
    assert profiles.load(path)['global'][0]['id'] == 'one'
