"""Exercise the normal command parser and actual fallback selection boundary."""
import json
import sqlite3

import pytest

from cortex.cli import main
from cortex.contracts import CortexError, InputBox, InputItem, Part, Session, Target
from cortex.document_consumption import record_consumption
from cortex.harness_registry import HarnessRegistration, assess_capabilities
from cortex.hot_document import HotDocument, read_receipts
from cortex_harness import FallbackHarness


def test_policy_cli_roundtrip_keeps_revocations(tmp_path, capsys):
    policy = tmp_path/'policy.json'
    policy.write_text(json.dumps({'version': 1, 'groups': {'slack:C': {
        'require_mention': True, 'capabilities': {'owner': {'human': ['display']}},
        'observe': {'enabled': True}}}}))
    config = tmp_path/'config.json'
    config.write_text(json.dumps({'state_dir': str(tmp_path), 'live_policy_file': str(policy),
                                 'live_policy_platforms': ['slack']}))
    def command(*args):
        main(['policy', *args, '--config', str(config)])
        return json.loads(capsys.readouterr().out)
    assert 'slack.status_emoji' in command('schema')['fields']
    assert command('explain', 'slack:C')['values']['require_mention'] is True
    patch = json.dumps({'groups': {'slack:C': {'require_mention': False}}})
    before = policy.read_bytes()
    assert command('patch', patch, '--expected-version', '1', '--dry-run')['version'] == 2
    assert policy.read_bytes() == before and not (tmp_path/'core.sqlite3').exists()
    assert command('patch', patch, '--expected-version', '1')['version'] == 2
    revoke = json.dumps({'groups': {'slack:C': {'require_mention': True,
                                               'capabilities': None, 'observe': None}}})
    assert command('patch', revoke, '--expected-version', '2')['version'] == 3
    with pytest.raises(SystemExit):
        command('patch', patch, '--expected-version', '2')
    capsys.readouterr()
    assert command('rollback', '2', '--expected-version', '3')['version'] == 4
    values = command('explain', 'slack:C')['values']
    assert values['require_mention'] is False
    assert 'capabilities' not in values and 'observe' not in values
    with sqlite3.connect(tmp_path/'core.sqlite3') as db:
        assert db.execute('SELECT max(version) FROM live_policy_commits').fetchone()[0] == 4


@pytest.mark.parametrize('access', ['private', 'semi_public', 'public'])
async def test_fallback_candidate_cannot_drop_feature(monkeypatch, access):
    from cortex import harness_registry
    calls = []
    class Executor:
        side_effects = output_seen = False
        native_session_id = None
        async def run(self, session, box, emit):
            calls.append(session.harness)
            raise CortexError('quota_exhausted', category='harness')
        async def close(self):
            pass
    def registration(name):
        return HarnessRegistration(Executor, capabilities=lambda spec, level: {
            'mcp': name == 'codex', 'hard_sandbox': True, 'secret_isolated': True, 'semi_public_context': True})
    monkeypatch.setattr(harness_registry, 'get', registration)
    session = Session('s', Target('mock', 'C'), '/tmp', 'codex', config={
        'public': access == 'public', 'semi_public': access == 'semi_public',
        'fallback_harnesses': ['dsh'], 'required_features': ['mcp']})
    harness = FallbackHarness(session, factories={'codex': Executor, 'dsh': Executor})
    box = InputBox('box', 'turn', 's', (InputItem('i', 'user', 'q', (Part('text', text='hello'),)),))
    async def emit(event):
        pass
    try:
        with pytest.raises(CortexError) as error:
            await harness.run(session, box, emit)
        assert error.value.code == 'harness_capability_denied'
        assert calls == ['codex']
    finally:
        await harness.close()


def test_generation_dictionary_and_dsh_model_metadata(tmp_path):
    path = tmp_path/'policy.json'
    path.write_text('{"version":1}')
    document = HotDocument(path, parse=json.loads, version_of=lambda value: value['version'])
    document.read_state()
    assert record_consumption(tmp_path/'receipts', document, Target('mock', 'C'),
                              boundary='core', code_generation={'git_commit': 'new'})
    assert read_receipts(tmp_path/'receipts')[0].code_generation == 'new'
    spec = {'harness': 'dsh', 'model': 'deepseek-flash', 'effort': 'xhigh',
            'dsh_model_capabilities': {'deepseek-flash': {'reasoning_efforts': {'high': 'high'}}}}
    assert assess_capabilities(spec, 'private').status == 'deny'
