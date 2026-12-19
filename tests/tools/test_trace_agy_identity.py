import hashlib
import json
from pathlib import Path
import sqlite3

import pytest

from azimuthd.tools.history import trace_search, trace_sources, trace_view


@pytest.mark.parametrize('binding,public,layout', [
    ('agy:gemini-api', False, 'api-private'),
    ('agy@acct:account-2', False, 'oauth-private'),
    ('agy:gemini-api', True, 'api-public'),
    ('agy@acct:account-2', True, 'oauth-public'),
])
def test_trace_view_resolves_account_home_from_native_identity(tmp_path, monkeypatch, capsys,
                                                              binding, public, layout):
    primary = tmp_path / 'channel' / 'primary'
    pool = tmp_path / 'agy-accounts'
    oauth = pool / 'account-2/home'
    registry = pool / 'accounts.json'
    digest = hashlib.sha1(str(primary).encode()).hexdigest()[:12]
    homes = {
        'api-private': pool / 'gemini-api/homes' / digest,
        'oauth-private': oauth / 'homes' / digest,
        'api-public': primary.parent / 'agy-accounts/gemini-api',
        'oauth-public': primary.parent / 'agy-accounts/account-2',
    }
    if layout == 'oauth-private':
        token = oauth / '.gemini/antigravity-cli/antigravity-oauth-token'
        token.parent.mkdir(parents=True)
        token.touch()
        registry.write_text(json.dumps({'accounts': {'account-2': {'home': str(oauth)}}}))
    trace = homes[layout] / trace_sources.AGY_BRAIN / 'native' / trace_sources.AGY_TRACE
    trace.parent.mkdir(parents=True)
    trace.write_text(json.dumps({'step_index': 0, 'type': 'USER_INPUT', 'created_at': '2026-12-12T00:00:00Z',
                                 'content': 'Fixture input'}) + '\n')
    sid = 'qq:fixture'
    core = tmp_path / 'core.db'
    with sqlite3.connect(core) as db:
        db.executescript('CREATE TABLE sessions(session_id TEXT,data TEXT);'
                         'CREATE TABLE turns(session_id TEXT,native_session_id TEXT,started REAL);')
        db.execute('INSERT INTO sessions VALUES (?,?)', (sid, json.dumps({
            'target': {'platform': 'qq', 'channel': 'fixture'},
            'native_session_id': 'native',
            'config': {'agy_home': str(primary), 'agy_accounts_file': str(registry),
                       'native_sessions': {binding: 'native'}, 'public': public},
        })))
    monkeypatch.setattr(trace_search, 'preference_file', lambda: tmp_path / 'missing')
    monkeypatch.setattr(trace_sources, 'harness_env', lambda *_: primary)
    monkeypatch.setattr(trace_sources, 'configured_sources', lambda _: [])
    assert trace_view.main(['--core', str(core), '--db', str(tmp_path / 'missing.db'),
                            '--session', sid, '--preset', 'cli', '--tail', '0', '--json']) == 0
    cards = [json.loads(line) for line in capsys.readouterr().out.splitlines()]
    assert [source['path'] for source in cards[0]['sources']] == [str(trace)]
    assert len(cards) > 1


def test_native_home_follows_recorded_execution_not_shared_room(tmp_path, monkeypatch):
    from contextlib import closing
    from dataclasses import replace
    from azimuthd.core.edge.ports.contracts import Part, Session, Target, TurnResult
    from azimuthd.core.custody.outbox import Egress
    from azimuthd.core.host.composition.ledger import Store

    monkeypatch.setattr(trace_search, 'preference_file', lambda: tmp_path / 'missing')
    db = tmp_path / 'core.db'
    primary, pool = tmp_path / 'channel' / 'primary', tmp_path / 'pool'
    key = hashlib.sha1(str(primary).encode()).hexdigest()[:12]
    expected = [pool / 'gemini-api/homes' / key, primary.parent / 'agy-accounts/gemini-api']
    with closing(Store(db)) as store:
        store.plugin_config = {'authority_policy': {'aliases': {'qq:1': 'owner'}}}
        t = Target('qq', '12345')
        store.put_session(Session('room', t, str(tmp_path), config={
            'access': 'semi_public', 'agy_home': str(primary), 'agy_accounts_file': str(pool/'accounts.json')}))
        for actor, home in zip(('1', '2'), expected):
            native = 'conversation-' + actor
            item = store.ingest('room', 'qq:12345:' + actor, (Part('text', text='test'),), actor=actor, target=t)
            box = store.take_box('room')
            store.consumed(box.turn_id, [item])
            Egress(store).finish(box.turn_id, TurnResult((Part('text', text='ok'),), native_session_id=native))
            session = store.session('room')
            store.put_session(replace(session, config={**session.config, 'native_sessions': {'agy:gemini-api': native}}))
            record = trace_search.origin_maps(db)[native]
            assert record['trust_scope'] == 'restricted'
            assert Path(record['agy_home']) == home
