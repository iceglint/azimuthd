"""Shared mount and doctor checks for native credential sources."""
import json
from pathlib import Path

import pytest

from azimuthd.core.authority.grant import FileSystem, TurnGrant
from azimuthd.core.host.lifecycle.cli import main
from azimuthd.core.edge.ports.contracts import CortexError, Session, Target
from azimuthd.core.policy.routes.route_view import compile_routes
from azimuthd.harnesses.common.auth_accounts import Accounts, CredentialError
from azimuthd.harnesses.common.credential_binder import CredentialBinder, bind_session, mount_session


def test_pool_projection_permissions_and_no_native_identity_leak(tmp_path):
    state, workspace = tmp_path / 'state', tmp_path / 'workspace'
    workspace.mkdir()
    cfg = {'state_dir': str(state), 'account_pool': ['missing', 'ready'], 'access': 'public'}
    accounts = Accounts(cfg)
    login = b'{"tokens":{"access_token":"sentinel"}}'
    accounts.store('ready', 'codex', native=login)
    session = Session('s', Target('cli', 'example'), str(workspace), 'codex', config=cfg)
    with pytest.raises(CortexError, match='missing or assigned'):
        mount_session(session)
    assert not (state / 'credential-homes').exists()
    projected = bind_session(session)
    home = Path(projected.config['codex_home'])
    assert (home / 'auth.json').read_bytes() == login
    assert (home / 'auth.json').stat().st_mode & 0o777 == 0o600
    assert home.stat().st_mode & 0o777 == 0o700
    assert 'sentinel' not in repr(projected)
    other = bind_session(Session('t', Target('cli', 'other'), str(workspace), 'codex', config=cfg))
    assert other.config['codex_home'] != str(home)
    (home / 'auth.json').chmod(0o644)
    with pytest.raises(CortexError, match='0600'):
        bind_session(session)


@pytest.mark.parametrize('mode,raw,message', [
    (0o644, b'{"token":"sentinel"}', '0600'),
    (0o600, b'{"token":"sentinel","expiry_date":1}', 'malformed or expired'),
    (0o600, b'broken', 'malformed or expired'),
])
def test_legacy_scoped_checks_no_changes(tmp_path, mode, raw, message):
    home = tmp_path / 'agy-home'
    source = home / '.gemini/antigravity-cli/antigravity-oauth-token'
    source.parent.mkdir(parents=True)
    source.write_bytes(raw)
    source.chmod(mode)
    with pytest.raises(CredentialError, match=message):
        CredentialBinder({'agy_home': str(home), 'access': 'public'}, 'agy').check()
    assert source.read_bytes() == raw


def test_default_and_legacy_route_inheritance():
    routes = compile_routes({'routes': {'one': {'preferred_agy_account': 'old', 'account': 'specific'}}},
                            {'account_pool': ['default']}, 'mock', explicit_account=True)
    assert dict(routes.entries['one'].policy) == {'preferred_agy_account': 'old', 'account': 'specific'}
    assert dict(routes.fallback.policy) == {'account_pool': ('default',)}


@pytest.mark.asyncio
async def test_native_writer_lease_resnapshots_after_another_target_rotates(tmp_path):
    import asyncio
    from azimuthd.harnesses.common.credential_binder import open_session

    cfg = {'state_dir': str(tmp_path / 'state'), 'account': 'one'}
    accounts = Accounts(cfg)
    start = b'{"tokens":{"access_token":"fixture-start","refresh_token":"fixture-refresh-1"}}'
    rotated = b'{"tokens":{"access_token":"fixture-rotated","refresh_token":"fixture-refresh-2"}}'
    accounts.store('one', 'codex', native=start)
    with pytest.raises(CredentialError, match='registered as one; reuse'):
        accounts.store('alias', 'codex', native=start.replace(b'fixture-start', b'new-access'))
    first_inside, rotate, second_inside = asyncio.Event(), asyncio.Event(), asyncio.Event()
    stopped = []

    async def first():
        async def stop():
            stopped.append('first')

        session = Session('a', Target('cli', 'a'), str(tmp_path / 'work'), 'codex', config=cfg)
        async with open_session(session, deadline=None, stop_writer=stop) as bound:
            home = Path(bound.config['codex_home'])
            assert (home / 'auth.json').read_bytes() == start
            first_inside.set()
            await rotate.wait()
            new = home / 'replacement'
            new.write_bytes(rotated)
            new.chmod(0o600)
            new.replace(home / 'auth.json')

    async def second():
        async def stop():
            stopped.append('second')

        session = Session('b', Target('cli', 'b'), str(tmp_path / 'work'), 'codex', config=cfg)
        async with open_session(session, deadline=None, stop_writer=stop) as bound:
            assert stopped == ['first']
            path = Path(bound.config['codex_home']) / 'auth.json'
            assert path.read_bytes() == rotated
            second_inside.set()

    async with asyncio.timeout(5):
        async with asyncio.TaskGroup() as tasks:
            tasks.create_task(first())
            await first_inside.wait()
            tasks.create_task(second())
            await asyncio.sleep(.05)
            assert not second_inside.is_set()
            rotate.set()
    assert second_inside.is_set()
    assert accounts.read_source('one', accounts.read()['one'], {}) == rotated


@pytest.mark.parametrize('identity_field', ['email', 'id_token_email'])
def test_agy_refresh_preserves_native_account_identity(tmp_path, identity_field):
    accounts = Accounts({'state_dir': str(tmp_path / 'state')})

    def token(field, identity, access):
        return json.dumps({field: identity, 'token': {'access_token': access,
                                                       'refresh_token': 'refresh-fixture'}}).encode()

    start = token(identity_field, 'fixture-a', 'before')
    accounts.store('one', 'agy', native=start)
    row = accounts.read()['one']
    wrong = token('id_token_email', 'fixture-b', 'after')
    with pytest.raises(CredentialError, match='changed the bound account identity'):
        accounts.commit_refresh('one', row, start, wrong)
    assert accounts.read_source('one', row, {}) == start
    refreshed = token('id_token_email', 'fixture-a', 'after')
    accounts.commit_refresh('one', row, start, refreshed)
    assert accounts.read_source('one', row, {}) == refreshed


@pytest.mark.asyncio
@pytest.mark.parametrize('contention,wait,caller_budget', [
    ('skip_busy', 5, None), ('queue', .025, None), ('queue', 5, .025),
])
async def test_account_contention_returns_busy_without_entering_writer(tmp_path, contention, wait, caller_budget):
    import asyncio
    from azimuthd.harnesses.common.credential_binder import open_session

    cfg = {'state_dir': str(tmp_path / 'state'), 'account': 'one',
           'account_policy': {'contention': contention, 'wait_timeout_seconds': wait}}
    accounts = Accounts(cfg)
    accounts.store('one', 'codex', native=b'{"tokens":{"access_token":"fixture"}}')
    session = Session('s', Target('cli', 'a'), str(tmp_path / 'work'), 'codex', config=cfg)

    async def stop():
        pytest.fail('no writer should have opened')

    async with accounts.lease('one'):
        async with asyncio.timeout(.5):
            with pytest.raises(CortexError) as blocked:
                deadline = asyncio.get_running_loop().time()+caller_budget if caller_budget else None
                async with open_session(session, deadline=deadline, stop_writer=stop):
                    pytest.fail('another attempt already owns the account')
    assert blocked.value.code == 'account_busy'


@pytest.mark.asyncio
async def test_exclusive_conflict_at_all_four_admission_points(tmp_path, capsys):
    from azimuthd.harnesses.common.credential_binder import open_session
    data = tmp_path / 'state'
    main(['init', '--data-dir', str(data), '--platform', 'cli'])
    capsys.readouterr()
    config, routefile = data / 'config.json', data / 'routes.json'
    cfg = {**json.loads(config.read_text()), 'routes_file': str(routefile)}
    Accounts(cfg).store('solo', 'codex', native=b'{"tokens":{"access_token":"fixture"}}')
    raw = json.loads(routefile.read_text())
    entries = raw['platforms']['cli']['routes']
    entries['local'].update(model={'harness': 'codex', 'model': 'default'},
                            account_policy={'contention': 'exclusive', 'purpose_overrides': {'main': {'account': 'solo'}}})
    entries['other'] = {'workspace': str(tmp_path), 'account': 'solo',
                        'model': {'harness': 'codex', 'model': 'default'}}
    routefile.write_text(json.dumps(raw))
    cli = ['--json', '--config', str(config)]
    with pytest.raises(SystemExit) as policy_exit:
        main(['policy', 'verify', *cli, '--routes', str(routefile)])
    assert policy_exit.value.code != 0 and 'reserved for one route' in capsys.readouterr().err
    with pytest.raises(SystemExit) as doctor_exit:
        main(['doctor', '--harness', 'mock', '--api-url', 'http://127.0.0.1:1', *cli])
    assert doctor_exit.value.code != 0 and 'reserved for one route' in capsys.readouterr().out
    session = Session('s', Target('cli', 'local'), str(tmp_path / 'workspace'), 'codex', config={**cfg, **entries['local']})
    with pytest.raises(CortexError, match='reserved for one route'):
        mount_session(session)
    from dataclasses import replace
    active = replace(session, config={**session.config, 'account': 'solo'})

    async def stop():
        pass

    with pytest.raises(CortexError) as exc:
        async with open_session(active, deadline=None, stop_writer=stop):
            pytest.fail('shared native account must not open in exclusive mode')
    assert exc.value.code == 'account_scope_conflict'
    del entries['other']
    routefile.write_text(json.dumps(raw))
    assert mount_session(session) == session
    async with open_session(active, deadline=None, stop_writer=stop) as bound:
        assert bound.config['_credential_account'] == 'solo'


def test_public_purpose_cannot_take_another_account(tmp_path):
    from azimuthd.harnesses.common.credential_binder import attempt_configs

    cfg = {'state_dir': str(tmp_path), 'scope': 'public', 'account_pool': ['a', 'b'],
           'account_policy': {'purpose_overrides': {'fast_role': {'account': 'c', 'contention': 'skip_busy'}}}}
    with pytest.raises(CredentialError, match='outside the scoped route account grant'):
        attempt_configs(cfg, 'codex', 'fast_role')
    cfg['account_policy']['purpose_overrides']['fast_role']['account'] = 'b'
    (fast,) = attempt_configs(cfg, 'codex', 'fast_role')
    assert fast['account'] == 'b'


@pytest.mark.asyncio
@pytest.mark.parametrize('stop_fails', [False, True])
async def test_direct_attempt_exception_does_not_pin_a_settled_account(tmp_path, stop_fails):
    from azimuthd.harnesses.common.credential_binder import open_session
    cfg = {'state_dir': str(tmp_path / 'state'), 'account': 'one'}
    Accounts(cfg).store('one', 'codex', native=b'{"tokens":{"access_token":"fixture"}}')
    session = Session('s', Target('cli', 'target'), str(tmp_path / 'work'), 'codex', config=cfg)
    pending = tmp_path / 'state/credential-locks/one.pending'

    async def stop():
        if stop_fails:
            raise OSError('writer shutdown failed')

    with pytest.raises(OSError if stop_fails else ValueError):
        async with open_session(session, deadline=None, stop_writer=stop):
            raise ValueError('ordinary failed request')
    assert pending.exists() == stop_fails
    if stop_fails:
        with pytest.raises(CredentialError, match='did not settle'):
            async with open_session(session, deadline=None, stop_writer=stop):
                pytest.fail('attempt replayed while its writer remained unsettled')
    else:
        async with open_session(session, deadline=None, stop_writer=stop):
            assert pending.is_file()
        assert not pending.exists()


@pytest.mark.asyncio
async def test_pending_relogin_severs_the_old_writer_path(tmp_path):
    from azimuthd.harnesses.common.credential_binder import open_session
    cfg = {'state_dir': str(tmp_path / 'state'), 'account': 'one'}
    accounts = Accounts(cfg)
    old = b'{"tokens":{"access_token":"old","refresh_token":"old-grant"}}'
    fresh = b'{"tokens":{"access_token":"new","refresh_token":"new-grant"}}'
    accounts.store('one', 'codex', native=old)
    session = Session('s', Target('cli', 'target'), str(tmp_path / 'work'), 'codex', config=cfg)

    async def bad_stop():
        raise OSError('writer still running')

    async def stopped():
        pass

    with pytest.raises(OSError, match='still running'):
        async with open_session(session, deadline=None, stop_writer=bad_stop) as bound:
            stale_path = Path(bound.config['codex_home']) / 'auth.json'
    with pytest.raises(CredentialError, match='did not settle'):
        async with open_session(session, deadline=None, stop_writer=stopped):
            pytest.fail('unsettled writer was reopened')
    with pytest.raises(CredentialError, match='new authorization'):
        accounts.store('one', 'codex', native=old.replace(b'"old"', b'"other-access"'))
    accounts.store('one', 'codex', native=fresh)
    assert not accounts.pending('one').exists()
    async with open_session(session, deadline=None, stop_writer=stopped) as bound:
        current_path = Path(bound.config['codex_home']) / 'auth.json'
        stale_path.write_bytes(old.replace(b'"old"', b'"late-write"'))
        assert current_path != stale_path and current_path.read_bytes() == fresh
    assert accounts.read_source('one', accounts.read()['one'], {}) == fresh
    with pytest.raises(OSError):
        async with open_session(session, deadline=None, stop_writer=bad_stop):
            pass
    accounts.remove('one')
    assert not accounts.pending('one').exists()


@pytest.mark.asyncio
@pytest.mark.parametrize('starts_oauth', [False, True])
async def test_native_admission_projects_only_the_checked_mode(tmp_path, monkeypatch, starts_oauth):
    from azimuthd.harnesses.common.credential_binder import open_session
    cfg = {'state_dir': str(tmp_path / 'state'), 'account': 'one'}
    accounts = Accounts(cfg)
    api = b'{"OPENAI_API_KEY":"synthetic"}'
    oauth = b'{"tokens":{"access_token":"synthetic","refresh_token":"synthetic-oauth"}}'
    old, new = (oauth, api) if starts_oauth else (api, oauth)
    accounts.store('one', 'codex', native=old)
    session = Session('s', Target('cli', 'target'), str(tmp_path / 'work'), 'codex', config=cfg)
    check = CredentialBinder.check
    reads, stops = [], []

    def swap_after_check(self, **kwargs):
        binding = check(self, **kwargs)
        reads.append(binding.data)
        if len(reads) == 1:
            accounts.store('one', 'codex', native=new)
        return binding

    async def stop():
        stops.append(True)

    monkeypatch.setattr(CredentialBinder, 'check', swap_after_check)
    async with open_session(session, deadline=None, stop_writer=None) as bound:
        api_path = Path(bound.config['codex_home']) / 'auth.json'
        assert api_path.read_bytes() == api and not accounts.pending('one').exists()
    assert reads == ([oauth, api] if starts_oauth else [api])
    if not starts_oauth:
        async with open_session(session, deadline=None, stop_writer=stop) as bound:
            auth = Path(bound.config['codex_home']) / 'auth.json'
            assert auth != api_path and auth.read_bytes() == oauth
            assert accounts.pending('one').exists()
        assert stops == [True]


@pytest.mark.asyncio
async def test_legacy_duplicate_grant_cannot_open_a_writer_and_discovery_reuses_id(tmp_path, monkeypatch):
    from azimuthd.harnesses.common.auth_accounts import atomic_bytes
    from azimuthd.harnesses.common.credential_binder import open_session
    from azimuthd.harnesses.common.credentials_cli import discover, store_discovered
    cfg = {'state_dir': str(tmp_path / 'state')}
    a = b'{"tokens":{"access_token":"A","refresh_token":"same"}}'
    b = b'{"tokens":{"access_token":"B","refresh_token":"other"}}'
    accounts = Accounts(cfg)
    accounts.store('a', 'codex', native=a)
    home = tmp_path / 'code-home'
    home.mkdir()
    atomic_bytes(home / 'auth.json', a.replace(b'"A"', b'"new-A"'))
    monkeypatch.setenv('CODEX_HOME', str(home))
    monkeypatch.setenv('HOME', str(tmp_path / 'empty-home'))
    row = next(row for row in discover(tmp_path / 'config.json', cfg)['harnesses'] if row['harness'] == 'codex')
    assert row['existing_account'] == 'a' and all(' import ' not in cmd for cmd in row['commands'])
    assert store_discovered(cfg, 'codex', ('codex-local', 'native', home / 'auth.json')) == 'a'
    accounts.store('b', 'codex', native=b)
    atomic_bytes(accounts.slot('b') / 'auth.json', a)

    async def stopped():
        pytest.fail('no writer may be started')

    for ident in ('a', 'b'):
        session = Session('s', Target('cli', ident), str(tmp_path / 'work'), 'codex', config={**cfg, 'account': ident})
        with pytest.raises(CredentialError, match='reuse that account ID'):
            async with open_session(session, deadline=None, stop_writer=stopped):
                pytest.fail('duplicated grant admitted')


def test_diagnostics_use_explicit_auxiliary_harness(tmp_path):
    from azimuthd.harnesses.common.credential_binder import attempt_configs, check_purposes
    cfg = {'state_dir': str(tmp_path), 'account': 'main',
           'account_policy': {'purpose_overrides': {'audio': {'account': 'voice'},
                                                     'structured': {'account': 'missing'}}}}
    accounts = Accounts(cfg)
    accounts.store('main', 'codex', key=b'fixture-codex')
    accounts.store('voice', 'dsh', key=b'fixture-voice')
    checked = check_purposes(cfg, 'codex', Target('qq', 'fixture'))
    assert checked['audio']['ok'] and not checked['structured']['ok']
    assert attempt_configs(cfg, 'dsh', 'fast_role')[0].get('account') is None


@pytest.mark.parametrize('version', [2, 3])
def test_legacy_migration_dry_run_then_resume_after_incomplete_publication(tmp_path, monkeypatch, version):
    from azimuthd.harnesses.common.account_migration import migrate
    from azimuthd.core.policy.routes.routes import RouteTable
    from azimuthd.tools.process.agy_account_paths import account_token

    state = tmp_path / 'state'
    state.mkdir(mode=0o700)
    primary, alternate = tmp_path / 'primary', tmp_path / 'alternate'
    for home, token in [(primary, 'fixture-primary'), (alternate, 'fixture-alternate')]:
        path = account_token(home)
        path.parent.mkdir(parents=True)
        path.write_text(json.dumps({'token': token}))
        path.chmod(0o600)
    registry = tmp_path / 'legacy.json'
    registry.write_text(json.dumps({'accounts': {'alternate': {'home': str(alternate)}}}))
    cfg = {'state_dir': str(state), 'agy_accounts_file': str(registry), 'agy_home': str(primary),
           'route_trust_bindings': {'cli:local': 'private'},
           'environment': {'HOME': str(primary)}}
    routes = state / 'routes.json'
    old = {'schema_version': version, 'defaults': {'x_ext': {'effort': 'extension-value'}},
           'archetypes': {'legacy': {'preferred_agy_account': 'alternate'}},
           'platforms': {'cli': {'metadata': {'preserve': True}, 'routes': {'local': {
        'workspace': str(tmp_path / 'workspace'), 'archetype': 'legacy', 'model': 'agy/gemini',
    }, 'other': {
        'workspace': str(tmp_path / 'other'), 'model': 'codex/gpt-5', 'enabled': False,
    }}}}}
    routes.write_text(json.dumps(old))
    old_bytes = routes.read_bytes()
    preview = migrate(cfg, routes)
    assert preview['issues'] == []
    assert len(preview['bindings']['cli:local']) == 2
    assert routes.read_bytes() == old_bytes and not (state / 'accounts.json').exists()

    original = Accounts.store
    def fail_second(self, ident, *args, **kwargs):
        if self.read():
            raise OSError('interrupted after first slot')
        return original(self, ident, *args, **kwargs)
    with monkeypatch.context() as patch, pytest.raises(OSError, match='interrupted'):
        patch.setattr(Accounts, 'store', fail_second)
        migrate(cfg, routes, apply=True)
    assert routes.read_bytes() == old_bytes
    assert len(Accounts(cfg).read()) == 1
    old['platforms']['cli']['routes']['other']['x_custom'] = {'revision': 2}
    routes.write_text(json.dumps(old))
    latest = routes.read_bytes()
    applied = migrate(cfg, routes, apply=True)
    assert applied['bindings'] == preview['bindings']
    old['platforms']['cli']['routes']['local']['account_pool'] = preview['bindings']['cli:local']
    assert json.loads(routes.read_bytes()) == old
    route = RouteTable(routes, root=cfg).entries("cli")["local"]
    assert route["access"] == "private"
    assert route["field_origins"]["access"] == "host_binding"
    assert routes.with_name('routes.json.pre-account-migration').read_bytes() == old_bytes
    backup = Path(applied['backup_path'])
    assert backup.read_bytes() == latest and backup.stat().st_mode & 0o777 == 0o600
    assert migrate(cfg, routes, apply=True)['bindings'] == {}


@pytest.mark.asyncio
@pytest.mark.parametrize('failure', ['quota_exhausted', 'authentication_required', 'missing'])
@pytest.mark.parametrize('access', ['private', 'public'])
async def test_managed_pool_reaches_the_second_account_without_reusing_native_session(tmp_path, failure, access):
    from azimuthd.core.edge.ports.contracts import HarnessEvent, InputBox, Part, TurnResult
    from azimuthd.harnesses import FallbackHarness

    cfg = {'state_dir': str(tmp_path / 'state'), 'sandbox': 'workspace-write', 'access': access,
           'model': 'gemini', 'account_pool': ['a', 'b'], 'no_fallback': True,
           'native_sessions': {'agy@credential:b': 'native-b'}, 'continuation_context': 'Authorized prior conversation.'}
    if access == 'public':
        cfg['turn_grant'] = TurnGrant(access, FileSystem('bwrap_rw')).to_dict()
    accounts = Accounts(cfg)
    for who in ['a', 'b']:
        accounts.store(who, 'agy', native=json.dumps({'token': f'fixture-{who}'}).encode())
    session = Session('s', Target('qq', 'target'), str(tmp_path / 'workspace'), 'agy', config=cfg)
    mount_session(session)
    if failure == 'missing':
        accounts.remove('a')
    events, calls = [], []

    class Adapter:
        side_effects = output_seen = False
        native_session_id = None

        async def run(self, route, _box, emit):
            ident = route.config['_credential_account']
            calls.append((ident, route.native_session_id))
            if ident == 'a':
                assert route.native_session_id != 'native-b'
                raise CortexError(failure, category='harness', uncertain=False)
            await emit(HarnessEvent('started', native_session_id='native-b', data={'harness': 'agy'}))
            return TurnResult((Part('text', text='managed backup'),), native_session_id='native-b')

        async def close(self):
            return None

    async def emit(event):
        events.append(event)

    runner = FallbackHarness(session, factories={'agy': Adapter})
    result = await runner.run(session, InputBox('box', 'turn', 's', ()), emit)
    assert result.parts[0].text == 'managed backup'
    assert [row[0] for row in calls] == (['b'] if failure == 'missing' else ['a', 'b'])
    assert calls[-1] == ('b', 'native-b')
    assert not any(event.kind == 'progress' and event.data.get('phase') == 'fallback' for event in events)
    assert next(event for event in events if event.kind == 'started').data['credential_account'] == 'b'


def test_doctor_and_runtime_report_same_failure(tmp_path, capsys):
    data = tmp_path / 'state'
    main(['init', '--data-dir', str(data), '--platform', 'cli'])
    capsys.readouterr()
    routes = data / 'routes.json'
    raw = json.loads(routes.read_text())
    raw['platforms']['cli']['routes']['local'].update(
        account='missing', model={'harness': 'codex', 'model': 'default'})
    routes.write_text(json.dumps(raw))
    with pytest.raises(SystemExit) as exc:
        main(['doctor', '--harness', 'mock', '--config', str(data / 'config.json'),
              '--api-url', 'http://127.0.0.1:1', '--json'])
    assert exc.value.code == 1
    output = json.loads(capsys.readouterr().out)
    assert any(r['id'] == 'route_credentials' and r['status'] == 'fail'
               and 'missing or assigned to another Harness' in r['detail'] for r in output['checks'])
    assert not (data / 'credentials').exists()


@pytest.mark.asyncio
@pytest.mark.parametrize('strategy', ['ordered', 'sticky_until_error'])
async def test_switch_strategy_preserves_healthy_backup_without_persisting_it(tmp_path, strategy):
    from azimuthd.core.edge.ports.contracts import InputBox, Part, TurnResult
    from azimuthd.harnesses import FallbackHarness

    routes = tmp_path / 'routes.json'
    routes.write_text('{"schema_version":3}')
    original = routes.read_bytes()
    cfg = {'state_dir': str(tmp_path / 'state'), 'routes_file': str(routes), 'sandbox': 'workspace-write',
           'model': 'gemini-primary', 'account_pool': ['a', 'b'], 'no_fallback': True,
           'account_policy': {'switch_strategy': strategy}}
    for ident in ('a', 'b'):
        Accounts(cfg).store(ident, 'agy', native=b'{"token":"fixture-'+ident.encode()+b'"}')
    session = Session('s', Target('cli', 'test'), str(tmp_path / 'workspace'), 'agy', config=cfg)
    calls = []
    failing = {'a'}

    class Adapter:
        side_effects = output_seen = False
        native_session_id = None

        async def run(self, active, _, emit):
            ident = active.config['_credential_account']
            calls.append(ident)
            if ident in failing:
                raise CortexError('authentication_required', category='harness')
            return TurnResult((Part('text', text=ident),))

        async def close(self):
            pass

    async def emit(event):
        assert event.data.get('phase') != 'fallback'

    runner = FallbackHarness(session, factories={'agy': Adapter})
    async def turn(n):
        return (await runner.run(session, InputBox('box', str(n), 's', ()), emit)).parts[0].text

    try:
        assert await turn(1) == 'b' and calls == ['a', 'b']
        # Advance the runner's volatile cooldown to the elapsed state without
        # imposing a production-length sleep on this behavioral regression.
        runner._account_health = {key: 0 for key in runner._account_health}
        failing.clear()
        assert await turn(2) == ('b' if strategy == 'sticky_until_error' else 'a')
        if strategy == 'sticky_until_error':
            failing.add('b')
            assert await turn(3) == 'a' and calls[-2:] == ['b', 'a']
        assert routes.read_bytes() == original
    finally:
        await runner.close()


@pytest.mark.asyncio
@pytest.mark.parametrize('order,expected', [
    ('account_first', ('gemini-primary', 'b')),
    ('model_first', ('deepseek-flash', 'api')),
])
@pytest.mark.parametrize('contention', ['queue', 'skip_busy'])
async def test_busy_primary_follows_the_configured_account_or_model_order(tmp_path, order, expected, contention):
    import asyncio
    from azimuthd.core.edge.ports.contracts import InputBox, Part, TurnResult
    from azimuthd.harnesses import FallbackHarness

    cfg = {'state_dir': str(tmp_path / 'state'), 'sandbox': 'workspace-write',
           'model': 'gemini-primary',
           'harnesses': {'dsh': {'account': 'api'}},
           'model_fallbacks': [{'harness': 'dsh', 'model': 'deepseek-flash'}],
           'account_policy': {'switch_order': order, 'contention': contention, 'wait_timeout_seconds': .025,
                              'purpose_overrides': {'main': {'account_pool': ['a', 'b']}}}}
    accounts = Accounts(cfg)
    for ident in ('a', 'b'):
        accounts.store(ident, 'agy', native=b'{"token":"fixture-'+ident.encode()+b'"}')
    accounts.store('api', 'dsh', key=b'synthetic-api-key')
    session = Session('s', Target('cli', 'test'), str(tmp_path / 'workspace'), 'agy', config=cfg)
    calls, events = [], []

    class Adapter:
        side_effects = output_seen = False
        native_session_id = None

        async def run(self, active, _, emit):
            calls.append((active.config['model'], active.config['_credential_account']))
            return TurnResult((Part('text', text='finished'),))

        async def close(self):
            pass

    async def emit(event):
        events.append(event)

    runner = FallbackHarness(session, factories={'agy': Adapter, 'dsh': Adapter})
    try:
        async with accounts.lease('a'), asyncio.timeout(2):
            result = await runner.run(session, InputBox('box', 'turn', 's', ()), emit)
        assert result.parts[0].text == 'finished'
        assert calls == [expected]
        assert any(event.data.get('phase') == 'fallback' for event in events) == (order == 'model_first')
    finally:
        await runner.close()


@pytest.mark.asyncio
async def test_public_filters_incompatible_fallback_and_keeps_primary_error(tmp_path, monkeypatch):
    from azimuthd.core.edge.ports.contracts import InputBox
    from azimuthd.harnesses import FallbackHarness

    cfg = {'state_dir': str(tmp_path / 'state'), 'turn_grant': TurnGrant('public', FileSystem('bwrap_rw')).to_dict(),
           'sandbox': 'workspace-write', 'account': 'local',
           'account_policy': {'purpose_overrides': {'main': {'account': 'local'}}},
           'default_fallbacks': [{'harness': 'opencode', 'model': 'default'}]}
    Accounts(cfg).store('local', 'agy', native=b'{"token":"fixture"}')
    session = Session('s', Target('qq', '123'), str(tmp_path / 'workspace'), 'agy', config=cfg)
    primary_error = CortexError('quota_exhausted', 'provider limit', category='harness')

    class Adapter:
        side_effects = output_seen = False
        native_session_id = None

        async def run(self, active, _, emit):
            assert active.config['_credential_account'] == 'local'
            raise primary_error

        async def close(self):
            pass

    def forbidden(*args, **kwargs):
        pytest.fail('legacy AGY account scanning and incompatible fallbacks must not run')

    monkeypatch.setattr('azimuthd.harnesses.agy.agy_accounts.load_accounts', forbidden)
    runner = FallbackHarness(session, factories={'agy': Adapter, 'opencode': forbidden})
    async def emit(event):
        pass

    try:
        plan = runner.fallback_plan(session)
        assert not plan['fallbacks'] and plan['rejected'][0]['harness'] == 'opencode'
        with pytest.raises(CortexError) as exc:
            await runner.run(session, InputBox('box', 'turn', 's', ()), emit)
        assert exc.value is primary_error
    finally:
        await runner.close()


def test_account_pool_rejects_wrong_gateway_credential_type(tmp_path):
    cfg = {'state_dir': str(tmp_path / 'state'),
           'provider': 'named', 'account_pool': ['native', 'key'],
           'providers': {'named': {'protocols': ['openai-responses'], 'base_url': 'https://example.invalid',
                                   'api_key_env': 'TEST_DEFAULT_KEY'}}}
    accounts = Accounts(cfg)
    accounts.store('native', 'codex', native=b'{"tokens":{"access_token":"fixture"}}')
    accounts.store('key', 'codex', key=b'fixture-key')
    assert CredentialBinder(cfg, 'codex', environ={'TEST_DEFAULT_KEY': 'default-key'}).check().account == 'key'
    cfg.pop('account_pool')
    cfg['account'] = 'native'
    with pytest.raises(CredentialError, match='requires an API-key account'):
        CredentialBinder(cfg, 'codex', environ={'TEST_DEFAULT_KEY': 'default-key'}).check()


def test_opencode_pool_requires_selected_provider(tmp_path):
    cfg = {'state_dir': str(tmp_path), 'model': 'target/model', 'account_pool': ['other', 'ready']}
    accounts = Accounts(cfg)
    accounts.store('other', 'opencode', native=b'{"wrong":{"type":"api","key":"fixture"},'
                   b'"target":{"type":"oauth","access":"fixture","expires":1}}')
    accounts.store('ready', 'opencode', native=b'{"target":{"type":"api","key":"fixture"}}')
    assert CredentialBinder(cfg, 'opencode').check().account == 'ready'
    cfg.update(model='wrong/model')
    assert CredentialBinder(cfg, 'opencode').check().account == 'other'


def test_unsettled_projection_cannot_override_the_account_source(tmp_path, monkeypatch):
    from azimuthd.harnesses.common import auth_accounts
    at = [100]
    monkeypatch.setattr(auth_accounts.time, 'time', lambda: at[0])
    cfg = {'state_dir': str(tmp_path / 'state'), 'account': 'one'}
    workspace = tmp_path / 'workspace'
    workspace.mkdir()
    accounts = Accounts(cfg)

    def login(expires, key='initial'):
        return json.dumps({'claudeAiOauth': {'accessToken': key, 'expiresAt': expires}}).encode()

    accounts.store('one', 'claude', native=login(110))
    target = Target('cli', 'channel')
    session = Session('s', target, str(workspace), 'claude', config=cfg)
    mounted = bind_session(session)
    login_file = Path(mounted.config['environment']['CLAUDE_CONFIG_DIR']) / '.credentials.json'
    login_file.write_bytes(login(120, 'refreshed'))
    bind_session(session)
    assert login_file.read_bytes() == login(110)
    at[0] = 112
    with pytest.raises(CortexError, match='malformed or expired'):
        bind_session(session)
    accounts.store('one', 'claude', native=login(130, 'new-source'))
    bind_session(session)
    assert login_file.read_bytes() == login(130, 'new-source')


def test_codex_policy_revocation_removes_only_projected_policy(tmp_path):
    state, work, original = (tmp_path / name for name in ('state', 'work', 'original'))
    work.mkdir()
    original.mkdir()
    policy = original / 'config.toml'
    policy.write_text('[permissions.scoped.filesystem]\n"/" = "none"\n')
    cfg = {'state_dir': str(state), 'account': 'one', 'access': 'public', 'codex_home': str(original),
           'codex_permission_profile': 'scoped'}
    Accounts(cfg).store('one', 'codex', native=b'{"tokens":{"access_token":"fixture"}}')
    session = Session('s', Target('cli', 'target'), str(work), 'codex', config=cfg)
    mounted = bind_session(session)
    root = Path(mounted.config['codex_home'])
    assert (root / 'config.toml').is_file()
    policy.write_text('[permissions.scoped.filesystem]\n"/" = "read"\n')
    modified = bind_session(session)
    assert modified.config['_credential_policy_revision'] != mounted.config['_credential_policy_revision']
    policy.unlink()
    with pytest.raises(CortexError, match='permission profile is not declared'):
        bind_session(session)
    assert not (root / 'config.toml').exists()
    assert (root / 'auth.json').is_file()


def test_doctor_does_not_accept_default_gateway_key_for_bound_native_login(tmp_path, monkeypatch, capsys):
    data = tmp_path / 'state'
    main(['init', '--data-dir', str(data), '--platform', 'cli', '--harness', 'codex'])
    cfg = data / 'config.json'
    opts = ['--config', str(cfg)]
    monkeypatch.setenv('TEST_DEFAULT_KEY', 'another-account')
    main(['provider', 'add', 'gateway', '--protocol', 'openai-responses', '--base-url', 'https://example.invalid',
          '--api-key-env', 'TEST_DEFAULT_KEY', *opts])
    main(['route', 'set-model', 'cli:local', '{"harness":"codex","provider":"gateway","model":"sample"}', *opts])
    Accounts({'state_dir': str(data)}).store('native', 'codex', native=b'{"tokens":{"access_token":"fixture"}}')
    main(['auth', 'bind', 'native', '--target', 'cli:local', *opts])
    capsys.readouterr()
    with pytest.raises(SystemExit):
        main(['doctor', '--harness', 'mock', '--api-url', 'http://127.0.0.1:1', '--json', *opts])
    output = json.loads(capsys.readouterr().out)
    assert any(row['id'] == 'route_credentials' and row['status'] == 'fail'
               and 'requires an API-key account' in row['detail'] for row in output['checks'])


def test_legacy_public_migration_uses_scoped_agy_home_without_native_environment(tmp_path):
    from azimuthd.harnesses import FallbackHarness
    from azimuthd.tools.process.agy_account_paths import account_token

    home = tmp_path / 'public'
    alternate = tmp_path / 'alternate'
    token = account_token(alternate)
    token.parent.mkdir(parents=True)
    token.write_text('{"token":"fixture-alternate"}')
    registry = tmp_path / 'legacy.json'
    registry.write_text(json.dumps({'accounts': {'backup': {'home': str(alternate)}}}))
    session = Session('fixture', Target('qq', '100'), str(tmp_path), 'agy', config={
        'access': 'public', 'agy_home': str(home), 'agy_accounts_file': str(registry),
        'environment': {'HOME': str(tmp_path / 'ambient')}, 'preferred_agy_account': 'backup',
    })
    chosen, steps = FallbackHarness(session).agy_routes(session, 'gemini', None, allow_routes=True)
    assert chosen == str(home)
    assert [account['id'] if account else None for _, _, account in steps] == ['backup', None]


@pytest.mark.asyncio
@pytest.mark.parametrize('with_other_model', [False, True])
async def test_non_account_failure_skips_only_the_same_candidate(tmp_path, with_other_model):
    from azimuthd.core.edge.ports.contracts import InputBox, Part, TurnResult
    from azimuthd.harnesses import FallbackHarness

    cfg = {'state_dir': str(tmp_path / 'state'), 'model': 'gemini-primary', 'account_pool': ['a', 'b'],
           'harnesses': {'dsh': {'account': 'api'}}, 'account_policy': {'switch_order': 'account_first'},
           'model_fallbacks': [{'harness': 'dsh', 'model': 'deepseek-flash'}] if with_other_model else []}
    accounts = Accounts(cfg)
    for ident in ('a', 'b'):
        accounts.store(ident, 'agy', native=json.dumps({'token': ident}).encode())
    accounts.store('api', 'dsh', key=b'fixture')
    session = Session('s', Target('cli', 'test'), str(tmp_path / 'workspace'), 'agy', config=cfg)
    calls = []

    class Adapter:
        side_effects = output_seen = False

        async def run(self, active, *_):
            ident = active.config['_credential_account']
            calls.append(ident)
            assert ident != 'b'
            if ident == 'a':
                raise CortexError('model_forbidden', category='harness')
            return TurnResult((Part('text', text='next model'),))

        async def close(self):
            pass

    async def emit(_):
        pass

    runner = FallbackHarness(session, factories={'agy': Adapter, 'dsh': Adapter})
    box = InputBox('box', 'turn', 's', ())
    if with_other_model:
        assert (await runner.run(session, box, emit)).parts[0].text == 'next model'
        assert calls == ['a', 'api']
    else:
        with pytest.raises(CortexError, match='model_forbidden'):
            await runner.run(session, box, emit)
        assert calls == ['a']


@pytest.mark.asyncio
@pytest.mark.parametrize('failure', ['busy', 'missing'])
@pytest.mark.parametrize('recoverable', [False, True])
async def test_before_start_account_switch_preserves_history_or_does_not_start(tmp_path, failure, recoverable):
    from contextlib import AsyncExitStack
    from azimuthd.core.edge.ports.contracts import InputBox, Part, TurnResult
    from azimuthd.harnesses import FallbackHarness

    cfg = {'state_dir': str(tmp_path / 'state'), 'model': 'gemini-primary', 'account_pool': ['a', 'b'],
           '_credential_account': 'a', 'access': 'private',
           'account_policy': {'contention': 'skip_busy'}, 'no_fallback': True}
    if recoverable:
        cfg['continuation_context'] = 'prior conversation from A'
    accounts = Accounts(cfg)
    for ident in ('a', 'b'):
        accounts.store(ident, 'agy', native=json.dumps({'token': ident}).encode())
    session = Session('s', Target('cli', 'test'), str(tmp_path / 'workspace'), 'agy',
                      native_session_id='native-a', config=cfg)
    calls = []

    class Adapter:
        side_effects = output_seen = False

        async def run(self, active, *_):
            calls.append((active.config['_credential_account'], active.native_session_id, active.config.get('context')))
            return TurnResult((Part('text', text='resumed'),))

        async def close(self):
            pass

    async def emit(_):
        pass

    runner = FallbackHarness(session, factories={'agy': Adapter})
    box = InputBox('box', 'turn', 's', ())
    async with AsyncExitStack() as stack:
        if failure == 'busy':
            await stack.enter_async_context(accounts.lease('a'))
        else:
            accounts.remove('a')
        if recoverable:
            assert (await runner.run(session, box, emit)).parts[0].text == 'resumed'
            assert calls == [('b', None, 'prior conversation from A')]
        else:
            with pytest.raises(CortexError, match='Native history') as failure:
                await runner.run(session, box, emit)
            assert failure.value.code == 'fallback_context_unavailable' and calls == []


@pytest.mark.asyncio
async def test_managed_native_lease_preserves_scoped_codex_permissions(tmp_path):
    from azimuthd.core.edge.ports.contracts import InputBox, Part, TurnResult
    from azimuthd.harnesses import FallbackHarness
    from azimuthd.harnesses.codex.codex import CodexHarness

    work = tmp_path / 'workspace'
    work.mkdir()
    exposure = {'workspace_api': '/run/task.sock'}
    config = {'state_dir': str(tmp_path / 'state'), 'account': 'one', 'turn_grant': TurnGrant('semi_public').to_dict(),
              'model': 'default', 'no_fallback': True, 'codex_prefix': ['unavailable-in-fixture'],
              'sandbox': 'workspace-write', 'thread_sandbox_override': 'read-only',
              'harnesses': {'codex': {'sandbox': 'danger-full-access'}},
              'native_http_context': {'exposure': exposure}}
    accounts = Accounts(config)
    login = b'{"tokens":{"access_token":"synthetic-local-credential"}}'
    accounts.store('one', 'codex', native=login)
    route = Session('s', Target('cli', 'scoped'), str(work), 'codex', config=config)
    stopped = []

    class Adapter:
        native_session_id = None

        async def run(self, chosen, box, emit):
            assert chosen.config['_credential_account'] == 'one'
            assert accounts.pending('one').is_file()
            assert Path(chosen.config['codex_home'], 'auth.json').read_bytes() == login
            assert chosen.config['sandbox'] == 'read-only'
            assert chosen.config['approval_policy'] == 'never'
            scoped = CodexHarness._exposed_session(chosen)
            native_args = scoped.config['codex_raw_args']
            assert 'permissions.cortex-workspace.network.enabled=false' in native_args
            filesystem = next(a for a in native_args if a.startswith('permissions.cortex-workspace.filesystem='))
            assert f'"{work}" = "read"' in filesystem
            assert chosen.config['codex_home'] not in filesystem
            return TurnResult((Part('text', text='scoped managed account'),))

        async def close(self):
            assert accounts.pending('one').is_file()
            stopped.append(True)

    async def emit(_):
        pass

    runner = FallbackHarness(route, factories={'codex': Adapter})
    result = await runner.run(route, InputBox('box', 'turn', 's', ()), emit)
    assert result.parts[0].text == 'scoped managed account'
    assert stopped == [True] and not accounts.pending('one').exists()
