"""Host consumers with isolated synthetic credentials and no external services."""
import json
from pathlib import Path
import sys
from types import SimpleNamespace
import wave

import pytest

from azimuthd.core.edge.ports.contracts import CortexError, Session, Target
from azimuthd.core.authority.grant import FileSystem, TurnGrant
from azimuthd.harnesses.common.auth_accounts import Accounts


@pytest.fixture
def isolated(tmp_path, monkeypatch):
    monkeypatch.setenv('HOME', str(tmp_path / 'empty-home'))
    monkeypatch.setenv('CODEX_HOME', str(tmp_path / 'empty-codex'))
    for variable in ('DEEPSEEK_API_KEY', 'OPENAI_API_KEY', 'CODEX_API_KEY'):
        monkeypatch.delenv(variable, raising=False)
    cfg = {'state_dir': str(tmp_path / 'state')}
    accounts = Accounts(cfg)
    accounts.store('native', 'codex', native=b'{"tokens":{"access_token":"fixture-native","account_id":"fixture-id"}}')
    accounts.store('audio', 'dsh', key=b'fixture-audio')
    return cfg, accounts


@pytest.mark.asyncio
async def test_goal_and_calibration_dispatch_using_structured_purpose(tmp_path, monkeypatch, isolated):
    from azimuthd.harnesses.common import availability
    from azimuthd.harnesses.common.structured_transport import structured_runner
    from azimuthd.surfaces.slack.product.automation import thread_goals
    from azimuthd.surfaces.slack.product import preference_context

    cfg, accounts = isolated
    pending = accounts.state / 'credential-locks/native.pending'
    used = []
    result = {'decision': 'complete', 'feedback': 'fixture done'}

    async def native(**options):
        assert pending.exists()
        source = Path(options['env']['CODEX_HOME']) / 'auth.json'
        assert json.loads(source.read_text())['tokens']['access_token'] == 'fixture-native'
        used.append(options['prompt'])
        return result, 'fixture-model'

    monkeypatch.setattr(availability, 'run_codex_ephemeral_json', native)
    monkeypatch.setattr(thread_goals, 'PROJECT_DATA', tmp_path / 'goal')
    monkeypatch.setattr(preference_context, 'for_task', lambda *args: None)
    cfg.update(environment={}, model='fixture-model', effort='low', codex_executable='unused',
               account_policy={'purpose_overrides': {'structured': {'account': 'native'}}})
    call = structured_runner('codex', 'fixture-model', cfg)
    assert json.loads(await call('test', 'structured request')) == result
    assert await thread_goals.review(SimpleNamespace(cfg=cfg), {'channel': 'C1'}, 'objective', 'reply', 0) == result
    assert len(used) == 2 and used[0] == 'structured request' and 'objective' in used[1]
    assert not pending.exists()


@pytest.mark.asyncio
async def test_audio_supplied_by_managed_credentials_and_scoped_agy_refuses(tmp_path, monkeypatch, isolated):
    from azimuthd.harnesses.common import managed_audio
    from azimuthd.harnesses.voice import deepseek
    from azimuthd.harnesses.voice.config import ffmpeg_executable
    from azimuthd.harnesses.voice.transcription import VoiceUnavailable
    from azimuthd.surfaces.slack.product.audio import worker
    if not ffmpeg_executable():
        pytest.skip('Slack worker requires ffmpeg')

    cfg, _ = isolated
    cfg = {**cfg, 'account': 'native', 'provider': 'openai',
           'account_policy': {'purpose_overrides': {'audio': {'account': 'audio'}}}}
    key_uses = []

    class FixtureDeepSeek:
        display_source, timeout = 'deepseek', 10

        def __init__(self, **options):
            self.key_source = options.get('key_source')

        async def transcribe(self, path):
            assert Path(path).is_file()
            key_uses.append(self.key_source())
            return 'offline transcript'

    monkeypatch.setattr(managed_audio, 'DeepSeekVoiceTranscriber', FixtureDeepSeek)
    monkeypatch.setattr(deepseek, 'DeepSeekVoiceTranscriber', FixtureDeepSeek)
    audio = tmp_path / 'capture.wav'
    with wave.open(str(audio), 'wb') as wav:
        wav.setparams((1, 2, 8000, 0, 'NONE', 'not compressed'))
        wav.writeframes(b'\0\0' * 8000)
    session = Session('s', Target('qq', '123'), str(tmp_path / 'workspace'), 'codex', config=cfg)
    legacy = FixtureDeepSeek()
    assert await managed_audio.ManagedRecognizer(session, 'deepseek', legacy).transcribe(audio) == 'offline transcript'
    outcome = await worker.transcribe(audio, sys.executable, 3, 500,
        voice_config={'voice': {'provider': 'deepseek'}, '_account_route': {'config': cfg, 'target': 'C1'}})
    assert outcome['status'] == 'ok' and outcome['text'] == 'offline transcript'
    assert key_uses == ['fixture-audio', 'fixture-audio']

    class Legacy:
        timeout, display_source = 10, 'fixture'

        async def transcribe(self, path):
            return 'independent legacy recognizer'

    cross = Session('s', Target('qq', '123'), str(tmp_path), 'codex', config={**cfg, 'account_policy': {}})
    assert await managed_audio.ManagedRecognizer(cross, 'deepseek', Legacy()).transcribe(audio) == 'independent legacy recognizer'
    for access in ('public', 'semi_public'):
        denied = Session('s', Target('qq', '123'), str(tmp_path), 'codex', config={'access': access})
        with pytest.raises(VoiceUnavailable, match='voice_login_unavailable'):
            await managed_audio.ManagedRecognizer(denied, 'agy', Legacy()).transcribe(audio)


def test_slack_audio_preflight_uses_managed_login_not_ambient_home(tmp_path, monkeypatch, isolated):
    from azimuthd.surfaces.slack.product.audio import core

    cfg, _ = isolated
    cfg['account_policy'] = {'purpose_overrides': {'audio': {'account': 'native'}}}
    creds = tmp_path / 'slack.env'
    creds.write_text('SLACK_BOT_TOKEN=synthetic\n')
    monkeypatch.setattr(core, 'file_info', lambda *_: {'mimetype': 'audio/wav', 'size': 50, 'duration_ms': 200})
    monkeypatch.setattr(core, 'download', lambda *args, **kwargs: 'fixture-digest')
    invoked = []

    def worker(args, env, timeout):
        invoked.append(json.loads(Path(args[-1]).read_text())['_account_route']['config']['account_policy'])
        Path(args[3]).write_text(json.dumps({'status': 'ok', 'text': 'offline transcript'}))
        return 0

    monkeypatch.setattr(core, 'run_worker', worker)
    result = core.process_file({'id': 'F1'}, {'python': sys.executable, 'codex_executable': sys.executable,
        'codex_home': str(tmp_path / 'absent'), '_voice_config': {'_account_route': {'target': 'C1', 'config': cfg}}}, creds)
    assert result['status'] == 'ok' and result['diagnostic']['checks']['login_file_present']
    assert len(invoked) == 1 and invoked[0] == cfg['account_policy']


def test_unbound_managed_opencode_never_copies_ambient_auth(tmp_path, monkeypatch, isolated):
    from azimuthd.harnesses.opencode.opencode_profile import managed_environment

    cfg, accounts = isolated
    home = tmp_path / 'empty-home'
    monkeypatch.setenv('XDG_DATA_HOME', str(home))
    sentinel = home / 'opencode/auth.json'
    sentinel.parent.mkdir(parents=True)
    sentinel.write_text('{"fixture":{"type":"api","key":"not-authorized"}}')
    sentinel.chmod(0o600)
    session = Session('s', Target('cli', 'local'), str(tmp_path / 'workspace'), 'opencode',
                      config={**cfg, 'account': 'missing'})
    with pytest.raises(CortexError, match='was not bound'):
        managed_environment(session)
    assert 'not-authorized' in sentinel.read_text()
    assert not (accounts.state / 'credential-homes').exists()


def test_qq_cold_home_does_not_bootstrap_an_unbound_managed_account(tmp_path, monkeypatch, isolated):
    from azimuthd.harnesses.common.credential_binder import validate_native_launch
    from azimuthd.surfaces.qq.product.configuration import ensure_legacy_public_agy_credential

    cfg, _ = isolated
    home = tmp_path / 'empty-home'
    relative = Path('.gemini/antigravity-cli/antigravity-oauth-token')
    (home / relative).parent.mkdir(parents=True)
    (home / relative).write_text('{"token":"ungranted"}')
    (home / relative).chmod(0o600)
    scoped_home = tmp_path / 'projected'
    cfg = {**cfg, 'agy_home': str(scoped_home), 'access': 'public', 'group_id': '99',
           'account_policy': {'purpose_overrides': {'main': {'account': 'missing'}}}}
    ensure_legacy_public_agy_credential(cfg)
    assert not (scoped_home / relative).is_symlink()
    assert not (scoped_home / relative).exists()
    session = Session('s', Target('qq', '99'), str(tmp_path / 'workspace'), 'agy',
                      config={**cfg, 'turn_grant': TurnGrant('public').to_dict()})
    with pytest.raises(CortexError, match='outside the scoped route account grant'):
        validate_native_launch(session)


@pytest.mark.asyncio
async def test_managed_agy_workspace_permissions_and_projected_home(tmp_path, isolated):
    from azimuthd.harnesses.agy.agy import AgyHarness
    from azimuthd.harnesses.common.auth_accounts import NATIVE
    from azimuthd.harnesses.common.credential_binder import open_session

    cfg, accounts = isolated
    for ident in ('selected', 'sibling'):
        accounts.store(ident, 'agy', native=b'{"token":"fixture-'+ident.encode()+b'"}')
    cfg = {**cfg, 'turn_grant': TurnGrant('public', FileSystem('bwrap_rw')).to_dict(),
           'native_http_context': {'session_id': 's', 'database': str(tmp_path / 'db'),
                                   'api_url': 'http://127.0.0.1:1', 'token': 'fixture',
                                   'exposure': {'workspace_api': str(tmp_path / 'task.sock'),
                                                'workspace_gateway': str(tmp_path / 'gateway.sock')}},
           'sandbox': 'workspace-write', 'account': 'selected'}
    workspace = tmp_path / 'workspace'
    workspace.mkdir()
    normal = workspace / 'visible.txt'
    normal.write_text('allowed')
    external = tmp_path / 'outside.txt'
    external.write_text('denied')
    session = Session('s', Target('qq', '123'), str(workspace), 'agy', config=cfg)
    captured = {}

    class ProtocolFixture:
        def __init__(self, command, **kwargs):
            captured.clear()
            captured.update(kwargs)

        async def start(self, **kwargs):
            return 'acp-fixture'

        async def close(self):
            pass

    driver = AgyHarness(core_factory=ProtocolFixture)
    async with open_session(session, deadline=None, stop_writer=driver.close) as bound:
        driver.session = bound
        await driver.start(bound)
        home = Path(captured['env']['HOME'])
        assert home == Path(bound.config['agy_home']) and not home.is_relative_to(workspace)
        assert json.loads((home / NATIVE['agy']).read_text())['token'] == 'fixture-selected'
        allow = captured['on_permission']

        async def read(path):
            return await allow({'toolCall': {'kind': 'read', 'locations': [{'path': str(path)}]}})

        assert await read(normal)
        for hidden in (home / NATIVE['agy'], accounts.path, accounts.slot('selected') / NATIVE['agy'],
                       accounts.slot('sibling') / NATIVE['agy'], external):
            assert not await read(hidden)


@pytest.mark.asyncio
@pytest.mark.parametrize('case', ['no-host-key', 'different-host-key', 'revoked', 'public-denied', 'public-granted'])
async def test_qq_deepseek_http_uses_the_authorized_managed_key(tmp_path, monkeypatch, isolated, case):
    import httpx
    from azimuthd.surfaces.qq.product import fast_role

    cfg, accounts = isolated
    accounts.store('fast', 'dsh', key=b'fixture-managed')
    if case in ('different-host-key', 'revoked', 'public-denied', 'public-granted'):
        (tmp_path / 'host.env').write_text('DEEPSEEK_API_KEY=wrong-file-key\n')
        cfg['deepseek_api_key_file'] = str(tmp_path / 'host.env')
        monkeypatch.setenv('DEEPSEEK_API_KEY', 'wrong-ambient-key')
    if case == 'revoked':
        accounts.remove('fast')
    route = {'account_policy': {'purpose_overrides': {'fast_role': {'account': 'fast'}}}}
    if case.startswith('public'):
        route['access'] = 'public'
    endpoint = 'https://allowed.example.invalid/v1/chat/completions'
    if case == 'public-granted':
        route['fast_provider_access'] = {'deepseek-official': {'account': 'fast', 'base_url': endpoint}}
    calls = []

    async def post(_client, url, *, headers, json):
        calls.append((url, headers['Authorization']))
        return httpx.Response(200, json={'choices': [{'message': {'content': '{"ok":true}'}}]})

    monkeypatch.setattr(httpx.AsyncClient, 'post', post)
    args = dict(prompt='fixture', system_prompt='', schema={}, role={'harness': 'deepseek_http', 'model': 'deepseek-chat'},
                root=cfg, route=route, work_root=tmp_path / 'work')
    if case in ('revoked', 'public-denied'):
        with pytest.raises(fast_role.FastUnavailable):
            await fast_role.call(**args)
        assert calls == []
    else:
        assert await fast_role.call(**args) == {'ok': True}
        assert len(calls) == 1 and calls[0][1] == 'Bearer fixture-managed'
        if case == 'public-granted':
            assert calls[0][0] == endpoint


def _sample_wav(path):
    with wave.open(str(path), 'wb') as wav:
        wav.setparams((1, 2, 8000, 0, 'NONE', 'not compressed'))
        wav.writeframes(b'\0\0' * 8000)


@pytest.mark.asyncio
@pytest.mark.parametrize('access', ['public', 'semi_public'])
@pytest.mark.parametrize('primary', ['agy', 'codex'])
async def test_slack_audio_compiled_scope_without_accounts_blocks_host_logins(tmp_path, monkeypatch, isolated, access, primary):
    import sqlite3
    from azimuthd.core.policy.routes.routes import RouteTable
    from azimuthd.core.edge.ports.harness_registry import voice_runtime
    from azimuthd.surfaces.slack.product.audio import integration, store, worker

    cfg, _ = isolated
    if not voice_runtime().config.ffmpeg_executable():
        pytest.skip('Slack worker requires ffmpeg')
    routefile = tmp_path / 'routes.json'
    routefile.write_text(json.dumps({'schema_version': 3, 'platforms': {'slack': {'channels': {'C1': {
        'workspace': str(tmp_path / 'work'), 'access': access,
        'model': {'harness': primary, 'model': 'default'}}}}}}))
    host_auth = Path.home() / '.gemini/antigravity-cli/antigravity-oauth-token'
    host_auth.parent.mkdir(parents=True)
    host_auth.write_text('{"token":"fixture-host-credential"}')
    calls, observed = [], []

    class Forbidden:
        display_source, timeout = 'fixture', 1

        def __init__(self, *_args, **_kwargs):
            pass

        async def transcribe(self, _path):
            calls.append(True)
            pytest.fail('attempted ambient recognition')

    class Local(Forbidden):
        async def transcribe(self, _path):
            return 'local-only transcript'

    components = voice_runtime()
    monkeypatch.setattr(components.isolated_agy, 'AgyVoiceTranscriber', Forbidden)
    monkeypatch.setattr(components.transcription, 'CodexVoiceTranscriber', Forbidden)
    audio = tmp_path / 'capture.wav'
    _sample_wav(audio)

    def processor(_file, settings, _credential_file):
        voice = settings['_voice_config']
        observed.append(voice['_account_route']['config'])
        import asyncio
        return asyncio.run(worker.transcribe(audio, sys.executable, 3, 500, attempts=1,
            backend=primary, agy_executable=sys.executable, local_transcriber=Local(), voice_config=voice))

    with sqlite3.connect(':memory:') as db:
        store.install(db)
        db.execute('insert into audio_inputs values(?,?,?,?,?,?,?)',
                   ('E1', 'T1', 'C1', '1', '{"max_files":1}', '{}', '[{"id":"F1","name":"sample.wav"}]'))
        ledger = SimpleNamespace(db=db, bindings=SimpleNamespace(routes=RouteTable(routefile, root=cfg)),
                                 audit=lambda *_: None)
        result = await integration.prepare(cfg, ledger, {'event_id': 'E1', 'channel': 'C1', 'body': 'voice'},
                                           processor=processor)
        saved = store.result_for(db, 'E1', 'F1')
    assert observed[0]['access'] == access and not ({'account', 'account_pool', 'account_policy'} & observed[0].keys())
    assert calls == [] and 'local-only transcript' in result['body']
    assert any(item.get('error') == 'voice_login_unavailable' for item in saved['diagnostic']['attempt_history'])


def test_slack_audio_worker_gets_only_its_authorized_env_key(tmp_path, monkeypatch, isolated):
    import asyncio
    from azimuthd.harnesses.common import managed_audio
    from azimuthd.harnesses.voice import deepseek
    from azimuthd.harnesses.voice.config import ffmpeg_executable
    from azimuthd.surfaces.slack.product.audio import core, worker
    if not ffmpeg_executable():
        pytest.skip('Slack worker requires ffmpeg')

    cfg, accounts = isolated
    monkeypatch.setenv('DEEPSEEK_API_KEY', 'fixture-from-parent')
    monkeypatch.setenv('UNRELATED_SECRET', 'not-for-the-worker')
    accounts.store('voice-env', 'dsh', env='DEEPSEEK_API_KEY')
    cfg['account_policy'] = {'purpose_overrides': {'audio': {'account': 'voice-env'}}}
    creds = tmp_path / 'slack.env'
    creds.write_text('SLACK_BOT_TOKEN=synthetic\n')
    monkeypatch.setattr(core, 'file_info', lambda *_: {'mimetype': 'audio/wav', 'size': 50, 'duration_ms': 200})
    def download(_url, _token, path, *_args, **_kwargs):
        _sample_wav(path)
        return 'fixture-digest'

    class FixtureDeepSeek:
        display_source, timeout = 'deepseek', 5

        def __init__(self, **kwargs):
            self.key_source = kwargs.get('key_source')

        async def transcribe(self, _path):
            assert self.key_source() == 'fixture-from-parent'
            return 'recognized through env account'

    def run_worker(args, env, _timeout):
        raw = Path(args[-1]).read_text()
        assert 'fixture-from-parent' not in raw and 'not-for-the-worker' not in raw
        assert env['DEEPSEEK_API_KEY'] == 'fixture-from-parent' and 'UNRELATED_SECRET' not in env
        with monkeypatch.context() as patch:
            patch.delenv('UNRELATED_SECRET')
            patch.setenv('DEEPSEEK_API_KEY', env['DEEPSEEK_API_KEY'])
            result = asyncio.run(worker.transcribe(Path(args[2]), sys.executable, 3, 500, voice_config=json.loads(raw)))
        Path(args[3]).write_text(json.dumps(result))
        return 0

    monkeypatch.setattr(core, 'download', download)
    monkeypatch.setattr(core, 'run_worker', run_worker)
    monkeypatch.setattr(managed_audio, 'DeepSeekVoiceTranscriber', FixtureDeepSeek)
    monkeypatch.setattr(deepseek, 'DeepSeekVoiceTranscriber', FixtureDeepSeek)
    result = core.process_file({'id': 'F1'}, {'python': sys.executable, 'codex_executable': sys.executable,
        'codex_home': str(tmp_path / 'absent'), '_voice_config': {
            'voice': {'provider': 'deepseek'}, '_account_route': {'target': 'C1', 'config': cfg}}}, creds)
    assert result['status'] == 'ok' and result['text'] == 'recognized through env account'


@pytest.mark.asyncio
async def test_agy_voice_writeback_failure_preserves_refresh_without_replay(tmp_path, monkeypatch, isolated):
    from azimuthd.harnesses.common import auth_accounts
    from azimuthd.harnesses.common.managed_audio import ManagedRecognizer
    from azimuthd.harnesses.voice import transcription

    cfg, accounts = isolated
    cfg['account_pool'] = ['first', 'backup']
    old = b'{"token":"old","refresh_token":"grant-old","id_token_email":"same@example.invalid"}'
    updated = b'{"token":"new","refresh_token":"grant-new","id_token_email":"same@example.invalid"}'
    accounts.store('first', 'agy', native=old)
    accounts.store('backup', 'agy', native=b'{"token":"backup","refresh_token":"grant-backup"}')
    launches = []
    atomic = auth_accounts.atomic_bytes
    async def launch(*_args, env, **_kwargs):
        staged = Path(env['HOME']) / auth_accounts.NATIVE['agy']
        launches.append(staged)
        assert staged.read_bytes() == old
        atomic(staged, updated)

        async def communicate():
            return b'{"structured_output":{"status":"ok","text":"should not be replayed"}}', b''

        return SimpleNamespace(communicate=communicate, returncode=0)

    def cannot_publish(path, raw):
        if raw == updated and 'credential-homes' in path.parts:
            raise OSError('fixture writeback error')
        atomic(path, raw)

    monkeypatch.setattr(transcription.asyncio, 'create_subprocess_exec', launch)
    monkeypatch.setattr(auth_accounts, 'atomic_bytes', cannot_publish)
    audio = tmp_path / 'capture.wav'
    _sample_wav(audio)
    session = Session('s', Target('slack', 'C1'), str(tmp_path / 'work'), 'agy', config=cfg)
    recognizer = ManagedRecognizer(session, 'agy', transcription.AgyVoiceTranscriber(sys.executable))
    with pytest.raises(CortexError) as error:
        await recognizer.transcribe(audio)
    assert error.value.uncertain and error.value.code == 'voice_credential_settlement_uncertain'
    assert len(launches) == 1 and not launches[0].exists()
    recovery = accounts.refresh_recovery('first', None)
    assert recovery.read_bytes() == updated and recovery.stat().st_mode & 0o777 == 0o600
    assert accounts.pending('first').exists() and not accounts.pending('backup').exists()
    assert accounts.read_source('first', accounts.read()['first'], {}) == old


@pytest.mark.asyncio
async def test_qq_fast_role_preserves_managed_primary_when_preflight_and_mirror_fail(
        tmp_path, monkeypatch, isolated):
    import httpx
    from azimuthd.harnesses.common.credential_binder import CredentialBinder
    from azimuthd.surfaces.qq.product import fast_role
    from azimuthd.tools.process import agy_account_paths

    cfg, accounts = isolated
    accounts.store('fast', 'dsh', key=b'fixture-managed')
    route = {'access': 'public', 'agy_home': str(tmp_path / 'agy'), 'preferred_agy_account': 'account-2',
             'account_policy': {'purpose_overrides': {'fast_role': {'account': 'fast'}}},
             'fast_provider_access': {'deepseek-official': {'account': 'fast',
                                       'base_url': 'https://allowed.example.invalid/v1/chat/completions'}}}
    check = CredentialBinder.check
    failures, posts = [], []

    def intermittent(self, *args, **kwargs):
        if self.cfg.get('account') == 'fast' and 'credential timeout' not in failures:
            failures.append('credential timeout')
            raise TimeoutError
        return check(self, *args, **kwargs)

    def unavailable(*args):
        failures.append('mirror offline')
        raise OSError('temporary failure')

    monkeypatch.setattr(agy_account_paths, 'public_account_home', unavailable)
    monkeypatch.setattr(CredentialBinder, 'check', intermittent)

    async def post(_client, url, *, headers, json):
        posts.append((url, headers['Authorization']))
        return httpx.Response(200, json={'choices': [{'message': {'content': '{"ok":true}'}}]})

    monkeypatch.setattr(httpx.AsyncClient, 'post', post)
    result = await fast_role.call(
        prompt='fixture', system_prompt='', schema={}, work_root=tmp_path / 'work',
        role={'harness': 'deepseek_http', 'model': 'deepseek-chat',
              'fallbacks': [{'harness': 'agy', 'model': 'default'}]},
        root=cfg, route=route)
    assert result == {'ok': True}
    assert failures == ['mirror offline', 'credential timeout']
    assert posts == [(route['fast_provider_access']['deepseek-official']['base_url'], 'Bearer fixture-managed')]
