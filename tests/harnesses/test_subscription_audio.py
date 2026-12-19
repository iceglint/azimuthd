import json
from pathlib import Path
import sys

import pytest

from azimuthd.core.authority.grant import TurnGrant
from azimuthd.core.edge.ports.contracts import Session, Target
from azimuthd.harnesses.common.auth_accounts import Accounts
from azimuthd.harnesses.common.managed_audio import select
from azimuthd.harnesses.voice.transcription import VoiceUnavailable


@pytest.fixture
def audio_route(tmp_path, monkeypatch):
    # Actual ASR stages a file and invokes a subprocess. Replace only the
    # vendor CLI with a sentinel that checks recipient/auth/billing inputs.
    audio = tmp_path / 'recording.wav'
    audio.write_bytes(b'synthetic audio')
    oauth = tmp_path / 'agy-login'
    oauth.mkdir()
    (oauth / 'antigravity-oauth-token').write_text(
        json.dumps({'auth_method': 'consumer', 'token': {'access_token': 'fixture-legacy', 'refresh_token': 'never-stage'}}))
    (oauth / 'antigravity-oauth-token').chmod(0o600)
    cli = tmp_path / 'agy-fixture'
    cli.write_text(f'#!{sys.executable}\n' + '''
import json, os, pathlib, sys
home = pathlib.Path(os.environ['HOME'])
directory = home / '.gemini' / 'antigravity-cli'
settings = json.loads(sys.argv[sys.argv.index('--settings') + 1])
assert settings['useG1Credits'] is False
assert settings == json.loads((directory / 'settings.json').read_text())
assert not ({'GEMINI_API_KEY', 'GOOGLE_GEMINI_BASE_URL', 'GOOGLE_APPLICATION_CREDENTIALS'}
            & os.environ.keys())
assert pathlib.Path('recording.wav').read_bytes() == b'synthetic audio'
auth = json.loads((directory / 'antigravity-oauth-token').read_text())
assert auth['auth_method'] == 'consumer'
assert 'refresh_token' not in auth['token'] or auth['token']['refresh_token'] != 'never-stage'
assert not (directory / 'antigravity-oauth-token').is_symlink()
if auth['token']['access_token'] == 'fixture-lost-settlement':
    (directory / 'antigravity-oauth-token').write_text('invalid refreshed login')
if auth['token']['access_token'] == 'fixture-capacity':
    print(json.dumps({'error': {'message': 'Resource exhausted: quota exceeded'}}))
    sys.exit(1)
print(json.dumps({'structured_output': {'status': 'ok', 'text': auth['token']['access_token']}}))
''')
    cli.chmod(0o700)
    for key in ('GEMINI_API_KEY', 'GOOGLE_GEMINI_BASE_URL', 'GOOGLE_APPLICATION_CREDENTIALS'):
        monkeypatch.setenv(key, 'must-not-cross')
    state = tmp_path / 'state'
    state.mkdir(mode=0o700)
    return audio, {
        'agy_executable': str(cli), 'agy_cli_dir': str(oauth), 'state_dir': str(state),
        'voice': {'model': 'gemini-fixture'},
    }


def session(audio, cfg, harness):
    return Session('voice-fixture', Target('cli', 'synthetic'), str(audio.parent / 'workspace'),
                   harness, config=cfg)


@pytest.mark.asyncio
@pytest.mark.parametrize('harness', ['agy', 'codex', 'dsh'])
async def test_auto_uses_existing_subscription_only(audio_route, harness):
    audio, cfg = audio_route
    speech = select(session(audio, cfg, harness), harness, subscription_only=True)
    assert await speech.recognizer.transcribe(audio) == 'fixture-legacy'
    assert speech.recognizer.last_backend == 'agy'
    assert speech.recognizer.last_model == 'gemini-fixture'
    assert speech.codex is speech.deepseek is speech.local is None


@pytest.mark.asyncio
@pytest.mark.parametrize('changes,code', [
    ({'voice': {'provider': 'disabled'}}, 'voice_transcription_unavailable'),
    ({'voice': {'provider': 'local-whisper'}}, 'voice_transcription_unavailable'),
    ({'voice': {'provider': 'deepseek'}}, 'voice_transcription_unavailable'),
    ({'voice': {'provider': 'codex'}}, 'voice_transcription_unavailable'),
    ({'provider': 'gemini-api'}, 'voice_login_unavailable'),
    ({'turn_grant': TurnGrant('public').to_dict()}, 'voice_login_unavailable'),
    ({'turn_grant': TurnGrant('semi_public').to_dict()}, 'voice_login_unavailable'),
    ({'turn_grant': TurnGrant('private').to_dict()}, 'voice_login_unavailable'),
    ({'harnesses': {'agy': {'access': 'public'}}}, 'voice_login_unavailable'),
    ({'account': 'missing'}, 'voice_login_unavailable'),
    ({'preferred_agy_account': 'missing-subscription-fixture'}, 'voice_login_unavailable'),
    ({'account_policy': {'purpose_overrides': {'audio': {'account': None}}}}, 'voice_login_unavailable'),
])
async def test_explicit_provider_and_scope_never_fall_back_to_ambient(audio_route, changes, code):
    audio, cfg = audio_route
    plan = select(session(audio, {**cfg, **changes}, 'agy'), 'agy', subscription_only=True)
    with pytest.raises(VoiceUnavailable, match='^' + code + '$'):
        await plan.recognizer.transcribe(audio)


@pytest.mark.asyncio
async def test_legacy_source_preference_pins_the_named_subscription(audio_route):
    audio, cfg = audio_route
    preferred_home = audio.parent / 'preferred'
    oauth = preferred_home / '.gemini/antigravity-cli/antigravity-oauth-token'
    oauth.parent.mkdir(parents=True)
    oauth.write_text(json.dumps({'auth_method': 'consumer', 'token': {'access_token': 'fixture-preferred'}}))
    oauth.chmod(0o600)
    registry = audio.parent / 'legacy-accounts.json'
    registry.write_text(json.dumps({'accounts': {'preferred': {'home': str(preferred_home)}}}))
    cfg.update(preferred_agy_account='preferred', agy_accounts_file=str(registry))
    plan = select(session(audio, cfg, 'agy'), 'agy', subscription_only=True)
    assert await plan.recognizer.transcribe(audio) == 'fixture-preferred'


@pytest.mark.asyncio
async def test_audio_purpose_lease_and_api_key_pool_member_skipped(audio_route):
    audio, cfg = audio_route
    accounts = Accounts(cfg)
    accounts.store('paid', 'dsh', env='GEMINI_API_KEY')
    accounts.store('plan', 'agy', native=json.dumps(
        {'auth_method': 'consumer', 'token': {'access_token': 'fixture-managed'}}).encode())
    cfg.update(account='paid', provider='gemini-api',
               account_policy={'purpose_overrides': {'audio': {'account_pool': ['paid', 'plan']}}})
    plan = select(session(audio, cfg, 'agy'), 'agy', subscription_only=True)
    assert await plan.recognizer.transcribe(audio) == 'fixture-managed'
    assert not accounts.pending('plan').exists()
    # Same API key without a native member must not drop back to legacy.
    cfg['account_policy']['purpose_overrides']['audio'] = {'account': 'paid'}
    plan = select(session(audio, cfg, 'agy'), 'agy', subscription_only=True)
    with pytest.raises(VoiceUnavailable, match='^voice_login_unavailable$'):
        await plan.recognizer.transcribe(audio)


@pytest.mark.asyncio
async def test_quota_exhaustion_returns_capacity_without_fallback(audio_route):
    audio, cfg = audio_route
    token = Path(cfg['agy_cli_dir']) / 'antigravity-oauth-token'
    token.write_text(json.dumps({'auth_method': 'consumer', 'token': {'access_token': 'fixture-capacity'}}))
    plan = select(session(audio, cfg, 'agy'), 'agy', subscription_only=True)
    with pytest.raises(VoiceUnavailable, match='^voice_provider_capacity$'):
        await plan.recognizer.transcribe(audio)
    assert [attempt['backend'] for attempt in plan.recognizer.last_attempts] == ['agy']
    token.write_text(json.dumps({'auth_method': 'consumer', 'token': {'access_token': 'fixture-recovered'}}))
    assert await plan.recognizer.transcribe(audio) == 'fixture-recovered'


@pytest.mark.asyncio
async def test_uncertain_managed_refresh_keeps_pending_and_does_not_replay(audio_route):
    audio, cfg = audio_route
    accounts = Accounts(cfg)
    for ident, token in (('first', 'fixture-lost-settlement'), ('other', 'fixture-other')):
        accounts.store(ident, 'agy', native=json.dumps(
            {'auth_method': 'consumer', 'token': {'access_token': token}}).encode())
    cfg['account_pool'] = ['first', 'other']
    plan = select(session(audio, cfg, 'agy'), 'agy', subscription_only=True)
    with pytest.raises(VoiceUnavailable, match='^voice_credential_settlement_uncertain$'):
        await plan.recognizer.transcribe(audio)
    assert accounts.pending('first').exists() and not accounts.pending('other').exists()
    assert len(plan.recognizer.last_attempts) == 1


def test_default_plan_preserves_regular_frontend_fallback(audio_route):
    audio, cfg = audio_route
    plan = select(session(audio, cfg, 'dsh'), 'dsh')
    assert [name for _, name in plan.recognizer._ordered_recognizers()] == [
        'deepseek', 'codex', 'agy', 'local-whisper',
    ]
