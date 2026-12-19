"""Subscription-quota ASR, using the original source route and audio grant."""

import asyncio
from dataclasses import replace
from pathlib import Path
from types import SimpleNamespace

from azimuthd.core.edge.ports import paths
from azimuthd.core.edge.ports.contracts import CortexError
from azimuthd.core.policy.routes.route_view import account_policy
from azimuthd.harnesses.agy.agy_accounts import load_accounts
from azimuthd.harnesses.common.credential_binder import (
    CredentialBinder, attempt_configs, open_session, scoped,
)
from azimuthd.harnesses.voice.transcription import (
    AgyVoiceTranscriber, FallbackVoiceTranscriber, VoiceUnavailable, VOICE_PROVIDER_CAPACITY,
)


def select_subscription(session, voice, *, retry_transient):
    # AGY has a per-invocation switch disabling paid overage. An OAuth login
    # alone does not prove that another adapter can stop on plan exhaustion.
    # Do not replace explicit local, disabled, or other ASR provider choices.
    primary = SubscriptionRecognizer(session, voice)
    return SimpleNamespace(
        voice_provider=voice.provider, agy=primary if voice.provider in ('auto', 'agy') else None,
        codex=None, deepseek=None, local=None, native=primary, _default_primary=primary,
        recognizer=FallbackVoiceTranscriber(primary, None, retry_transient=retry_transient),
    )


class SubscriptionRecognizer:
    backend = 'agy'
    display_source = AgyVoiceTranscriber.display_source

    def __init__(self, session, voice):
        self.session = session
        self.voice = voice
        self.last_model = ''

    async def transcribe(self, path):
        self.last_model = ''
        if self.voice.provider not in ('auto', 'agy'):
            raise VoiceUnavailable('voice_transcription_unavailable')
        cfg = self.session.config
        nested = (cfg.get('harnesses') or {}).get('agy') or {}
        # Standalone AGY has no scoped path callback. Keep the same boundary
        # as managed foreground audio; do not retry through a private HOME.
        if scoped(cfg) or scoped(nested):
            raise VoiceUnavailable('voice_login_unavailable')
        try:
            audio_policy = account_policy(cfg.get('account_policy', {}), purpose='audio')
            explicit_audio = 'account' in audio_policy or 'account_pool' in audio_policy
            # Even with a native AGY main route, a nested API provider must not
            # become an implicit fallback; an explicit audio grant is separate.
            provider = cfg.get('provider') if self.session.harness == 'agy' else None
            if (provider or nested.get('provider')) not in (None, 'agy', 'google') and not explicit_audio:
                raise VoiceUnavailable('voice_login_unavailable')
            audio_cfg = {**cfg, 'provider': 'agy'}
            candidates = attempt_configs(audio_cfg, 'agy', purpose='audio')
        except (OSError, ValueError):
            raise VoiceUnavailable('voice_login_unavailable') from None
        if not candidates[0].get('account'):
            if explicit_audio or cfg.get('account') or cfg.get('account_pool') or nested.get('account') or nested.get('account_pool'):
                raise VoiceUnavailable('voice_login_unavailable')
            # Only use the existing, unscoped legacy AGY login. Respect an
            # explicit AGY HOME and don't let another adapter's HOME select it.
            legacy_cfg = {**(cfg if self.session.harness == 'agy' else {
                key: cfg[key] for key in ('agy_home', 'agy_cli_dir', 'agy_executable', '_agy_executable') if key in cfg}), **nested}
            try:
                preferred = ((cfg.get('agy_account_id') if cfg.get('internal_reuse_gate') else None)
                             or cfg.get('preferred_agy_account'))
                if preferred not in (None, 'primary'):
                    account = next((row for row in load_accounts(cfg) if row['id'] == preferred), None)
                    if account is None:
                        raise VoiceUnavailable('voice_login_unavailable')
                    oauth_dir = Path(account['home']) / '.gemini/antigravity-cli'
                else:
                    oauth_dir = paths.resolve_agy_cli_dir(legacy_cfg)
                return await self._recognize(path, legacy_cfg, oauth_dir=oauth_dir)
            except OSError:
                raise VoiceUnavailable('voice_transcription_unavailable') from None

        async def closed():
            # AgyVoiceTranscriber has already joined its subprocess.
            return None

        deadline = asyncio.get_running_loop().time() + self.voice.timeout
        busy = False
        for candidate in candidates:
            submitted = False
            try:
                binder = CredentialBinder(candidate, 'agy')
                if binder.check(legacy=False, target=self.session.target).method != 'native':
                    continue
                attempt = replace(self.session, harness='agy', config=candidate)
                async with open_session(attempt, deadline=deadline, stop_writer=closed, purpose='audio') as active:
                    effective = active.config
                    # Recheck the projected kind under the real lease, not
                    # just the preflight method of a potentially rotated slot.
                    if not effective.get('_credential_source_revision') or not effective.get('agy_home'):
                        continue
                    accounts = binder.accounts
                    ident = effective['_credential_account']
                    submitted = True
                    return await self._recognize(
                        path, {**effective, **nested}, credential_home=effective['agy_home'],
                        refresh_recovery=accounts.refresh_recovery(ident, accounts.generation(ident)),
                    )
            except VoiceUnavailable:
                raise
            except CortexError as exc:
                if exc.code == 'voice_credential_settlement_uncertain':
                    raise VoiceUnavailable(exc.code) from None
                if exc.uncertain or submitted:
                    raise VoiceUnavailable('voice_attempt_uncertain') from None
                if exc.code == 'account_busy':
                    busy = True
                elif exc.code not in ('local_credentials_missing', 'account_scope_conflict'):
                    raise VoiceUnavailable('voice_login_unavailable') from None
            except (OSError, ValueError):
                if submitted:
                    raise VoiceUnavailable('voice_attempt_uncertain') from None
        raise VoiceUnavailable(VOICE_PROVIDER_CAPACITY if busy else 'voice_login_unavailable')

    async def _recognize(self, path, cfg, **kwargs):
        recognizer = AgyVoiceTranscriber(
            executable=paths.resolve_agy_executable(cfg), model=self.voice.agy_model,
            timeout=self.voice.timeout, subscription_only=True, **kwargs,
        )
        result = await recognizer.transcribe(path)
        self.last_model = recognizer.last_model
        return result
