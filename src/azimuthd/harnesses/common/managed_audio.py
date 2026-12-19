"""Select the existing recognizers for a managed Harness turn."""
import asyncio
from dataclasses import replace
from types import SimpleNamespace

from azimuthd.core.edge.ports import paths
from azimuthd.harnesses.voice.config import resolve_voice
from azimuthd.harnesses.voice.deepseek import DeepSeekVoiceTranscriber
from azimuthd.harnesses.voice.transcription import DEFAULT_AGY_EXECUTABLE, AgyVoiceTranscriber, CodexVoiceTranscriber, FallbackVoiceTranscriber, LocalWhisperTranscriber
from azimuthd.harnesses.codex.app_server import AsyncJsonlAppServer
from azimuthd.harnesses.common.credential_binder import CredentialBinder, active_key, attempt_configs, open_session, scoped
from azimuthd.harnesses.voice.transcription import VoiceUnavailable
from azimuthd.core.edge.ports.contracts import CortexError


def audio_key_environment(cfg, target):
    """Only DSH env references bound to this exact audio route cross to the worker."""
    try:
        candidates = attempt_configs(cfg, 'dsh', 'audio')
        if not candidates[0].get('account'):
            from os import environ
            if not scoped(cfg) and environ.get('DEEPSEEK_API_KEY'):
                return {'DEEPSEEK_API_KEY': environ['DEEPSEEK_API_KEY']}
            return {}
    except (ValueError, OSError):
        return {}
    result = {}
    for candidate in candidates:
        binder = CredentialBinder(candidate, 'dsh')
        try:
            binding = binder.check(legacy=False, target=target)
            if binding.method == 'env':
                row = binder.accounts.read().get(binding.account)
                if row and row['harness'] == 'dsh' and row['method'] == 'env':
                    result[row['source']] = binder.env[row['source']]
        except (ValueError, OSError, KeyError):
            continue
    return result


class ManagedRecognizer:
    """Open the selected audio credential in the host, outside model-tool environment."""
    def __init__(self, session, backend, legacy):
        self.session, self.backend, self.legacy = session, backend, legacy
        self.bound = None
        self.display_source = legacy.display_source
        self.timeout = legacy.timeout

    async def transcribe(self, path):
        kind = 'dsh' if self.backend == 'deepseek' else self.backend
        cfg = self.session.config
        if kind == 'agy' and scoped(cfg):
            raise VoiceUnavailable('voice_login_unavailable')
        if kind != self.session.harness:
            # This recognizer is independent of the main route's model provider.
            cfg = {key: value for key, value in cfg.items() if key != 'provider'}
        candidates = attempt_configs(cfg, kind, 'audio')
        if not candidates[0].get('account'):
            if scoped(cfg):
                raise VoiceUnavailable('voice_login_unavailable')
            return await self.legacy.transcribe(path)

        async def closed():
            return None

        async def recognize(active):
            effective = active.config
            if kind == 'codex' and effective.get('codex_home'):
                recognizer = CodexVoiceTranscriber(self.legacy.executable, timeout=self.timeout,
                                                  credential_home=effective['codex_home'])
            elif kind == 'agy' and effective.get('agy_home') and not scoped(effective):
                # The standalone AGY transcriber lacks the main ACP route's
                # path-scoped read callback. Never apply it to scoped tools.
                accounts = CredentialBinder(effective, kind).accounts
                ident = effective['_credential_account']
                recognizer = AgyVoiceTranscriber(
                    self.legacy.executable, timeout=self.timeout, model=self.legacy.model,
                    credential_home=effective['agy_home'],
                    refresh_recovery=accounts.refresh_recovery(ident, accounts.generation(ident)))
            elif kind == 'dsh' and effective.get('provider') in (None, 'deepseek-official'):
                binder = CredentialBinder(effective, kind)
                recognizer = DeepSeekVoiceTranscriber(timeout=self.timeout,
                    key_source=lambda: active_key(effective, kind, binder.env))
            else:
                raise VoiceUnavailable('voice_login_unavailable')
            result = await recognizer.transcribe(path)
            self.last_model = getattr(recognizer, 'last_model', None)
            return result

        deadline = asyncio.get_running_loop().time() + self.timeout
        for candidate in candidates:
            submitted = False
            try:
                if self.bound and self.bound.harness == kind and (
                        self.bound.config.get('_credential_account') == candidate['account']):
                    # Main has not yet submitted audio/text. Reuse its held
                    # credential rather than waiting on our own writer lock.
                    submitted = True
                    return await recognize(self.bound)
                async with open_session(replace(self.session, harness=kind, config=candidate), deadline=deadline,
                                        stop_writer=closed, purpose='audio') as active:
                    submitted = True
                    return await recognize(active)
            except VoiceUnavailable as exc:
                if submitted or str(exc) != 'voice_login_unavailable':
                    raise
            except CortexError as exc:
                if exc.uncertain:
                    raise
                if submitted:
                    raise CortexError('voice_attempt_uncertain', 'Managed voice attempt did not settle.',
                                      category='harness', uncertain=True) from exc
                if exc.code not in {'account_busy', 'local_credentials_missing'}:
                    raise
            except (OSError, ValueError):
                if submitted:
                    raise CortexError('voice_attempt_uncertain', 'Managed voice attempt did not settle.',
                                      category='harness', uncertain=True) from None
        raise VoiceUnavailable('voice_login_unavailable')


def select(session, backend, *, availability=None, agy_transcriber=None, codex_transcriber=None,
           local_transcriber=None, deepseek_transcriber=None, retry_transient=1,
           subscription_only=False):
    plan = SimpleNamespace()
    cfg = session.config
    voice = resolve_voice(cfg)
    if subscription_only:
        from azimuthd.harnesses.voice.subscription import select_subscription
        return select_subscription(session, voice, retry_transient=retry_transient)
    plan.voice_provider = voice.provider
    plan.agy = agy_transcriber or AgyVoiceTranscriber(
        executable=cfg.get('agy_executable', DEFAULT_AGY_EXECUTABLE),
        model=voice.agy_model,
        timeout=voice.timeout,
    )
    plan.codex = codex_transcriber or CodexVoiceTranscriber(
        cfg.get('codex_executable', paths.resolve_codex_executable()),
        timeout=voice.timeout,
        client_factory=AsyncJsonlAppServer,
    )
    plan.local = local_transcriber or LocalWhisperTranscriber(
        model_path=voice.model_path,
        threads=voice.threads,
        max_audio_seconds=voice.local_max_audio_seconds,
        timeout=voice.timeout,
    )
    plan.deepseek = deepseek_transcriber or DeepSeekVoiceTranscriber(
        key_file=paths.resolve_deepseek_api_key_file(cfg),
        timeout=voice.timeout,
    )
    if cfg.get('account') or cfg.get('account_pool') or cfg.get('account_policy') or scoped(cfg):
        for name, override in (('agy', agy_transcriber), ('codex', codex_transcriber), ('deepseek', deepseek_transcriber)):
            if override is None:
                setattr(plan, name, ManagedRecognizer(session, name, getattr(plan, name)))

        def bind_route(bound):
            for name in ('agy', 'codex', 'deepseek'):
                recognizer = getattr(plan, name)
                if isinstance(recognizer, ManagedRecognizer):
                    recognizer.bound = bound
        plan.bind_route = bind_route
    primary, fallback = (plan.agy, plan.codex) if backend == 'agy' else (plan.codex, plan.agy)
    if backend == 'dsh':
        primary, fallback = plan.deepseek, plan.codex
    local, extra = plan.local, (plan.agy,) if backend == 'dsh' else ()
    explicit = {'deepseek': plan.deepseek, 'codex': plan.codex, 'agy': plan.agy,
                'local-whisper': plan.local}
    if voice.provider in explicit:
        primary, fallback, local, extra = explicit[voice.provider], None, None, ()
    plan.native = primary
    plan._default_primary = primary
    plan.recognizer = FallbackVoiceTranscriber(
        primary,
        fallback,
        retry_transient=retry_transient,
        local=local,
        extra_fallbacks=extra,
    )
    return plan
