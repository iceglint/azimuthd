"""Select the existing recognizers for a managed Harness turn."""
from types import SimpleNamespace

from azimuthd.core import paths
from .voice.config import resolve_voice
from .voice.deepseek import DeepSeekVoiceTranscriber
from .voice.transcription import (
    DEFAULT_AGY_EXECUTABLE, AgyVoiceTranscriber, CodexVoiceTranscriber,
    FallbackVoiceTranscriber, LocalWhisperTranscriber,
)
from .app_server import AsyncJsonlAppServer
from .availability import ProviderAvailability, state_path_for


def select(session, backend, *, availability=None, agy_transcriber=None, codex_transcriber=None,
           local_transcriber=None, deepseek_transcriber=None, retry_transient=1):
    plan = SimpleNamespace()
    cfg = session.config
    voice = resolve_voice(cfg)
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
    if availability is None and (cfg.get('core_db') or cfg.get('provider_failover_state')):
        availability = ProviderAvailability(state_path_for(cfg))
    plan.availability = availability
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
        # DeepSeek ASR has its own backend name, not the DSH text-model
        # domain. Alternate Codex/AGY recognizers still respect cooldown.
        availability=plan.availability,
        local=local,
        extra_fallbacks=extra,
    )
    return plan
