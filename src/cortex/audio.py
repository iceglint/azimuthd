"""Core turn ASR adapter over the single shared recognizer implementation."""
from cortex import paths
import asyncio
import json
import time

from .voice.transcription import *
from cortex_harness.app_server import AsyncJsonlAppServer
from cortex_harness.availability import ProviderAvailability, state_path_for
from .voice.config import resolve_voice
from .voice.deepseek import DeepSeekVoiceTranscriber


class TurnTranscriber:
    def __init__(self, session, backend, *, availability=None, agy_transcriber=None, codex_transcriber=None,
                 local_transcriber=None, deepseek_transcriber=None, retry_transient=1):
        self.session = session
        self.backend = backend
        self.last_backend = backend
        cfg = session.config
        voice = resolve_voice(cfg)
        self.voice_provider = voice.provider
        self.agy = agy_transcriber or AgyVoiceTranscriber(
            executable=cfg.get('agy_executable', DEFAULT_AGY_EXECUTABLE),
            model=voice.agy_model,
            timeout=voice.timeout,
        )
        self.codex = codex_transcriber or CodexVoiceTranscriber(
            cfg.get('codex_executable', paths.resolve_codex_executable()),
            timeout=voice.timeout,
            client_factory=AsyncJsonlAppServer,
        )
        self.local = local_transcriber or LocalWhisperTranscriber(
            model_path=voice.model_path,
            threads=voice.threads,
            max_audio_seconds=voice.local_max_audio_seconds,
            timeout=voice.timeout,
        )
        self.deepseek = deepseek_transcriber or DeepSeekVoiceTranscriber(
            key_file=paths.resolve_deepseek_api_key_file(cfg),
            timeout=voice.timeout,
        )
        if availability is None and (cfg.get('core_db') or cfg.get('provider_failover_state')):
            availability = ProviderAvailability(state_path_for(cfg))
        self.availability = availability
        primary, fallback = (self.agy, self.codex) if backend == 'agy' else (self.codex, self.agy)
        if backend == 'dsh':
            primary, fallback = self.deepseek, self.codex
        local, extra = self.local, (self.agy,) if backend == 'dsh' else ()
        explicit = {'deepseek': self.deepseek, 'codex': self.codex, 'agy': self.agy,
                    'local-whisper': self.local}
        if voice.provider in explicit:
            primary, fallback, local, extra = explicit[voice.provider], None, None, ()
        self.native = primary
        self._default_primary = primary
        self.recognizer = FallbackVoiceTranscriber(
            primary,
            fallback,
            retry_transient=retry_transient,
            # DeepSeek ASR has its own backend name, not the DSH text-model
            # domain. Alternate Codex/AGY recognizers still respect cooldown.
            availability=self.availability,
            local=local,
            extra_fallbacks=extra,
        )

    async def transcribe(self, path):
        if self.voice_provider == 'disabled':
            raise VoiceUnavailable('voice_transcription_unavailable')
        if self.native is not self._default_primary:
            self.recognizer.primary = self.native
            self.recognizer.fallback = None
            self.recognizer.extra_fallbacks = ()
        started = time.perf_counter()
        self.last_metrics = {'started': time.time(), 'requested_backend': self.backend,
            'audio_seconds': recording_duration(path),
            'audio_bytes': Path(path).stat().st_size if Path(path).is_file() else None,
            'status': 'failed'}
        try:
            text = await self.recognizer.transcribe(path)
            self.last_backend = getattr(self.recognizer, 'last_backend', self.backend)
            self.last_display_source = getattr(self.recognizer, 'last_display_source', self.last_backend)
            self.last_metrics.update(status='ok', backend=self.last_backend)
            return text
        except asyncio.CancelledError:
            self.last_metrics['status'] = 'cancelled'
            raise
        finally:
            self.last_metrics.update(elapsed_seconds=round(time.perf_counter() - started, 6),
                                     attempts=self.recognizer.last_attempts)

    def record_metrics(self, session, item_id, ordinal, path):
        """Small identity-bound metadata only; audio and transcript stay in place."""
        from contextlib import closing
        import sqlite3
        database = session.config.get('core_db')
        if not database or not getattr(self, 'last_metrics', None):
            return
        with closing(sqlite3.connect(database, timeout=15)) as db, db:
            db.execute('BEGIN IMMEDIATE')
            row = db.execute('SELECT source_context FROM inbox WHERE item_id=?', (item_id,)).fetchone()
            if row is None:
                raise ValueError('audio input is unavailable')
            context = json.loads(row[0] or '{}')
            context.setdefault('audio_transcription_metrics', []).append(
                {**self.last_metrics, 'ordinal': ordinal})
            db.execute('UPDATE inbox SET source_context=? WHERE item_id=?',
                       (json.dumps(context, ensure_ascii=False, separators=(',', ':')), item_id))
        self.last_metrics = None

    def available(self, session, item_id, ordinal, path, *, recovery=False):
        spec = session.config.get('voice_cache_reader')
        if spec:
            from .components import load
            reader = load(spec)
            text = (reader(session, item_id, ordinal, path, recovery=True)
                    if recovery else reader(session, item_id, ordinal, path))
            if text is not None:
                self.last_backend = 'cache'
            return text
        return None

    def record(self, session, item_id, ordinal, path, text):
        spec = session.config.get('voice_recorder')
        if spec:
            from .components import load
            load(spec)(session, item_id, ordinal, path, text, backend=self.last_backend or self.backend)
