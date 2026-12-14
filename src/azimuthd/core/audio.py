"""Core turn ASR adapter over the single shared recognizer implementation."""
import asyncio
import json
from pathlib import Path
import time

from .harness_registry import voice_runtime


def __getattr__(name):
    if name == '__all__':
        return ['TurnTranscriber', *(name for name in dir(voice_runtime().transcription)
                                     if not name.startswith('_'))]
    if name.startswith('__'):
        raise AttributeError(name)
    return getattr(voice_runtime().transcription, name)


class TurnTranscriber:
    def __init__(self, session, backend, *, availability=None, agy_transcriber=None, codex_transcriber=None,
                 local_transcriber=None, deepseek_transcriber=None, retry_transient=1):
        self.session = session
        self.backend = backend
        self.last_backend = backend
        from .harness_registry import managed_audio
        plan = managed_audio(session, backend, availability=availability,
                             agy_transcriber=agy_transcriber, codex_transcriber=codex_transcriber,
                             local_transcriber=local_transcriber, deepseek_transcriber=deepseek_transcriber,
                             retry_transient=retry_transient)
        self.__dict__.update(vars(plan))

    async def transcribe(self, path):
        voice = voice_runtime().transcription
        if self.voice_provider == 'disabled':
            raise voice.VoiceUnavailable('voice_transcription_unavailable')
        if self.native is not self._default_primary:
            self.recognizer.primary = self.native
            self.recognizer.fallback = None
            self.recognizer.extra_fallbacks = ()
        started = time.perf_counter()
        self.last_metrics = {'started': time.time(), 'requested_backend': self.backend,
            'audio_seconds': voice.recording_duration(path),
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


    def record_native(self, session, item_id, entries):
        database = session.config.get('core_db')
        if not database:
            return
        from .task_queries import record_input_material
        def update(parts, context):
            existing = {entry['part_index']: entry for entry in context.get('native_audio', ())}
            changed = False
            for entry in entries:
                index = entry['part_index']
                if (index >= len(parts) or parts[index].get('kind') != 'audio'
                        or parts[index].get('path') != entry['path'] or index in existing):
                    continue
                existing[index] = entry
                changed = True
            if changed:
                context['native_audio'] = list(existing.values())
            return changed, None
        record_input_material(database, item_id, update)
