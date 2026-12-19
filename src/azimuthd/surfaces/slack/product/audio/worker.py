"""Decode one recording, then transcribe natively via AGY or Codex Realtime with AGY failover."""
import asyncio
import json
from pathlib import Path
import signal
import sys
import time
import wave

# This file is launched directly from the selected complete release.
if __package__ in (None, ''):
    sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
from azimuthd.core.edge.ports import paths
from azimuthd.core.edge.ports.harness_registry import voice_runtime
from azimuthd.surfaces.slack.product.audio.diagnostics import AudioError, REASONS, RECOGNITION_RETRYABLE, evidence, failure_result, safe_details
from azimuthd.surfaces.slack.product.audio.realtime import observe_realtime
from azimuthd.surfaces.slack.product.audio.duration import duration_exceeded, exclusive_duration_limit

NON_FAILOVER_REASONS = frozenset({
    'voice_no_speech',
    'audio_too_long',
    'transcript_too_long',
    'invalid_audio',
    'decode_timeout',
    'transcription_cancelled',
})


async def transcribe(path, executable, seconds, max_chars, timeout=120, *, transcriber=None,
                     attempts=2, retry_delay=1, backend='codex', agy_executable=None,
                     agy_model=None, fallback_transcriber=None, local_transcriber=None, voice_config=None):
    components = voice_runtime()
    voice = components.config.resolve_voice(voice_config)
    if voice_config and ('voice_timeout' in voice_config or 'timeout' in voice_config.get('voice', {})):
        timeout = voice.timeout
    agy_model = voice.agy_model or agy_model
    decoded = path.with_name('decoded.wav')
    started, history, checks, stage = time.monotonic(), [], {}, 'decode'

    def bound(backend, recognizer):
        route = (voice_config or {}).get('_account_route')
        if not route:
            return recognizer
        from azimuthd.core.edge.ports.contracts import Session, Target
        from azimuthd.core.edge.ports.harness_registry import runtime_credentials
        session = Session('slack-audio', Target('slack', route['target']), str(Path(path).parent),
                          backend, config=route['config'])
        return runtime_credentials().managed_recognizer(session, backend, recognizer)
    def failed(reason):
        return failure_result(reason, stage, history, checks, elapsed=time.monotonic() - started)

    async def local_fallback(previous_reason):
        transcription = components.transcription
        LocalWhisperTranscriber, VoiceUnavailable = transcription.LocalWhisperTranscriber, transcription.VoiceUnavailable

        attempt = sum(1 for item in history if item.get('stage') == 'recognition') + 1
        attempt_started = time.monotonic()
        recognizer = local_transcriber or LocalWhisperTranscriber(voice.model_path, timeout=timeout, threads=voice.threads,
            max_audio_seconds=voice.local_max_audio_seconds)
        try:
            text = (await recognizer.transcribe(decoded)).strip()
        except VoiceUnavailable as exc:
            reason = str(exc) if str(exc) in REASONS else 'transcription_failed'
            history.append(evidence(stage, attempt, AudioError(reason, details=safe_details(exc)),
                                    time.monotonic() - attempt_started))
            return None
        if not text or len(text) > max_chars:
            reason = 'voice_no_speech' if not text else 'transcript_too_long'
            history.append(evidence(stage, attempt, AudioError(reason), time.monotonic() - attempt_started))
            return None
        history.append(evidence(stage, attempt, elapsed=time.monotonic() - attempt_started))
        checks['fallback_backend'] = 'local-whisper'
        checks['primary_error'] = previous_reason
        return {
            'status': 'ok',
            'text': text,
            'source': 'local-whisper',
            'model': str(getattr(recognizer, 'last_model', '') or 'small'),
            'diagnostic': {'attempt_history': history, 'checks': checks},
        }
    try:
        ffmpeg = components.config.ffmpeg_executable()
        if not ffmpeg:
            return failed('voice_dependencies_missing')
        decoder = await asyncio.create_subprocess_exec(
            ffmpeg, '-nostdin', '-v', 'error', '-protocol_whitelist', 'file,pipe',
            # Stop beyond the accepted duration range. A truncated over-budget
            # input must still fail validation rather than look like a full clip.
            '-i', str(path), '-t', str(exclusive_duration_limit(seconds) + 1), '-vn', '-ac', '1', '-ar', '16000',
            '-c:a', 'pcm_s16le', '-y', str(decoded),
            stdout=asyncio.subprocess.DEVNULL, stderr=asyncio.subprocess.DEVNULL)
        try:
            try:
                code = await asyncio.wait_for(decoder.wait(), 30)
            except TimeoutError:
                history.append(evidence(stage, 1, AudioError('decode_timeout')))
                return failed('decode_timeout')
        finally:
            if decoder.returncode is None:
                decoder.kill()
                await decoder.wait()
        if code:
            history.append(evidence(stage, 1, AudioError('invalid_audio')))
            return failed('invalid_audio')
        with wave.open(str(decoded)) as wav:
            duration = wav.getnframes() / wav.getframerate()
            if duration_exceeded(duration, seconds):
                history.append(evidence(stage, 1, AudioError('audio_too_long')))
                return failed('audio_too_long')
        checks.update(decode_completed=True, decoded_duration_seconds=round(duration, 3))
        history.append(evidence(stage, 1, elapsed=time.monotonic() - started))
        stage = 'recognition'
        CodexVoiceTranscriber = components.transcription.CodexVoiceTranscriber
        VoiceUnavailable = components.transcription.VoiceUnavailable
        AgyVoiceTranscriber = components.isolated_agy.AgyVoiceTranscriber
        DEFAULT_AGY_EXECUTABLE = components.isolated_agy.DEFAULT_AGY_EXECUTABLE
        DEFAULT_AGY_VOICE_MODEL = components.isolated_agy.DEFAULT_AGY_VOICE_MODEL

        if voice.provider == 'disabled':
            return failed('transcriber_unavailable')
        if voice.provider == 'local-whisper':
            result = await local_fallback('explicit')
            return result or failed(history[-1].get('error', 'transcription_failed'))
        if voice.provider == 'deepseek':
            recognizer = transcriber or components.deepseek.DeepSeekVoiceTranscriber(
                key_file=paths.resolve_deepseek_api_key_file(voice_config), timeout=timeout)
            if transcriber is None:
                recognizer = bound('deepseek', recognizer)
            attempt_started = time.monotonic()
            try:
                text = (await recognizer.transcribe(decoded)).strip()
            except VoiceUnavailable as exc:
                reason = str(exc) if str(exc) in REASONS else 'transcription_failed'
                history.append(evidence(stage, 1, AudioError(reason), time.monotonic() - attempt_started))
                return failed(reason)
            if not text or len(text) > max_chars:
                return failed('voice_no_speech' if not text else 'transcript_too_long')
            history.append(evidence(stage, 1, elapsed=time.monotonic() - attempt_started))
            return {'status': 'ok', 'text': text, 'source': 'deepseek', 'model': 'deepseek-asr',
                    'diagnostic': {'attempt_history': history, 'checks': checks}}
        if voice.provider != 'auto':
            backend = voice.provider

        if backend == 'agy':
            # Voice entering an AGY session transcribes directly via native AGY.
            for attempt in range(1, attempts + 1):
                attempt_started = time.monotonic()
                recognizer = transcriber or AgyVoiceTranscriber(
                    agy_executable or DEFAULT_AGY_EXECUTABLE,
                    model=agy_model,
                    timeout=timeout,
                )
                if transcriber is None:
                    recognizer = bound('agy', recognizer)
                try:
                    text = (await recognizer.transcribe(decoded)).strip()
                except VoiceUnavailable as exc:
                    reason = str(exc) if str(exc) in REASONS else 'transcription_failed'
                    error = AudioError(reason, details=safe_details(exc))
                    history.append(evidence(stage, attempt, error, time.monotonic() - attempt_started))
                    if reason not in RECOGNITION_RETRYABLE or attempt >= attempts:
                        if voice.provider == 'auto' and reason not in NON_FAILOVER_REASONS:
                            recovered = await local_fallback(reason)
                            if recovered is not None:
                                return recovered
                        return failed(reason)
                    delay = retry_delay * 2 ** (attempt - 1)
                    history[-1]['retry_wait_seconds'] = delay
                    await asyncio.sleep(delay)
                else:
                    if not text or len(text) > max_chars:
                        reason = 'voice_no_speech' if not text else 'transcript_too_long'
                        history.append(evidence(stage, attempt, AudioError(reason), time.monotonic() - attempt_started))
                        return failed(reason)
                    history.append(evidence(stage, attempt, elapsed=time.monotonic() - attempt_started))
                    used_model = getattr(recognizer, 'last_model', '') or agy_model or DEFAULT_AGY_VOICE_MODEL
                    return {
                        'status': 'ok',
                        'text': text,
                        'source': 'agy-gemini',
                        'model': used_model,
                        'diagnostic': {'attempt_history': history, 'checks': checks},
                    }

        codex_failed_reason = None
        text = ''
        for attempt in range(1, attempts + 1):
            attempt_started = time.monotonic()
            recognizer = transcriber or CodexVoiceTranscriber(executable, timeout=timeout)
            if transcriber is None:
                recognizer = bound('codex', recognizer)
            realtime = {}
            try:
                with observe_realtime() as realtime:
                    text = (await recognizer.transcribe(decoded)).strip()
            except VoiceUnavailable as exc:
                # Only the shared recognizer's fixed codes are retained.
                reason = str(exc) if str(exc) in REASONS else 'transcription_failed'
                error = AudioError(reason, details={**safe_details(exc), **realtime})
                history.append(evidence(stage, attempt, error, time.monotonic() - attempt_started))
                if reason not in RECOGNITION_RETRYABLE or attempt >= attempts:
                    codex_failed_reason = reason
                    break
                delay = retry_delay * 2 ** (attempt - 1)
                history[-1]['retry_wait_seconds'] = delay
                await asyncio.sleep(delay)
            else:
                if not text or len(text) > max_chars:
                    reason = 'voice_no_speech' if not text else 'transcript_too_long'
                    history.append(evidence(stage, attempt, AudioError(reason), time.monotonic() - attempt_started))
                    return failed(reason)
                history.append(evidence(stage, attempt, elapsed=time.monotonic() - attempt_started, **realtime))
                return {
                    'status': 'ok',
                    'text': text,
                    'source': 'codex-realtime',
                    'diagnostic': {'attempt_history': history, 'checks': checks},
                }

        if (voice.provider == 'auto' and codex_failed_reason is not None
                and codex_failed_reason not in NON_FAILOVER_REASONS
                and (fallback_transcriber is not None or agy_executable)):
            fallback_attempt = sum(1 for item in history if item.get('stage') == 'recognition') + 1
            fallback_started = time.monotonic()
            agy_recognizer = fallback_transcriber or AgyVoiceTranscriber(
                agy_executable,
                model=agy_model,
                timeout=timeout,
            )
            if fallback_transcriber is None:
                agy_recognizer = bound('agy', agy_recognizer)
            try:
                text = (await agy_recognizer.transcribe(decoded)).strip()
            except VoiceUnavailable as exc:
                agy_reason = str(exc) if str(exc) in REASONS else 'transcription_failed'
                if agy_reason == 'voice_no_speech':
                    history.append(evidence(stage, fallback_attempt, AudioError(agy_reason), time.monotonic() - fallback_started))
                    return failed(agy_reason)
                error = AudioError(agy_reason, details=safe_details(exc))
                history.append(evidence(stage, fallback_attempt, error, time.monotonic() - fallback_started))
                if agy_reason not in NON_FAILOVER_REASONS:
                    recovered = await local_fallback(agy_reason)
                    if recovered is not None:
                        return recovered
                if agy_reason == 'voice_login_unavailable' and fallback_transcriber is None:
                    return failed(codex_failed_reason)
                return failed(agy_reason)
            if not text or len(text) > max_chars:
                reason = 'voice_no_speech' if not text else 'transcript_too_long'
                history.append(evidence(stage, fallback_attempt, AudioError(reason), time.monotonic() - fallback_started))
                return failed(reason)
            history.append(evidence(stage, fallback_attempt, elapsed=time.monotonic() - fallback_started))
            used_model = getattr(agy_recognizer, 'last_model', '') or agy_model or DEFAULT_AGY_VOICE_MODEL
            checks['fallback_backend'] = 'agy-gemini'
            checks['primary_error'] = codex_failed_reason
            return {
                'status': 'ok',
                'text': text,
                'source': 'agy-gemini',
                'model': used_model,
                'diagnostic': {'attempt_history': history, 'checks': checks},
            }

        if voice.provider == 'auto' and codex_failed_reason not in NON_FAILOVER_REASONS:
            recovered = await local_fallback(codex_failed_reason or 'transcription_failed')
            if recovered is not None:
                return recovered
        return failed(codex_failed_reason or 'transcription_failed')
    except asyncio.CancelledError:
        # Shared transcriber closes WebRTC, the native process group and its
        # temporary home before cancellation propagates back here.
        history.append(evidence(stage, 1, AudioError('transcription_cancelled')))
        return failed('transcription_cancelled')
    except Exception as exc:
        history.append(evidence(stage, 1, AudioError('transcription_failed', details=safe_details(exc))))
        return failed('transcription_failed')
    finally:
        decoded.unlink(missing_ok=True)


async def main():
    source, output, executable, seconds, max_chars, timeout, *extra = sys.argv[1:]
    task = asyncio.current_task()
    loop = asyncio.get_running_loop()
    loop.add_signal_handler(signal.SIGTERM, task.cancel)
    attempts = int(extra[0]) if len(extra) > 0 else 2
    delay = int(extra[1]) if len(extra) > 1 else 1
    backend = extra[2] if len(extra) > 2 and extra[2] else 'codex'
    agy_executable = extra[3] if len(extra) > 3 and extra[3] else None
    result = await transcribe(
        Path(source),
        executable,
        int(seconds),
        int(max_chars),
        int(timeout),
        attempts=attempts,
        retry_delay=delay,
        backend=backend,
        agy_executable=agy_executable,
        voice_config=json.loads(Path(extra[4]).read_text()) if len(extra) > 4 else None,
    )
    Path(output).write_text(json.dumps(result, ensure_ascii=False))


if __name__ == '__main__':
    asyncio.run(main())
