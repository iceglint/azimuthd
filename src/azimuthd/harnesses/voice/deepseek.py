"""DeepSeek file ASR, with bounded in-memory conversion and complete long audio."""
from __future__ import annotations

import asyncio
import io
import math
import os
from pathlib import Path
import time
import wave


from azimuthd.harnesses.voice.transcription import VoiceUnavailable, recording_playback_budget, VOICE_TRANSCRIPT_TAIL_SECONDS

# DeepSeek ASR's documented request limit, not an input-recording limit.
ASR_SEGMENT_SECONDS = 120
ASR_SAMPLE_RATE = 16000
ASR_SAMPLE_BYTES = 2  # signed 16-bit PCM, mono
ASR_ENDPOINT = 'https://api.deepseek.com/v1/tools/asr'


def wav_chunks(path: Path):
    """Decode once; at most one 120-second PCM segment is buffered at a time."""
    try:
        import av
    except ImportError as exc:
        raise VoiceUnavailable('voice_dependencies_missing') from exc
    limit = ASR_SEGMENT_SECONDS * ASR_SAMPLE_RATE * ASR_SAMPLE_BYTES
    pending = bytearray()
    try:
        with av.open(str(path)) as media:
            if not media.streams.audio:
                raise VoiceUnavailable('voice_audio_track_missing')
            resampler = av.AudioResampler(format='s16', layout='mono', rate=ASR_SAMPLE_RATE)
            def frames():
                for frame in media.decode(audio=0):
                    yield from resampler.resample(frame)
                yield from resampler.resample(None)
            for frame in frames():
                pending.extend(frame.to_ndarray().tobytes())
                while len(pending) >= limit:
                    yield _wav(bytes(pending[:limit]))
                    del pending[:limit]
            if pending:
                yield _wav(bytes(pending))
    except (av.error.FFmpegError, OSError, ValueError) as exc:
        raise VoiceUnavailable('voice_audio_decode_failed') from exc


def _wav(pcm):
    output = io.BytesIO()
    with wave.open(output, 'wb') as audio:
        audio.setnchannels(1)
        audio.setsampwidth(ASR_SAMPLE_BYTES)
        audio.setframerate(ASR_SAMPLE_RATE)
        audio.writeframes(pcm)
    return output.getvalue()


class DeepSeekVoiceTranscriber:
    backend = 'deepseek'
    display_source = 'DeepSeek语音转写'
    last_model = 'deepseek-asr'

    def __init__(self, *, key_file=None, timeout=120, client_factory=None, key_source=None):
        from azimuthd.core.edge.ports.harness_registry import turn_policy
        self.key_file = key_file or turn_policy().default_deepseek_key_file
        self.timeout = timeout
        self.client_factory = client_factory
        self.key_source = key_source
        self.last_requests = []

    async def transcribe(self, path: Path) -> str:
        import httpx
        from azimuthd.core.runtime.turns.environment import load_env_value
        self.last_requests = []
        key = (self.key_source() if self.key_source else
               os.environ.get('DEEPSEEK_API_KEY') or load_env_value(self.key_file, 'DEEPSEEK_API_KEY'))
        if not key:
            raise VoiceUnavailable('voice_login_unavailable')
        text = []
        chunks = wav_chunks(path)
        # Existing duration-aware budget, applied to each bounded API request.
        # Whole recordings may contain any number of segments.
        timeout = min(recording_playback_budget(path, self.timeout),
                      max(self.timeout, ASR_SEGMENT_SECONDS + VOICE_TRANSCRIPT_TAIL_SECONDS))
        try:
            async with (self.client_factory or httpx.AsyncClient)(timeout=timeout, trust_env=False) as client:
                for index, chunk in enumerate(chunks):
                    started = time.perf_counter()
                    metric = {'segment': index, 'bytes': len(chunk), 'status': 'failed'}
                    self.last_requests.append(metric)
                    try:
                        response = await client.post(ASR_ENDPOINT,
                            headers={'Authorization': 'Bearer ' + key},
                            files={'file': (f'speech-{index}.wav', chunk, 'audio/wav')})
                        metric['http_status'] = response.status_code
                        if response.status_code != 200:
                            code = ('voice_login_unavailable' if response.status_code in (401, 403)
                                    else 'voice_timeout' if response.status_code in (408, 504)
                                    else 'voice_connection_failed' if response.status_code in (429, 500, 502, 503)
                                    else 'voice_deepseek_http_' + str(response.status_code))
                            raise VoiceUnavailable(code)
                        try:
                            body = response.json()
                            transcript = body['text']
                            if not isinstance(transcript, str):
                                raise ValueError('invalid transcript')
                            request_id, duration = body.get('request_id'), body.get('duration_ms')
                            if request_id is not None and not isinstance(request_id, str):
                                raise ValueError('invalid request id')
                            if duration is not None and (type(duration) not in (int, float) or
                                                         not math.isfinite(duration) or duration < 0):
                                raise ValueError('invalid duration')
                        except (ValueError, KeyError, TypeError) as exc:
                            raise VoiceUnavailable('voice_deepseek_invalid_response') from exc
                        metric.update(status='ok', request_id=body.get('request_id'),
                                      duration_ms=body.get('duration_ms'))
                        text.append(transcript.strip())
                    except asyncio.CancelledError:
                        metric['status'] = 'cancelled'
                        raise
                    except httpx.TimeoutException as exc:
                        metric['error'] = 'voice_timeout'
                        raise VoiceUnavailable('voice_timeout') from exc
                    except httpx.RequestError as exc:
                        metric['error'] = 'voice_connection_failed'
                        raise VoiceUnavailable('voice_connection_failed') from exc
                    except VoiceUnavailable as exc:
                        metric['error'] = str(exc)
                        raise
                    finally:
                        metric['elapsed_seconds'] = round(time.perf_counter() - started, 6)
        finally:
            chunks.close()
        result = '\n'.join(part for part in text if part)
        if not result:
            raise VoiceUnavailable('voice_no_speech')
        return result
