"""Isolated local speech recognition for environments with exhausted cloud ASR quotas."""
from __future__ import annotations

import argparse
import json
import math
import subprocess
from pathlib import Path

from azimuthd.harnesses.voice.config import DEFAULT_LOCAL_MAX_AUDIO_SECONDS, ffmpeg_executable


class AudioBudgetExceeded(ValueError):
    pass


def decode_samples(audio_path, max_samples, np):
    if executable := ffmpeg_executable():
        # Bound subprocess output by bytes, not by container duration metadata.
        with subprocess.Popen(
            [executable, '-nostdin', '-v', 'error', '-protocol_whitelist', 'file,pipe',
             '-i', str(audio_path), '-vn', '-ac', '1', '-ar', '16000', '-f', 'f32le', 'pipe:1'],
            stdout=subprocess.PIPE, stderr=subprocess.DEVNULL,
        ) as process:
            try:
                pcm = process.stdout.read((max_samples + 1) * 4)
                if len(pcm) > max_samples * 4:
                    raise AudioBudgetExceeded
                if process.wait():
                    raise ValueError('audio decode failed')
            finally:
                if process.poll() is None:
                    process.kill()
        return np.frombuffer(pcm, dtype=np.float32)

    import av
    chunks, sample_count = [], 0
    with av.open(str(audio_path), options={'protocol_whitelist': 'file,pipe'}) as container:
        resampler = av.AudioResampler(format='flt', layout='mono', rate=16000)

        def append(frames):
            nonlocal sample_count
            for frame in frames:
                sample_count += frame.samples
                if sample_count > max_samples:
                    raise AudioBudgetExceeded
                chunks.append(frame.to_ndarray().reshape(-1))

        for frame in container.decode(audio=0):
            append(resampler.resample(frame))
        append(resampler.resample(None))
    return np.concatenate(chunks) if chunks else np.empty(0, dtype=np.float32)


def transcribe(model_path: Path, audio_path: Path, threads: int,
               max_audio_seconds=DEFAULT_LOCAL_MAX_AUDIO_SECONDS) -> dict:
    try:
        import numpy as np
        from faster_whisper import WhisperModel
    except ImportError:
        return {'status': 'error', 'error': 'voice_dependencies_missing'}

    if not (model_path / 'config.json').is_file():
        return {'status': 'error', 'error': 'voice_transcription_unavailable'}
    if not audio_path.is_file() or audio_path.stat().st_size == 0:
        return {'status': 'error', 'error': 'voice_audio_track_missing'}

    try:
        if not math.isfinite(max_audio_seconds) or max_audio_seconds < 1 / 16000:
            raise AudioBudgetExceeded
        samples = decode_samples(audio_path, int(max_audio_seconds * 16000), np)
        if not len(samples):
            return {'status': 'error', 'error': 'voice_audio_track_missing'}
        model = WhisperModel(
            str(model_path),
            device='cpu',
            compute_type='int8',
            cpu_threads=threads,
            num_workers=1,
            local_files_only=True,
        )
        segments, info = model.transcribe(
            samples,
            language=None,
            task='transcribe',
            beam_size=5,
            temperature=0,
            vad_filter=True,
        )
        text = ''.join(segment.text for segment in segments).strip()
        if not text:
            return {'status': 'no_speech', 'text': ''}
        return {
            'status': 'ok',
            'text': text,
            'language': str(info.language or ''),
            'language_probability': float(info.language_probability or 0.0),
            'duration': float(info.duration or 0.0),
        }
    except AudioBudgetExceeded:
        return {'status': 'error', 'error': 'audio_too_long'}
    except subprocess.TimeoutExpired:
        return {'status': 'error', 'error': 'voice_timeout'}
    except Exception:
        return {'status': 'error', 'error': 'voice_session_ended'}


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument('--model', required=True)
    parser.add_argument('--audio', required=True)
    parser.add_argument('--threads', type=int, default=2)
    parser.add_argument('--max-audio-seconds', type=float, default=DEFAULT_LOCAL_MAX_AUDIO_SECONDS)
    args = parser.parse_args()
    result = transcribe(Path(args.model), Path(args.audio), max(1, args.threads), args.max_audio_seconds)
    print(json.dumps(result, ensure_ascii=False, separators=(',', ':')))
    return 0 if result.get('status') in {'ok', 'no_speech'} else 1


if __name__ == '__main__':
    raise SystemExit(main())
