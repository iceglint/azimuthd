"""Shared ASR configuration for turn execution and the setup CLI."""
from __future__ import annotations

from dataclasses import dataclass
import os
import math
from pathlib import Path
import shutil

from azimuthd.tools.process.environment import env_value
from azimuthd.core.edge.ports import paths

PROVIDERS = ('auto', 'deepseek', 'local-whisper', 'codex', 'agy', 'disabled')
DEFAULT_LOCAL_MAX_AUDIO_SECONDS = 300

MODEL_SIZES = ('tiny', 'base', 'small')
SESSION_SETTINGS = ('voice', 'data_dir', 'state_dir', 'voice_local_model', 'voice_model',
                    'voice_timeout', 'deepseek_api_key_file', 'dsh_api_key_file')


@dataclass(frozen=True)
class VoiceConfig:
    provider: str
    local_model: str
    model_path: Path
    threads: int
    timeout: float
    agy_model: str | None
    local_max_audio_seconds: float


def resolve_voice(cfg=None):
    cfg = cfg or {}
    voice = cfg.get('voice', {})
    if not isinstance(voice, dict):
        raise ValueError('voice must be a JSON object')
    provider = voice.get('provider', 'auto')
    if provider not in PROVIDERS:
        raise ValueError('unknown voice provider; choose ' + ', '.join(PROVIDERS))
    size = voice.get('local_model', 'small')
    if not isinstance(size, str) or Path(size).name != size or size in ('', '.', '..'):
        raise ValueError('voice.local_model must be a model name, not a path')
    explicit = voice.get('local_model_dir') or (
        None if 'local_model' in voice else
        cfg.get('voice_local_model') or env_value('AZIMUTH_LOCAL_VOICE_MODEL')
        or paths.setting('CORTEX_LOCAL_VOICE_MODEL'))
    state = paths.resolve_state_dir(cfg)
    model = Path(explicit or (Path(cfg.get('data_dir') or state) / 'voice-models' / size)).expanduser()
    if not explicit and size == 'small' and not model.exists():
        legacy = state / 'slack' / 'audio-models' / 'small'
        if legacy.is_dir():
            model = legacy
    max_audio = float(voice.get('local_max_audio_seconds', DEFAULT_LOCAL_MAX_AUDIO_SECONDS))
    if not math.isfinite(max_audio) or max_audio < 1 / 16000:
        raise ValueError('voice.local_max_audio_seconds must be positive and finite')
    return VoiceConfig(provider, size, model, max(1, int(voice.get('threads', 2))),
                       float(voice.get('timeout', cfg.get('voice_timeout', 120))),
                       voice.get('model', cfg.get('voice_model')), max_audio)


def ffmpeg_executable():
    if executable := shutil.which('ffmpeg'):
        return executable
    try:
        import imageio_ffmpeg
        return imageio_ffmpeg.get_ffmpeg_exe()
    except (ImportError, OSError, RuntimeError):
        return None
