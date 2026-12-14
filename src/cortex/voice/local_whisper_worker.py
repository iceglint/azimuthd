"""Azimuthd 0.8 compatibility module; remove in 1.0."""
from azimuthd._legacy import forward

forward(__name__, 'azimuthd.harnesses.voice.local_whisper_worker')
