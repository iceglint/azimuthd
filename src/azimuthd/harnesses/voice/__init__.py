"""Existing recognizers exposed to Core and surfaces through the Harness SPI."""
from types import SimpleNamespace


def components():
    from azimuthd.harnesses.voice import config, deepseek, isolated_agy, transcription

    return SimpleNamespace(config=config, deepseek=deepseek, isolated_agy=isolated_agy, transcription=transcription)
