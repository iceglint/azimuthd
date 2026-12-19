"""Atomic reply defaults and per-channel overrides; owner messages default to all."""
import json
import logging
import re
from pathlib import Path
from azimuthd.tools.process.atomic_config import write_json
from azimuthd.tools.process.config_guard import config_lock

VERSION = '2026-10-05-session-parallel'
# Separate path lets the previous receiver finish using its compatible config.
from azimuthd.surfaces.slack.product.runtime_paths import RUNTIME_ROOT
DEFAULT_PATH = RUNTIME_ROOT / 'reply-modes-v2.json'
MODES = {'mentions', 'all'}
log = logging.getLogger('cortex')


def load_modes(path=DEFAULT_PATH):
    path = Path(path)
    if not path.exists():
        return {'default': 'all', 'channels': {}}
    data = json.loads(path.read_text())
    if not isinstance(data, dict) or not isinstance(data.get('default'), str) or data['default'] not in MODES:
        raise ValueError('default reply mode must be all or mentions')
    channels = data.get('channels')
    if not isinstance(channels, dict):
        raise ValueError('channel modes must be a mapping')
    for channel, mode in channels.items():
        if not re.fullmatch(r'[CG][A-Z0-9]+', channel) or not isinstance(mode, str) or mode not in MODES:
            raise ValueError('invalid channel reply mode')
    return data


def effective_mode(channel, path=DEFAULT_PATH):
    try:
        data = load_modes(path)
        return data['channels'].get(channel, data['default'])
    except (OSError, ValueError, TypeError):
        log.warning('Reply mode configuration unavailable; using mentions only')
        return 'mentions'


def set_mode(channel, mode, path=DEFAULT_PATH):
    if not re.fullmatch(r'[CG][A-Z0-9]+', channel) or mode not in MODES:
        raise ValueError('invalid channel reply mode')
    return _update(mode, path, channel)


def set_default(mode, path=DEFAULT_PATH):
    return _update(mode, path)


def register_mode(channel, path=DEFAULT_PATH):
    if not re.fullmatch(r'[CG][A-Z0-9]+', channel):
        raise ValueError('invalid channel ID')
    path = Path(path)
    with config_lock(path):
        data = load_modes(path)
        if channel not in data['channels']:
            data['channels'][channel] = data['default']
            write_json(path, data)
        return data['channels'][channel]


def _update(mode, path, channel=None):
    if not isinstance(mode, str) or mode not in MODES:
        raise ValueError('invalid reply mode')
    path = Path(path)
    with config_lock(path):
        data = load_modes(path)
        if channel is None:
            data['default'] = mode
        else:
            data['channels'][channel] = mode
        write_json(path, data)
    return data
