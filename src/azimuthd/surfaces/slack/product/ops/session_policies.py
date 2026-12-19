"""Durable channel policies and session keys; rotating never deletes old bindings."""
import json
import re
from datetime import datetime
from pathlib import Path
from zoneinfo import ZoneInfo
from azimuthd.tools.process.atomic_config import write_json
from azimuthd.tools.process.config_guard import config_lock

from azimuthd.surfaces.slack.product.runtime_paths import RUNTIME_ROOT
DEFAULT_PATH = RUNTIME_ROOT / 'session-policies.json'
DEFAULT_POLICY = {'scope': 'channel', 'rotation': 'persistent', 'timezone': 'Asia/Shanghai'}


def validate_policy(policy):
    if not isinstance(policy, dict) or set(policy) != set(DEFAULT_POLICY):
        raise ValueError('session policy requires scope, rotation and timezone')
    if policy['scope'] not in ('channel', 'thread'):
        raise ValueError('session scope must be channel or thread')
    if policy['rotation'] not in ('persistent', 'daily'):
        raise ValueError('session rotation must be persistent or daily')
    if not isinstance(policy['timezone'], str):
        raise ValueError('timezone must be an IANA name')
    ZoneInfo(policy['timezone'])
    return policy


def validate_channel(channel):
    if not isinstance(channel, str) or not re.fullmatch(r'[CG][A-Z0-9]*', channel):
        raise ValueError('invalid channel ID')


def load_policies(path=DEFAULT_PATH):
    path = Path(path)
    if not path.exists():
        return {'defaults': dict(DEFAULT_POLICY), 'channels': {}}
    data = json.loads(path.read_text())
    if not isinstance(data, dict) or set(data) != {'defaults', 'channels'}:
        raise ValueError('invalid session policies document')
    validate_policy(data['defaults'])
    if not isinstance(data['channels'], dict):
        raise ValueError('channel policies must be a mapping')
    for channel, policy in data['channels'].items():
        validate_channel(channel)
        validate_policy(policy)
    return data


def save_policies(path, data):
    write_json(path, data)


def policy_for_channel(channel, path=DEFAULT_PATH, register=False):
    validate_channel(channel)
    data = load_policies(path)
    if channel in data['channels'] or not register:
        return dict(data['channels'].get(channel, data['defaults']))
    path = Path(path)
    with config_lock(path):
        data = load_policies(path)
        if channel not in data['channels']:
            data['channels'][channel] = dict(data['defaults'])
            save_policies(path, data)
        return dict(data['channels'][channel])


def set_policy(channel=None, *, scope=None, rotation=None, timezone=None, path=DEFAULT_PATH):
    if channel is not None:
        validate_channel(channel)
    path = Path(path)
    with config_lock(path):
        data = load_policies(path)
        policy = dict(data['defaults'] if channel is None else data['channels'].get(channel, data['defaults']))
        policy.update({k: v for k, v in {'scope': scope, 'rotation': rotation, 'timezone': timezone}.items() if v is not None})
        validate_policy(policy)
        if channel is None:
            data['defaults'] = policy
        else:
            data['channels'][channel] = policy
        save_policies(path, data)
    return dict(policy)


def session_key(team, channel, thread, policy, admitted_at):
    validate_policy(policy)
    suffix = thread if policy['scope'] == 'thread' and thread else 'main'
    key = f'{team}:{channel}:{suffix}'
    if policy['rotation'] == 'daily':
        day = datetime.fromtimestamp(admitted_at, ZoneInfo(policy['timezone'])).date().isoformat()
        key += f':daily:{day}'
    return key
