"""Pre-Surface persisted format aliases, loaded from the pinned generation."""
from functools import lru_cache
from importlib.resources import files
import json


@lru_cache(maxsize=1)
def _metadata():
    return json.loads(files(__package__).joinpath('_legacy_wire.json').read_text())


def legacy_record_platform(record):
    return str(dict(record).get('platform') or _metadata()['historical_platform_default'])


def legacy_input_kind(kind, key, context):
    origin = context.get('origin')
    if kind == 'user' and isinstance(origin, str):
        prefix = _metadata()['automated_input_prefixes'].get(origin)
        if prefix and key.startswith(prefix):
            return 'automatic'
    return None


def persisted_input_kind(kind, key, actor, context):
    """Re-read recognized automated legacy inputs without altering their DB key."""
    origin = context.get('origin')
    notice = str(context.get('system_notice') or '')
    historical = legacy_input_kind(kind, key, context)
    if historical:
        return historical
    if kind == 'provider' and origin == 'scheduled' and context.get('provider') == 'calendar':
        return 'automatic'
    if kind == 'c2c' and ((actor == 'cortex:wakeup' and notice.startswith('wakeup_'))
                           or actor == 'cortex:progress_monitor'):
        return 'automatic'
    return kind
