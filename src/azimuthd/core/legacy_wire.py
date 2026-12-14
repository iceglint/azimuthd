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
