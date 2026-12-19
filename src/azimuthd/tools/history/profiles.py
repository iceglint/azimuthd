"""Name/alias resolution shared by QA projectors and readers."""
import json
from pathlib import Path

from azimuthd.tools.process import local_config


def profiles(file=None):
    try:
        data = Path(file or local_config.preference_file()).read_text(encoding='utf-8')
    except FileNotFoundError:
        return {}
    return {str(p.get('channel_id') or key):
            (str(p.get('name') or key), frozenset(str(a) for a in p.get('aliases') or ()))
            for key, p in (json.loads(data).get('profiles') or {}).items() if isinstance(p, dict)}
