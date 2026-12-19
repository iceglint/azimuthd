"""QQ-owned reaction policy with explicit execution milestones."""
from azimuthd.core.edge.ports.platform_registry import PolicyField

DEFAULTS = {'working': 128064, 'executing': 373, 'interrupted': 357, 'background': 9203}
FIELDS = {
    'qq.status_emoji': PolicyField(
        {'type': 'object', 'properties': {state: {'type': 'integer', 'minimum': 1} for state in DEFAULTS},
         'additionalProperties': False}, DEFAULTS, 'QQ status reaction IDs', 'global', 'hot', True),
}


def inspect_target(facts):
    return {'platform': facts['platform'], 'channel': facts['channel'],
            'active_sessions': len(facts['sessions']), 'activity_boundary': 'qq.activity'}
