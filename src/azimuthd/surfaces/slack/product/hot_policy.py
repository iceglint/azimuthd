"""Slack-owned presentation fields and read-only Surface facts."""
from azimuthd.core.edge.ports.platform_registry import PolicyField

EMOJI = {'queued': 'hourglass_flowing_sand', 'running': 'eyes', 'completed': 'white_check_mark',
         'failed': 'x', 'interrupted': 'warning', 'unknown': 'warning'}
FIELDS = {
    'slack.status_emoji': PolicyField(
        {'type': 'object', 'properties': {state: {'type': 'string', 'minLength': 1} for state in EMOJI},
         'additionalProperties': False}, EMOJI, 'Status reaction names', 'global', 'hot', True),
    'slack.card_char_budget': PolicyField({'type': 'integer', 'minimum': 1, 'maximum': 3000},
                                        3000, 'Slack card character budget', 'global', 'hot', True),
    'slack.card_byte_budget': PolicyField({'type': 'integer', 'minimum': 1, 'maximum': 3500},
                                        3500, 'Slack card UTF-8 byte budget', 'global', 'hot', True),
}


def inspect_target(facts):
    return {'platform': facts['platform'], 'channel': facts['channel'],
            'active_sessions': len(facts['sessions']), 'activity_boundary': 'slack.activity'}
