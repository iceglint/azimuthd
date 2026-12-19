"""Resolve the same portable Slack settings in the source and business hosts."""
import json
import math
import os

from azimuthd.tools.process.config_guard import check_file
from azimuthd.core.edge.ports.credentials import credentials
from azimuthd.surfaces.slack.product.config_path import config_path


def turn_timeout_seconds(value):
    if value is not None and (type(value) not in (int, float) or not 0 < value < math.inf):
        raise ValueError('Slack turn_timeout_seconds must be null or a positive finite number')
    return value


def preflight(root):
    path = config_path(root.get('providers', {}).get('slack', {}))
    cfg = json.loads(path.read_text())
    turn_timeout_seconds(cfg.get('turn_timeout_seconds'))
    if cfg.get('team_id') == 'local' or cfg.get('owner_user_id') == 'owner':
        raise ValueError('Slack setup requires --team-id and --owner-user-id')
    for key in ('team_id', 'bot_user_id', 'channel_id', 'owner_user_id', 'credential_file'):
        if not cfg.get(key) or str(cfg[key]).startswith('REPLACE_'):
            raise ValueError(f'Slack {key} missing; supply the corresponding azimuthctl init option')
    if check_file(cfg['credential_file'], os.geteuid()).st_mode & 0o077:
        raise ValueError('Slack credential file must be readable only by the service account (mode 0600)')
    keys = credentials(cfg['credential_file'])
    for key in ('SLACK_BOT_TOKEN', 'SLACK_APP_TOKEN'):
        if not keys.get(key):
            raise ValueError(f'Slack credential file is missing {key}')
    return path
