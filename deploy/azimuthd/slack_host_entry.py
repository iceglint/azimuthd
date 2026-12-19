"""Stable Slack receiver entry; exec the shared profile/checkout, not a snapshot."""
import json
import os
from pathlib import Path

config = Path(os.environ.get('CORTEX_CONFIG', '/srv/cortex/config.json'))
value = json.loads(config.read_text())
env = {**os.environ, 'PYTHONPATH': str(Path(value['checkout']) / 'src'), 'PYTHONDONTWRITEBYTECODE': '1'}
os.execve(value['python'], [value['python'], '-m', 'azimuthd.core.host.lifecycle.cli', 'host', '--platform', 'slack',
    '--config', str(config), '--host-config', str(Path(os.environ.get('SLACK_RUNTIME_ROOT',
    '/srv/cortex/slack-adapter')) / 'config.json')], env)
