"""Read old Slack C2C journals for already-admitted input; Core owns all sending."""
from contextlib import closing
import json
from pathlib import Path
import sqlite3

from azimuthd.surfaces.slack.product.runtime_paths import RUNTIME_ROOT


def bind_task(task, cfg, runtime=RUNTIME_ROOT):
    """Recover a pending legacy input's body, not an authorization or writer."""
    if not task['event_id'].startswith('slack-c2c:'):
        return task
    path = Path(runtime) / 'c2c'
    from azimuthd.tools.process.config_guard import check_file, require_service_user
    settings = path / 'settings.json'
    check_file(settings, require_service_user(path))
    policy = json.loads(settings.read_text())
    if policy.get('version') != '2026-10-16-slack-c2c-v1' or policy.get('team') != cfg['team_id']:
        raise ValueError('legacy Slack C2C journal has a different workspace')
    uri = (path / 'state.sqlite3').resolve().as_uri() + '?mode=ro'
    with closing(sqlite3.connect(uri, uri=True, timeout=10)) as db:
        db.row_factory = sqlite3.Row
        row = db.execute('SELECT * FROM requests WHERE id=?', (task['event_id'],)).fetchone()
        parts = db.execute('SELECT slack_ts,state FROM parts WHERE request=? ORDER BY part',
                           (task['event_id'],)).fetchall()
    if not row or not parts or any(part['state'] != 'confirmed' for part in parts):
        raise ValueError('legacy Slack C2C delivery not verified')
    thread = row['root_ts'] if row['destination'] == 'new_thread' else (
        '' if row['destination'] == 'main' else row['destination'])
    if (task['sender'], task['body'], task['channel'], task['reply_thread'],
            task['message_ts'], task['conversation']) != (
            'slack-c2c-service', row['task_body'], row['channel'], thread,
            parts[0]['slack_ts'], row['conversation']):
        raise ValueError('unverified legacy Slack C2C input')
    return {**task, '_c2c_system_input': True, '_c2c_text': row['text']}


def model_body(task):
    """Strip an explicit queue prefix from an already verified legacy body."""
    from azimuthd.surfaces.slack.product.commands import parse
    raw = task.get('_c2c_text', '')
    command = parse(raw)
    if command and command.name == 'queue' and raw and task['body'].endswith(raw):
        return task['body'][:-len(raw)] + command.body
    return task['body']


def connect(runtime=RUNTIME_ROOT):
    """Native read client for the host-side reaction diagnostic."""
    from azimuthd.core.host.composition.configuration import credentials
    from azimuthd.surfaces.slack.product.ops.incident_config_guard import configuration_health
    from slack_sdk import WebClient

    root = Path(runtime)
    cfg = json.loads((root / 'config.json').read_text())
    configuration_health(cfg, root)
    return cfg, WebClient(token=credentials(cfg['credential_file'])['SLACK_BOT_TOKEN'],
                          timeout=10, retry_handlers=[])
