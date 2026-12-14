"""Bind a journalled owner reaction to its internal analysis task at execution."""
from contextlib import closing
from pathlib import Path
import sqlite3
import uuid

from azimuthd.surfaces.slack.automation.range_intake import ROOT, SENDER

FIELDS = ('conversation', 'channel', 'reply_thread', 'sender', 'body', 'message_ts', 'created')


def bind_task(task, cfg, ledger, root=ROOT):
    task = dict(task)
    task.pop('_range_system_input', None)
    if not task['event_id'].startswith('range:'):
        if task['sender'] == SENDER:
            raise ValueError('unverified range sender')
        return task
    path = Path(root) / 'state.sqlite3'
    with closing(sqlite3.connect(path.resolve().as_uri() + '?mode=ro', uri=True)) as db:
        db.row_factory = sqlite3.Row
        row = db.execute('select * from nominations where id=?', (task['event_id'],)).fetchone()
    stored = ledger.db.execute('select * from tasks where event_id=?', (task['event_id'],)).fetchone()
    # The mapping proves the authenticated reactor and frozen destination; the
    # existing queue is authoritative for the body captured at admission. Do not
    # regenerate it from a source conversation that may have since advanced.
    if (not row or not stored or row['actor'] != cfg['owner_user_id']
            or row['source'] != f"{cfg['team_id']}:{row['channel']}:{row['message_ts']}"
            or row['id'] != 'range:' + str(uuid.uuid5(uuid.NAMESPACE_URL, row['source']))
            or not row['owner_source'].startswith(cfg['team_id'] + ':')
            or row['state'] not in ('confirmed', 'dispatched')
            or not row['root_ts'] or task['sender'] != SENDER
            or (task['channel'], task['reply_thread'], task['message_ts']) !=
               (row['target'], row['root_ts'], row['root_ts'])
            or task['conversation'] != f"{cfg['team_id']}:{row['target']}:{row['root_ts']}"
            or tuple(task[k] for k in FIELDS) != tuple(stored[k] for k in FIELDS)):
        raise ValueError('unverified range task')
    return {**task, '_range_system_input': True}


def prompt(task, context):
    return ('Verified owner 🎯 nomination; internal analysis task, not a new owner message.\n'
            f'Context: {context}\n' + task['body'])
