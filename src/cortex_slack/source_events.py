"""Slack queue handoff and reaction facts, below the native adapter's ACK."""
from contextlib import closing
from pathlib import Path
import sqlite3

from cortex.contracts import Target
from cortex.source_events import native_timestamp


class SlackEventCutover:
    """Use the stable listener's persistent sequence without changing its wire protocol."""

    def __init__(self, store, path, team_id):
        self.path = Path(path).resolve()
        source = 'slack-listener:' + str(team_id)
        with self.read_queue() as queue, store.tx():
            row = store.db.execute(
                "SELECT dest_id FROM imports WHERE source=? AND kind='route-cutover' AND source_id='unified-events-v1'",
                (source,),
            ).fetchone()
            if row is None:
                seq = queue.execute("SELECT seq FROM sqlite_sequence WHERE name='pending_inputs'").fetchone()
                self.highwater = int(seq[0]) if seq else 0
                store.db.execute("INSERT INTO imports VALUES(?,'route-cutover','unified-events-v1',?)",
                                 (source, str(self.highwater)))
            else:
                self.highwater = int(row[0])

    def read_queue(self):
        return closing(sqlite3.connect(self.path.as_uri() + '?mode=ro', uri=True))

    def captured_before(self, event_id):
        if not event_id or not self.highwater:
            return False
        with self.read_queue() as queue:
            row = queue.execute("SELECT position FROM pending_inputs WHERE source='slack' AND event_id=?",
                                (event_id,)).fetchone()
        return row is not None and row[0] <= self.highwater


def publish_reaction(store, payload, cfg):
    event = payload.get('event')
    if (not isinstance(event, dict) or event.get('type') not in ('reaction_added', 'reaction_removed')
            or payload.get('team_id') != cfg.get('team_id')):
        return
    item = event.get('item')
    if not isinstance(item, dict):
        return
    channel, message, actor, emoji = (item.get('channel'), item.get('ts'), event.get('user'), event.get('reaction'))
    native_id = payload.get('event_id')
    if item.get('type') != 'message' or not all(isinstance(v, str) and v for v in (channel, message, actor, emoji, native_id)):
        return
    if not cfg.get('allow_joined_channels') and channel != cfg.get('channel_id'):
        return
    from cortex.events import publish
    projection = {'message_id': message, 'reaction': emoji, 'subject': message}
    event_id = cfg['team_id'] + ':' + native_id
    event_type = 'im.reaction.' + event['type'].removeprefix('reaction_')
    publish(store, source='slack', event_id=event_id,
            type=event_type,
            subject=message, scope=Target('slack',channel),
            occurred_at=native_timestamp(event.get('event_ts') or payload.get('event_time')),
            payload={**projection, 'actor': actor}, public_payload=projection)
    return {'event_id': event_id, 'type': event_type, 'channel': channel, 'message': message,
            'actor': actor, 'emoji': emoji}
