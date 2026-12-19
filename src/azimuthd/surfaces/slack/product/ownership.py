"""Exact Core ownership projection used by legacy crash reconciliation."""
import json
from pathlib import Path
from azimuthd.core.runtime.sessions.store_queries import live_input_source_ids, retained_thread_bindings


def owned(db):
    source = str(Path(db.execute('PRAGMA database_list').fetchone()[2]).resolve())
    config = Path(source).parent / 'config.json'
    if not config.exists(): return set()
    path = json.loads(config.read_text()).get('cortex_db')
    if not path: return set()
    # A configured Core must be readable. An unavailable DB is not evidence that
    # its execution owner died; fail this reconciliation instead of killing work.
    return live_input_source_ids(path, source)


def route(db, channel, thread):
    if not thread:return None
    source=str(Path(db.execute('PRAGMA database_list').fetchone()[2]).resolve())
    config=Path(source).parent/'config.json'
    if not config.exists():return None
    path=json.loads(config.read_text()).get('cortex_db')
    if not path:return None
    rows=retained_thread_bindings(path, 'slack', channel, thread)
    if len(rows)>1:raise ValueError('duplicate Core thread binding')
    if not rows:return None
    cfg=rows[0]['config']
    return cfg.get('channel_session_key') or cfg.get('legacy_session') or json.loads(config.read_text())['team_id']+':'+channel+':'+thread
