"""Exact Core ownership projection used by legacy crash reconciliation."""
from contextlib import closing
import json
from pathlib import Path
import sqlite3


def owned(db):
    source = str(Path(db.execute('PRAGMA database_list').fetchone()[2]).resolve())
    config = Path(source).parent / 'config.json'
    if not config.exists(): return set()
    path = json.loads(config.read_text()).get('cortex_db')
    if not path: return set()
    # A configured Core must be readable. An unavailable DB is not evidence that
    # its execution owner died; fail this reconciliation instead of killing work.
    with closing(sqlite3.connect(Path(path).resolve().as_uri() + '?mode=ro', uri=True, timeout=5)) as core:
        return {r[0] for r in core.execute("SELECT source_id FROM imports WHERE source=? AND kind='live-input'", (source,))}


def route(db, channel, thread):
    if not thread:return None
    source=str(Path(db.execute('PRAGMA database_list').fetchone()[2]).resolve())
    config=Path(source).parent/'config.json'
    if not config.exists():return None
    path=json.loads(config.read_text()).get('cortex_db')
    if not path:return None
    with closing(sqlite3.connect(Path(path).resolve().as_uri()+'?mode=ro',uri=True,timeout=5)) as core:
        rows=core.execute("SELECT data FROM sessions WHERE json_extract(data,'$.target.platform')='slack' AND json_extract(data,'$.target.channel')=? AND json_extract(data,'$.target.thread')=?",(channel,thread)).fetchall()
        if len(rows)>1:raise ValueError('duplicate Core thread binding')
        if not rows:return None
        cfg=json.loads(rows[0][0])['config']
        return cfg.get('channel_session_key') or cfg.get('legacy_session') or json.loads(config.read_text())['team_id']+':'+channel+':'+thread
