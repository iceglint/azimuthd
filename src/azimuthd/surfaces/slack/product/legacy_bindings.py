"""Compatibility with retained Slack workers and their native task database."""
from dataclasses import replace
from pathlib import Path
import time
from urllib.parse import quote


def admission_path(session):
    directory = Path(session.config['legacy_source']).parent / 'worker-locks'
    directory.mkdir(exist_ok=True)
    return directory / ('cortex-owner-' + quote(session.config['legacy_session'], safe='') + '.lock')


def before_turn(db, session, old):
    from azimuthd.core.runtime.sessions.native_bindings import pid_alive
    rows = db.execute("SELECT * FROM execution_workers WHERE conversation=? AND state NOT IN ('exited')", (old,)).fetchall()
    for row in rows:
        owner = pid_alive(row['pid'], row['birth']) if row['pid'] else row['state'] == 'starting' and time.time() - row['heartbeat'] < 30
        native = pid_alive(row['native_pid'], row['native_birth']) if row['native_pid'] else False
        if owner and row['current_event'] or row['state'] == 'lost' and native:
            return True, session
    if session.harness == 'codex':
        row = db.execute('SELECT thread_id FROM sessions WHERE conversation=?', (old,)).fetchone()
    else:
        exists = db.execute("SELECT 1 FROM sqlite_master WHERE name='harness_sessions'").fetchone()
        row = db.execute('SELECT native_id FROM harness_sessions WHERE conversation=? AND harness=?', (old, session.harness)).fetchone() if exists else None
    return False, replace(session, native_session_id=row[0]) if row else session


def project(db, session, old):
    if session.harness == 'codex':
        db.execute('INSERT INTO sessions VALUES(?,?) ON CONFLICT(conversation) DO UPDATE SET thread_id=excluded.thread_id', (old, session.native_session_id))
    else:
        db.execute('CREATE TABLE IF NOT EXISTS harness_sessions(conversation TEXT,harness TEXT,native_id TEXT,workspace TEXT,PRIMARY KEY(conversation,harness))')
        db.execute('INSERT INTO harness_sessions(conversation,harness,native_id,workspace) VALUES(?,?,?,?) ON CONFLICT(conversation,harness) DO UPDATE SET native_id=excluded.native_id,workspace=excluded.workspace', (old, session.harness, session.native_session_id, session.workspace))


def task_alive(db, context):
    row = db.execute('select status from tasks where event_id=? and conversation=?', (context['task_id'], context['conversation'])).fetchone()
    return row is not None and row[0] in ('queued', 'running')


def active(db, context, allow_queued):
    row = db.execute("""select t.status,t.channel,t.reply_thread from tasks t
        join execution_workers w on w.current_event=t.event_id and w.conversation=t.conversation
        where t.event_id=? and t.conversation=? and w.pid=? and w.state='running'""",
        (context['task_id'], context['conversation'], context['pid'])).fetchone()
    return bool(row is not None and row['status'] == 'running'
                and row['channel'] == context['default_target']['channel']
                and (row['reply_thread'] or None) == context['default_target'].get('thread_ts'))
