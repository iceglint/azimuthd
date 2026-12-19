"""Compatibility with retained QQ logical sessions and native task records."""
from dataclasses import replace
import time


def before_turn(db, session, old):
    group, _, section = old.partition(':')
    row = db.execute('SELECT current_physical_id FROM logical_sessions WHERE group_id=? AND section_id=?', (group, section)).fetchone()
    return False, replace(session, native_session_id=row[0]) if row else session


def project(db, session, old):
    group, _, section = old.partition(':')
    db.execute('UPDATE logical_sessions SET current_physical_id=?,updated_at=? WHERE group_id=? AND section_id=?',
               (session.native_session_id, time.time(), group, section))


def task_alive(db, context):
    row = db.execute('select state from tasks where task_id=?', (context['task_id'],)).fetchone()
    return row is not None and row[0] in ('queued', 'running')


def active(db, context, allow_queued):
    row = db.execute('select state,group_id from tasks where task_id=?', (context['task_id'],)).fetchone()
    return bool(row is not None and row['state'] in (('queued', 'running') if allow_queued else ('running',))
                and str(row['group_id']) == str(context['default_target']['group_id']))


def authorize_target(context, target):
    return (target.get('platform') == 'qq'
            and str(target.get('group_id')) == str(context['default_target']['group_id']))
