"""Read questionnaire evidence for the next ordinary turn; never dispatch work."""
from contextlib import closing
import hashlib
import json
from pathlib import Path
import sqlite3

from azimuthd.surfaces.slack.product.history.core import timestamp
from azimuthd.surfaces.slack.product.interactions.demo import DEFAULT_DB, form


def question_text(view):
    questions = []
    for block in view['blocks']:
        if block.get('type') != 'input':
            continue
        element = block['element']
        question = {'id': block['block_id'], 'title': block['label']['text'],
                    'type': element['type'], 'optional': block.get('optional', False)}
        if 'options' in element:
            question['options'] = [{'value': o['value'], 'label': o['text']['text']}
                                   for o in element['options']]
        questions.append(question)
    return questions


def read_context(cfg, channel, before, scope, root='', request_user=None):
    """Scope follows the current request, including a new thread on the form message.

    Do not use the latest agent-reply anchor: a form can be answered much later.
    The request timestamp is still a hard upper bound on questions and answers.
    """
    # Live callers supply the verified current actor. The operator CLI's
    # legacy no-actor mode selects the installation's form owner.
    owner = request_user if request_user is not None else cfg.get('owner_user_id')
    if not owner:
        return [], []
    path = Path(cfg.get('questionnaire_db', DEFAULT_DB))
    if not path.exists():
        return [], []
    records, gaps = [], []
    try:
        with closing(sqlite3.connect(path.resolve().as_uri() + '?mode=ro', uri=True, timeout=.5)) as db:
            db.row_factory = sqlite3.Row
            rows = db.execute("select * from demos where team=? and channel=? and owner=? "
                              "and status in ('published','submitted') and slack_ts is not null",
                              (cfg['team_id'], channel, owner)).fetchall()
        upper = timestamp(before)
        for row in rows:
            if scope == 'thread' and not (row['reply_thread'] == root or (root and row['slack_ts'] == root)):
                continue
            if timestamp(row['slack_ts']) >= upper:
                continue
            try:
                snapshot = row['questionnaire'] if 'questionnaire' in row.keys() else None
                view = json.loads(snapshot) if snapshot else form(row['id'])
                answered = (row['answers'] is not None and row['submitted'] is not None
                            and timestamp(str(row['submitted'])) < upper)
                record = {'id': f"questionnaire:{row['team']}:{channel}:{row['id']}",
                          'source': 'saved_slack_form', 'questionnaire_id': row['id'],
                          'team_id': row['team'], 'channel_id': channel,
                          'ts': row['slack_ts'], 'thread_ts': row['reply_thread'], 'author_id': owner,
                          'title': view['title']['text'], 'questions': question_text(view),
                          'definition_source': 'saved_snapshot' if snapshot else 'legacy_demo_v1',
                          'status': 'answered' if answered else 'unanswered',
                          'answers': json.loads(row['answers']) if answered else None,
                          'submitted_at': row['submitted'] if answered else None}
                record['version'] = hashlib.sha256(json.dumps(record, ensure_ascii=False, sort_keys=True).encode()).hexdigest()
                records.append(record)
            except (ValueError, TypeError, KeyError):
                gaps.append({'source': 'questionnaires', 'reason': 'invalid_saved_questionnaire',
                             'questionnaire_id': row['id']})
    except (sqlite3.Error, OSError, ValueError):
        gaps.append({'source': 'questionnaires', 'reason': 'questionnaire_store_unavailable'})
    return sorted(records, key=lambda r: timestamp(r['ts'])), gaps
