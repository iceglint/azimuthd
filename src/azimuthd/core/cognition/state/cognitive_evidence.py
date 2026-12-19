"""Verify QA anchors against the original consumed native author input."""
import json

from azimuthd.core.authority.grant import Audience
from azimuthd.core.authority.task_authority import historical_grant

QA = """SELECT e.event_id,e.text_revision,e.actor,e.kind,e.text,e.conv_id,e.source_event_key,c.trust_scope
 FROM qa_events e JOIN conversations c USING(conv_id)
 WHERE c.origin='core_im' AND c.source_kind=? AND c.channel_id=?"""


def verified_author(core, row, platform, channel, speaker, excerpt, *, action=None):
    if (row is None or row['kind'] != 'user' or not speaker or row['actor'] != speaker
            or not excerpt.strip() or excerpt not in row['text']):
        return False
    prefix, _, item = row['source_event_key'].partition(':')
    if prefix != 'inbox' or not item:
        return False
    source = core.execute("""SELECT i.author_input,i.target,i.session_id,i.turn_id,s.data FROM inbox i
        JOIN sessions s ON s.session_id=i.session_id
        WHERE i.item_id=? AND i.session_id=? AND i.actor=? AND i.kind='user'
          AND i.state IN ('completed','interrupted') AND i.control IS NULL
          AND i.consumption_order IS NOT NULL AND coalesce(i.disposition,'')<>'steer_rejected'""",
                          (item, row['conv_id'], speaker)).fetchone()
    if source is None:
        return False
    author = json.loads(source['author_input'] or '{}').get('author_text') or ''
    session_target = json.loads(source['data'])['target']
    item_target = json.loads(source['target']) if source['target'] else session_target
    if excerpt not in author or not all((target['platform'], target['channel']) == (platform, channel)
                                       for target in (session_target, item_target)):
        return False
    try:
        grant = historical_grant(core, source['session_id'], source['turn_id'])
    except PermissionError:
        return False
    field = f'{platform}:{channel}'
    if (grant.prompt_profile.actor != f'{platform}:{speaker}' or not grant.allows_target(field)
            or action is not None and not grant.allows(action, field)):
        return False
    if grant.audience != Audience.PRIVATE:
        return grant.audience.value
    return 'owner_private' if grant.prompt_profile.private_context else False
