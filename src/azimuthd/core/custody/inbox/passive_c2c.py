"""Validation and admission of authenticated private context for a later wake."""
import json
import unicodedata

from azimuthd.core.authority.field_policy import field_key
from azimuthd.core.authority.grant import Audience
from azimuthd.core.policy.routes.route_view import configured_field_access


def require_target(session, grant):
    if not grant.prompt_profile.human_authority:
        raise ValueError('passive_c2c_requires_human_authority')
    if (session is None or configured_field_access(session.config) != Audience.PRIVATE
            or session.config.get('companion') or session.config.get('observation')
            or session.config.get('execution_owner') == 'surface'
            or not grant.allows('c2c_send', field_key(session.target))):
        raise ValueError('passive_c2c_requires_private_target')


def _private_edge(store, task, source, recipient, *, request=None):
    from azimuthd.core.authority.task_authority import grant_for_task
    from azimuthd.core.custody.outbox.service import outbound_grant
    if not task:
        return False
    try:
        grant = (outbound_grant(store, source, request) if request
                 else grant_for_task(store, source, task))
        require_target(recipient, grant)
        dest = grant_for_task(store, recipient, task)
        return dest.audience == Audience.PRIVATE and dest.prompt_profile.human_authority
    except (KeyError, ValueError, PermissionError):
        return False


def validate_options(mode, request):
    request = request if isinstance(request, dict) else {}
    wake = request.get('wake', 'now')
    if wake not in {'now', 'next_turn'}:
        raise ValueError('invalid_c2c_wake')
    if wake == 'next_turn':
        if mode != 'c2c' or request.get('destination') == 'new_thread':
            raise ValueError('passive_c2c_requires_existing_c2c')
    elif request.get('display') is not None or request.get('coalesce_key') is not None:
        raise ValueError('display_and_coalesce_require_passive_c2c')
    if request.get('display') is not None and not isinstance(request['display'], bool):
        raise ValueError('invalid_passive_c2c_display')
    key = request.get('coalesce_key')
    if key is not None:
        if (not isinstance(key, str) or not key.strip() or len(key.strip()) > 128
                or any(unicodedata.category(c).startswith('C') for c in key)):
            raise ValueError('invalid_coalesce_key')
        request['coalesce_key'] = key.strip()


def alignment_active(db, session):
    from azimuthd.core.edge.ports.legacy_wire import persisted_input_kind
    if session.config.get('alignment_guard') is not True:
        return False
    candidates = db.execute("""
        SELECT i.* FROM inbox i LEFT JOIN turns t ON i.turn_id=t.turn_id
        WHERE i.session_id=? AND i.kind='user' AND i.actor IS NOT NULL AND i.control IS NULL
        AND (i.state IN ('preparing','queued') OR
             (i.state IN ('staged','processing') AND t.state='running'))
        """, (session.session_id,))
    return any(persisted_input_kind('user', row['source_key'], row['actor'],
                                    json.loads(row['source_context'] or '{}')) == 'user' for row in candidates)


def mission_recipient(store, source_sid, task, mission_id):
    """A real return edge wins. Only unbound work needs a unique lead lookup."""
    from azimuthd.core.runtime.sessions.sessions import current_session, successor
    try:
        source = current_session(store, source_sid)
        if parent := source.config.get('c2c_parent_session_id'):
            candidates = [successor(store, store.session(parent))]
        else:
            candidates = [s for s in store.related_sessions(mission_id=mission_id)
                          if s.session_role == 'mission' and not s.config.get('superseded_by')]
        valid = []
        for candidate in candidates:
            if candidate.session_id == source_sid:
                continue
            try:
                recipient = current_session(store, candidate.session_id)
            except KeyError:
                continue
            if _private_edge(store, task, source, recipient):
                valid.append(recipient)
        if len(valid) == 1:
            return valid[0]
    except KeyError:
        pass
    raise ValueError('mission_recipient_not_unique')


def guard_report(store, session, request, source_sid, *, recheck=False):
    """Only an explicitly identified snapshot can lose its wake."""
    if request.get('report_kind') != 'progress' or request.get('wake') == 'next_turn':
        return False
    from azimuthd.core.runtime.sessions.sessions import current_session
    from azimuthd.core.authority.task_authority import outgoing_task
    try:
        recipient = current_session(store, session.session_id)
        source = current_session(store, source_sid)
        task = outgoing_task(store, source_sid, request)
        eligible = _private_edge(store, task, source, recipient, request=request)
    except KeyError:
        eligible = False
    if recheck and not eligible:
        raise ValueError('guard_recipient_changed')
    return eligible and (recheck or alignment_active(store.db, recipient))


def buffer_pending(store, session, pending):
    """A human can arrive after the snapshot's original Outbox delivery."""
    if not session.config.get('alignment_guard') or not alignment_active(store.db, session):
        return pending
    from azimuthd.core.storage import inbox
    keep = []
    for index, row in enumerate(pending):
        if row['state'] != 'queued' or row['control'] or row['deferred_turn_id']:
            return keep + pending[index:]
        ctx = json.loads(row['source_context'] or '{}')
        if row['kind'] == 'c2c' and ctx.get('report_kind') == 'progress':
            edge = store.db.execute("""SELECT source_session,request,event_run_id FROM deliveries
                WHERE delivery_id=? AND target_item=? AND mode='c2c'""",
                (ctx.get('delivery_id'), row['item_id'])).fetchone()
            if edge and guard_report(store, session, json.loads(edge[1]), edge[0]):
                inbox.buffer_queued(store.db, row['item_id'], 'run:' + (edge[2] or ctx['delivery_id']))
                continue
        keep.append(row)
    return keep


def buffered(store, session, turn_id):
    """A buffered FYI never becomes the trigger or substitutes for its grant."""
    from azimuthd.core.authority.task_authority import grant_for, inactive_sender, outgoing_task
    from azimuthd.core.storage import inbox
    sid = session.session_id
    trigger = grant_for(store, session, turn_id=turn_id)
    if trigger.audience != Audience.PRIVATE or not trigger.prompt_profile.human_authority:
        return []
    inbox.supersede_stale_buffered(store.db, sid)
    result = []
    for row in inbox.read_buffered(store.db, sid):
        ctx = json.loads(row['source_context'] or '{}')
        edge = store.db.execute("""SELECT request FROM deliveries WHERE delivery_id=?
            AND source_session=? AND target_item=? AND mode='c2c'""",
            (ctx.get('delivery_id'), ctx.get('source_session'), row['item_id'])).fetchone()
        if not edge:
            continue
        request = json.loads(edge[0])
        try:
            source = store.session(ctx['source_session'])
            task = outgoing_task(store, source.session_id, request)
            if (_private_edge(store, task, source, session, request=request)
                    and trigger.allows_target(field_key(session.target))):
                result.append(row)
                continue
        except (KeyError, PermissionError):
            pass
        # A trigger mismatch may be temporary. A revoked sender cannot
        # donate this snapshot again after the route comes back.
        if inactive_sender(store, row):
            inbox.interrupt_sender(store.db, row['item_id'])
    return result
