"""Host-owned grant state. References and attenuation are never session config."""

import json

from .actor_trust import turn_lineage
from .wire import dumps, uid


def install(store):
    db = store.db
    check = """CHECK(trust_lineage IS NULL OR trust_lineage IN ('owner','external')
                    OR (trust_lineage GLOB 'service:?*'
                        AND substr(trust_lineage,9) NOT GLOB '*[^a-zA-Z0-9._-]*'))"""
    db.execute(f'ALTER TABLE sessions ADD COLUMN trust_lineage TEXT {check}')
    db.execute(f'ALTER TABLE turns ADD COLUMN trust_lineage TEXT {check}')
    db.execute(f'ALTER TABLE inbox ADD COLUMN trust_lineage TEXT {check}')
    db.execute('ALTER TABLE turns ADD COLUMN owner_input INTEGER NOT NULL DEFAULT 0')
    db.execute('ALTER TABLE sessions ADD COLUMN authority_origin TEXT')
    db.execute('ALTER TABLE sessions ADD COLUMN authority_grant TEXT REFERENCES grants(grant_id)')
    db.execute('ALTER TABLE sessions ADD COLUMN authority_readonly INTEGER NOT NULL DEFAULT 0')
    db.execute('''CREATE TABLE grants (
        grant_id TEXT PRIMARY KEY, issuer_session_id TEXT NOT NULL REFERENCES sessions,
        issuer_turn_id TEXT NOT NULL, writer_session_id TEXT NOT NULL REFERENCES sessions,
        trust_lineage TEXT NOT NULL CHECK(trust_lineage='owner'),
        scope TEXT NOT NULL, summary TEXT NOT NULL, approvals TEXT NOT NULL DEFAULT '[]',
        rev INTEGER NOT NULL DEFAULT 1, status TEXT NOT NULL DEFAULT 'active'
            CHECK(status IN ('active','revoked'))
    )''')
    db.execute('''CREATE TABLE standing_grants (
        grant_id TEXT PRIMARY KEY, issuer_session_id TEXT NOT NULL REFERENCES sessions,
        issuer_turn_id TEXT NOT NULL, caller_service TEXT, scope TEXT NOT NULL, summary TEXT NOT NULL, approvals TEXT NOT NULL DEFAULT '[]',
        rev INTEGER NOT NULL DEFAULT 1, status TEXT NOT NULL DEFAULT 'active'
            CHECK(status IN ('active','revoked'))
    )''')
    db.execute('CREATE INDEX standing_grants_service ON standing_grants(caller_service,status)')
    db.execute('CREATE INDEX sessions_authority_grant ON sessions(authority_grant) WHERE authority_grant IS NOT NULL')
    # One-time conversion of persisted host envelopes. Old unverified edges
    # cannot be reconstructed or promoted from their sender's later state.
    from .actor_trust import merge, stamp
    from .store import _input_kind
    for record in db.execute("""SELECT session_id FROM sessions WHERE EXISTS (
            SELECT 1 FROM turns WHERE turns.session_id=sessions.session_id
        ) OR json_extract(data,'$.native_session_id') IS NOT NULL"""):
        sid = record[0]
        session = store.session(sid)
        lineage = None
        for row in db.execute("""SELECT kind,actor,source_key,source_context FROM inbox
            WHERE session_id=? AND turn_id IS NOT NULL AND control IS NULL AND mode!='passive'
              AND state NOT IN ('dropped','buffered','superseded')""", (sid,)):
            context = json.loads(row['source_context'] or '{}')
            kind = _input_kind(row['kind'], row['source_key'], row['actor'], context)
            if row['kind'] == 'c2c' and context.get('c2c_provenance'):
                kind = 'c2c'
            value, _ = stamp(session, kind, row['actor'], context, db=db)
            lineage = merge(lineage, value)
            if lineage == 'external':
                break
        db.execute('UPDATE sessions SET trust_lineage=? WHERE session_id=?', (lineage or 'external', sid))
        db.execute("UPDATE turns SET trust_lineage=? WHERE session_id=? AND state IN ('running','presenting')",
                   (lineage or 'external', sid))


def write_standing(store, session, issuer_id, *, summary=None, scope=None, service=None,
                   grant_id=None, revoke=False):
    """Host-only: called after the native adapter verified an explicit Owner reply."""
    from .actor_trust import service_lineage
    from .events.sdk import publish_local_event
    if service is not None and service_lineage(service) == 'external':
        raise ValueError('invalid_grant_service')
    if type(revoke) is not bool:
        raise ValueError('invalid_grant_update')
    with store.tx():
        if grant_id:
            row = store.db.execute('SELECT * FROM standing_grants WHERE grant_id=?', (grant_id,)).fetchone()
            if row is None or row['status'] != 'active':
                raise ValueError('standing_grant_not_active')
            if revoke:
                store.db.execute("UPDATE standing_grants SET status='revoked',rev=rev+1 WHERE grant_id=?", (grant_id,))
            else:
                if not isinstance(summary, str) or not summary.strip():
                    raise ValueError('grant_summary_required')
                store.db.execute('UPDATE standing_grants SET summary=?,scope=?,rev=rev+1 WHERE grant_id=?',
                                 (summary, dumps(_scope(scope)), grant_id))
        else:
            if revoke or not isinstance(summary, str) or not summary.strip():
                raise ValueError('grant_summary_required')
            grant_id = 'sg_' + uid()
            store.db.execute('''INSERT INTO standing_grants(grant_id,issuer_session_id,issuer_turn_id,
                caller_service,scope,summary) VALUES(?,?,?,?,?,?)''',
                             (grant_id, session.session_id, issuer_id, service, dumps(_scope(scope)), summary))
        row = store.db.execute('SELECT grant_id,rev,status FROM standing_grants WHERE grant_id=?', (grant_id,)).fetchone()
        publish_local_event(store, source='host.authority', type='standing_grant.changed',
                            subject=grant_id, payload=dict(row), event_id=f"{grant_id}:{row['rev']}")
        return dict(row)


def append_approved(store, sid, operation, fingerprint, summary):
    """Append only the operation explicitly selected by a native Owner reply."""
    value = task(store, sid)
    if not value or value['status'] != 'active' or value['scope'].get('readonly'):
        raise PermissionError('active_writable_task_grant_required')
    scope = value['scope']
    if 'operations' in scope and operation not in scope['operations']:
        # An approval can remember its exact input, not override task narrowing.
        raise PermissionError('approval_outside_grant_scope')
    approved = json.loads(store.db.execute('SELECT approvals FROM grants WHERE grant_id=?',
                                           (value['grant_id'],)).fetchone()[0])
    if fingerprint not in approved:
        approved.append(fingerprint)
        store.db.execute('UPDATE grants SET approvals=?,summary=?,rev=rev+1 WHERE grant_id=?',
                         (dumps(approved), value['summary'] + '\n' + summary, value['grant_id']))


def binding(store, sid):
    row = store.db.execute('''SELECT authority_origin,authority_grant,authority_readonly
                            FROM sessions WHERE session_id=?''', (sid,)).fetchone()
    return (json.loads(row[0]) if row[0] else None, row[1], bool(row[2])) if row else (None, None, False)


def envelope(store, sid, *, narrow=False):
    origin, grant, readonly = binding(store, sid)
    return dict(origin=origin, grant_id=grant, readonly=readonly or narrow)


def inherit(store, sid, value):
    """Accept only a host-built envelope. A bound instance cannot be replaced."""
    old_origin, old_grant, readonly = binding(store, sid)
    origin, grant = value.get('origin'), value.get('grant_id')
    if (old_origin is not None and origin != old_origin
            or old_grant is not None and grant != old_grant):
        raise PermissionError('authority_binding_conflict')
    if ((origin is not None and old_origin is None) or (grant and not old_grant)) and store.db.execute(
        'SELECT 1 FROM turns WHERE session_id=? LIMIT 1', (sid,)
    ).fetchone():
        raise PermissionError('authority_binding_requires_clean_session')
    store.db.execute('''UPDATE sessions SET authority_origin=?, authority_grant=?,authority_readonly=?
                       WHERE session_id=?''',
                     (dumps(origin) if origin is not None else None, grant, readonly or value.get('readonly', False), sid))


def _scope(value):
    if (not isinstance(value, dict) or set(value) - {'targets', 'operations', 'readonly', 'origin', 'workspace'}
            or ('readonly' in value and type(value['readonly']) is not bool)
            or ('workspace' in value and not isinstance(value['workspace'], str))):
        raise ValueError('invalid_grant_scope')
    for field in ('operations', 'targets'):
        if field in value and (not isinstance(value[field], list)
                               or not all(isinstance(x, str) and x for x in value[field])):
            raise ValueError('invalid_grant_scope')
    return dict(value)


def write_task(store, sid, tid, *, summary=None, scope=None, revoke=False):
    with store.tx():
        if turn_lineage(store, sid, tid) != 'owner':
            raise PermissionError('grant_owner_required')
        turn = store.db.execute('SELECT owner_input FROM turns WHERE turn_id=?', (tid,)).fetchone()
        origin, grant_id, _ = binding(store, sid)
        session = store.session(sid)
        if not grant_id and (not turn[0] or session.config.get('c2c_parent_session_id')):
            raise PermissionError('grant_issuer_required')
        if grant_id:
            row = store.db.execute('SELECT * FROM grants WHERE grant_id=?', (grant_id,)).fetchone()
            if not row or row['writer_session_id'] != sid:
                raise PermissionError('grant_readonly')
            if row['status'] == 'revoked':
                raise PermissionError('grant_revoked')
        else:
            row = None
        if revoke:
            if row is None:
                raise ValueError('grant_missing')
            store.db.execute("UPDATE grants SET status='revoked',rev=rev+1 WHERE grant_id=?", (grant_id,))
            # Older site ACL consumers verify an active lease directly. Revoke
            # those leases in the same transaction as the canonical grant.
            store.db.execute("""UPDATE leases SET active=0 WHERE active=1 AND session_id IN (
                SELECT session_id FROM sessions WHERE authority_grant=?)""", (grant_id,))
        else:
            if not isinstance(summary, str) or not summary.strip():
                raise ValueError('grant_summary_required')
            scope = _scope(scope if scope is not None else json.loads(row['scope']) if row else {})
            scope.pop('origin', None)
            if origin:
                scope['origin'] = origin
            if row:
                store.db.execute('UPDATE grants SET scope=?,summary=?,rev=rev+1 WHERE grant_id=?',
                                 (dumps(scope), summary, grant_id))
            else:
                grant_id = 'g_' + uid()
                store.db.execute('''INSERT INTO grants(grant_id,issuer_session_id,issuer_turn_id,
                    writer_session_id,trust_lineage,scope,summary) VALUES(?,?,?,?,'owner',?,?)''',
                                 (grant_id, sid, tid, sid, dumps(scope), summary))
                # The issuer is the only session allowed to bind its own existing history.
                store.db.execute('UPDATE sessions SET authority_grant=? WHERE session_id=?', (grant_id, sid))
        return task(store, sid)


def task(store, sid):
    _, grant_id, readonly = binding(store, sid)
    if not grant_id:
        return None
    row = store.db.execute('SELECT * FROM grants WHERE grant_id=?', (grant_id,)).fetchone()
    value = dict(row)
    value['scope'] = json.loads(value['scope'])
    if readonly:
        value['scope']['readonly'] = True
    value['grant_kind'] = 'task_grant'
    return value


def transfer_writer(store, old_sid, new_sid):
    _, grant_id, _ = binding(store, old_sid)
    if grant_id and binding(store, new_sid)[1] == grant_id:
        store.db.execute('UPDATE grants SET writer_session_id=? WHERE grant_id=? AND writer_session_id=?',
                         (new_sid, grant_id, old_sid))


def standing(store, sid, tid):
    lineage = turn_lineage(store, sid, tid)
    if lineage == 'owner':
        service = None
    elif lineage.startswith('service:'):
        service = lineage.removeprefix('service:')
    else:
        return []
    session = store.session(sid)
    origin, _, _ = binding(store, sid)
    address = origin or dict(platform=session.target.platform, channel=session.target.channel)
    result = []
    for row in store.db.execute("SELECT * FROM standing_grants WHERE caller_service IS ? AND status='active'", (service,)):
        item = dict(row)
        scope = item['scope'] = json.loads(item['scope'])
        if not scope_matches(scope, session, address):
            continue
        item.update(grant_kind='standing_grant', trust_lineage=lineage)
        result.append(item)
    return result


def scope_matches(scope, session, address):
    return (('workspace' not in scope or scope['workspace'] == session.workspace)
            and ('targets' not in scope or address['platform'] + ':' + address['channel'] in scope['targets']))


def allows(store, sid, tid, operation, *, target=None, required=False, readonly=False):
    origin, _, narrowed = binding(store, sid)
    if narrowed and not readonly and operation != 'c2c':
        return False
    value = task(store, sid)
    if value:
        scope = value['scope']
        if value['status'] != 'active' or (scope.get('readonly') and not readonly and operation != 'c2c'):
            return False
        session = store.session(sid)
        address = origin or dict(platform=session.target.platform, channel=session.target.channel)
        if not scope_matches(scope, session, address):
            return False
        if 'operations' in scope and operation not in scope['operations']:
            return False
        if target and 'targets' in scope and target.platform + ':' + target.channel not in scope['targets']:
            return False
    if required:
        return any(operation in item['scope'].get('operations', ()) and
                   (readonly or not item['scope'].get('readonly'))
                   for item in standing(store, sid, tid))
    return True


def projection(store, sid, tid):
    if turn_lineage(store, sid, tid) == 'external':
        return ''
    values = ([task(store, sid)] if binding(store, sid)[1] else []) + standing(store, sid, tid)
    lines = [f"[Host-Stamped Grant {v['grant_id']} | {v['trust_lineage']} | rev={v['rev']} | {v['status']}]\n"
             + dumps({'scope': v['scope'], 'summary': v['summary'] if v['status'] == 'active' else ''})
             for v in values]
    if binding(store, sid)[0]:
        lines.insert(0, '[Host-Stamped Origin] ' + dumps(binding(store, sid)[0]))
    return '\n'.join(lines)


def source_scope(store, sid):
    """Services using a task lease must use this target for source-based ACLs."""
    from dataclasses import asdict
    return binding(store, sid)[0] or {**asdict(store.session(sid).target), 'audience': None}
