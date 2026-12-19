"""Host-only, authenticated turn snapshots. A session is not an authority."""
import hmac
import json
import os
import secrets
import tempfile

from azimuthd.core.storage import task_authority as ledger
from azimuthd.tools.process import turn_records


def migrate(db):
    """Only bindings already present at cutover are eligible for one-time import."""
    ledger.import_native_identities(db)
    # Retire the obsolete schema without deleting any historical rows.
    for name in ('asset_versions', 'asset_projections', 'artifacts', 'asset_audit_log'):
        if db.execute("SELECT 1 FROM sqlite_schema WHERE type='table' AND name=?", (name,)).fetchone():
            db.execute(f'ALTER TABLE {name} RENAME TO archived_v24_{name}')
    db.execute("""CREATE TABLE IF NOT EXISTS obligation_grants(
        task_id TEXT PRIMARY KEY REFERENCES task_authority(task_id) ON DELETE CASCADE,
        grant_json TEXT NOT NULL, signature TEXT NOT NULL)""")
    db.execute("""CREATE TABLE IF NOT EXISTS turn_grants(
        turn_id TEXT PRIMARY KEY REFERENCES turn_task_authority(turn_id) ON DELETE CASCADE,
        revision INTEGER NOT NULL, grant_json TEXT NOT NULL, signature TEXT NOT NULL)""")
    # A live return may depend on a finished worker and its finished writer.
    # Mark only actual same-task delivery ancestors for one-time reconstruction.
    db.execute("""WITH RECURSIVE live_inputs AS (
        SELECT item_id,source_context,source_key FROM inbox
        WHERE state IN ('preparing','queued','staged','processing','unknown') AND state!='unknown'
        UNION ALL
        SELECT item_id,source_context,source_key FROM inbox WHERE state='buffered'
    ), source_turns(turn_id) AS (
        SELECT json_extract(d.request,'$.source_turn_id') FROM live_inputs i
        CROSS JOIN deliveries d ON d.delivery_id=coalesce(json_extract(i.source_context,'$.delivery_id'),
            CASE WHEN i.source_key LIKE 'delivery:%' THEN substr(i.source_key,10) END)
            AND d.target_item=i.item_id
        UNION ALL
        SELECT json_extract(request,'$.source_turn_id') FROM deliveries WHERE state < 'delivered'
        UNION ALL
        SELECT json_extract(request,'$.source_turn_id') FROM deliveries
        WHERE state > 'delivered' AND state < 'failed'
        UNION ALL
        SELECT json_extract(request,'$.source_turn_id') FROM deliveries WHERE state > 'failed'
    ), needed(turn_id,task_id) AS (
        SELECT turn_id,task_id FROM turn_task_authority JOIN turns USING(turn_id)
        WHERE state IN ('running','presenting') OR turn_id IN (SELECT turn_id FROM source_turns)
        UNION
        SELECT src.turn_id,src.task_id FROM needed n
        CROSS JOIN turns t ON t.turn_id=n.turn_id
        CROSS JOIN inbox i ON i.session_id=t.session_id AND i.turn_id=n.turn_id
            AND i.kind='c2c' AND i.mode!='passive'
        CROSS JOIN deliveries d ON d.delivery_id=json_extract(i.source_context,'$.delivery_id')
            AND d.target_item=i.item_id AND d.mode='c2c'
        CROSS JOIN turn_task_authority src ON src.turn_id=json_extract(d.request,'$.source_turn_id')
            AND src.task_id=n.task_id
    ) INSERT OR IGNORE INTO turn_grants SELECT turn_id,0,'','' FROM needed""")
    db.execute("""UPDATE leases SET active=0 WHERE active AND NOT EXISTS(
        SELECT 1 FROM turns t JOIN turn_grants g USING(turn_id)
        WHERE t.turn_id=leases.task_id AND t.session_id=leases.session_id AND t.state='running')""")
    # Canonical audience is persisted once, not inferred from speakers.
    from azimuthd.core.policy.routes.route_view import migrate_route_access
    for sid, raw in db.execute("SELECT session_id,json_extract(data,'$.config') FROM sessions"):
        config = json.loads(raw or '{}')
        if not ({'public', 'semi_public', 'turn_grant', 'trust_tier'} & config.keys()
                or config.get('scope') in ('public', 'semi_public')):
            continue
        config.pop('turn_grant', None)
        migrate_route_access(config)
        db.execute("UPDATE sessions SET data=json_set(data,'$.config',json(?)) WHERE session_id=?",
                   (json.dumps(config, ensure_ascii=False), sid))


def _key(store):
    key = getattr(store, '_turn_signing_key', None)
    if key is not None:
        return key
    if store.path == ':memory:':
        key = secrets.token_bytes(32)
    else:
        path = turn_records.key_path(store.path)
        if not path.exists() and not getattr(store, 'historical', False):
            # Publish once even when several workers start together.
            with tempfile.NamedTemporaryFile(dir=path.parent) as tmp:
                tmp.write(secrets.token_bytes(32))
                tmp.flush()
                os.fsync(tmp.fileno())
                try:
                    os.link(tmp.name, path)
                except FileExistsError:
                    pass
        key = turn_records.read_key(path)
    store._turn_signing_key = key
    return key


def _sign(store, *values):
    return turn_records.digest(_key(store), *values)


def seal_native_roles(store, fact):
    """Bind a host resolver's result to one original platform event."""
    return {**fact, 'signature': _sign(store, 'native-roles', fact)}


def native_roles(store, fact, *, actor, field, source_key, created):
    if not isinstance(fact, dict):
        return frozenset()
    checked = fact.get('checked_at')
    signature = fact.get('signature')
    if (fact.get('actor') != actor or fact.get('field') != field or fact.get('source_key') != source_key
            or not isinstance(checked, (int, float)) or not 0 < checked <= created
            or not isinstance(signature, str) or not signature.isascii()):
        return frozenset()
    payload = {k: v for k, v in fact.items() if k != 'signature'}
    if not hmac.compare_digest(signature, _sign(store, 'native-roles', payload)):
        return frozenset()
    return frozenset(payload['roles'])


def _seal_record(store, sid, tid, task, payload):
    db = store.db
    if not db.in_transaction or ledger.turn(db, sid, tid) != task:
        raise PermissionError('turn_binding_mismatch')
    raw = json.dumps(payload, separators=(',', ':'), sort_keys=True)
    db.execute("""INSERT INTO turn_grants VALUES(?,?,?,?)
        ON CONFLICT(turn_id) DO UPDATE SET revision=excluded.revision,
            grant_json=excluded.grant_json,signature=excluded.signature""",
        (tid, task.revision, raw, turn_records.signature(_key(store), sid, tid, task, raw)))


def retire(store, sid, tid, task, previous):
    """Keep authenticated history across a task revision, with no live grant."""
    _seal_record(store, sid, tid, task, {**previous.to_dict(), '_retired': True})
    store.db.execute('UPDATE leases SET active=0 WHERE task_id=? AND active', (tid,))


def sign(store, sid, tid, task, grant):
    _seal_record(store, sid, tid, task, grant.to_dict())
    return grant


def bind(store, session, tid, task, grant):
    if not store.db.in_transaction:
        raise RuntimeError('turn_binding_requires_transaction')
    ledger.bind_turn(store.db, tid, task)
    store.db.execute('UPDATE leases SET active=0 WHERE session_id=? AND active', (session.session_id,))
    return sign(store, session.session_id, tid, task, grant)


def _snapshot(store, sid, tid):
    from azimuthd.core.authority.grant import TurnGrant
    record = turn_records.snapshot(store.db, sid, tid, key=lambda: _key(store), task_type=ledger.TaskAuthority)
    if record is not None:
        task, payload = record
        retired = payload.pop('_retired', False)
        return task, TurnGrant.from_dict(payload), retired


def evidence(store, sid, tid):
    """Authenticate a materialized record without importing or issuing a grant."""
    record = _snapshot(store, sid, tid)
    if record is None:
        raise PermissionError('turn_grant_missing')
    return record


def current_snapshot(store, sid, tid):
    """Check the binding without importing a pending pre-signature turn."""
    from azimuthd.core.authority.field_policy import require_current_binding
    record = _snapshot(store, sid, tid)
    require_current_binding(store, store.session(sid))
    if record is None:
        return None
    task, grant, retired = record
    if retired:
        raise PermissionError('inactive_field')
    require_enabled(store, task)
    return grant


def read(store, sid, tid):
    grant = current_snapshot(store, sid, tid)
    return grant if grant is not None else _import(store, sid, tid)


def require_enabled(store, task):
    if task and task.origin_actor.startswith('service:'):
        from azimuthd.core.authority.identity.service_auth import registered_service
        table = getattr(store, 'event_route_table', None)
        registered_service({**getattr(table, 'root', {}), **getattr(store, 'plugin_config', {})},
                           task.origin_actor.partition(':')[2])


def _import(store, sid, tid):
    from azimuthd.core.authority.task_authority import imported_grant
    with store.tx():
        if not store.db.execute("SELECT 1 FROM turn_grants WHERE turn_id=? AND revision=0 AND signature='' AND grant_json=''",
                                (tid,)).fetchone():
            # A concurrent opener may have finished the import under the lock.
            if store.db.execute("SELECT 1 FROM turn_grants WHERE turn_id=? AND revision>0", (tid,)).fetchone():
                return read(store, sid, tid)
            raise PermissionError('turn_grant_invalid')
        task = ledger.turn(store.db, sid, tid)
        grant = imported_grant(store, store.session(sid), tid, task)
        for token, raw in store.db.execute('SELECT token,context FROM leases WHERE session_id=? AND task_id=? AND active',
                                          (sid, tid)).fetchall():
            context = seal(store, sid, tid, token, json.loads(raw))
            store.db.execute('UPDATE leases SET context=? WHERE token=?', (json.dumps(context), token))
        return sign(store, sid, tid, task, grant)


def seal(store, sid, tid, token, context):
    payload = {k: v for k, v in context.items() if k not in ('turn_grant', 'lease_signature')}
    return dict(payload, lease_signature=_sign(store, 'lease', sid, tid, token, payload))


def verify(store, row):
    context = json.loads(row['context'])
    signature = context.pop('lease_signature', '')
    if not hmac.compare_digest(signature, _sign(store, 'lease', row['session_id'], row['task_id'], row['token'], context)):
        raise PermissionError('task_lease_invalid')
    return context


def capture(store, db, task, grant):
    if ledger.get_or_create(db, task) != task:
        raise ValueError('obligation_binding_mismatch')
    raw = json.dumps(grant.to_dict(), separators=(',', ':'), sort_keys=True)
    signature = _sign(store, 'obligation', task.task_id, task.origin_actor, task.origin_field, raw)
    db.execute("INSERT OR IGNORE INTO obligation_grants VALUES(?,?,?)", (task.task_id, raw, signature))
    if ceiling(store, task, db=db) != grant:
        raise ValueError('obligation_ceiling_mismatch')
    return task


def ceiling(store, task, *, db=None):
    from azimuthd.core.authority.grant import TurnGrant
    if db is None:
        db = getattr(store, 'db', None)
    if db is None:
        return None
    row = db.execute("SELECT grant_json,signature FROM obligation_grants WHERE task_id=?", (task.task_id,)).fetchone()
    if not row:
        return None
    expected = _sign(store, 'obligation', task.task_id, task.origin_actor, task.origin_field, row[0])
    if not hmac.compare_digest(expected, row[1]):
        raise PermissionError('obligation_grant_invalid')
    return TurnGrant.from_dict(json.loads(row[0]))
