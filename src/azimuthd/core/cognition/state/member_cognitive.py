"""Member records use independent self and governance CAS streams."""
from contextlib import contextmanager
import json
import re
import sqlite3

from azimuthd.core.policy.routes.route_view import configured_field_access

from azimuthd.core.cognition.projection.cognitive_projection import member_fields
from azimuthd.core.cognition.state.cognitive_store import CognitiveStore, digest, encode, readonly, record_revision
from azimuthd.core.policy.routes.hot_document import DocumentConflictError
from azimuthd.core.edge.ports.simple_schema import FieldValidator

RULE_ID = re.compile(r'rule:[a-zA-Z0-9_-]{1,64}\Z')


def state_for(config):
    value = config.get('cognitive')
    if isinstance(value, dict) and value.get('enabled') is True and config.get('state_dir'):
        return CognitiveStore(config['state_dir'], value.get('namespace', 'memory')).path
    return None


def _version(db, domain, member, layer):
    row = db.execute('SELECT version FROM member_versions WHERE domain=? AND member=? AND layer=?',
                     (domain, member, layer)).fetchone()
    return row[0] if row else 0


def _advance(db, key, expected):
    if type(expected) is not int or expected != _version(db, *key):
        raise DocumentConflictError('member version conflict')
    db.execute("""INSERT INTO member_versions VALUES (?,?,?,?)
       ON CONFLICT(domain,member,layer) DO UPDATE SET version=excluded.version""",
               (*key, expected + 1))
    return expected + 1


@contextmanager
def access(path, *, write=False):
    try:
        with CognitiveStore(path).connect(write=write) as db:
            yield db
    except (OSError, sqlite3.Error):
        raise PermissionError('member_store_unavailable') from None


def read_self(db, domain, member):
    return {(r['field'], r['situation']): json.loads(r['record'])
            for r in db.execute('''SELECT field,situation,record FROM member_self
                WHERE domain=? AND member=? ORDER BY field,situation''', (domain, member))}


def verify_online(ctx, payload):
    item = payload['source_item_id']
    evidence = ctx.source_items()
    quote = payload['quote']
    if (not evidence or f'{ctx.target.platform}:{evidence[-1].subject}' != ctx.grant.prompt_profile.actor
            or evidence[-1].item_id != item or ctx.latest_source_item_id() != item
            or not quote.strip() or quote not in evidence[-1].author_text):
        raise PermissionError('member_author_evidence_required')
    return evidence[-1]


def self_snapshot(path, domain, member, audience):
    if (audience.target_domain, audience.subject) != (domain, member):
        raise PermissionError('projection_unavailable')
    with access(path) as db:
        return _version(db, domain, member, 'self'), {
            key: record for key, record in read_self(db, domain, member).items()
            if record.get('tier') == audience.viewer_trust_tier}


def commit_self(path, domain, member, field, situation, record, ctx, item, expected):
    with access(path, write=True) as db:
        key = domain, member, 'self'
        prior = read_self(db, domain, member).get((field, situation))
        if _version(db, *key) != expected:
            raise DocumentConflictError('member version conflict')
        if prior == record:
            return expected
        if db.execute('SELECT 1 FROM member_evidence WHERE item=? AND field=? AND situation=?',
                      (item.item_id, field, situation)).fetchone():
            raise PermissionError('member_author_evidence_required')
        version = _advance(db, key, expected)
        db.execute("""INSERT INTO member_self VALUES (?,?,?,?,?)
            ON CONFLICT(domain,member,field,situation) DO UPDATE SET record=excluded.record""",
                   (domain, member, field, situation, encode(record)))
        db.execute('INSERT INTO member_evidence VALUES (?,?,?,?,?,?,?,?,?,NULL)',
                   (item.item_id, domain, member, ctx.session_id, ctx.turn_id, field, situation,
                    digest(item.author_text), 'pending'))
        record_revision(db, member, 'member_self', 'member preference change')
        return version


def reconcile(path, core_path, qa_path, limit=200):
    """Use the settled Core author input and its QA projection, never a final as evidence."""
    from azimuthd.core.authority.task_authority import historical_grant
    from azimuthd.tools.history.voice import inbox_text_matches

    with readonly(core_path) as core, readonly(qa_path) as qa, access(path, write=True) as db:
        checks = {'verified': 0, 'quarantined': 0}
        qa.execute('BEGIN')
        core.execute('BEGIN')
        review = list(db.execute("""SELECT * FROM member_evidence WHERE status='pending'
            ORDER BY coalesce(qa_event,0),rowid LIMIT ?""", (limit,)))
        for ev in review:
            row = core.execute('SELECT * FROM inbox WHERE item_id=?', (ev['item'],)).fetchone()
            if not row or row['state'] in ('queued', 'staged', 'processing'):
                continue
            match = qa.execute("""SELECT e.event_id,e.actor,e.text,e.attachments_json,e.kind,c.source_kind,c.channel_id
                FROM qa_events e JOIN conversations c USING(conv_id)
                WHERE e.conv_id=? AND e.source_event_key=? AND c.origin='core_im'""",
                               (ev['session'], 'inbox:' + ev['item'])).fetchone()
            if not match:
                continue
            trusted = json.loads(row['author_input'] or '{}').get('author_text', '')
            try:
                grant = historical_grant(core, ev['session'], ev['turn'])
            except PermissionError:
                grant = None
            platform = ev['domain'].partition(':')[0]
            valid = (grant and grant.prompt_profile.actor == f"{platform}:{ev['member']}"
                     and grant.allows_target(ev['domain']) and row['session_id'] == ev['session'] and row['turn_id'] == ev['turn']
                     and row['consumption_order'] is not None and row['actor'] == ev['member']
                     and row['kind'] == 'user' and match['kind'] == 'user'
                     and match['actor'] == ev['member']
                     and f"{match['source_kind']}:{match['channel_id']}" == ev['domain']
                     and digest(trusted) == ev['author_hash'] and inbox_text_matches(row, match))
            status = 'verified' if valid else 'quarantined'
            db.execute('UPDATE member_evidence SET status=?,qa_event=? WHERE item=? AND field=? AND situation=?',
                       (status, match['event_id'], ev['item'], ev['field'], ev['situation']))
            if not valid:
                record = read_self(db, ev['domain'], ev['member']).get((ev['field'], ev['situation']))
                if record and record.get('source_item_id') == ev['item']:
                    key = ev['domain'], ev['member'], 'self'
                    _advance(db, key, _version(db, *key))
                    record['status'] = 'quarantined'
                    db.execute('UPDATE member_self SET record=? WHERE domain=? AND member=? AND field=? AND situation=?',
                               (encode(record), ev['domain'], ev['member'], ev['field'], ev['situation']))
            checks[status] += 1
        return checks


def override_rows(db, domain, member, layer):
    row = db.execute('SELECT record FROM member_overrides WHERE domain=? AND member=? AND layer=?',
                     (domain, member, layer)).fetchone()
    return json.loads(row[0]) if row else []


def effective(path, domain, member, own_records, *, shared=(), defaults=(), tier):
    with access(path) as db:
        result = {}
        for rows in (defaults, shared, own_records, override_rows(db, domain, member, 'group'),
                     override_rows(db, domain, member, 'governance')):
            for record in rows:
                if record.get('tier', tier) != tier:
                    continue
                row = member_fields(record)
                result[row['axis'], row.get('situation', '')] = row
        return list(result.values())


def _payload_rows(body, axes):
    records = body.get('preferences')
    if not isinstance(records, list) or not records or len(records) > 32:
        raise ValueError('invalid preferences')
    result, seen = [], set()
    for r in records:
        if not isinstance(r, dict) or set(r) - {'axis', 'situation', 'value'} or not {'axis', 'value'} <= r.keys():
            raise ValueError('invalid preferences')
        axis, situation, value = r['axis'], r.get('situation', ''), r['value']
        if not isinstance(axis, str) or not isinstance(situation, str) or (axis, situation) in seen:
            raise ValueError('invalid preferences')
        if axis in axes:
            spec = axes[axis]
            if ((situation and situation not in spec.get('situations', ()))
                    or not FieldValidator(spec['value_schema']).is_valid(value)):
                raise ValueError('invalid preferences')
        elif not RULE_ID.fullmatch(axis) or situation or not isinstance(value, str) or not 0 < len(value) <= 2000:
            raise ValueError('invalid preferences')
        seen.add((axis, situation))
        result.append({'axis': axis, 'situation': situation, 'value': value, 'status': 'confirmed'})
    if len(encode(result).encode()) > 16384:
        raise ValueError('invalid preferences')
    return result


def _override(ctx, body):
    from azimuthd.core.policy.routes.route_view import require_enabled_route as route
    allowed = {'member', 'governance_layer'}
    if not ctx.readonly:
        allowed |= {'op', 'expected_version', 'preferences'}
    if set(body) - allowed:
        raise ValueError('invalid member override')
    member, layer = body['member'], body['governance_layer']
    if (not isinstance(member, str) or not 0 < len(member) <= 128 or any(c.isspace() for c in member)
            or layer not in ('group', 'governance')):
        raise ValueError('invalid member override')
    cfg = getattr(ctx.store, 'plugin_config', {})
    current = route(ctx.route_table, ctx.target)
    spec = current.get('member_preferences')
    audience = configured_field_access(current)
    path = state_for(cfg)
    if not path or not isinstance(spec, dict) or 'axes' not in spec:
        raise PermissionError('member_store_unavailable')
    key = ctx.target_domain, member, layer
    with access(path, write=not ctx.readonly) as db:
        if ctx.readonly:
            return {'version': _version(db, *key), 'preferences': [
                member_fields(r) for r in override_rows(db, *key) if r.get('tier') == audience]}
        op = body['op']
        if op == 'set':
            records = _payload_rows(body, spec['axes'])
        elif op == 'clear' and 'preferences' not in body:
            records = []
        else:
            raise ValueError('invalid member override')
        version = _advance(db, key, body['expected_version'])
        if records:
            db.execute("""INSERT INTO member_overrides VALUES (?,?,?,?)
                ON CONFLICT(domain,member,layer) DO UPDATE SET record=excluded.record""", (*key, encode([{**record, 'tier': audience} for record in records])))
        else:
            db.execute('DELETE FROM member_overrides WHERE domain=? AND member=? AND layer=?', key)
        record_revision(db, ctx.caller['sid'], 'member_override', 'local ' + op, diff={'task': ctx.authority.task_id})
        return {'version': version, 'preferences': records}


def register_overrides(registry=None):
    from azimuthd.core.authority.field_operations import operations
    registry = operations if registry is None else registry
    if 'member_override.read' not in registry.list_operations():
        args = 'member and governance_layer (group or governance).'
        example = {'member': 'M', 'governance_layer': 'group'}
        registry.register('member_override.read', readonly=True, handler=_override,
                          arguments=args, example=example)
        registry.register('member_override.write', readonly=False, handler=_override,
                          arguments=args + ' Supply expected_version and op: clear or set; '
                          'set requires preferences [{axis,value,situation?}] from the configured axes.',
                          example={**example, 'expected_version': 1, 'op': 'clear'})


def bind_route(config, host, route, target, table=None):
    """Resolve the storage location at the host boundary, never from route payloads."""
    if config.pop('_cognitive_member_state', None) is not None:
        config.pop('member_preferences', None)
    config.pop('_cognitive_member_share', None)
    config.pop('_cognitive_member_tier', None)
    config.pop('_cognitive_member_defaults', None)
    if config.pop('_cognitive_memory_policy_bound', False):
        config.pop('native_memory_policy', None)
    if (policy := route.get("native_memory_policy", host.get("native_memory_policy"))) is not None:
        from azimuthd.tools.history.native_memory import report
        report("", {"native_memory_policy": policy})
        config["native_memory_policy"] = policy
        config["_cognitive_memory_policy_bound"] = True
    path = state_for(host)
    config.pop('_cognitive_facet_state', None)
    if path and route.get('cognitive_facets') is True:
        config['_cognitive_facet_state'] = str(path)
        config['_cognitive_facets_bound'] = True
    member = route.get('member_preferences')
    if path and isinstance(member, dict) and 'axes' in member:
        config['member_preferences'] = {'axes': member['axes'], 'scope': target.channel}
        config['_cognitive_member_state'] = str(path)
        config['_cognitive_member_tier'] = configured_field_access(route)
        config['_cognitive_member_share'] = share_bindings(table, target)
        defaults = member.get('defaults', [])
        config['_cognitive_member_defaults'] = _payload_rows({'preferences': defaults}, member['axes']) if defaults else []



def share_bindings(table, target):
    """Only reciprocal, explicitly mapped domain pairs authorize desourced sharing."""
    from azimuthd.core.edge.ports.contracts import Target
    from azimuthd.core.policy.routes.route_view import route_key as key, require_enabled_route as route

    if table is None:
        return {}
    try:
        destination = route(table, target)
    except PermissionError:
        return {}
    spec = destination.get('member_preferences') or {}
    sharing = spec.get('share') or {}
    tag = sharing.get('community')
    if not tag or tag not in destination.get('tags', ()):
        return {}
    result = {}
    for source_domain, mapping in sorted((sharing.get('peers') or {}).items()):
        try:
            platform, channel = source_domain.split(':', 1)
            source = route(table, Target(platform, channel))
        except (PermissionError, ValueError):
            continue
        if source_domain == key(target) or configured_field_access(source) != configured_field_access(destination):
            continue
        relation = (source.get('member_preferences') or {}).get('share') or {}
        inverse = (relation.get('peers') or {}).get(key(target), {})
        if relation.get('community') != tag or tag not in source.get('tags', ()):
            continue
        for member, peer in sorted(mapping.items()):
            if peer and inverse.get(peer) == member:
                result.setdefault(member, []).append((source_domain, peer))
    return result


def shared_axes(path, peers, axes, *, tier='private'):
    # Cross-boundary projections only export structured enum/boolean values.
    # Do not serialize a source domain, source subject, quote or rule body.
    from azimuthd.core.cognition.state.member_preferences import _active
    permitted = tuple(a for a in axes if 'enum' in a.value_schema or a.value_schema.get('type') == 'boolean')
    with access(path) as db:
        flattened = {}
        for domain, peer in peers:
            records = read_self(db, domain, peer)
            verified = {(row['field'], row['situation'], row['item']) for row in db.execute(
                '''SELECT field,situation,item FROM member_evidence
                   WHERE domain=? AND member=? AND status='verified' ''', (domain, peer))}
            encoded = {encode(k): v for k, v in records.items() if v['status'] == 'confirmed' and v.get('tier') == tier
                       and (*k, v.get('source_item_id')) in verified}
            for record in _active(encoded, permitted):
                if not RULE_ID.fullmatch(record['axis']):
                    flattened.setdefault((record['axis'], record['situation']), []).append(record)
        return [records[0] for records in flattened.values()
                if all(r['value'] == records[0]['value'] for r in records[1:])]


def verify_current_binding(store, session, table, binding):
    from dataclasses import replace
    from azimuthd.core.policy.routes.route_view import require_enabled_route as route
    from azimuthd.core.cognition.state.member_preferences import binding_for

    config = dict(session.config)
    bind_route(config, getattr(store, 'plugin_config', {}), route(table, session.target),
               session.target, table)
    current = binding_for(replace(session, config=config))
    if not current or current != binding:
        raise PermissionError('member_binding_changed')
