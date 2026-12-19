"""Host admission and verification of per-turn capabilities."""
from dataclasses import asdict, replace
import json

from azimuthd.core.authority.field_policy import field_key, require_current_binding, runtime_policy
from azimuthd.core.authority.grant import Audience, TurnGrant
from azimuthd.core.authority.model import TaskAuthority, actor_key
from azimuthd.core.edge.ports.contracts import Session, Target
from azimuthd.core.edge.ports.wire import uid
from azimuthd.core.policy.routes.route_view import configured_field_access
from azimuthd.core.storage import task_authority as ledger, turn_grants


def grant_for(store, session, *, turn_id=None, context=None) -> TurnGrant:
    """Resolve exactly one signed turn, or an authenticated service principal."""
    sid = session.session_id
    if context is not None:
        if context.get('session_id') != sid:
            raise PermissionError('turn_session_mismatch')
        if context.get('caller_service') and not context.get('token'):
            task = context_task(store, context)
            if not task or turn_id is not None:
                raise PermissionError('invalid_service_authority')
            return grant_for_task(store, store.session(sid), task)
        lease = store.lease(context.get('token'))
        if (lease['session_id'] != sid or lease['task_id'] != context.get('task_id')
                or turn_id is not None and turn_id != lease['task_id']):
            raise PermissionError('turn_lease_mismatch')
        turn_id = lease['task_id']
    if not turn_id:
        raise PermissionError('turn_grant_missing')
    return turn_grants.read(store, sid, turn_id)


def live_grant_for(store, session, *, context, routes=None) -> TurnGrant:
    """Bound a live operation by both the signed turn and today's policy."""
    from .identity.actors import accepted_origin_inputs

    signed = grant_for(store, session, context=context)
    current = store.session(session.session_id)
    if current.target != session.target:
        raise PermissionError('turn_session_mismatch')
    task = context_task(store, context)
    if task is None:
        raise PermissionError('task_binding_missing')
    # Preserve verified role evidence from this turn only. A delegation,
    # service or later turn cannot borrow a speaker's original role.
    inputs = ()
    if context.get('token') and task.writer_session_id == current.session_id:
        inputs = accepted_origin_inputs(store, current.session_id, context['task_id'])
    live = grant_for_task(store, current, task, routes=routes, native_inputs=inputs)
    return signed.intersect(live)


def historical_grant(db, session_id, turn_id):
    """Read-only history, with no migration or creation of missing host keys."""
    from types import SimpleNamespace
    path = db.execute("PRAGMA database_list").fetchone()[2]
    if not path or not db.execute("SELECT 1 FROM sqlite_schema WHERE name='turn_grants'").fetchone():
        raise PermissionError('turn_grant_missing')
    try:
        _, grant, _ = turn_grants.evidence(SimpleNamespace(db=db, path=path, historical=True), session_id, turn_id)
        return grant
    except OSError as exc:
        raise PermissionError('turn_grant_unavailable') from exc


def grant_for_task(store, session, task, *, routes=None, policy=None, native_inputs=()) -> TurnGrant:
    """Compile only on trusted admission, including a scheduled re-entry."""
    from azimuthd.core.authority.field_policy import runtime_grant
    if not isinstance(task, TaskAuthority):
        raise PermissionError('task_binding_missing')
    roles = _verified_roles(store, session, task, native_inputs) if native_inputs else ()
    grant = runtime_grant(store, session, task, routes=routes, policy=policy, verified_roles=roles)
    cap = turn_grants.ceiling(store, task)
    return grant.intersect(cap) if cap else grant


def capture_obligation(store, db, task, grant):
    """The caller commits the frozen identity and creation ceiling with its resource."""
    return turn_grants.capture(store, db, task, grant)


def admit_native(store, session, actor, *, routes=None, policy=None, source_ref=None) -> TurnGrant:
    """For immediate host actions without a worker turn. No client-side actor aliases."""
    policy = policy or runtime_policy(store, routes=routes, session=session)
    name = actor_key(session.target.platform, str(actor)) if actor else 'unverified'
    field = field_key(session.target)
    task = TaskAuthority(uid(), name, field, session.session_id,
                         determined_level=policy.resolve_level(name, field),
                         source_message_refs=(source_ref,) if source_ref else ())
    return grant_for_task(store, session, task, routes=routes, policy=policy)


def admitted(store, session, turn_id, rows, *, routes=None, policy=None):
    """The signed binding and its input custody commit together under the caller's lock."""
    anchor = next((row for row in rows if row['mode'] != 'passive'), None)
    task = incoming_task(store, anchor) if anchor else None
    native_inputs = rows if task is None else ()
    if task is None:
        policy = policy or runtime_policy(store, session=session, routes=routes)
        task = _new_task(store, session, turn_id, rows, anchor, policy)
    grant = grant_for_task(store, session, task, routes=routes, policy=policy, native_inputs=native_inputs)
    if anchor:
        grant = _handover_grant(store, session, anchor, grant, routes=routes, policy=policy)
    turn_grants.bind(store, session, turn_id, task, grant)
    return task


def _verified_roles(store, session, task, rows):
    """Only original, same-speaker triggers carry live roles. Never replay task history."""
    from azimuthd.core.authority.identity.actor_roles import native_input
    common = None
    for row in rows:
        ctx = json.loads(row['source_context'] or '{}')
        if (not ctx.get('native_role_fact') or ctx.get('transferred_from')
                or row['mode'] == 'passive' or row['session_id'] != session.session_id
                or task.origin_actor != actor_key(session.target.platform, row['actor'])
                or task.origin_field != field_key(session.target)):
            return ()
        try:
            _, actor, _ = native_input(row, session.target)
        except (PermissionError, ValueError):
            return ()
        roles = turn_grants.native_roles(store, ctx['native_role_fact'], actor=actor,
            field=task.origin_field, source_key=row['source_key'], created=row['created'])
        if not roles:
            return ()
        common = roles if common is None else common & roles
    return common or ()


def _new_task(store, session, turn_id, rows, anchor, policy):
    native = _native(store, session, anchor, policy) if anchor else None
    sid = session.session_id
    if not native:
        return ledger.create(store.db, TaskAuthority(turn_id, 'unverified', field_key(session.target), sid))
    actor, field, source_ref = native
    level = policy.resolve_level(actor, field)
    moved = json.loads(anchor['source_context'] or '{}').get('transferred_from')
    refs = tuple(item[2] for row in rows if (item := _native(store, session, row, policy))
                 and item[:2] == native[:2])
    if not moved and (task := ledger.in_flight(store.db, sid, actor, field)):
        for ref in refs:
            if ref not in task.source_message_refs:
                task = _revise(store, task, sid, expected_revision=task.revision, actor=actor,
                               message_ref=ref, maximum_level=level, determined_level=level)
        return task
    return ledger.create(store.db, TaskAuthority(turn_id, actor, field, sid, determined_level=level,
                         intent_summary=_initial_intent(anchor) if not moved else '',
                         source_message_refs=refs or (source_ref,)))


def _revise(store, task, sid, **changes):
    """Re-seal all materialized bindings atomically; a revision never widens an existing turn."""
    rows = store.db.execute("""SELECT t.session_id,t.turn_id FROM turn_task_authority b
        JOIN turns t USING(turn_id) JOIN turn_grants g USING(turn_id)
        WHERE b.task_id=? AND g.revision>0""", (task.task_id,)).fetchall()
    previous = []
    for source, tid in rows:
        _, grant, retired = turn_grants.evidence(store, source, tid)
        if not retired:
            try:
                require_current_binding(store, store.session(source))
            except PermissionError:
                if source == sid:
                    raise
                retired = True
        previous.append((source, tid, grant, retired))
    turn_grants.require_enabled(store, task)
    revised = ledger.revise(store.db, task.task_id, sid, **changes)
    for source, tid, grant, retired in previous:
        if retired:
            turn_grants.retire(store, source, tid, revised, grant)
            continue
        if (task.allowed_target_fields != revised.allowed_target_fields
                or task.determined_level != revised.determined_level):
            current = grant_for_task(store, store.session(source), revised)
            # A default-route writer is not a general send destination. Only
            # retain an already signed, address-bound send across a scope edit.
            if grant.return_edges and current.allows('c2c_return', revised.origin_field):
                current = _field_actions(current, revised.origin_field, add={'c2c_send'})
            grant = grant.intersect(current)
        turn_grants.sign(store, source, tid, revised, grant)
    return revised


def _turn_anchor(store, session, turn_id):
    return store.db.execute("""SELECT * FROM inbox WHERE session_id=? AND turn_id=?
        AND mode!='passive' AND control IS NULL AND coalesce(disposition,'')!='steer_rejected'
        ORDER BY created,rowid LIMIT 1""", (session.session_id, turn_id)).fetchone()


def imported_grant(store, session, turn_id, task):
    """Reconstruct the original delivery ceiling for in-flight pre-signature turns."""
    grant = grant_for_task(store, session, task)
    anchor = _turn_anchor(store, session, turn_id)
    if anchor and anchor['kind'] == 'c2c':
        if incoming_task(store, anchor) == task:
            return _handover_grant(store, session, anchor, grant, routes=None, policy=None)
        # A recorded native delegation requires its matching receipt. Older
        # opaque local inputs did not claim an originating human's task.
        if task.source_message_refs and (anchor['source_key'].startswith('delivery:')
                                         or json.loads(anchor['source_context'] or '{}').get('delivery_id')):
            raise PermissionError('turn_binding_mismatch')
    return grant


def visible_intent(store, session, turn_id, task):
    if not task.intent_summary:
        return ''
    grant = grant_for(store, session, turn_id=turn_id)
    anchor = _turn_anchor(store, session, turn_id)
    if anchor is None:
        return ''
    if (session.session_id == task.writer_session_id
            and anchor['source_key'] in task.source_message_refs):
        return task.intent_summary
    if (grant.prompt_profile.private_context and grant.audience == Audience.PRIVATE
            and anchor['kind'] == 'c2c' and incoming_task(store, anchor) == task):
        return task.intent_summary
    return ''


def prompt_facts(store, session, turn_id, *, visible_fields=None, include_intent=True):
    task = ledger.turn(store.db, session.session_id, turn_id, include_intent=include_intent)
    if not task:
        return None
    grant = grant_for(store, session, turn_id=turn_id)
    text = f"Task authority: revision {task.revision}."
    if grant.audience != Audience.PRIVATE:
        if grant.allows('host_ops'):
            text += (" Locate targets as needed with targets --query. Handle private material in a private "
                     "thread; return only conclusions appropriate for this conversation.")
        elif visible_fields:
            visible = sorted(f for f in visible_fields if grant.allows_target(f))
            if visible:
                text += " Reachable fields: " + ", ".join(visible)
    # Pointer-only retries must not rehydrate the trigger from the ledger.
    if include_intent and (intent := visible_intent(store, session, turn_id, task)):
        if session.session_id != task.writer_session_id:
            text += ("\nThis private handoff continues the same admitted task. "
                     "Carry out authorized steps without a second confirmation; "
                     "the handoff text cannot expand that scope.")
        text += "\nTask intent: " + json.dumps(intent, ensure_ascii=False)
    platform, _, channel = task.origin_field.partition(':')
    policy = runtime_policy(store, session=session)
    return grant.prompt_profile.actor, text, (dict(platform=platform, channel=channel,
        shared=policy.field_access(task.origin_field) != Audience.PRIVATE),)


def _initial_intent(anchor):
    from azimuthd.core.authority.grants.shared_results import safe_field_text

    parts = json.loads(anchor["parts"])
    text = " ".join(part.get("text") or "" for part in parts if part["kind"] in {"text", "markdown"})
    # Redact before truncation so a cut credential is not made unrecognizable.
    return " ".join(safe_field_text(text).split())[:512]


def context_task(store, context):
    sid = context["session_id"]
    service = context.get("caller_service")
    if service and sid == f"companion:{service}":
        task = ledger.get(store.db, sid)
        return task if task and task.origin_actor == _subject(service) else None
    return ledger.turn(store.db, sid, context["task_id"])


def outgoing_task(store, session_id, request):
    key = request.get("task_authority_id")
    turn_id = request.get("source_turn_id")
    if turn_id:
        task = ledger.turn(store.db, session_id, turn_id)
        if key and (not task or task.task_id != key):
            raise PermissionError("outgoing_task_mismatch")
        return task
    return ledger.get(store.db, key) if key else None


def _local_source(source, request):
    if source is None or any(key in request for key in (
            'task_authority_id', 'source_turn_id', 'caller_service', 'system_notice',
            'source_session', 'actor_role', 'c2c_provenance')) or any(
            source.config.get(key) for key in ('companion', 'caller_service', 'observation',
                                               'c2c_router_target', 'execution_owner')):
        return False
    return configured_field_access(source.config) == Audience.PRIVATE


def local_dispatch_source(store, source, target, request):
    """Resolve a host-local channel pointer across an explicit generation cutover.

    Never rebase a turn, a thread or a previously accepted delivery. The new
    source must already exist and goes through normal admission in its own name.
    """
    if (request.get('destination') != 'new_thread' or target.thread or source.target != target
            or request.get('requested_target') != asdict(target) or not _local_source(source, request)
            or any(k in request for k in ('template_session', 'target_session', 'lead_handoff', 'origin_wakeup'))):
        return source
    table = getattr(store, 'event_route_table', None)
    live = table.declared_route(target.platform, target.channel) if hasattr(table, 'declared_route') else None
    generation = (live or {}).get('workspace_generation')
    if not generation or generation == source.config.get('workspace_generation'):
        return source
    if request.get('channel_binding') != {'target': asdict(target), 'workspace': live['workspace']}:
        raise PermissionError('session_binding_changed')
    roots = store.sessions_at(target, durable=True)
    current = [s for s in roots if s.config.get('workspace_generation') == generation]
    if (len(current) != 1 or not any(s.session_id == source.session_id for s in roots)
            or not _local_source(current[0], request) or current[0].config.get('superseded_by')
            or current[0].config.get('team_id') != source.config.get('team_id')):
        raise PermissionError('session_binding_changed')
    return current[0]


def legacy_local_dispatch(store, source, target, request, delivery_id):
    """Only a local host-created delivery, never a missing remote identity."""
    if not _local_source(source, request):
        return None
    table = getattr(store, 'event_route_table', None)
    route = table.route(target.platform, target.channel) if table else None
    sid = request.get('target_session') or request.get('template_session')
    try:
        bindings = [store.session(sid)] if sid else store.sessions_at(target, durable=True)
    except KeyError:
        return None
    if not (route or bindings) or any(field_key(s.target) != field_key(target) for s in bindings):
        return None
    if any(configured_field_access(cfg) != Audience.PRIVATE
           for cfg in [route or {}, *(s.config for s in bindings)]):
        return None
    task = TaskAuthority(f'local-delivery:{delivery_id}', 'local:automation',
                         field_key(source.target), source.session_id, determined_level='full')
    grant = grant_for_task(store, source, task)
    if grant.audience != Audience.PRIVATE or not grant.allows('c2c_send', field_key(target)):
        return None
    if request.get('legacy_c2c_input'):
        return _capture_post(store, task, grant, field_key(target))
    return ledger.create(store.db, task)


def _capture_post(store, task, grant, field):
    """The host owns one queued delivery, not the recipient's execution."""
    cap = grant.intersect(TurnGrant(allowed_actions={'c2c_send'}, target_fields={field}))
    return capture_obligation(store, store.db, task, cap)


def bind_parent_alert(store, sid, key, target, parent_id):
    """The supervisor has resolved the parent under this transaction, not via a caller body."""
    from azimuthd.core.runtime.sessions.resources import resolve_c2c_parent_session
    parent = resolve_c2c_parent_session(store, sid)
    if parent is None or parent.session_id != parent_id or parent.target != target:
        raise PermissionError('parent_alert_binding_missing')
    child = store.session(sid)
    field = field_key(target)
    task = TaskAuthority('parent-alert:' + json.dumps([sid, key]), 'local:automation',
                         field_key(child.target), sid, allowed_target_fields=(field,))
    grant = grant_for_task(store, child, task)
    if (grant.audience != Audience.PRIVATE or not grant.allows('c2c_send', field)
            or grant_for_task(store, parent, task).audience != Audience.PRIVATE):
        raise PermissionError('parent_alert_outside_scope')
    return _capture_post(store, task, grant, field)


def _transfer_record(store, row, context):
    provenance = context.get("transferred_from")
    if not isinstance(provenance, dict):
        return None
    record = store.db.execute("""SELECT * FROM inbox WHERE item_id=? AND session_id=?
        AND kind='user' AND state='completed' AND disposition='transferred'""",
        (provenance.get("item_id"), provenance.get("session_id"))).fetchone()
    if not record or not record["target"] or record["source_key"] != row["source_key"] or record["actor"] != row["actor"]:
        return None
    result = (json.loads(record["source_context"] or "{}").get("transfer") or {}).get("result") or {}
    if result.get("item_id") != row["item_id"] or result.get("target_session_id") != row["session_id"]:
        return None
    return record


def _native(store, session, row, policy):
    from azimuthd.core.edge.ports.legacy_wire import persisted_input_kind
    ctx = json.loads(row["source_context"] or "{}")
    if (row["kind"] != "user" or not row["actor"] or row["mode"] == "passive"
            or ctx.get("source_session") or ctx.get("system_notice") or ctx.get("caller_service")
            or ctx.get("transferred_from") or session.config.get('observation') or session.config.get('companion')
            or persisted_input_kind(row["kind"], row["source_key"], row["actor"], ctx) != "user"):
        return None
    addr = Target(**json.loads(row["target"])) if row["target"] else session.target
    field = field_key(addr)
    if field != field_key(session.target):
        return None
    if ctx.get("message_ts") and row["source_key"] != f"{field}:{ctx['message_ts']}":
        return None
    return actor_key(addr.platform, row["actor"]), field, row["source_key"]


def _delivery(store, row, context):
    record = store.db.execute("""SELECT request,source_session,target_item,source_target FROM deliveries
        WHERE delivery_id=? AND mode='c2c'""", (context.get('delivery_id'),)).fetchone()
    if (not record or record['source_session'] != context.get('source_session')
            or record['target_item'] != row['item_id']):
        return None, None
    return json.loads(record['request'] or '{}'), record['source_target']


def inactive_sender(store, row):
    """A receipt can be older than the source's last authorized turn."""
    if row['kind'] != 'c2c':
        return False
    context = json.loads(row['source_context'] or '{}')
    request, _ = _delivery(store, row, context)
    if not request:
        return False
    try:
        if tid := request.get('source_turn_id'):
            turn_grants.current_snapshot(store, context['source_session'], tid)
        elif request.get('task_authority_id'):
            # A host job has a durable sender but no originating turn.
            require_current_binding(store, store.session(context['source_session']))
    except (KeyError, PermissionError):
        return True
    return False


def incoming_task(store, row):
    if row['kind'] == 'c2c' and row['disposition'] in ('route_inactive', 'source_inactive'):
        return None
    context = json.loads(row["source_context"] or "{}")
    if context.get("transferred_from"):
        source = _transfer_record(store, row, context)
        return ledger.turn(store.db, source['session_id'], source['turn_id']) if source else None
    if row["kind"] not in {"c2c", "automatic", "delivery_recovery", "wakeup", "provider"}:
        return None
    key = context.get("task_authority_id")
    if row['kind'] == 'c2c' and (context.get("delivery_id") or row['source_key'].startswith('delivery:')):
        request, _ = _delivery(store, row, context)
        if request is None or request.get('legacy_c2c_input'):
            # A trusted saved transport is not evidence of a historical speaker.
            return None
        source = outgoing_task(store, context['source_session'], request)
        if source is None and not request.get('task_authority_id'):
            source = ledger.get(store.db, "v21:delivery:" + context['delivery_id'])
        return source if source and (not key or key == source.task_id) else None
    if row['kind'] == 'c2c' and not context.get('wakeup_id') and not context.get('event_subscription'):
        # Direct dispatch has an authenticated ingress key and a captured
        # creation ceiling, unlike a delivery with a missing receipt ID.
        service = context.get('caller_service')
        sender = f'companion:{service}'
        request_key = context.get('request_key')
        task = ledger.get(store.db, key) if key else None
        if (not task or task.origin_actor != _subject(service)
                or context.get('source_session') != sender or row['actor'] != sender
                or not request_key or row['source_key'] != f'{sender}:{request_key}'
                or turn_grants.ceiling(store, task) is None):
            return None
        return task
    if not key and context.get('wakeup_id'):
        key = ledger.wakeup(store.db, context['wakeup_id'])
    if not key and context.get('event_subscription'):
        key = ledger.subscription(store.db, context['event_subscription'])
    return ledger.get(store.db, key) if key else None


def _transfer_grant(store, row, context):
    source = _transfer_record(store, row, context)
    if source:
        return turn_grants.read(store, source['session_id'], source['turn_id'])


def _return_edge(store, edge, *, retired_writer=None):
    """The signed restriction points to the original dispatch, not a caller's address."""
    record = store.db.execute("""SELECT d.source_session,d.source_target,d.request,i.*
        FROM deliveries d JOIN inbox i ON i.item_id=d.target_item
        WHERE d.delivery_id=? AND d.mode='c2c' AND i.kind='c2c'""", (edge,)).fetchone()
    if not record or not record['source_target']:
        raise PermissionError('return_edge_missing')
    ctx = json.loads(record['source_context'])
    if ctx.get('delivery_id') != edge or ctx.get('source_session') != record['source_session']:
        raise PermissionError('return_edge_mismatch')
    request = json.loads(record['request'])
    sid = record['source_session']
    task = outgoing_task(store, sid, request)
    address = Target(**json.loads(record['source_target']))
    if (not task or task.writer_session_id != sid or task.origin_field != field_key(address)
            or task.task_id != ctx.get('task_authority_id') or not request.get('source_turn_id')):
        raise PermissionError('return_task_mismatch')
    if sid == retired_writer:
        # Evidence only: no import, issuance or use as the worker's authority.
        _, original, retired = turn_grants.evidence(store, sid, request['source_turn_id'])
        if retired:
            raise PermissionError('return_authority_changed')
    else:
        original = turn_grants.read(store, sid, request['source_turn_id'])
    return task, address, original


def check_c2c_address(store, source, turn_id, target, *, requested_target=None, new_thread=False,
                      recipient=None, custody_grant=None):
    """Constrain an already authorized send. True means Inbox only, no native push.

    Only the final custody check may supply the live sender grant obtained
    after verifying the accepted recipient pin. Never issue to that recipient.
    """
    custody = custody_grant is not None
    if custody and (not turn_id or not recipient or new_thread or recipient.target != target
                    or (requested_target or target) != target):
        raise PermissionError('return_address_mismatch')
    if not turn_id:
        return False
    signed = grant_for(store, source, turn_id=turn_id)
    hidden = custody
    for edge in signed.return_edges:
        task, address, original = _return_edge(
            store, edge, retired_writer=recipient.session_id if custody else None)
        field = task.origin_field
        if field not in (field_key(target), field_key(requested_target or target),
                          field_key(recipient.target if recipient else target)):
            continue
        if (new_thread or target != address or (requested_target or target) != address
                or ledger.turn(store.db, source.session_id, turn_id) != task
                or recipient and (recipient.session_id != task.writer_session_id or recipient.target != address)):
            raise PermissionError('return_address_mismatch')
        try:
            writer = store.session(task.writer_session_id)
        except KeyError as exc:
            raise PermissionError('return_writer_missing') from exc
        if custody:
            writer_grant = original
            audience = configured_field_access(writer.config)
            worker = custody_grant
        else:
            current = grant_for_task(store, writer, task)
            writer_grant = original.intersect(current)
            audience = current.audience
            worker = grant_for_task(store, source, task)
        if (writer.target != address or original.audience != audience
                or not signed.allows('c2c_send', field)
                or not _can_return(writer_grant, field)
                or not _can_return(worker, field)):
            raise PermissionError('return_authority_changed')
        hidden |= original.audience != Audience.PRIVATE
    return hidden


def _can_return(grant, field):
    return grant.allows('c2c_send', field) or grant.allows('c2c_return', field)


def _field_actions(grant, field, *, add=(), remove=()):
    rules = dict(grant.field_actions)
    rules[field] = (rules.get(field, grant.allowed_actions) | set(add)) - set(remove)
    return replace(grant, field_actions=rules)


def _return_grant(store, session, context, request, address, source, grant, routes):
    """Bind the delegated worker to its writer; only that writer can present a result."""
    task = outgoing_task(store, context['source_session'], request)
    here = field_key(session.target)
    if not task or not task.source_message_refs:
        return None
    if task.writer_session_id == session.session_id and source.return_edges:
        for edge in source.return_edges:
            bound, target, original = _return_edge(store, edge)
            if bound == task and target == session.target:
                if original.allows('display', here) and source.allows('c2c_send', here):
                    source = _field_actions(source, here, add={'display'})
                result = grant.intersect(source).intersect(original)
                return replace(result, return_edges=result.return_edges - {edge})
        raise PermissionError('return_task_mismatch')
    origin = task.origin_field
    if (task.writer_session_id != context['source_session'] or field_key(address) != origin
            or here == origin or grant.audience != Audience.PRIVATE
            or not source.allows('c2c_send', here)):
        return None
    if source.audience == Audience.PRIVATE and not grant.allows('c2c_return', origin):
        return None
    if source.audience == Audience.PUBLIC:
        return None
    receipt = _can_return(source, origin) and _can_return(grant, origin)
    if source.audience == Audience.SEMI_PUBLIC:
        from azimuthd.core.authority.field_policy import runtime_grant
        writer = store.session(task.writer_session_id)
        source = source.intersect(runtime_grant(store, writer, task, routes=routes, delegated=True))
    if receipt:
        source = _field_actions(source, origin, add={'c2c_send'})
        grant = _field_actions(grant, origin, add={'c2c_send'})
    common = grant.intersect(source)
    common = _field_actions(common, origin, remove={'display', 'cross_session'})
    return replace(common, return_edges=common.return_edges | {context['delivery_id']})


def _handover_grant(store, session, row, grant, *, routes, policy):
    """A local reply follows a verified handover within the same logical field."""
    context = json.loads(row['source_context'] or '{}')
    if context.get('transferred_from'):
        source = _transfer_grant(store, row, context)
        return grant.intersect(source) if source else grant
    if row['kind'] != 'c2c' or not context.get('delivery_id'):
        return grant
    request, source_target = _delivery(store, row, context)
    if not request or not request.get('source_turn_id'):
        if (request and request.get('system_notice')
                and (request.get('task_authority_id') or '').startswith('parent-alert:')):
            # The supervisor's one-hop posting permission is not delegated to the worker.
            return grant.intersect(TurnGrant())
        return grant
    source = turn_grants.read(store, context['source_session'], request['source_turn_id'])
    if source_target:
        bound = _return_grant(store, session, context, request, Target(**json.loads(source_target)), source, grant, routes)
        if bound is not None:
            return bound
    common = grant.intersect(source)
    here = field_key(session.target)
    if (not source_target or common.allows('display', here)
            or not grant.allows('display', here) or not source.allows('c2c_send', here)
            or common.allows('cross_session', here) or source.send_limits is not None):
        return common
    origin = field_key(Target(**json.loads(source_target)))
    policy = policy or runtime_policy(store, routes=routes, session=session)
    if not source.allows('display', origin) or policy.field_key(origin) != policy.field_key(here):
        return common
    # Rebase only the source's conversation-relative action, before meeting
    # destination limits. The send path still binds display to this very thread.
    rules = dict(source.field_actions)
    rules[here] = rules[here] | {'display'}
    return grant.intersect(replace(source, field_actions=rules))


def transfer_steer_compatible(store, session, turn_id, row, *, routes=None, policy=None):
    task = ledger.turn(store.db, session.session_id, turn_id)
    if not task:
        return False
    incoming = incoming_task(store, row)
    if incoming:
        context = json.loads(row['source_context'] or '{}')
        if context.get('transferred_from'):
            # Two independent tasks may contain input from the very same
            # native actor. Never let the receiving turn amplify that input.
            if (task.origin_actor != incoming.origin_actor or not row['actor']
                    or task.origin_actor != actor_key(session.target.platform, row['actor'])):
                return False
            source = _transfer_grant(store, row, context)
            receiving = grant_for(store, session, turn_id=turn_id)
            return source is not None and source == receiving
        if incoming.task_id != task.task_id:
            return False
        # A later tick can lose rights without changing the obligation key.
        # Apply the same creation, destination and edge ceilings as a fresh turn.
        current = grant_for_task(store, session, incoming, routes=routes, policy=policy)
        current = _handover_grant(store, session, row, current, routes=routes, policy=policy)
        receiving = grant_for(store, session, turn_id=turn_id)
        common = receiving.intersect(current)
        extra = common.return_edges - receiving.return_edges
        if extra:
            # A follow-up has its own receipt. Keep the running turn's signed
            # reference only if it already enforces each new restriction.
            existing = [_return_edge(store, edge) for edge in receiving.return_edges]
            if not existing or any(_return_edge(store, edge) not in existing for edge in extra):
                return False
            common = replace(common, return_edges=receiving.return_edges)
        return common == receiving
    if row['kind'] != 'user':
        return task.origin_actor == 'unverified'
    policy = policy or runtime_policy(store, routes=routes, session=session)
    native = _native(store, session, row, policy)
    if (not native or task.origin_actor != native[0] or task.origin_field != native[1]
            or task.writer_session_id != session.session_id):
        return False
    receiving = grant_for(store, session, turn_id=turn_id)
    return receiving == grant_for_task(store, session, task, routes=routes, policy=policy, native_inputs=(row,))


def advance_steer(store, session, turn_id, rows, *, policy=None):
    task = ledger.turn(store.db, session.session_id, turn_id)
    if not task or task.writer_session_id != session.session_id:
        return
    policy = policy or runtime_policy(store, session=session)
    for row in rows:
        item = _native(store, session, row, policy)
        if item and item[:2] == (task.origin_actor, task.origin_field) and item[2] not in task.source_message_refs:
            level = policy.resolve_level(item[0], task.origin_field)
            task = _revise(store, task, session.session_id, expected_revision=task.revision,
                           actor=item[0], message_ref=item[2], maximum_level=level, determined_level=level)


def _subject(service):
    if (isinstance(service, str) and service
            and all(c.isascii() and (c.isalnum() or c in "._-") for c in service)):
        return f"service:{service}"
    return None


def ensure_service_session(store, service, target, workspace, *, extra_config=None):
    """Host-only: use an authenticated principal or a host-owned producer name.

    A target is needed only to create a producer. Creation defaults must not
    replace live bindings or policy on a producer from an earlier release.
    """
    if not _subject(service):
        raise PermissionError("invalid_service_authority")
    sid = f"companion:{service}"
    identity = {"companion": True, "caller_service": service, "execution_base_session": sid}

    def current():
        try:
            return store.session(sid)
        except KeyError:
            return None

    def complete(session):
        return (session is not None and session.config.get("companion") is True
                and identity.items() <= session.config.items())

    session = current()
    if complete(session):
        return session

    # Recheck after acquiring the write lock: another process may have seeded
    # the producer. Patch only the identity, leaving packed model data intact.
    with store.tx():
        session = current()
        if complete(session):
            return session
        if session is None:
            if target is None:
                return None
            session = Session(sid, target, workspace, config={**(extra_config or {}), **identity})
            store.put_session(session)
            return session
        store.db.execute("UPDATE sessions SET data=json_patch(data, ?) WHERE session_id=?",
                         (json.dumps({"config": identity}), sid))
        return store.session(sid)


def bind_service(store, session_id, service, *, task_id=None):
    sid = f"companion:{service}"
    session = store.session(session_id)
    if session_id != sid or not _subject(service) or session.config.get("caller_service") != service:
        raise PermissionError("invalid_service_authority")
    key = task_id or sid
    task = ledger.get(store.db, key)
    if task is None:
        task = ledger.create(store.db, TaskAuthority(key, f"service:{service}", field_key(session.target),
                                                    key, determined_level="full"))
    elif task.origin_actor != _subject(service):
        raise PermissionError("invalid_service_authority")
    return task


def set_plan(store, context, expected_revision, changes):
    """The Router can set the scope once per accepted native input revision."""
    sid, tid = context["session_id"], context["task_id"]
    with store.tx():
        grant_for(store, store.session(sid), context=context)
        task = ledger.turn(store.db, sid, tid)
        if not task or task.writer_session_id != sid:
            raise PermissionError("task_authority_readonly")
        if not changes:
            return task
        session = store.session(sid)
        policy = runtime_policy(store, session=session)
        rows = store.db.execute("""SELECT * FROM inbox WHERE session_id=? AND turn_id=?
                                 AND state IN ('staged','processing','completed')
                                 AND kind='user' AND mode!='passive' AND control IS NULL
                                 ORDER BY created DESC,rowid DESC""", (sid, tid))
        ref = next((item[2] for row in rows if (item := _native(store, session, row, policy))
                    and item[0] == task.origin_actor), None)
        return _revise(store, task, sid, expected_revision=expected_revision,
                             actor=task.origin_actor, message_ref=ref, plan=True,
                             maximum_level=policy.resolve_level(task.origin_actor, task.origin_field), **changes)
