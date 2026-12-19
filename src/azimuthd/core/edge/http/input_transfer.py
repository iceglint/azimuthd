"""Task-lease endpoint orchestration; platform I/O never holds the ledger lock."""
import asyncio
from dataclasses import asdict, replace
import json
import logging
from pathlib import Path

from azimuthd.core.edge.ports.contracts import CortexError, Part, Target, part_media_paths
from azimuthd.core.edge.ports.platform_registry import behavior
from azimuthd.core.policy.routes.input_transfer import transfer_denial
from azimuthd.core.runtime.sessions import input_transfer as move

log = logging.getLogger(__name__)


def _target_unavailable(reason):
    log.info('Input transfer target rejected: %s', reason)
    move.reject('transfer_target_unavailable')


def _route(table, target):
    if table is None:
        move.reject('transfer_target_unavailable')
    from azimuthd.core.policy.routes.route_view import require_enabled_route
    try:
        return require_enabled_route(table, target)
    except PermissionError:
        move.reject('transfer_target_unavailable')


async def _audience(provider, target):
    query = behavior(target.platform, 'input_transfer_audience', provider, target)
    if not query or not (audience := await query):
        move.reject('transfer_audience_unavailable')
    return audience


async def _permalink(provider, target, message_id):
    query = behavior(target.platform, 'input_transfer_permalink', provider, target, message_id)
    if not (query and (link := await query)):
        move.reject('transfer_permalink_unavailable')
    return link


def _parts_available(provider, source, item):
    """Grant exact already-managed input paths via the new bound input, never a root."""
    paths = [p for raw in json.loads(item['parts']) for p in part_media_paths(Part(**raw))]
    if not paths:
        return item['parts']
    adapter = getattr(provider, 'media_adapter', None)
    if adapter is None:
        move.reject('transfer_media_unavailable')
    roots = tuple(Path(p).resolve() for p in adapter.local_roots(source))
    for path in paths:
        file = Path(path)
        try:
            if (not file.is_absolute() or file.resolve(strict=True) != file
                    or not any(file.is_relative_to(root) for root in roots) or not file.is_file()):
                move.reject('transfer_media_unavailable')
        except (OSError, RuntimeError):
            move.reject('transfer_media_unavailable')
    return item['parts']


def _admit_source(store, lease, source, item, route_table):
    from azimuthd.core.authority.field_policy import field_key, runtime_policy
    from azimuthd.core.authority.model import actor_key
    from azimuthd.core.authority.task_authority import grant_for, context_task

    platform = source.target.platform
    task = context_task(store, lease)
    policy = runtime_policy(store, routes=route_table, session=source)
    field = field_key(source.target)
    actor = actor_key(platform, item['actor'])
    if (not task or task.origin_actor != actor
            or policy.field_key(task.origin_field) != policy.field_key(field)
            or task.writer_session_id != source.session_id
            or lease.get('caller_service')
            or source.config.get('observation')):
        move.reject('transfer_domain_denied')
    grant = grant_for(store, source, context=lease)
    if not grant.allows('input_transfer'):
        move.reject('transfer_domain_denied')
    if behavior(platform, 'input_transfer_threaded'):
        if not grant.allows('cross_session'):
            move.reject('transfer_domain_denied')
    elif not behavior(platform, 'input_transfer_request', source):
        move.reject('transfer_domain_denied')
    return _route(route_table, source.target)


def _admit(store, lease, source, item, target, route_table, audiences):
    from azimuthd.core.authority.field_policy import field_key
    from azimuthd.core.authority.task_authority import grant_for_task
    from azimuthd.core.authority.task_authority import grant_for, context_task
    from azimuthd.core.authority.identity.thread_sandbox import check as check_sandbox
    from azimuthd.core.custody.inbox.surface_ledger import session_user_actors

    source_route = _admit_source(store, lease, source, item, route_table)
    platform = source.target.platform
    if target.target.platform != platform:
        _target_unavailable('platform mismatch')
    try:
        effective = grant_for(store, source, context=lease)
        field = field_key(target.target)
        dest = grant_for_task(store, target, context_task(store, lease), routes=route_table)
        if not effective.allows('input_transfer', field) or not dest.allows('input_transfer', field):
            _target_unavailable('target authority unavailable')
        check_sandbox(effective, dest, None)
    except (ValueError, PermissionError):
        _target_unavailable('sandbox boundary')
    target_route = _route(route_table, target.target)
    from azimuthd.core.policy.routes.route_view import configured_field_access as access
    if any(access(s.config) != access(route) or (route.get('workspace') and route['workspace'] != s.workspace)
           or (route.get('workspace_generation') and
               route['workspace_generation'] != s.config.get('workspace_generation'))
           for s, route in ((source, source_route), (target, target_route))):
        _target_unavailable('route binding changed')
    actor = item['actor']
    actors = tuple(session_user_actors(store, target.session_id))
    same_channel = source.target.channel == target.target.channel
    facts = dict(same_domain=same_channel, source_tier=access(source.config),
                 target_tier=access(target.config), actor=actor, target_actors=actors)
    if behavior(platform, 'input_transfer_request', source):
        if (not behavior(platform, 'input_transfer_request', target)
                or source.workspace != target.workspace):
            _target_unavailable('request domain mismatch')
        if not same_channel or set(actors) != {actor}:
            _target_unavailable('request not visible to source actor')
        left, right = move.birth(store, source), move.birth(store, target)
        prior = store.db.execute("""SELECT turn_id FROM turns WHERE session_id=?
            ORDER BY started DESC,rowid DESC LIMIT 1""", (target.session_id,)).fetchone()
        try:
            original = grant_for(store, target, turn_id=prior[0]) if prior else dest
        except PermissionError:
            _target_unavailable('unbound request')
        facts.update(domain='request', older=left is not None and right is not None and right < left,
                     g_matches=bool(original and original.prompt_profile.actor == effective.prompt_profile.actor
                                    and original.covers(effective) and effective.covers(original)))
        identity = {}
    elif behavior(platform, 'input_transfer_threaded') and audiences[0] is not None:
        ctx = move.context(item)
        allowed = target_route.get('allowed_user_ids')
        if (access(target.config) != 'private' or not audiences[1] or actor not in audiences[1]
                or (allowed and actor not in allowed)
                or ctx.get('team_id') != target.config.get('team_id')
                or (actors and set(actors) != {actor})):
            _target_unavailable('thread not visible to source actor')
        if not effective.allows('cross_session', field) or not effective.manages(field) or not dest.manages(field):
            _target_unavailable('target authority unavailable')
        facts.update(domain='private_thread', authorized=True,
                     source_audience=audiences[0], target_audience=audiences[1],
                     target_accepts_actor=ctx.get('team_id') == source.config.get('team_id'))
        identity = {}
    else:
        move.reject('transfer_domain_denied')
    if code := transfer_denial(**facts):
        move.reject(code)
    move.destination_available(store, source, target)
    if item['author_input']:
        identity['cognitive_audience'] = access(target.config) if access(target.config) != 'private' else (
            'owner_private' if dest.prompt_profile.human_authority else 'restricted')
    return identity


async def transfer_input(store, delivery, bindings, routes, writer, token, request):
    from azimuthd.core.custody.outbox.service import Egress

    lease = store.lease(token)
    source, item, prior = move.source_input(store, lease, request)
    _admit_source(store, lease, source, item, routes)
    if prior and prior.get('result'):
        return prior['result']
    root_target = None
    threaded = behavior(source.target.platform, 'input_transfer_threaded', default=False)
    pending_id = (prior or {}).get('root_delivery_id')
    if request.get('target_session_id'):
        try:
            target = store.session(request['target_session_id'])
        except KeyError:
            _target_unavailable('session not found')
    else:
        root_target = Target(source.target.platform, request['target_channel'])
        if not threaded or bindings is None or not hasattr(bindings, 'transfer_thread'):
            move.reject('transfer_target_unavailable')
        target = bindings.template(root_target)
        if target is None:
            move.reject('transfer_target_unavailable')
    if target.target.platform != source.target.platform:
        _target_unavailable('platform mismatch')
    provider = delivery.providers.get(target.target.platform)
    audiences = (None, None)
    origin_target = move.original_target(item, source.target)
    source_link = target_link = None

    async def audience_snapshot():
        a = await _audience(provider, source.target)
        try:
            b = a if source.target.channel == target.target.channel else await _audience(provider, target.target)
        except (move.TransferRejected, CortexError, OSError):
            _target_unavailable('target audience unavailable')
        return a, b

    if threaded:
        audiences = await audience_snapshot()
        _admit(store, lease, source, item, target, routes, audiences)
        source_link = await _permalink(provider, origin_target, move.context(item)['message_ts'])
    parts = await asyncio.to_thread(_parts_available, provider, source, item)

    if root_target:
        def reserve(db):
            with db.tx():
                live_lease = db.lease(token)
                live_source, live_item, receipt = move.source_input(db, live_lease, request)
                if receipt:
                    return receipt
                _admit(db, live_lease, live_source, live_item, target, routes, audiences)
                operation_key = 'transfer-root:' + live_item['item_id'] + ':' + request['request_key']
                delivery_id = Egress(db).send(live_source.session_id, operation_key, root_target,
                                              (Part('text', text='入站消息移交'),),
                                              request={'destination': 'new_thread', 'source_turn_id': live_item['turn_id'],
                                                       'input_transfer_root': live_item['item_id']},
                                              source_target=origin_target)
                receipt = {'request': request, 'root_delivery_id': delivery_id}
                move.remember(db, live_item, receipt)
                return receipt
        if not pending_id:
            reservation = await writer(reserve)
            if reservation.get('result'):
                return reservation['result']
            pending_id = reservation['root_delivery_id']
        # The durable Outbox owns the uncertain platform write. A repeat of the
        # same request resolves it; an ended source turn cannot commit a move.
        for _ in range(20):
            root = store.delivery(pending_id)
            if root['state'] == 'delivered':
                break
            if root['state'] == 'delivery_failed' and not (root.get('error') or {}).get('uncertain'):
                move.reject('transfer_root_failed')
            await asyncio.sleep(.1)
        else:
            return {'state': 'pending', 'code': 'transfer_root_pending'}
        root_addr = Target(**root['target'])
        if root_addr.channel != root_target.channel or not root_addr.thread:
            move.reject('transfer_target_unavailable')
        target = bindings.transfer_thread(root_addr)
        if target is None:
            move.reject('transfer_target_unavailable')
    if threaded:
        if target.target.thread is None:
            move.reject('transfer_target_unavailable')
        audiences = await audience_snapshot()
        _admit(store, lease, source, item, target, routes, audiences)
        if audiences[0] == audiences[1]:
            target_link = await _permalink(provider, target.target, target.target.thread)

    def finish(db):
        with db.tx():
            current = db.lease(token)
            live_source, live_item, receipt = move.source_input(db, current, request)
            if receipt and receipt.get('result'):
                return receipt['result']
            if live_item['parts'] != parts:
                move.reject('transfer_source_changed')
            try:
                live_target = db.session(target.session_id)
            except KeyError:
                if not root_target:
                    move.reject('transfer_target_unavailable')
                live_target = target
                db.put_session(live_target)
            if live_target.target != target.target or live_target.workspace != target.workspace:
                move.reject('transfer_target_unavailable')
            identity = _admit(db, current, live_source, live_item, live_target, routes, audiences)
            result = move.commit(db, live_item, live_source, live_target, request, parts=parts,
                                 identity=identity, permalink=source_link)
            if threaded:
                narrow = audiences[1] < audiences[0]
                source_receipt_target = origin_target
                if not source_receipt_target.thread:
                    source_receipt_target = replace(
                        origin_target, thread=move.context(live_item).get('scope_thread')
                        or move.context(live_item)['message_ts'])
                audit = {'source_turn_id': live_item['turn_id'],
                         'input_transfer_receipt': {'audiences': {
                             origin_target.channel: sorted(audiences[0]),
                             live_target.target.channel: sorted(audiences[1]),
                         }}}
                if narrow:
                    # Only the private callback gets the destination. The
                    # public payload and its platform receipt are link-free.
                    receipt_part = Part('text', text='已移交后台处理')
                    receipt_request = {'source_turn_id': live_item['turn_id'],
                                       'input_transfer_private_jump': {
                                           'user': live_item['actor'],
                                           'destination': asdict(live_target.target),
                                       }}
                else:
                    receipt_part = Part('markdown', text=f'已移交至 [目标线程]({target_link}) 处理。')
                    receipt_request = audit
                Egress(db).send(live_source.session_id, 'transfer-receipt:' + live_item['item_id'], source_receipt_target,
                                (receipt_part,), request=receipt_request, source_target=origin_target)
                Egress(db).send(live_source.session_id, 'transfer-origin:' + live_item['item_id'], live_target.target,
                                (Part('markdown', text=f'已接收移交的[原消息]({source_link})。'),),
                                request=audit, source_target=origin_target)
            return result
    return await writer(finish)
