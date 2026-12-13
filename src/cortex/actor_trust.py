"""Roles and C2C lineage from authenticated host records, never from message text."""

from bisect import bisect_right
from functools import cache
import json


C2C_PROVENANCES = ('owner', 'collaborator', 'service', 'unverified')


def _c2c_delivery(store, delivery_id):
    if not isinstance(delivery_id, str) or not delivery_id:
        return None
    row = store.db.execute(
        "SELECT source_session,request,created FROM deliveries WHERE delivery_id=? AND mode='c2c'",
        (delivery_id,),
    ).fetchone()
    if row:
        request = json.loads(row['request'] or '{}')
        return row['source_session'], request if isinstance(request, dict) else {}, row['created']
    return None


def _c2c_edge(delivery, ctx, created, *, allow_legacy_source=False):
    if delivery:
        upstream, request, sent = delivery
        if upstream:
            return (upstream, request.get('source_turn_id'), request.get('caller_service'),
                    request.get('system_notice') or ctx.get('system_notice'), min(created, sent))
    elif allow_legacy_source and ctx.get('source_session'):
        return ctx['source_session'], None, None, ctx.get('system_notice'), created
    return None


def _c2c_evaluator(store):
    """One metadata cache per classification or integration authorization check."""
    from .store import _input_kind

    @cache
    def session_identity(sid):
        try:
            source = store.session(sid)
        except KeyError:
            return False, None
        from .platform_registry import activate
        config = source.config
        surface = activate(source.target.platform)
        owner = surface.owner_id(config) if surface and surface.owner_id else None
        return bool(config.get('public') or config.get('semi_public')), owner

    @cache
    def inbox(sid):
        rows = []
        for row in store.db.execute(
            "SELECT rowid,created,kind,actor,source_key,source_context,turn_id FROM inbox "
            "WHERE session_id=? AND mode!='passive' AND state NOT IN ('dropped','buffered','superseded') AND control IS NULL AND kind!='control' "
            "ORDER BY created,rowid", (sid,),
        ):
            ctx = json.loads(row['source_context'] or '{}')
            kind = _input_kind(row['kind'], row['source_key'], row['actor'], ctx)
            rows.append((row['rowid'], row['created'], kind, row['actor'], ctx, row['turn_id']))
        return rows, [row[1] for row in rows]

    @cache
    def delivery_by_id(delivery_id):
        return _c2c_delivery(store, delivery_id)

    def get_delivery(delivery_id):
        return delivery_by_id(delivery_id) if isinstance(delivery_id, str) else None

    def evaluate_current(sid, turn_id, service, notice, cutoff):
        if service or sid.startswith('companion:') or (notice and not turn_id):
            return 'service', None, 0
        shared, owner = session_identity(sid)
        if shared:
            return 'collaborator', None, 0
        if not owner or not turn_id:
            return 'unverified', None, 0

        rows, timestamps = inbox(sid)
        end = len(rows) if cutoff is None else bisect_right(timestamps, cutoff)
        current = []
        for row in rows[:end]:
            if row[5] != turn_id:
                continue
            _, _, kind, actor, ctx, _ = row
            if ctx.get('actor_role') == 'collaborator':
                role = 'collaborator'
            elif kind == 'user':
                role = 'owner' if actor and str(actor) == str(owner) else 'collaborator'
            elif kind == 'c2c':
                role = ctx.get('c2c_provenance')
                if role not in C2C_PROVENANCES:
                    role = 'unverified'
            elif kind in ('automatic', 'delivery_recovery', 'wakeup'):
                role = 'runtime'
            else:
                role = 'unverified'
            current.append((kind, role))

        roles = {role for _, role in current}
        if 'collaborator' in roles:
            return 'collaborator', None, 0
        if ('c2c', 'unverified') in current:
            return 'unverified', None, 0
        if ('c2c', 'service') in current:
            return 'service', None, 0
        if 'owner' in roles and roles <= {'owner', 'runtime'}:
            return 'owner', None, 0
        return 'unverified', None, 0

    stack, memo, depth_fail = set(), {}, {}

    def classify(row, owner, remaining):
        _, created, kind, actor, ctx, _ = row
        if ctx.get('actor_role') == 'collaborator':
            return 'collaborator', None, 0
        if kind == 'user':
            return ('owner' if actor and str(actor) == str(owner) else 'collaborator'), None, 0
        if kind != 'c2c':
            return 'unverified', None, 0

        if 'c2c_provenance' in ctx:
            role = ctx['c2c_provenance']
            if role in ('owner', 'collaborator', 'service'):
                return role, None, 0
            if role != 'unverified':
                return 'unverified', None, 0
        elif ctx.get('caller_service') or (actor or '').startswith('companion:'):
            return 'service', None, 0

        delivery = get_delivery(ctx.get('delivery_id'))
        edge = _c2c_edge(delivery, ctx, created, allow_legacy_source='c2c_provenance' not in ctx)
        # The row was already filtered by cutoff, so min(created, sent) cannot exceed it.
        if edge:
            role, reason, hops = yield (*edge, None if remaining is None else remaining - 1)
            return role, reason, hops + 1
        return 'unverified', None, 0

    def scan(rows, end, turn_id, owner, notice, remaining):
        current = {}
        if turn_id:
            for idx in range(end):
                row = rows[idx]
                if row[5] == turn_id:
                    current[idx] = yield from classify(row, owner, remaining)
            roles = {(rows[idx][2], result[0]) for idx, result in current.items()}
            for role, _, hops in current.values():
                if role == 'collaborator':
                    return role, None, hops
            witnesses = tuple(current.values())
            reasons = {result[1] for result in witnesses}
            bound = 'cycle' if 'cycle' in reasons else ('depth' if 'depth' in reasons else None)
            hops = max((result[2] for result in witnesses), default=0)
            if ('c2c', 'unverified') in roles:
                return 'unverified', bound, hops
            if ('c2c', 'service') in roles:
                return 'service', bound, hops
            if ('user', 'owner') in roles:
                return 'owner', bound, hops
            if any(kind in ('observation', 'provider') for kind, _ in roles):
                return 'unverified', bound, hops

        owner_anchor = service_anchor = unresolved = False
        bound, hops = None, 0
        for idx in range(end):
            row = rows[idx]
            if idx in current:
                role, reason, row_hops = current[idx]
            else:
                role, reason, row_hops = yield from classify(row, owner, remaining)
            if role == 'collaborator':
                return role, None, row_hops
            if reason == 'cycle' or bound is None:
                bound = reason
            hops = max(hops, row_hops)
            owner_anchor |= role == 'owner'
            service_anchor |= role == 'service'
            unresolved |= row[2] == 'c2c' and role == 'unverified'
        if notice:
            return 'service', bound, hops
        if unresolved:
            return 'unverified', bound, hops
        if owner_anchor:
            return 'owner', bound, hops
        return ('service' if service_anchor else 'unverified'), bound, hops

    def visit(sid, turn_id, service, notice, cutoff, remaining):
        if remaining is not None and remaining < 0:
            return 'unverified', 'depth', 0
        shared, owner = session_identity(sid)
        if shared:
            return 'collaborator', None, 0
        if service or sid.startswith('companion:') or (notice and not turn_id):
            return 'service', None, 0
        if not owner:
            return 'unverified', None, 0

        rows, timestamps = inbox(sid)
        end = len(rows) if cutoff is None else bisect_right(timestamps, cutoff)
        # Steers can revisit a turn before the newest visible row was received.
        frontier = (sid, turn_id, rows[end - 1][0] if end else None)
        if frontier in stack:
            return 'unverified', 'cycle', 0
        key = (*frontier, bool(notice))
        # Reuse an exact verdict only if its witness fits the caller's hop budget.
        # Cycle-dependent results are never reusable outside the current stack.
        exact = memo.get(key)
        if exact is not None and (remaining is None or exact[2] <= remaining):
            return exact
        if remaining is not None and remaining <= depth_fail.get(key, -1):
            return 'unverified', 'depth', remaining + 1
        stack.add(frontier)
        try:
            result = yield from scan(rows, end, turn_id, owner, notice, remaining)
        finally:
            stack.remove(frontier)
        role, reason, _ = result
        if reason is None:
            memo[key] = result
        elif remaining is not None and reason == 'depth' and role == 'unverified':
            depth_fail[key] = max(depth_fail.get(key, -1), remaining)
        return result

    def evaluate(sid, turn_id, service, notice, cutoff, remaining=None, current_only=False):
        if current_only:
            return evaluate_current(sid, turn_id, service, notice, cutoff)
        # One suspended scan per causal node. An edge yields to this driver;
        # it never invokes another scan through the Python call stack.
        frames = [visit(sid, turn_id, service, notice, cutoff, remaining)]
        result = None
        try:
            while frames:
                try:
                    edge = frames[-1].send(result)
                except StopIteration as done:
                    result = done.value
                    frames.pop()
                else:
                    frames.append(visit(*edge))
                    result = None
        finally:
            for frame in reversed(frames):
                frame.close()
        return result

    return evaluate, get_delivery


def classify_c2c_provenance(store, source_session_id, *, source_turn_id=None,
                            caller_service=None, system_notice=None, max_depth=None, as_of=None,
                            current_only=False):
    """Classify a send as of its causal frontier, using only host metadata."""
    return classify_c2c_provenance_detail(
        store, source_session_id, source_turn_id=source_turn_id, caller_service=caller_service,
        system_notice=system_notice, max_depth=max_depth, as_of=as_of, current_only=current_only)[0]


def classify_c2c_provenance_detail(store, source_session_id, *, source_turn_id=None,
                                   caller_service=None, system_notice=None, max_depth=None, as_of=None,
                                   current_only=False):
    """Return the verdict, reason and traversed hops from the host evaluator."""
    evaluate, _ = _c2c_evaluator(store)
    return evaluate(source_session_id or '', source_turn_id, caller_service, system_notice,
                    as_of, max_depth, current_only=current_only)


def delivery_provenance(store, source_session_id, request, *, as_of=None):
    """Classify from host request fields; never accept a caller's proposed stamp."""
    return classify_c2c_provenance(
        store, source_session_id, source_turn_id=request.get('source_turn_id'),
        caller_service=request.get('caller_service'), system_notice=request.get('system_notice'),
        as_of=as_of,
    )


def ops_repair_session(session, channels):
    return (session.target.channel in channels
            and not any(session.config.get(k) for k in ('public', 'semi_public', 'companion'))
            and not session.session_id.startswith('companion:'))


def integration_turn_authority(store, session, turn_id, *, allowed_ops_services=(), allowed_ops_channels=()):
    """Return the admission tier without conflating a repair grant with Owner."""
    from .store import _input_kind
    from .platform_registry import activate
    surface = activate(session.target.platform)

    def is_owner(actor):
        if surface and surface.owner_matches:
            return bool(surface.owner_matches(session.config, actor))
        return bool(actor and actor == session.config.get('owner_user_id'))

    evaluate, get_delivery = _c2c_evaluator(store)

    ops_enabled = allowed_ops_services and ops_repair_session(session, allowed_ops_channels)

    def service_edge(ctx):
        service = ctx.get('caller_service')
        if not ops_enabled or service not in allowed_ops_services:
            return False
        upstream = 'companion:' + service
        if ctx.get('source_session') != upstream:
            return False
        if 'delivery_id' not in ctx:
            return True  # Older host-stamped inputs may lack a delivery reference.
        delivery = get_delivery(ctx['delivery_id'])
        return bool(delivery and delivery[0] == upstream
                    and delivery[1].get('caller_service') == service
                    and delivery[1].get('c2c_provenance') == 'service')

    def lineage(row):
        ctx = json.loads(row['source_context'] or '{}')
        kind = _input_kind(row['kind'], row['source_key'], row['actor'], ctx)
        if ctx.get('actor_role') == 'collaborator':
            return 'denied'
        if ctx.get('caller_service'):
            if (row['kind'] == kind == 'c2c' and ctx.get('c2c_provenance') == 'service'
                    and service_edge(ctx)):
                return 'ops_service'
            return 'denied'
        if row['kind'] == 'c2c' and kind != 'c2c' and ctx.get('c2c_provenance', 'owner') != 'owner':
            return 'denied'
        if kind == 'user':
            return 'owner' if is_owner(row['actor']) else 'denied'
        if kind == 'c2c':
            role = ctx.get('c2c_provenance')
            if role == 'owner':
                return 'owner'
            if 'c2c_provenance' in ctx and role != 'unverified':
                return 'denied'
            edge = _c2c_edge(get_delivery(ctx.get('delivery_id')), ctx, row['created'])
            if edge and evaluate(*edge)[0] == 'owner':
                return 'owner'
            return 'denied'
        if kind in ('wakeup', 'automatic', 'delivery_recovery'):
            return 'runtime'
        return 'other'

    query = ("SELECT rowid,kind,actor,source_key,source_context,turn_id,state,created FROM inbox "
             "WHERE session_id=? AND mode!='passive' AND state NOT IN ('buffered','superseded') AND control IS NULL AND kind!='control'")
    current = list(store.db.execute(query + " AND turn_id=? AND state!='dropped'",
                                    (session.session_id, turn_id)))
    roles = {lineage(row) for row in current}
    if not roles or roles & {'denied', 'other'}:
        return None
    cutoff = min(row['rowid'] for row in current)
    if ops_enabled:
        # Even an Owner or runtime continuation of a repair session keeps the
        # repair tier. Later inputs may taint this view, never supply its anchor.
        repair_anchor = 'ops_service' in roles
        polluted = False
        for row in store.db.execute(query + " AND state!='dropped'", (session.session_id,)):
            ctx = json.loads(row['source_context'] or '{}')
            role = lineage(row)
            polluted |= (role == 'denied' or ctx.get('c2c_provenance') in ('collaborator', 'unverified'))
            if row['rowid'] < cutoff and row['turn_id'] and role == 'ops_service':
                repair_anchor = True
        if repair_anchor:
            return None if polluted else 'ops_service'
    if 'owner' in roles:
        return 'owner'
    if roles != {'runtime'}:
        return None
    # Preserve the original Owner runtime rule, including suppression by
    # previously dropped denied input. That rule cannot mint a repair grant.
    anchor = False
    for row in store.db.execute(query + " AND rowid<? AND turn_id IS NOT ?",
                                (session.session_id, cutoff, turn_id)):
        role = lineage(row)
        if role in ('denied', 'ops_service'):
            return None
        if role == 'owner' and row['turn_id'] and row['state'] != 'dropped':
            anchor = True
    return 'owner' if anchor else None


def owner_integration_turn(store, session, turn_id, *, allowed_ops_services=(), allowed_ops_channels=()):
    return integration_turn_authority(store, session, turn_id, allowed_ops_services=allowed_ops_services,
                                      allowed_ops_channels=allowed_ops_channels) is not None


def identity(actor, owner_user_id, *, human):
    """Nonhuman workflow inputs are neither owner nor collaborator."""
    return {
        'owner_user_id': owner_user_id,
        'actor_role': (('owner' if actor == owner_user_id else 'collaborator')
                       if human and actor else None),
    }


def is_owner_input(actor, owner_user_id, context):
    """Match a persisted Slack actor against host identity, including legacy rows."""
    return (bool(owner_user_id) and actor == owner_user_id
            and context.get('owner_user_id') in (None, owner_user_id)
            and context.get('actor_role') in (None, 'owner'))


def legacy_c2c_reader(db):
    """Resolve pre-stamp C2C from durable host deliveries, on a read snapshot."""
    from .store import Store

    class Snapshot:
        session = Store.session
        _decode_session = Store._decode_session

    snapshot = Snapshot()
    snapshot.db = db
    evaluate, delivery = _c2c_evaluator(snapshot)

    def resolve(ctx, created):
        edge = _c2c_edge(delivery(ctx.get('delivery_id')), ctx, created)
        return evaluate(*edge)[0] if edge else 'unverified'

    return resolve


def collaborator_input(session, item):
    if item.kind == 'c2c':
        return item.source_context.get('c2c_provenance') == 'collaborator'
    from .platform_registry import activate
    target = item.target or session.target
    surface = activate(target.platform)
    return bool(surface and surface.collaborator_input and surface.collaborator_input(session, item))


def admitted_thread_starter(store, target):
    from .platform_registry import activate
    surface = activate(target.platform)
    return surface.admitted_thread_starter(store, target) if surface and surface.admitted_thread_starter else None


def may_interrupt(store, session, actor, turn_id, *, verified_starter=None):
    from .platform_registry import activate
    surface = activate(session.target.platform)
    return bool(surface and surface.may_interrupt and
                surface.may_interrupt(store, session, actor, turn_id, verified_starter=verified_starter))
