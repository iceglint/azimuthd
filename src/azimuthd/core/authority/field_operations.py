"""Field operation registry with one target authorization at commit."""
from __future__ import annotations

import asyncio
from dataclasses import dataclass, replace
from functools import partial
import inspect
from typing import Callable

from azimuthd.core.authority import field_actions as builtin
from azimuthd.core.authority.grant import TurnGrant
from azimuthd.core.authority.task_authority import context_task, grant_for, live_grant_for
from azimuthd.core.edge.ports.contracts import Target
from azimuthd.core.policy.routes.route_view import route_key as key, require_enabled_route as route

merge_behavior = builtin.merge_behavior


@dataclass(frozen=True)
class FieldOperationContext:
    store: object
    policy: object
    route_table: object
    target: Target
    target_domain: str
    caller: dict
    readonly: bool
    authority: object
    target_snapshot: dict | None = None
    snapshot_data: object = None
    operation: str = ''
    provider: object = None
    lease: dict | None = None
    spec: OperationSpec | None = None
    grant: TurnGrant | None = None

    def check_field(self):
        from azimuthd.core.authority.model import FieldAuthorityDenied

        lease = self.lease
        if lease and lease.get('token'):
            lease = self.store.lease(lease['token'])
        if context_task(self.store, lease) != self.authority:
            raise FieldAuthorityDenied(self.target_domain, 'read' if self.readonly else 'admin')
        spec = self.spec
        if spec and spec.name != self.operation:
            spec = registered_operations(self.store).get(self.operation)
        name = self.operation or None
        admitted = governance_subject(self.store, lease, self.route_table, refresh=False)
        authorize_operation(admitted, self.target, name, self.readonly)
        # Only targets visible to the signed task may report route unavailability.
        target_route = operation_route(self.route_table, self.target, None, None)
        current = governance_subject(self.store, lease, self.route_table)
        authorize_operation(current, self.target, name, self.readonly)
        if not declared_at_target(spec, target_route):
            raise OperationNotRegistered(self.operation)
        return target_route


def authorize_operation(grant, target, name, readonly):
    from azimuthd.core.authority.model import FieldAuthorityDenied

    field = key(target)
    if not grant.allows_operation(field, name, readonly=readonly):
        raise FieldAuthorityDenied(field, 'read' if readonly else 'admin')


@dataclass(frozen=True)
class OperationSpec:
    name: str
    readonly: bool
    handler: Callable
    owns_commit: bool = False
    target_opt_in: bool = False
    snapshot_reader: bool = False
    snapshot_context: Callable | None = None
    arguments: str = ''
    example: dict | None = None
    target_check: Callable | None = None


class OperationNotRegistered(NotImplementedError):
    pass


InvalidOperation = builtin.InvalidOperation


class OperationTargetUnavailable(LookupError):
    pass


def operation_route(table, target, name, spec):
    if target.thread is not None:
        raise InvalidOperation('field_target_must_not_include_thread')
    try:
        target_route = route(table, target)
    except PermissionError:
        raise OperationTargetUnavailable('field_target_unavailable') from None
    if name is not None and not declared_at_target(spec, target_route):
        raise OperationNotRegistered(name)
    return target_route


def declared_at_target(spec, target_route):
    return spec is not None and (not spec.target_opt_in or
                                 spec.name in (target_route.get('field_operations') or ()))


class OperationRegistry:
    def __init__(self):
        self._operations = {}

    def register(self, name, *, readonly, handler, owns_commit=False, snapshot_reader=False,
                 arguments='', example=None, target_check=None):
        if (not name or name in self._operations or type(readonly) is not bool
                or not callable(handler) or (asyncio.iscoroutinefunction(handler) and not snapshot_reader)):
            raise ValueError('invalid_operation')
        spec = OperationSpec(name, readonly, handler, owns_commit, snapshot_reader=snapshot_reader,
                             arguments=arguments, example=example, target_check=target_check)
        self._operations[name] = spec
        return spec

    def get(self, name):
        if name not in self._operations:
            raise OperationNotRegistered(name)
        return self._operations[name]

    def list_operations(self):
        return tuple(self._operations)


operations = OperationRegistry()
register = operations.register
for domain in ('policy', 'overlay'):
    overlay = domain == 'overlay'
    register(domain + '.read', readonly=True, handler=partial(builtin.read_policy, overlay=overlay),
             arguments='No options; use the returned version as expected_version for writes.')
    register(domain + '.write', readonly=False, handler=partial(builtin.edit, overlay=overlay),
             owns_commit=True, example={'expected_version': 1, 'patch': (
                 {'rules': [{'id': 'tone', 'title': 'Tone', 'body': 'Keep replies concise.', 'enabled': True}]}
                 if overlay else {'notice_projection': 'local_only'})},
             arguments=('expected_version plus exactly one of set, patch, remove:true, rollback:VERSION. '
                        'Overlay accepts notes and rules [{id,title,body,enabled}].' if overlay else
                        'expected_version plus patch or rollback:VERSION. Delegable patch keys: ' +
                        ', '.join(builtin.DELEGABLE_BEHAVIOR_LEAVES) + '; the target must have a live consumer.'))
register('history.read', readonly=True, handler=builtin.history, snapshot_reader=True,
         arguments='Ledger: optional integer limit (1–500) and numeric before/after (exclusive Unix seconds). '
                   'QQ native: list with limit, before/after, sender, query/regex, around, cursor, human_only, '
                   'context or max_bytes; message_id accepts filters and context but not around/cursor; '
                   'media lookup with media_ref and optional offset/limit. QQ returns full text.',
         example={'limit': 20})
register('instructions.read', readonly=True, handler=builtin.instructions, snapshot_reader=True,
         arguments='Optional query (regex:true for regex); use full:true or a nonzero offset for '
                   'content pagination with max_bytes.', example={'full': True, 'max_bytes': 4096})
register('runtime.read', readonly=True, handler=builtin.runtime, arguments='No options.')
register('schedules.manage', readonly=False, handler=builtin.schedules,
         arguments='action: list; cancel with id; create with key, message, due_at. Requires one durable target session.',
         example={'action': 'list'}, target_check=builtin.require_schedule_session)


def registered_operations(store):
    from azimuthd.core.capabilities.plugins.plugin_registry import call

    specs = {name: operations.get(name) for name in operations.list_operations()}
    for spec in call(getattr(store, 'plugin_config', {}), 'field_operations', default=()):
        specs.setdefault(spec.name, spec)
    return specs

_HOST_FIELDS = frozenset({
    'actor', 'actor_id', 'caller', 'origin', 'origin_lease', 'target', 'target_domain',
    'grant_ref', 'readonly', 'source', 'source_context', 'author_input', 'evidence',
    'roles', 'session_id', 'task_id', 'trust_lineage', 'caller_service', 'audit_origin',
    'author_text', 'quoted_text', 'actor_role', 'source_key', 'source_session', 'grant_id',
    'task_authority', 'task_authority_id',
})


def governance_subject(store, ctx, table, *, refresh=True):
    session = store.session(ctx['session_id'])
    signed = grant_for(store, session, context=ctx)
    task = context_task(store, ctx)
    if task is None or not signed.has_surface('cross_field_manage'):
        raise PermissionError('invalid_field_operation')
    # The signed turn is a ceiling, not a promise to keep a live policy rule.
    return live_grant_for(store, session, context=ctx, routes=table) if refresh else signed


async def execute_async(store, policy, table, ctx, target, op, body, *, provider=None, registry=None):
    grant = governance_subject(store, ctx, table)
    task = context_task(store, ctx)
    if task is None:
        raise PermissionError('invalid_field_operation')
    try:
        spec = (registry or registered_operations(store)).get(op)
    except OperationNotRegistered:
        spec = None
    if spec is None:
        authorize_operation(grant, target, None, True)
        raise OperationNotRegistered(op)
    operation = FieldOperationContext(store, policy, table, target, key(target),
                                     {"sid": ctx['session_id'], "tid": ctx['task_id']},
                                     spec.readonly, task, operation=op,
                                     provider=(provider or {}).get(target.platform), lease=ctx,
                                     spec=spec, grant=grant)

    def check():
        target_route = operation.check_field()
        if _HOST_FIELDS.intersection(body):
            raise PermissionError('reserved_operation_fields')
        if spec.target_check:
            spec.target_check(store, target, target_route)
        return target_route

    if policy is None:
        from azimuthd.core.policy.routes.hot_document import DocumentUnavailableError

        operation.check_field()
        raise DocumentUnavailableError('policy_unavailable')

    if spec and spec.owns_commit:
        check()
        return spec.handler(operation, body)
    with store.tx(), policy.locked():
        target_route = check()
        if not spec.snapshot_reader:
            return spec.handler(operation, body)
        capture = spec.snapshot_context
        captured = capture(operation) if capture else None
        snapshot = replace(operation, target_snapshot=target_route, snapshot_data=captured)
    if inspect.iscoroutinefunction(spec.handler):
        result = await spec.handler(snapshot, body)
    else:
        result = await asyncio.to_thread(spec.handler, snapshot, body)
    with store.tx(), policy.locked():
        if target_route != operation.check_field() or (capture is not None and captured != capture(operation)):
            raise PermissionError('field_read_binding_changed')
    return result


def execute(store, policy, table, ctx, target, op, body, *, provider=None, registry=None):
    """Synchronous compatibility entry for native, non-ASGI callers."""
    return asyncio.run(execute_async(store, policy, table, ctx, target, op, body,
                                     provider=provider, registry=registry))
