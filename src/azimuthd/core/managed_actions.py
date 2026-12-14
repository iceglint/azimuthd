"""Host-side bridge between admitted turns, LivePolicy and adapter operations."""
from __future__ import annotations

from contextlib import contextmanager, ExitStack
from dataclasses import asdict, dataclass
import inspect
import json
from pathlib import Path
from threading import get_ident
from typing import Callable

from .contracts import AuthorInput, Part, Target, part_media_paths
from .live_policy import OriginLease


def managed_config(config):
    # Even an empty capability ceiling selects the managed authority path.
    return 'managed_capabilities' in config


def managed(session):
    return managed_config(session.config)


def private_prompt_unavailable(*configs):
    """Any trusted binding can narrow visibility; later overlays cannot undo a veto."""
    return any(managed_config(cfg) or cfg.get('managed_origin') == 'public_frontend'
               or cfg.get('scope') in ('public', 'semi_public')
               or any(cfg.get(key) for key in ('public', 'semi_public', 'disabled'))
               for cfg in configs)


def prompt_route_configs(table, target):
    if table is None:
        return ()
    platform, channel = target.platform, target.channel
    defaults = getattr(table, 'defaults', None) or {}
    route = table.route(platform, channel) if hasattr(table, 'route') else None
    return (defaults, defaults.get(platform) or {},
            route or {},
            table.session_policy(platform, channel) if hasattr(table, 'session_policy') else {},
            table.context_policy(platform, channel))


class OriginActionAuthorizer:
    """Revalidate an admitted Surface principal at the policy commit point."""
    def __init__(self, policy, platform):
        self.policy = policy
        self.platform = platform

    @contextmanager
    def hold(self, *, lease, group, actor, capability):
        try:
            origin = OriginLease(**lease['context']['origin_lease'])
        except (KeyError, TypeError, ValueError):
            raise PermissionError('task_capability_denied') from None
        if (self.policy is None
                or (origin.turn_origin, origin.platform, origin.channel, origin.subject)
                != ('owner', self.platform, group, actor)):
            raise PermissionError('task_capability_denied')
        with self.policy.commit(origin, capability, target=Target(self.platform, group)):
            yield


def admission_principal(row):
    # FIFO batching/steering uses the same trusted principal boundary as issue.
    facts = json.loads(row['source_context'] or '{}')
    return (row['kind'], row['actor'], facts.get('actor_role') if row['kind'] == 'user' else None)


def turn_identity(store, session, task_id):
    """Use durable adapter admission, never model args or quoted history."""
    rows = store.db.execute("""SELECT kind,actor,source_context FROM inbox
                             WHERE turn_id=? AND session_id=? AND control IS NULL
                               AND coalesce(disposition,'')<>'steer_rejected'""",
                            (task_id, session.session_id)).fetchall()
    configured = session.config.get('managed_origin')
    if configured == 'observer' and rows and all(r['kind'] == 'observation' for r in rows):
        return 'observer', str(session.config.get('managed_subject') or 'observer')
    if configured == 'scheduled' and rows and all(r['kind'] == 'automatic' for r in rows):
        return 'scheduled', str(session.config.get('managed_subject') or 'scheduled')
    if configured in {'observer', 'scheduled'}:
        return 'collaborator', 'unverified'
    if rows and all(r['kind'] == 'user' and r['actor'] == rows[0]['actor'] and r['actor'] for r in rows):
        subject = rows[0]['actor']
        if session.config.get('public') or configured == 'public_frontend':
            return 'public_frontend', subject
        roles = {json.loads(r['source_context'] or '{}').get('actor_role') for r in rows}
        from .update.im_commands import owner
        if roles == {'owner'} and owner(session.config, subject, platform=session.target.platform):
            return 'owner', subject
        return 'collaborator', subject
    return 'collaborator', 'unverified'


def make_lease(store, session, task_id):
    origin, subject = turn_identity(store, session, task_id)
    ceiling = session.config['managed_capabilities']
    if not isinstance(ceiling, dict):
        raise ValueError('managed_capabilities must map origin to capabilities')
    caps = ceiling.get(origin, ())
    if subject == 'unverified':
        caps = ()
    return OriginLease(origin, session.target.platform, session.target.channel, subject, caps)


@dataclass(frozen=True)
class ManagedOperation:
    capability: str
    handler: Callable | None = None
    readonly: bool = False
    description: str = ''
    input_schema: dict | None = None
    # Only media.read can use asynchronous preparation; it never gets enqueue.
    prepare_media: Callable | None = None

    def __post_init__(self):
        if (not self.capability or (self.prepare_media is None and not callable(self.handler))
                or inspect.iscoroutinefunction(self.handler)
                or (self.prepare_media is not None and (not self.readonly or not callable(self.prepare_media)))):
            raise ValueError('managed operations need a capability and a synchronous commit handler')


@dataclass(frozen=True)
class SourceItem:
    item_id: str
    source_key: str
    subject: str
    consumption_order: int | None
    author_text: str
    quoted_text: str


@dataclass(frozen=True)
class BoundAction:
    binding_id: str
    source_target: Target
    target: Target
    capability: str
    allowed_parts: tuple[str, ...]

    def __post_init__(self):
        if (not self.binding_id or not self.capability or not self.allowed_parts
                or isinstance(self.allowed_parts, str)
                or not set(self.allowed_parts) <= {'text', 'markdown', 'image', 'file', 'audio', 'diff'}):
            raise ValueError('invalid bound action')
        object.__setattr__(self, 'allowed_parts', tuple(sorted(set(self.allowed_parts))))

    def encode(self):
        return {**asdict(self), 'allowed_parts': list(self.allowed_parts)}


def bound_actions_from_config(config):
    actions = {}
    for binding_id, spec in config.get('bound_actions', {}).items():
        actions[binding_id] = BoundAction(binding_id, Target(**spec['source_target']),
                                         Target(**spec['target']), spec['capability'], spec['allowed_parts'])
    return actions


def check_action_files(session, parts):
    root = Path(session.workspace).resolve()
    for part in parts:
        for path in part_media_paths(part):
            try:
                file = Path(path).resolve(strict=True)
                if file.is_relative_to(root) and file.is_file():
                    continue
            except (OSError, RuntimeError):
                pass
            raise PermissionError('task_capability_denied')


@dataclass(frozen=True)
class OperationContext:
    identity: OriginLease
    target: Target
    _admit: Callable | None
    turn_id: str = ''
    _source_items: Callable | None = None
    _admit_bound: Callable | None = None
    _latest_source_id: Callable | None = None

    def enqueue(self, key, parts):
        if self._admit is None:
            raise PermissionError('task_capability_denied')
        return self._admit(key, parts)

    def source_items(self, consumed_only: bool = True) -> tuple[SourceItem, ...]:
        return self._source_items(consumed_only) if self._source_items is not None else ()

    def latest_source_item_id(self):
        """Latest consumed author item, including inputs without normalized text."""
        return self._latest_source_id() if self._latest_source_id else None

    def enqueue_bound(self, binding_id, key, parts):
        if self._admit_bound is None:
            raise PermissionError('task_capability_denied')
        return self._admit_bound(binding_id, key, parts)


class ManagedActions:
    def __init__(self, store, policy, delivery):
        self.store, self.policy, self.delivery = store, policy, delivery

    def _current(self, row, session, lease):
        self.store.lease(row['token'])
        if (not self.store.db.execute(
                "SELECT 1 FROM turns WHERE turn_id=? AND session_id=? AND state='running'",
                (row['task_id'], session.session_id)).fetchone()
                or turn_identity(self.store, self.store.session(session.session_id), row['task_id'])
                != (lease.turn_origin, lease.subject)):
            raise PermissionError('task_capability_denied')

    def _sources(self, row, session, lease, consumed_only):
        self._current(row, session, lease)
        clause = "AND state='processing' AND consumption_order IS NOT NULL" if consumed_only else (
            "AND state IN ('queued','staged','processing')")
        rows = self.store.db.execute(
            "SELECT item_id,source_key,actor,consumption_order,author_input FROM inbox "
            "WHERE session_id=? AND turn_id=? AND kind='user' AND actor=? AND control IS NULL "
            "AND author_input IS NOT NULL AND coalesce(disposition,'')<>'steer_rejected' " + clause +
            " ORDER BY consumption_order IS NULL,consumption_order,created,rowid",
            (session.session_id, row['task_id'], lease.subject))
        return tuple(SourceItem(item['item_id'], item['source_key'], item['actor'], item['consumption_order'],
                                **asdict(AuthorInput(**json.loads(item['author_input'])))) for item in rows)

    def _binding(self, row, session, lease, target):
        def latest():
            self._current(row, session, lease)
            item = self.store.db.execute(
                "SELECT item_id FROM inbox WHERE session_id=? AND turn_id=? AND kind='user' "
                "AND actor=? AND control IS NULL AND state='processing' AND consumption_order IS NOT NULL "
                "ORDER BY consumption_order DESC LIMIT 1",
                (session.session_id, row['task_id'], lease.subject)).fetchone()
            return item[0] if item else None

        return {'turn_id': row['task_id'],
                '_latest_source_id': latest,
                '_source_items': lambda only: self._sources(row, session, lease, only)}

    @staticmethod
    def _validate_payload(spec, payload):
        if spec.input_schema is not None:
            from .simple_schema import FieldValidator, supports
            if supports(spec.input_schema):
                if not FieldValidator(spec.input_schema).is_valid(payload):
                    raise ValueError('invalid payload')
                return
            from jsonschema import ValidationError, validate
            try:
                validate(payload, spec.input_schema)
            except ValidationError:
                raise ValueError('invalid payload') from None

    @staticmethod
    def _target(row, session):
        return Target(**row['context']['default_target']) if row['context'].get('default_target') else session.target

    async def read_media(self, row, session, payload, operations):
        import asyncio
        from .managed_media import image_result

        origin = row['context'].get('origin_lease')
        spec = operations.get('media.read')
        if not self.policy or not origin or not isinstance(spec, ManagedOperation) or not spec.readonly:
            raise PermissionError('task_capability_denied')
        if set(payload) != {'reference'} or not isinstance(payload['reference'], str):
            raise ValueError('invalid media reference')
        self._validate_payload(spec, payload)
        lease, target = OriginLease(**origin), self._target(row, session)
        self._current(row, session, lease)
        self.policy.require(lease, spec.capability, readonly=True, target=target)
        context = OperationContext(lease, target, None, **self._binding(row, session, lease, target))
        if spec.prepare_media is not None:
            result = spec.prepare_media(context, payload)
        else:
            result = spec.handler(context, payload)
        if inspect.isawaitable(result):
            result = await result
        budget = int(session.config.get('mcp_image_max_bytes', 16 * 1024 * 1024))
        result = await asyncio.to_thread(image_result, result, budget)
        self._current(row, session, lease)
        self.policy.require(lease, spec.capability, readonly=True, target=target)
        return result

    def invoke(self, row, session, name, payload, operations):
        origin = row['context'].get('origin_lease')
        if not origin or not self.policy:
            raise PermissionError('task_capability_denied')
        lease = OriginLease(**origin)
        if turn_identity(self.store, session, row['task_id']) != (lease.turn_origin, lease.subject):
            raise PermissionError('task_capability_denied')
        target = self._target(row, session)
        if name == 'catalog':
            result = []
            for op, spec in operations.items():
                if (not isinstance(spec, ManagedOperation) or (op == 'media.read' and not spec.readonly)
                        or (op != 'media.read' and spec.prepare_media is not None)):
                    continue
                try:
                    self.policy.require(lease, spec.capability, target=target, readonly=spec.readonly)
                except PermissionError:
                    continue
                result.append({'operation': op, 'description': spec.description,
                               'input_schema': spec.input_schema or {'type': 'object'}})
            return {'operations': result}
        spec = operations.get(name)
        if not isinstance(spec, ManagedOperation) or spec.prepare_media is not None or name == 'media.read':
            raise PermissionError('task_capability_denied')
        self._validate_payload(spec, payload)

        invocation_thread = get_ident()
        admission_open = False

        def require_invocation():
            if not admission_open or get_ident() != invocation_thread:
                raise PermissionError('task_capability_denied')

        def admit(key, parts, binding=None):
            require_invocation()
            from .egress.service import Egress
            parts = tuple(parts)
            authority = {'origin': lease.encode(), 'capability': spec.capability}
            destination = target
            if binding is not None:
                if binding.source_target != target or any(p.kind not in binding.allowed_parts for p in parts):
                    raise PermissionError('task_capability_denied')
                # invoke owns the policy lock; re-entering the file lock here would deadlock.
                self.policy._require(lease, binding.capability, target=target)
                authority['binding'] = binding.encode()
                destination = binding.target
            check_action_files(session, parts)
            return Egress(self.store).send(
                session.session_id, key, destination, parts, source_target=target, prepared=False,
                request={'original_parts': [asdict(part) for part in parts], 'action_authority': authority})

        def admit_bound(binding_id, key, parts):
            require_invocation()
            binding = self.delivery.bound_actions.get(binding_id)
            if binding is None:
                raise PermissionError('task_capability_denied')
            return admit(key, parts, binding)

        # Match the route writer's Inbox → policy order. The policy
        # projection is not a grant and never locks Inbox under the file lock.
        with ExitStack() as guard:
            with self.store.tx():
                guard.enter_context(self.policy.commit(lease, spec.capability, target=target, readonly=spec.readonly))
                context = OperationContext(
                    lease, target, None if spec.readonly else admit,
                    _admit_bound=None if spec.readonly else admit_bound, **self._binding(row, session, lease, target))
                # Re-read lifetime and admitted speaker under the same writer
                # lock as the commit; a steered or settled turn cannot race it.
                self._current(row, session, lease)
                admission_open = True
                try:
                    result = spec.handler(context, payload)
                finally:
                    admission_open = False
                if inspect.isawaitable(result):
                    if inspect.iscoroutine(result):
                        result.close()
                    raise TypeError('managed handler returned an awaitable')
        self.delivery.wake.set()
        return result


def issued_origin(store, session, turn_id):
    """Read the minted ceiling; never refresh a queued grant from route defaults."""
    row = store.db.execute("""SELECT context FROM leases WHERE session_id=? AND task_id=?
                           AND json_type(context,'$.origin_lease')='object'
                           ORDER BY rowid DESC LIMIT 1""", (session.session_id, turn_id)).fetchone()
    if row:
        origin = OriginLease(**json.loads(row['context'])['origin_lease'])
        if (origin.turn_origin, origin.subject) == turn_identity(store, session, turn_id):
            return origin
    return None


def bound_final_authority(store, session, turn_id):
    """An automatic final is also a managed write; keep its original ceiling."""
    origin = issued_origin(store, session, turn_id)
    if origin and 'reply.final' in origin.capabilities:
        return {'origin': origin.encode(), 'capability': 'reply.final'}
    return None
