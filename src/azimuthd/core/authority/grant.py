"""Host-issued capability snapshot. No access to storage or transport credentials."""
from __future__ import annotations

from collections.abc import Mapping
from dataclasses import asdict, dataclass, field, replace
from enum import StrEnum
from pathlib import Path
from types import MappingProxyType
from typing import Literal, Protocol, get_args


class Audience(StrEnum):
    PRIVATE = 'private'
    SEMI_PUBLIC = 'semi_public'
    PUBLIC = 'public'


Disclosure = Literal['off', 'summarized', 'raw_live']


ACTIVITY_CEILINGS: Mapping[str, Disclosure] = MappingProxyType({
    Audience.PRIVATE: 'raw_live',
    Audience.SEMI_PUBLIC: 'raw_live',
    Audience.PUBLIC: 'summarized',
})


def activity_ceiling(audience: str) -> Disclosure:
    return ACTIVITY_CEILINGS.get(audience, 'off')


@dataclass(frozen=True)
class Principal:
    actor: str
    verified: bool = True
    human: bool = True
    caller_service: str | None = None
    verified_roles: frozenset[str] = frozenset()


@dataclass(frozen=True)
class PromptProfile:
    human_authority: bool = False
    private_context: bool = False
    calibration: bool = False
    actor: str = ''

    def __post_init__(self):
        if not isinstance(self.actor, str) or not all(type(x) is bool for x in (
                self.human_authority, self.private_context, self.calibration)):
            raise ValueError('invalid prompt profile')


_FS = ('bwrap_ro', 'bwrap_rw', 'host_unrestricted')
_NETWORK = ('netns_socket_proxy', 'filtered_proxy', 'direct')
_SETS = ('api_surfaces', 'allowed_actions', 'plugins', 'services', 'asset_scopes',
         'target_fields', 'management_fields')
_ALL = frozenset({'*'})


def _names(values):
    if not isinstance(values, (tuple, list, set, frozenset)) or not all(
            isinstance(v, str) and v and v.isprintable() and v == v.strip() for v in values):
        raise ValueError('invalid capability identifiers')
    return frozenset(values)


def _meet(left, right):
    if '*' in left:
        return right
    if '*' in right:
        return left
    return left & right


def _has(values, key):
    return bool(key) and ('*' in values or key in values)


@dataclass(frozen=True)
class FileSystem:
    mode: str = 'bwrap_ro'
    rw_roots: tuple[str, ...] = ()
    ro_roots: tuple[str, ...] = ()

    def __post_init__(self):
        if self.mode not in _FS or (self.mode == 'bwrap_ro' and self.rw_roots):
            raise ValueError('invalid filesystem mode')
        for name in ('rw_roots', 'ro_roots'):
            roots = tuple(sorted(_names(getattr(self, name))))
            for root in roots:
                path = Path(root)
                if path.anchor != '/' or not path.name or '..' in path.parts or str(path) != root:
                    raise ValueError('expected canonical absolute named root')
            if name == 'ro_roots' and self.rw_roots:
                roots = tuple(root for root in roots if root not in self.rw_roots)
            object.__setattr__(self, name, roots)

    def intersect(self, other):
        if self.mode == 'host_unrestricted':
            return other
        if other.mode == 'host_unrestricted':
            return self
        rw = set(self.rw_roots).intersection(other.rw_roots)
        ro = set(self.rw_roots + self.ro_roots).intersection(other.rw_roots + other.ro_roots) - rw
        return FileSystem(min(self.mode, other.mode, key=_FS.index), rw, ro)


@dataclass(frozen=True)
class Network:
    egress_mode: str = 'netns_socket_proxy'
    upstream_enforces_public_dns: bool = False

    def __post_init__(self):
        if self.egress_mode not in _NETWORK or type(self.upstream_enforces_public_dns) is not bool:
            raise ValueError('invalid network profile')


_SEND_ACTION = {'c2c': 'c2c_send', 'display': 'display'}
_ADDRESSES = ('new_thread', 'thread', 'channel')
_WAKEUP_KINDS = ('timer', 'event')


def _check_limit_field(field):
    platform, _, channel = field.partition(':')
    if not platform or not channel or '*' in field:
        raise ValueError('expected a physical field')


@dataclass(frozen=True)
class SendLimit:
    """One concrete message destination and optional request-key namespace."""
    field: str
    mode: str
    address: str
    key_prefix: str | None = None

    def __post_init__(self):
        _names((self.field, self.mode, self.address))
        _check_limit_field(self.field)
        if self.mode not in _SEND_ACTION or self.address not in _ADDRESSES:
            raise ValueError('invalid send limit')
        if self.key_prefix is not None:
            _names((self.key_prefix,))

    @property
    def scope(self):
        return self.field, self.mode, self.address

    @property
    def action(self):
        return _SEND_ACTION[self.mode]


@dataclass(frozen=True)
class WakeupLimit:
    field: str
    kind: str
    key_prefix: str
    action = 'wakeups'

    def __post_init__(self):
        _names((self.field, self.kind, self.key_prefix))
        _check_limit_field(self.field)
        if self.kind not in _WAKEUP_KINDS:
            raise ValueError('invalid wakeup kind')

    @property
    def scope(self):
        return self.field, self.kind


def _covers_limit(broad, narrow):
    return broad.scope == narrow.scope and (narrow.key_prefix or '').startswith(broad.key_prefix or '')


def _matches(limits, scope, key):
    if limits is None:
        return True
    for rule in limits:
        if rule.scope == scope:
            prefix = rule.key_prefix
            if prefix is None or (isinstance(key, str) and key.startswith(prefix) and key[len(prefix):].strip()):
                return True
    return False


def _limits(rows, rule_type, grant):
    if rows is None:
        return None
    if not isinstance(rows, (list, tuple)):
        raise ValueError('expected capability limits list')
    limits = set()
    for row in rows:
        if not isinstance(row, rule_type):
            if not isinstance(row, Mapping) or ('key_prefix' in row and row['key_prefix'] is None):
                raise ValueError('invalid capability limit')
            try:
                row = rule_type(**row)
            except TypeError as exc:
                raise ValueError('invalid capability limit') from exc
        if grant.allows(row.action, row.field):
            limits.add(row)
    # Collapse redundant alternatives so set inclusion survives round trips.
    return tuple(sorted((x for x in limits if not any(y != x and _covers_limit(y, x) for y in limits)),
                        key=lambda x: (x.scope, x.key_prefix or '')))


def _meet_limits(left, right):
    if left is None or right is None:
        return right if left is None else left
    return tuple(a if _covers_limit(b, a) else b for a in left for b in right
                 if _covers_limit(a, b) or _covers_limit(b, a))


def _dump_limits(limits):
    if limits is None:
        return None
    return [{k: v for k, v in asdict(row).items() if v is not None} for row in limits]


@dataclass(frozen=True)
class TurnGrant:
    audience: Audience = Audience.PUBLIC
    fs: FileSystem = FileSystem()
    network: Network = Network()
    api_surfaces: frozenset[str] = frozenset()
    allowed_actions: frozenset[str] = frozenset()
    plugins: frozenset[str] = frozenset()
    services: frozenset[str] = frozenset()
    asset_scopes: frozenset[str] = frozenset()
    target_fields: frozenset[str] = frozenset()
    management_fields: frozenset[str] = frozenset()
    prompt_profile: PromptProfile = PromptProfile()
    activity_ceiling: Disclosure = 'off'
    field_actions: tuple[tuple[str, frozenset[str]], ...] = ()
    managed_origin: str = ''
    managed_subject: str = ''
    service_routes: tuple[tuple[str, str], ...] = ()
    send_limits: tuple[SendLimit, ...] | None = None
    wakeup_limits: tuple[WakeupLimit, ...] | None = None
    isolated_credentials: bool = False
    # Each originating delivery imposes its own exact return-address restriction.
    return_edges: frozenset[str] = frozenset()
    # An exact (target, registered operation) write never implies field management.
    operation_writes: frozenset[tuple[str, str]] = frozenset()

    def __post_init__(self):
        object.__setattr__(self, 'audience', Audience(self.audience))
        object.__setattr__(self, 'return_edges', _names(self.return_edges))
        if not (isinstance(self.fs, FileSystem) and isinstance(self.network, Network)
                and isinstance(self.isolated_credentials, bool)
                and isinstance(self.prompt_profile, PromptProfile)
                and self.activity_ceiling in get_args(Disclosure)):
            raise ValueError('invalid grant')
        for name in _SETS:
            object.__setattr__(self, name, _names(getattr(self, name)))
        actions = {key: _names(values) for key, values in dict(self.field_actions).items()}
        actions = {key: values for key, values in actions.items() if _has(self.target_fields, key)
                   and _meet(self.allowed_actions, values) != self.allowed_actions}
        routes = dict(self.service_routes)
        _names(tuple(routes.values()))
        object.__setattr__(self, 'service_routes', tuple(
            (key, routes[key]) for key in sorted(_names(tuple(routes)))))
        object.__setattr__(self, 'field_actions', tuple(
            (key, _meet(self.allowed_actions, actions[key])) for key in sorted(_names(tuple(actions)))))
        writes = set()
        for pair in self.operation_writes:
            if not isinstance(pair, (tuple, list)) or len(pair) != 2 or '*' in _names(pair):
                raise ValueError('invalid field operation write')
            target, name = pair
            if (self.has_surface('cross_field_manage') and self.allows(name, target)
                    and not self.manages(target)):
                writes.add((target, name))
        object.__setattr__(self, 'operation_writes', frozenset(writes))
        object.__setattr__(self, 'send_limits', _limits(self.send_limits, SendLimit, self))
        object.__setattr__(self, 'wakeup_limits', _limits(self.wakeup_limits, WakeupLimit, self))

    def allows(self, action: str, field: str | None = None) -> bool:
        if not _has(self.allowed_actions, action):
            return False
        return field is None or (self.allows_target(field) and _has(
            dict(self.field_actions).get(field, _ALL), action))

    def allows_target(self, field):
        return _has(self.target_fields, field)

    def allows_text_send(self, field, mode, address, request_key):
        """Caller validates message shape and resolves the actual destination."""
        if not field or mode not in _SEND_ACTION or address not in _ADDRESSES:
            return False
        return self.allows(_SEND_ACTION[mode], field) and _matches(
            self.send_limits, (field, mode, address), request_key)

    def allows_wakeup(self, field, kind, request_key):
        return bool(field) and kind in _WAKEUP_KINDS and self.allows('wakeups', field) and _matches(
            self.wakeup_limits, (field, kind), request_key)

    def manages(self, field):
        return self.allows_target(field) and _has(self.management_fields, field)

    def allows_operation(self, field, name, *, readonly):
        if not self.has_surface('cross_field_manage') or not self.allows_target(field):
            return False
        if name is None:
            return readonly
        return self.allows(name, field) and (
            readonly or self.manages(field) or (field, name) in self.operation_writes)

    def has_surface(self, name):
        return _has(self.api_surfaces, name)

    def allows_plugin(self, name):
        return _has(self.plugins, name)

    def allows_service(self, name):
        return _has(self.services, name)

    def allows_asset(self, namespace):
        return _has(self.asset_scopes, namespace)

    def to_dict(self):
        return dict(audience=str(self.audience), fs={**asdict(self.fs),
                    'rw_roots': list(self.fs.rw_roots), 'ro_roots': list(self.fs.ro_roots)},
                    network=asdict(self.network), prompt_profile=asdict(self.prompt_profile),
                    activity_ceiling=self.activity_ceiling,
                    isolated_credentials=self.isolated_credentials,
                    return_edges=sorted(self.return_edges),
                    operation_writes=[list(pair) for pair in sorted(self.operation_writes)],
                    managed_origin=self.managed_origin, managed_subject=self.managed_subject,
                    send_limits=_dump_limits(self.send_limits), wakeup_limits=_dump_limits(self.wakeup_limits),
                    service_routes=dict(self.service_routes),
                    field_actions={k: sorted(v) for k, v in self.field_actions},
                    **{key: sorted(getattr(self, key)) for key in _SETS})

    @classmethod
    def from_dict(cls, value):
        data = dict(value)
        return cls(fs=FileSystem(**data.pop('fs')), network=Network(**data.pop('network')),
                   prompt_profile=PromptProfile(**data.pop('prompt_profile')), **data)

    def intersect(self, other: TurnGrant) -> TurnGrant:
        """Keep this binding's audience and actor; never inherit broader powers."""
        sets = {k: _meet(getattr(self, k), getattr(other, k)) for k in _SETS}
        left, right = dict(self.field_actions), dict(other.field_actions)
        profile, cap = self.prompt_profile, other.prompt_profile
        # A full manager can cover an exact write on either side of a meet.
        writes = {pair for pair in self.operation_writes | other.operation_writes
                  if self.allows_operation(*pair, readonly=False) and other.allows_operation(*pair, readonly=False)}
        return replace(self, **sets, fs=self.fs.intersect(other.fs),
                       isolated_credentials=self.isolated_credentials or other.isolated_credentials,
                       return_edges=self.return_edges | other.return_edges,
                       operation_writes=writes,
                       send_limits=_meet_limits(self.send_limits, other.send_limits),
                       wakeup_limits=_meet_limits(self.wakeup_limits, other.wakeup_limits),
                       network=replace(self.network, egress_mode=min(
                           self.network.egress_mode, other.network.egress_mode, key=_NETWORK.index)),
                       field_actions={k: _meet(left.get(k, _ALL), right.get(k, _ALL))
                                      for k in left.keys() | right.keys() if _has(sets['target_fields'], k)},
                       prompt_profile=PromptProfile(profile.human_authority and cap.human_authority,
                                                    profile.private_context and cap.private_context,
                                                    profile.calibration and cap.calibration, profile.actor))

    def covers(self, other: TurnGrant) -> bool:
        """Compare execution rights, not identities or display settings."""
        common = other.intersect(self)
        if (common.fs != other.fs or common.network != other.network
                or common.return_edges != other.return_edges
                or common.operation_writes != other.operation_writes
                or common.isolated_credentials != other.isolated_credentials):
            return False
        if any(getattr(common, k) != getattr(other, k) for k in _SETS):
            return False
        if common.send_limits != other.send_limits and other.target_fields and any(
                other.allows(action) for action in _SEND_ACTION.values()):
            return False
        if common.wakeup_limits != other.wakeup_limits and other.target_fields and other.allows('wakeups'):
            return False
        before = dict(other.field_actions)
        return all(_meet(other.allowed_actions, before.get(k, _ALL)) ==
                   _meet(other.allowed_actions, actions) for k, actions in common.field_actions)


def session_grant(session) -> TurnGrant:
    """Read only a host-projected ephemeral session; never use on an inbound config."""
    try:
        return TurnGrant.from_dict(session.config['turn_grant'])
    except (AttributeError, KeyError, TypeError, ValueError):
        return TurnGrant()


@dataclass(frozen=True)
class GrantContext:
    policy: object = None
    route: Mapping = field(default_factory=dict)
    services: Mapping = field(default_factory=dict)
    target_fields: frozenset[str] | None = None
    origin_field: str | None = None
    plugins: frozenset[str] = frozenset()
    public_plugins: frozenset[str] = frozenset()
    route_plugins: frozenset[str] = frozenset()
    service_mounts: frozenset[str] = frozenset()
    public_mounts: frozenset[str] = frozenset()
    route_data_services: frozenset[str] = frozenset()
    asset_roots: Mapping = field(default_factory=dict)
    upstream_enforces_public_dns: bool = False
    related_fields: frozenset[str] | None = None
    operations: tuple = ()
    service_delegate: str | None = None
    source_public: bool = False
    service_routes: Mapping = field(default_factory=dict)
    subjects: Mapping = field(default_factory=dict)
    native_member_preferences: bool = False
    native_channel_model_switch: bool = False
    native_self_rebuild: bool = False
    verified_readonly_views: tuple[str, ...] = ()
    native_writer: bool = False
    bound_private_origin: bool = False


class PolicyCompiler(Protocol):
    def compile(self, principal: Principal, field: str, audience: Audience,
                context: GrantContext) -> TurnGrant: ...


class DefaultPersonalCompiler:
    def compile(self, principal, field, audience, context):
        from .personal import limited_grant, personal_grant
        if not principal.verified or audience == Audience.PUBLIC:
            return limited_grant(principal, field, audience, context)
        return personal_grant(principal, field, audience, context)


def compile_grant(principal: Principal, field: str, audience: Audience | str,
                  context: GrantContext, *, compiler: PolicyCompiler | None = None) -> TurnGrant:
    """One admission boundary for built-in and custom policies."""
    from azimuthd.core.policy.routes.route_view import configured_field_access
    from .personal import constrain, limited_grant

    route = context.route
    if not field or not route.get('enabled', True):
        raise PermissionError('inactive_field')
    audience = min(Audience(audience), Audience(configured_field_access(route)),
                   key=(Audience.PUBLIC, Audience.SEMI_PUBLIC, Audience.PRIVATE).index)
    if principal.actor.startswith('service:') or principal.caller_service is not None:
        name = principal.caller_service
        from .identity.service_auth import registered_service
        service = registered_service({'services': context.services}, name)
        if not principal.verified or principal.actor != 'service:' + name:
            raise PermissionError('service_unavailable')
        delegate = service.get('delegate')
        if 'delegate' in service and (not isinstance(delegate, str) or not delegate.strip()
                                      or delegate.startswith('service:')):
            raise PermissionError('invalid_service_delegate')
        principal = replace(principal, human=False)
        context = replace(context, service_delegate=delegate)
    if not principal.actor or principal.actor in ('unverified', 'external'):
        principal = replace(principal, verified=False)
    if principal.actor == 'local:automation':
        principal = replace(principal, human=False,
                            verified=principal.verified and audience == Audience.PRIVATE)
    if context.source_public or route.get('observation') or (route.get('companion') and not principal.caller_service):
        principal = replace(principal, verified=False)

    # Registration secrets are not compiler input. A policy receives only
    # this caller's resolved delegate, never another service's credentials.
    context = replace(context, services={})
    if not principal.verified or audience == Audience.PUBLIC:
        result = limited_grant(principal, field, audience, context)
        if compiler is not None and principal.verified:
            result = result.intersect(compiler.compile(principal, field, audience, context))
    else:
        result = (compiler or DefaultPersonalCompiler()).compile(principal, field, audience, context)
    result = constrain(result, principal, field, audience, context)
    return replace(result, audience=audience, activity_ceiling=activity_ceiling(audience),
                   network=replace(result.network,
                                   upstream_enforces_public_dns=context.upstream_enforces_public_dns))
