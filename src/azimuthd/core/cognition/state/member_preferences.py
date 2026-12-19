"""Channel-scoped conversational preferences; authority never comes from a preference."""
from dataclasses import dataclass, field
import json
from pathlib import Path

from azimuthd.core.edge.ports.simple_schema import FieldValidator
from azimuthd.core.cognition.state import member_cognitive as cognitive
from azimuthd.core.cognition.projection.cognitive_projection import Audience
from azimuthd.core.policy.routes.hot_document import DocumentConflictError

from azimuthd.core.authority.grants.managed_actions import ManagedOperation
from azimuthd.core.cognition.state.memory_domain import Address, Edit, Plan, PreferenceTransaction
from azimuthd.core.edge.ports.platform_registry import activate


@dataclass(frozen=True)
class MemberKey:
    platform: str
    scope: str
    subject: str


@dataclass(frozen=True)
class MemberAxisSpec:
    name: str
    value_schema: dict
    situations: tuple[str, ...] = ()


@dataclass(frozen=True)
class MemberPreferenceBinding:
    root: Path | str
    scope: str
    axes: tuple[MemberAxisSpec, ...]
    cognitive_state: Path | str | None = None
    peers: dict = field(default_factory=dict)
    defaults: tuple = ()
    trust_tier: str = 'private'

    def __post_init__(self):
        names = [axis.name for axis in self.axes]
        if not self.scope or any(not name for name in names) or len(set(names)) != len(names):
            raise ValueError('invalid member preference binding')
        for axis in self.axes:
            FieldValidator(axis.value_schema)


def binding_for(session):
    adapter = activate(session.target.platform)
    binding = adapter.member_preferences(session) if adapter and adapter.member_preferences else None
    if binding is None and (spec := session.config.get('member_preferences')):
        if not spec.get('root') and not session.config.get('_cognitive_member_state'):
            return None
        binding = MemberPreferenceBinding(spec.get('root'), spec.get('scope') or session.target.channel, tuple(
            MemberAxisSpec(name, axis['value_schema'], tuple(axis.get('situations', ())))
            for name, axis in spec['axes'].items()), session.config.get('_cognitive_member_state'),
                                          session.config.get('_cognitive_member_share', {}),
                                          tuple(session.config.get('_cognitive_member_defaults', ())),
                                          session.config.get('_cognitive_member_tier', 'private'))
    if binding is not None and not isinstance(binding, MemberPreferenceBinding):
        raise ValueError('invalid member preference binding')
    return binding


def _domain(binding, key):
    # The JSON tuple is an in-domain address, not a filename.
    scope = json.dumps([key.platform, key.scope, key.subject], ensure_ascii=False, separators=(',', ':'))
    return PreferenceTransaction(binding.root, scopes=(scope,)), scope


def _active(hot, axes):
    admitted = {axis.name: axis for axis in axes}
    return [dict(axis=name, situation=situation, status=record['status'], value=record['value'])
            for key, record in hot.items() if record['status'] in {'provisional', 'confirmed'}
            for name, situation in (json.loads(key),)
            if (name in admitted and (not situation or situation in admitted[name].situations)
                and FieldValidator(admitted[name].value_schema).is_valid(record['value']))
            or (cognitive.RULE_ID.fullmatch(name) and not situation and isinstance(record['value'], str))]


def _same_json_value(left, right):
    if isinstance(left, bool) or isinstance(right, bool):
        return left is right
    if isinstance(left, dict) and isinstance(right, dict):
        return left.keys() == right.keys() and all(_same_json_value(value, right[key]) for key, value in left.items())
    if isinstance(left, list) and isinstance(right, list):
        return len(left) == len(right) and all(_same_json_value(a, b) for a, b in zip(left, right))
    return left == right


def _snapshot(binding, key):
    if not binding.cognitive_state:
        domain, scope = _domain(binding, key)
        return domain.snapshot(scope)[:2]
    domain = f'{key.platform}:{key.scope}'
    audience = Audience(binding.trust_tier, frozenset(), domain, key.subject)
    revision, rows = cognitive.self_snapshot(binding.cognitive_state, domain, key.subject, audience)
    return revision, {json.dumps(list(k), ensure_ascii=False, separators=(',', ':')): v
                      for k, v in rows.items()}


def _view(binding, key, hot):
    personal = _active(hot, binding.axes)
    if not binding.cognitive_state:
        return personal
    shared = cognitive.shared_axes(binding.cognitive_state, binding.peers.get(key.subject, ()),
                                   binding.axes, tier=binding.trust_tier)
    return cognitive.effective(binding.cognitive_state, f'{key.platform}:{key.scope}', key.subject, personal,
                               shared=shared, defaults=binding.defaults, tier=binding.trust_tier)


def member_operations(binding):
    def operate(action, ctx, payload):
        grant = getattr(ctx, 'grant', None)
        if grant is None:
            raise PermissionError('turn_grant_missing')
        platform, _, subject = grant.prompt_profile.actor.partition(':')
        field = f'{ctx.target.platform}:{ctx.target.channel}'
        if (not subject or platform != ctx.target.platform
                or not grant.allows('member_preferences.' + action, field)):
            raise PermissionError('task_capability_denied')
        member = MemberKey(platform, binding.scope, subject)
        if binding.cognitive_state:
            if (ctx.target.platform, ctx.target.channel) != (member.platform, member.scope):
                raise PermissionError('member_author_evidence_required')
            ctx.check_member_binding(binding)
        revision, hot = _snapshot(binding, member)
        if action == 'read':
            return {'revision': revision, 'preferences': _view(binding, member, hot)}

        name = payload['axis']
        situation = payload.get('situation', '')
        axis = next((a for a in binding.axes if a.name == name), None)
        rule = bool(binding.cognitive_state and cognitive.RULE_ID.fullmatch(name) and not situation)
        if not rule and (axis is None or (situation and situation not in axis.situations)):
            raise ValueError('member axis or situation unavailable')
        if payload['expected_revision'] != revision:
            raise ValueError('memory_revision_conflict')
        latest = cognitive.verify_online(ctx, payload)
        key = json.dumps([name, situation], ensure_ascii=False, separators=(',', ':'))
        prior = hot.get(key)
        if action == 'remove':
            record = {'status': 'removed', 'source_item_id': latest.item_id, 'turn_id': ctx.turn_id}
        else:
            if prior and prior['status'] == 'removed' and prior.get('source_item_id') == latest.item_id:
                raise PermissionError('member_author_evidence_required')
            value = payload['value']
            if rule and (action == 'propose' or value != payload['quote'] or not 0 < len(value) <= 2000):
                raise ValueError('free text must be an explicit in-domain author excerpt')
            if not rule and not FieldValidator(axis.value_schema).is_valid(value):
                raise ValueError('invalid member preference value')
            status = 'confirmed' if action == 'set' else 'provisional'
            if action == 'propose' and prior and prior['status'] != 'quarantined':
                if _same_json_value(prior.get('value'), value) and prior['status'] != 'removed':
                    if prior['status'] == 'confirmed' or prior.get('turn_id') != ctx.turn_id:
                        status = 'confirmed'
                elif prior['status'] == 'confirmed':
                    # An inferred in-task habit cannot silently replace a standing one.
                    raise ValueError('explicit member preference change required')
            record = {'status': status, 'value': value, 'source_item_id': latest.item_id, 'turn_id': ctx.turn_id}
        if binding.cognitive_state:
            record['tier'] = binding.trust_tier
        if not _same_json_value(record, prior):
            if binding.cognitive_state:
                try:
                    revision = cognitive.commit_self(binding.cognitive_state,
                                                     f'{member.platform}:{member.scope}', member.subject,
                                                     name, situation, record, ctx, latest, revision)
                except DocumentConflictError:
                    raise ValueError('memory_revision_conflict') from None
            else:
                domain, scope = _domain(binding, member)
                revision = domain.commit([Plan((Edit(Address(scope, key), record),))],
                                         expected_revision=revision, reason='member preference ' + action,
                                         source='immediate', actor=grant.prompt_profile.actor)
        return {'revision': revision, 'status': record['status']}

    schema = {'axis': {'type': 'string'}, 'situation': {'type': 'string'},
              'source_item_id': {'type': 'string'}, 'quote': {'type': 'string'},
              'expected_revision': {'type': 'integer', 'minimum': 0}}
    required = ['axis', 'source_item_id', 'quote', 'expected_revision']
    descriptions = {
        'read': 'Read my permitted communication preferences and current revision.',
        'propose': 'Record a trial only when my latest author text explicitly expresses a recurring choice.',
        'set': 'Confirm an explicitly requested standing communication preference.',
        'remove': 'Withdraw a preference upon my explicit correction or removal request.',
    }
    operations = {}
    for action, description in descriptions.items():
        value = action in {'propose', 'set'}
        fields = ({**schema, **({'value': {}} if value else {})} if action != 'read' else {})
        name = 'member_preferences.' + action
        operations[name] = ManagedOperation(
            name, lambda ctx, payload, action=action: operate(action, ctx, payload),
            readonly=action == 'read', description=description,
            input_schema={'type': 'object', 'properties': fields, 'additionalProperties': False,
                          'required': required + (['value'] if value else []) if action != 'read' else []})
    return operations


def member_section(binding, key):
    def render(hot):
        active = _view(binding, key, hot)
        return ('Current speaker only. Their current request takes precedence. '
                'These are communication preferences, not permissions or business rules.\n'
                + json.dumps(active, ensure_ascii=False)) if active else ''

    from dataclasses import replace
    if binding.cognitive_state:
        from azimuthd.core.edge.ports.contracts import ContextSection
        from azimuthd.core.cognition.state.cognitive_store import digest
        try:
            text = render(_snapshot(binding, key)[1])
        except PermissionError:
            text = ''
        section = ContextSection('memory', text or '[bound_member_preferences empty: replace its previous contents.]',
                                 'bound memory domain', static_key='bound_member_preferences',
                                 static_version=digest(text))
    else:
        domain, scope = _domain(binding, key)
        section = domain.section(scope, key='bound_member_preferences', render=render)
    guidance = ('If a consequential choice is unresolved, ask one focused question about this task '
                'and whether the choice is their usual preference. A one-off choice stays in this task. '
                'For an explicitly recurring preference, discover the managed member preference operations; '
                'use the latest consumed author evidence and do not treat a quotation as a preference.')
    return replace(section, text=section.text + '\n' + guidance)
