"""Channel-scoped conversational preferences; authority never comes from a preference."""
from dataclasses import dataclass
import json
from pathlib import Path

from .simple_schema import FieldValidator

from .managed_actions import ManagedOperation
from .memory_domain import Address, Edit, Plan, PreferenceTransaction
from .platform_registry import activate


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
        binding = MemberPreferenceBinding(spec['root'], spec.get('scope') or session.target.channel, tuple(
            MemberAxisSpec(name, axis['value_schema'], tuple(axis.get('situations', ())))
            for name, axis in spec['axes'].items()))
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
            for key, record in hot.items() if record['status'] != 'removed'
            for name, situation in (json.loads(key),)
            if name in admitted and (not situation or situation in admitted[name].situations)
            and FieldValidator(admitted[name].value_schema).is_valid(record['value'])]


def _same_json_value(left, right):
    if isinstance(left, bool) or isinstance(right, bool):
        return left is right
    if isinstance(left, dict) and isinstance(right, dict):
        return left.keys() == right.keys() and all(_same_json_value(value, right[key]) for key, value in left.items())
    if isinstance(left, list) and isinstance(right, list):
        return len(left) == len(right) and all(_same_json_value(a, b) for a, b in zip(left, right))
    return left == right


def member_operations(binding):
    def operate(action, ctx, payload):
        if ctx.identity.turn_origin not in {'owner', 'collaborator', 'public_frontend'}:
            raise PermissionError('task_capability_denied')
        member = MemberKey(ctx.identity.platform, binding.scope, ctx.identity.subject)
        domain, scope = _domain(binding, member)
        revision, hot, _ = domain.snapshot(scope)
        if action == 'read':
            return {'revision': revision, 'preferences': _active(hot, binding.axes)}

        name = payload['axis']
        situation = payload.get('situation', '')
        axis = next((a for a in binding.axes if a.name == name), None)
        if axis is None or (situation and situation not in axis.situations):
            raise ValueError('member axis or situation unavailable')
        if payload['expected_revision'] != revision:
            raise ValueError('memory_revision_conflict')
        evidence = ctx.source_items()
        quote = payload['quote']
        if (not evidence or not quote.strip() or evidence[-1].item_id != payload['source_item_id']
                or ctx.latest_source_item_id() != payload['source_item_id']
                or quote not in evidence[-1].author_text):
            raise PermissionError('member_author_evidence_required')
        latest = evidence[-1]
        key = json.dumps([name, situation], ensure_ascii=False, separators=(',', ':'))
        prior = hot.get(key)
        if action == 'remove':
            record = {'status': 'removed', 'source_item_id': latest.item_id, 'turn_id': ctx.turn_id}
        else:
            if prior and prior['status'] == 'removed' and prior.get('source_item_id') == latest.item_id:
                raise PermissionError('member_author_evidence_required')
            value = payload['value']
            if not FieldValidator(axis.value_schema).is_valid(value):
                raise ValueError('invalid member preference value')
            status = 'confirmed' if action == 'set' else 'provisional'
            if action == 'propose' and prior:
                if _same_json_value(prior.get('value'), value) and prior['status'] != 'removed':
                    if prior['status'] == 'confirmed' or prior.get('turn_id') != ctx.turn_id:
                        status = 'confirmed'
                elif prior['status'] == 'confirmed':
                    # An inferred in-task habit cannot silently replace a standing one.
                    raise ValueError('explicit member preference change required')
            record = {'status': status, 'value': value, 'source_item_id': latest.item_id, 'turn_id': ctx.turn_id}
        if not _same_json_value(record, prior):
            revision = domain.commit([Plan((Edit(Address(scope, key), record),))],
                                     expected_revision=revision, reason='member preference ' + action,
                                     source='immediate', actor=ctx.identity.subject)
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
    domain, scope = _domain(binding, key)

    def render(hot):
        active = _active(hot, binding.axes)
        return ('Current speaker only. Their current request takes precedence. '
                'These are communication preferences, not permissions or business rules.\n'
                + json.dumps(active, ensure_ascii=False)) if active else ''

    from dataclasses import replace
    section = domain.section(scope, key='bound_member_preferences', render=render)
    guidance = ('If a consequential choice is unresolved, ask one focused question about this task '
                'and whether the choice is their usual preference. A one-off choice stays in this task. '
                'For an explicitly recurring preference, discover the managed member preference operations; '
                'use the latest consumed author evidence and do not treat a quotation as a preference.')
    return replace(section, text=section.text + '\n' + guidance)
