"""Distribution-owned additive guidance. Selection never grants authority."""

from dataclasses import asdict, dataclass, replace
from azimuthd.core.authority.grant import Audience, session_grant
from azimuthd.core.cognition.projection.context import admitted_text

from azimuthd.core.policy.routes.policy_packs import (
    IDS, LEGACY, GATES, _ids, _configured, resolve_policy_packs,
)


@dataclass(frozen=True)
class PolicyPack:
    id: str
    title: str
    summary: str
    default_enabled: bool
    carrier: str
    content: str
    audiences: tuple[str, ...]


def list_policy_packs():
    return [PolicyPack(key, key.replace('-', ' ').title(), 'Additive session guidance.',
                       key == 'general', 'controller_stable', _render_one(key, 'en'),
                       ('public', 'semi_public') if key == IDS[5] else
                       ('private',) if key == IDS[6] else
                       ('private', 'semi_public', 'public', 'isolated')) for key in IDS]


def activate_shared_groups(table):
    # Only initialized surface adapters can confirm a live shared-group route.
    from azimuthd.core.edge.ports.platform_registry import adapters
    from azimuthd.core.policy.routes.route_view import configured_field_access

    return any(any(configured_field_access(route) != Audience.PRIVATE
                   for route in table.entries(adapter.name).values())
               for adapter in adapters() if adapter.route_collection == 'groups')


def sync_prompt_policy(session, table):
    """Project current host routing facts without persisting or granting authority."""
    if table is None:
        return session
    from azimuthd.core.policy.routes.route_view import configured_field_access

    route = table.session_policy(session.target.platform, session.target.channel) or {}
    cfg = dict(session.config)
    baseline = dict(cfg.get('_route_presentation_base', {}))
    cell = baseline.setdefault('prompt_capabilities', {
        'present': 'prompt_capabilities' in cfg, 'value': cfg.get('prompt_capabilities'),
    })
    # Bindings may already carry an older route overlay. Start from their
    # independently configured facts so deleting a route key revokes it.
    cfg['_route_presentation_base'] = baseline
    cfg['prompt_capabilities'] = {
        **((cell['value'] or {}) if cell['present'] else {}),
        **route.get('prompt_capabilities', {}),
        'public-groups': activate_shared_groups(table),
    }
    cfg.pop('default_session_role', None)
    if ('default_session_role' in route and configured_field_access(route) == Audience.PRIVATE
            and not route.get('isolated_context')):
        cfg['default_session_role'] = route['default_session_role']
    return replace(session, config=cfg)


def capability_facts(session, *, review=False):
    from azimuthd.core.edge.ports.platform_registry import supports
    from azimuthd.core.cognition.projection.prompts import effective_role

    cfg = session.config
    binding = cfg.get('prompt_capabilities') or {}
    # Only the host-bound session record can supply these facts. The flags
    # describe active facilities, not permissions to invoke them.
    active = {name for name in GATES if binding.get(name) is True}
    active.discard('multi-agent')
    # Logical dispatch slots (e.g. hidden group work) are not native threads.
    native = supports(session.target.platform, 'threads') and supports(session.target.platform, 'native_threads')
    if native and (
        session.mission_id or cfg.get('c2c_parent_session_id') or effective_role(session) in ('lead', 'worker')
    ):
        active.add('multi-agent')
    grant = session_grant(session)
    if not grant.allows('host_ops'):
        active.discard('host')
    if review:
        return frozenset(({'multi-agent'} if native else set()) | (active & {'dev'}))
    if grant.audience == Audience.PRIVATE and not (grant.management_fields and binding.get('shared_management') is True):
        active.discard('public-groups')
    return frozenset(active)


def prompt_selection(config, isolated_profile, inherited_ids, inherited_locale, *, audience=None,
                     role=None, capabilities=(), review=False):
    shared = audience in (Audience.PUBLIC, Audience.SEMI_PUBLIC)
    restricted = shared or isolated_profile or review or audience == 'isolated'
    locale = config.get('policy_pack_locale', 'en' if restricted else inherited_locale)
    if locale not in ('en', 'zh'):
        locale = 'en'
    eligible = {'general'}
    if 'dev' in capabilities:
        eligible.add('developer')
    if review:
        eligible.add('role-review')
    elif 'multi-agent' in capabilities:
        eligible.update({None: ('role-lead', 'role-worker'), 'solo': ('role-lead', 'role-worker'),
                         'lead': ('role-lead',), 'worker': ('role-worker',),
                         'review': ('role-review',)}.get(role, ()))
    if not isolated_profile and not review and 'public-groups' in capabilities:
        eligible.add('public-group-runtime' if shared else 'public-group-ops')
    ordered = tuple(key for key in IDS if key in eligible)
    value = config.get('policy_packs', inherited_ids or 'default' if not restricted else 'default')
    if review and value not in ('none', []):
        return list(ordered), locale
    try:
        selected = _configured(value, ordered, legacy_engineering=not restricted and 'dev' in capabilities)
    except ValueError:
        selected = list(ordered)
    if ('policy_packs' not in config and not inherited_ids and not restricted
            and config.get('engineering_methodology') in (True, 'enabled', 'prerelease')):
        selected = [key for key in selected if key != 'developer'] + ['engineering-playbook']
    return selected, locale


def inherited_selection(layers):
    for layer in layers:
        if layer.get('scope') != 'global':
            continue
        for block in layer.get('blocks', ()):
            if block.get('id') == 'policy-pack-selection':
                locale, sep, names = str(block.get('text') or '').partition(':')
                locale = locale.strip()
                if not sep or locale not in ('en', 'zh') or not names.split():
                    raise ValueError('expected locale: pack IDs')
                return locale, _ids(names.split())
    return 'en', []


def _render_one(key, locale, generation=None):
    if key == 'engineering-playbook':
        return admitted_text('azimuthd.core.cognition.projection.instructions', 'engineering-playbook.md', generation=generation)
    filename = f'{key}.zh.md' if locale == 'zh' else f'{key}.md'
    return admitted_text('azimuthd.core.cognition.projection.instructions.packs', filename, generation=generation)


def render_policy_packs(pack_ids, locale='en', *, generation=None):
    if locale not in ('en', 'zh'):
        raise ValueError('unsupported policy pack locale')
    preview = {k for key in _ids(pack_ids) for k in LEGACY.get(key, (key,))}
    return '\n\n'.join(_render_one(key, locale, generation=generation)
                        for key in (*IDS, 'engineering-playbook') if key in preview)


def register(sub):
    parser = sub.add_parser('packs')
    actions = parser.add_subparsers(dest='action', required=True)
    for name in ('list', 'render'):
        action = actions.add_parser(name)
        if name == 'render':
            action.add_argument('pack_ids', nargs='+')
            action.add_argument('--locale', choices=('en', 'zh'), default='en')
        action.add_argument('--json', action='store_true')
        action.set_defaults(handler=_command)


def _command(args):
    if args.action == 'render':
        return render_policy_packs(args.pack_ids, args.locale)
    return [{k: v for k, v in asdict(p).items() if k != 'content'} for p in list_policy_packs()]
