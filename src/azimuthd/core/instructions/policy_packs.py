"""Distribution-owned additive guidance. Selection never grants authority."""

from dataclasses import asdict, dataclass
from ..context import admitted_text

IDS = ('general', 'developer', 'role-lead', 'role-worker', 'role-review',
       'public-group-runtime', 'public-group-ops')
LEGACY = {
    'execution-closure': IDS[:4],
    'epistemic-probing': IDS[:2],
    'constraint-hierarchy': tuple(IDS[i] for i in (0, 1, 4, 5, 6)),
    'delivery-readability': tuple(IDS[i] for i in (0, 1, 2, 3, 5, 6)),
}
GATES = frozenset({'dev', 'multi-agent', 'public-groups', 'cloud-gpu', 'host'})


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


def _ids(values):
    if not isinstance(values, list) or not all(
        isinstance(v, str) and (v in IDS or v in LEGACY or v == 'engineering-playbook')
        for v in values
    ):
        raise ValueError('expected a list of known policy pack IDs')
    return list(dict.fromkeys(values))


def _configured(value, eligible, *, legacy_engineering=False):
    if value == 'none':
        return []
    if value in ('default', 'all'):
        return list(eligible)
    if isinstance(value, dict):
        if value.keys() - {'enable', 'disable'}:
            raise ValueError('unknown policy pack option')
        enabled = _ids(value.get('enable', []))
        denied = set(_ids(value.get('disable', [])))
        # For a legacy exclusion, remove only that legacy source's contribution.
        # An explicit new ID exclusion takes precedence over every source.
        baseline = list(LEGACY) if denied & LEGACY.keys() else list(eligible)
        selected = set(k for key in baseline + enabled if key not in denied
                       for k in LEGACY.get(key, (key,))) - denied
    else:
        keys = _ids(value)
        if set(keys) == set(LEGACY):
            return list(eligible)
        selected = {k for key in keys for k in LEGACY.get(key, (key,))}
    if legacy_engineering and 'engineering-playbook' in selected:
        return [key for key in eligible if key != 'developer'] + ['engineering-playbook']
    return [key for key in eligible if key in selected]


def resolve_policy_packs(config):
    """Validate configured IDs; return an ungated preview for config diagnostics."""
    locale = config.get('policy_pack_locale', 'en')
    if locale not in ('en', 'zh'):
        raise ValueError('unsupported policy pack locale')
    return _configured(config.get('policy_packs', 'default'), IDS, legacy_engineering=True)


def activate_shared_groups(table):
    # Only initialized surface adapters can confirm a live shared-group route.
    from ..platform_registry import adapters
    return any(any(route.get('scope') in ('public', 'semi_public')
                   or route.get('access') in ('public', 'semi_public')
                   or table.context_policy(adapter.name, target).get('semi_public')
                   for target, route in table.entries(adapter.name).items())
               for adapter in adapters() if adapter.route_collection == 'groups')


def capability_facts(session, *, review=False, owner=False):
    cfg = session.config
    binding = cfg.get('prompt_capabilities') or {}
    # Only the host-bound session record can supply these facts. The flags
    # describe active facilities, not permissions to invoke them.
    active = {name for name in GATES if binding.get(name) is True}
    from ..platform_registry import supports
    if supports(session.target.platform, 'threads') and (
        session.mission_id or cfg.get('c2c_parent_session_id')
    ):
        active.add('multi-agent')
    private = not (cfg.get('public') or cfg.get('semi_public') or cfg.get('isolated_context'))
    if not private or not owner:
        active.discard('host')
    if review:
        return frozenset({'multi-agent'} | (active & {'dev'}))
    if private and not (owner and binding.get('shared_management') is True):
        active.discard('public-groups')
    return frozenset(active)


def prompt_selection(config, isolated_profile, inherited_ids, inherited_locale, *, audience=None,
                     role=None, capabilities=(), review=False):
    shared = config.get('public') or config.get('semi_public') or audience in ('public', 'semi_public')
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


def continuation_anchor(pack_ids, locale):
    label = '沿用当前策略包' if locale == 'zh' else 'Continue applying these unchanged policy packs'
    return f"[{label}: {', '.join(pack_ids)}]"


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
        return admitted_text('azimuthd.core.instructions', 'engineering-playbook.md', generation=generation)
    filename = f'{key}.zh.md' if locale == 'zh' else f'{key}.md'
    return admitted_text('azimuthd.core.instructions.packs', filename, generation=generation)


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
