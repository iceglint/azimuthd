"""Validate existing policy-pack selectors without loading prompt resources."""

IDS = ('general', 'developer', 'role-lead', 'role-worker', 'role-review',
       'public-group-runtime', 'public-group-ops')
LEGACY = {
    'execution-closure': IDS[:4],
    'epistemic-probing': IDS[:2],
    'constraint-hierarchy': tuple(IDS[i] for i in (0, 1, 4, 5, 6)),
    'delivery-readability': tuple(IDS[i] for i in (0, 1, 2, 3, 5, 6)),
}
GATES = frozenset({'dev', 'multi-agent', 'public-groups', 'cloud-gpu', 'host'})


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
