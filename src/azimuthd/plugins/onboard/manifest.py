"""Narrow installation manifest, distinct from inferred authority or raw config."""
import asyncio
import json
from pathlib import Path
import re
import unicodedata

from azimuthd.plugins.calibration.schema import FIELD_VALUES
from azimuthd.plugins.onboard.distill import BUCKETS, valid_calendar, unsafe
from azimuthd.plugins.onboard.privacy import safe_ref, SECRET as MASK

FIELDS = {'schema_version','draft_id','target','install','audience_profile','pref_candidates',
          'source_receipts','workspace_choices','dream'}
TOKEN = re.compile(r'[A-Za-z0-9._:@/+-]{1,160}')

def keys(obj, allowed, label):
    if not isinstance(obj, dict) or set(obj)-allowed:
        raise ValueError(f'invalid {label} fields')


def require(value, label):
    if not value:
        raise ValueError(f'invalid {label}')


def plain(value, label):
    require(isinstance(value, str) and value.strip() and not MASK.search(value), label)
    return value.strip()


def load(path, state):
    return validate(json.loads(Path(path).read_text()), state)


def validate(obj, state):
    keys(obj, FIELDS, 'manifest')
    require(obj.get('schema_version') == 1 and isinstance(obj.get('draft_id'), str)
            and safe_ref(obj['draft_id']) and '/' not in obj['draft_id'], 'manifest identity')
    target = obj.get('target', {})
    keys(target, {'state_dir','expected_pref_revision'}, 'target')
    require(isinstance(target.get('state_dir'), str) and Path(target['state_dir']).resolve() == state, 'target state directory')
    rev = target.get('expected_pref_revision')
    require('expected_pref_revision' not in target or (type(rev) is int and rev >= 1), 'profile revision')
    init = obj.get('install', {})
    keys(init, {'preset','route','harness','model','account_ref','provider_ref'}, 'install')
    require(init.get('preset','personal') == 'personal' and init.get('route','cli:local') == 'cli:local', 'local personal route')
    for key in ('harness','model','account_ref','provider_ref'):
        if init.get(key) is not None:
            require(isinstance(init[key], str) and TOKEN.fullmatch(init[key]) and not MASK.search(init[key]), key)
    if obj.get('dream') not in (None, False):
        raise ValueError('no approved local DreamJob was supplied; remove the optional job or run it separately')
    profile = obj.get('audience_profile', {})
    keys(profile, FIELD_VALUES.keys(), 'audience profile')
    for axis, rules in profile.items():
        require(isinstance(rules, list), 'audience rules')
        for rule in rules:
            keys(rule, {'when','value','behavior'}, 'audience rule')
            require(rule.get('value') in FIELD_VALUES[axis], 'audience value')
            for k in ('when','behavior'):
                plain(rule.get(k), k)
                require(not unsafe(rule[k]), k)
    prefs = obj.get('pref_candidates', [])
    require(isinstance(prefs, list), 'preferences')
    seen = set()
    for item in prefs:
        keys(item, {'id','bucket','text','domain','occurred_at','evidence','review','claimed'}, 'preference')
        ident = item.get('id')
        require(isinstance(ident, str) and re.fullmatch(r'[A-Za-z0-9_-]{1,70}', ident)
                and ident not in seen and not ident.startswith('sec-auth-'), 'preference identity')
        seen.add(ident)
        require(item.get('bucket') in BUCKETS, 'preference bucket')
        plain(item.get('text'), 'preference text')
        if item['bucket'] == 'FACT_EVENT':
            require(valid_calendar(item.get('occurred_at')), 'fact date')
        if item['bucket'] == 'DOMAIN_PREF':
            require(not unsafe(plain(item.get('domain'), 'domain')), 'domain')
        if unsafe(item['text']) and item['bucket'] != 'DROP_NOISE':
            raise ValueError('permission rules are not imported as preferences')
        refs = item.get('evidence', [])
        require(isinstance(refs, list) and all(isinstance(ref, dict) and set(ref) == {'conv_id','event_id'}
                and safe_ref(ref['conv_id']) and type(ref['event_id']) is int and ref['event_id'] > 0 for ref in refs), 'evidence')
        if item.get('claimed'):
            require(item.get('claimed') is True and item.get('review') in (None,'connector_unclaimed'), 'claim')
    require(sum(p['bucket'] == 'GLOBAL_PREF' for p in prefs) <= 8, 'global preference budget')
    workspaces = obj.get('workspace_choices', [])
    require(isinstance(workspaces, list), 'workspace selection')
    for path in workspaces:
        plain(path, 'workspace')
        require(Path(path).is_absolute() and Path(path).is_dir(), 'existing absolute workspace')
    sources = obj.get('source_receipts', [])
    require(isinstance(sources, list) and all(safe_ref(s) for s in sources), 'source receipts')
    return {**obj, 'target': target, 'install': init,
            'pref_candidates': prefs, 'audience_profile': profile, 'workspace_choices': workspaces,
            'source_receipts': sources}


def install_spec(obj, state, cfg=None):
    from azimuthd.core.edge.ports.contracts import Session, Target
    from azimuthd.core.edge.ports.harness_registry import get, standalone_service
    from azimuthd.core.policy.models.model_selection import read_catalog, validate_requested_choice

    install = obj['install']
    harness, model = install.get('harness') or 'mock', install.get('model') or 'default'
    require(harness in standalone_service().harness_choices and getattr(get(harness), 'prepare_local', None),
            'local harness')
    spec = {'harness': harness, 'model': model}
    provider = install.get('provider_ref')
    if provider:
        spec['provider'] = provider
    if model == 'default':
        return spec
    if harness == 'mock':
        raise ValueError('Mock only supports the default model')
    workspace = obj['workspace_choices'][0] if obj['workspace_choices'] else state.parent
    local_config = dict(cfg or {})
    if harness == 'agy' and not provider:
        # A native AGY selection doesn't imply opting into the Gemini API catalog.
        local_config['isolated_context'] = True
    session = Session('cli:local', Target('cli','local'), str(workspace), harness, None, local_config)

    async def catalog(session):
        return await read_catalog(session, None, include_efforts=True, harness=harness)

    resolved = asyncio.run(validate_requested_choice(None, session, {'backend': harness, **spec}, catalog))
    if not isinstance(resolved, dict):
        raise ValueError('selected model is not supported by the selected local harness; revise the plan')
    spec['model'] = resolved['model']
    if resolved.get('provider'):
        spec['provider'] = resolved['provider']
    return spec


def visible(text):
    return ''.join(c if c.isprintable() else '\\u%04x' % ord(c) for c in str(text)).replace(
        '\\u000a',' ↵ ').replace('\\u000d',' ↵ ')


def short(text, width=66):
    safe = visible(text)
    cells, end = 0, 0
    for end, ch in enumerate(safe):
        cells += 2 if unicodedata.east_asian_width(ch) in ('W','F') else 1
        if cells >= width:
            return safe[:end] + '…'
    return safe


def workspace_labels(paths):
    all_parts = [Path(path).parts for path in paths]
    labels = []
    for parts in all_parts:
        for n in range(1, len(parts)+1):
            if sum(p[-n:] == parts[-n:] for p in all_parts) == 1 or n == len(parts):
                break
        labels.append('/'.join(part for part in parts[-n:] if part != '/'))
    return labels


def compile_plan(obj, spec, *, revision, compiled_at=None):
    from azimuthd.plugins.onboard.preferences_bridge import compile_batch

    entry = compile_batch(obj)
    if compiled_at is not None:
        entry['updated_at'] = compiled_at
    inputs = obj['pref_candidates']
    permissions = [p['text'] for p in inputs if unsafe(p['text']) or p.get('review') == 'permissions_not_imported']
    noise = [p['text'] for p in inputs if p['bucket'] == 'DROP_NOISE'
             and not unsafe(p['text']) and p.get('review') != 'permissions_not_imported']
    active_ids = {b['id'].removeprefix('onboard-') for b in entry['blocks'] if b['id'].startswith('onboard-')}
    pending = [f"{p['bucket']}: {p['text']}" for p in inputs
               if p['id'] not in active_ids and p['bucket'] != 'DROP_NOISE']
    audience, audience_preview = [], []
    overlay = entry.get('audience_overlay', {})
    for axis, rules in overlay.items():
        if isinstance(rules, list):
            audience_preview.extend(f"[{r['when']}] {r['behavior']}" for r in rules)
            audience.extend(f"{r['behavior']} [{axis}; {r['when']}; {r['value']}; {r['status']}]" for r in rules)
        elif isinstance(rules, dict):
            audience.append(f"{axis} [{rules['when']}]: {rules['behavior']}")
        else:
            audience.append(f'{axis}: {rules}')
    labels = workspace_labels(obj['workspace_choices'])
    install = obj['install']
    binding = (f"{spec['harness']}/{spec['model']}; account "
               f"{masked(install.get('account_ref'))}; provider {masked(spec.get('provider'))}")
    active = [b['text'] for b in entry['blocks'] if b['id'].startswith('onboard-')]
    lines = ['# Confirm your new local installation',
             f"**Model:** {short(spec['harness'] + '/' + spec['model'])}",
             f"**Binding:** account {masked(install.get('account_ref'))}; provider {masked(spec.get('provider'))}",
             f"**Primary workspace:** {short(labels[0] if labels else 'installation default', 48)} (+{max(0,len(labels)-1)} selectable)",
             f"**Audience ({len(audience)}):** {short(audience_preview[0]) if audience_preview else 'none selected'}",
             f"**Will apply ({len(active)} preferences):** {short(active[0]) if active else 'none selected'}",
             f"**Proposal only / not active:** {len(pending)}; **noise excluded:** {len(noise)}.",
             f"**Permissions rejected ({len(permissions)}):** {short(permissions[0]) if permissions else 'none'}.",
             'External writes, automatic updates and scheduled scans stay off.',
             'Full review: run this plan with --details. Accept as shown or say what to change.']
    details = [f'Binding: {binding}', f'Preference revision: {revision}']
    for title, rows in (
            ('Primary workspace', labels[:1] or ['installation default']), ('Other workspaces', labels[1:]),
            ('Audience conditions and defaults', audience), ('Will apply', active),
            ('Proposal only / not active', pending), ('Permissions rejected', permissions), ('Noise excluded', noise)):
        details += [f'## {title}', *[f'- {visible(row)}' for row in rows]]
    return {'entry': entry, 'model_spec': spec, 'revision': revision,
            'card': '\n'.join(lines), 'details': '\n'.join(details)}


def masked(ref):
    if not ref:
        return 'default'
    return (ref[:2] + '…' + ref[-2:] if len(ref) > 4 else '…') + ' #' + ref_id(ref)


def ref_id(ref):
    from hashlib import sha256
    return sha256(ref.encode()).hexdigest()[:6]
