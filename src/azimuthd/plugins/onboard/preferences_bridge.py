"""Translate the reviewed personal batch to the existing active profile registry."""
from datetime import datetime, timezone
from pathlib import Path

from azimuthd.plugins.calibration.overlay import compile_entry
from azimuthd.plugins.preferences.cold_ledger import ProfileLedger


def ledger(cfg):
    if cfg.get('registry_url'):
        raise ValueError('onboarding needs a local profile registry')
    return ProfileLedger(Path(cfg['profile_preferences_file']))


def compile_batch(manifest):
    profile = {}
    for axis, rules in manifest['audience_profile'].items():
        profile[axis] = [dict(rule, confidence='high', evidence={'source': 'onboarding', 'turn': None})
                         for rule in rules]
    if profile:
        # The existing calibration compiler expects the default error axis.
        profile.setdefault("explanation_intent", [])
        profile.setdefault('error_framing', [dict(when='default', value='plain_cause_action',
                                                    behavior='Explain the immediate next step.',
                                                    confidence='trial', evidence={'source': 'onboarding', 'turn': None})])
        entry = compile_entry(profile)
    else:
        entry = {'updated_at': datetime.now(timezone.utc).isoformat(), 'calibration_version': 2,
                 'blocks': []}
    for rule in manifest['pref_candidates']:
        if rule['bucket'] not in ('GLOBAL_PREF', 'DOMAIN_PREF') or (rule.get('review') and not rule.get('claimed')):
            continue
        body = rule['text']
        if rule['bucket'] == 'DOMAIN_PREF':
            body = f"Only when the current task is about {rule['domain']}: {body}"
        entry['blocks'].append(dict(id=f"onboard-{rule['id']}", text=body, sources=['installer_onboarding']))
    return entry
