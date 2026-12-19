"""Model specification grammar including the existing provider spellings."""
import re

from azimuthd.core.policy.models.model_roles import FIELDS, HARNESS, TOKEN


def normalize_spec(value, *, legacy=False, harness='codex', effort=None):
    if isinstance(value, str):
        if value.startswith('role:'):
            if not HARNESS.fullmatch(value[5:]):
                raise ValueError('invalid model role reference')
            return value
        if re.match(r'^(?:oc|opencode):', value, re.I):
            value = value.replace(':', '/', 1)
        backend, sep, model = value.partition('/')
        backend = 'opencode' if backend.lower() in ('oc', 'opencode') else backend
        if sep and (not legacy or backend in ('codex', 'agy', 'dsh', 'claude', 'mock', 'gemini_api', 'deepseek_http', 'opencode')):
            value = {'harness': backend, 'model': model}
        elif legacy:
            value = {'harness': harness, 'model': value, **({'effort': effort} if effort else {})}
    if not isinstance(value, dict):
        raise ValueError('model must be role:<name>, <harness>/<model>, or a model object')
    launch_fields = {'codex_home'} if value.get('harness') == 'codex' else set()
    if set(value) - {'harness', 'fallbacks', *FIELDS, *launch_fields}:
        raise ValueError('unknown model spec field')
    if isinstance(value.get('harness'), str) and value['harness'].lower() in ('oc', 'opencode'):
        value = {**value, 'harness': 'opencode'}
    if not isinstance(value.get('harness'), str) or not HARNESS.fullmatch(value['harness']):
        raise ValueError('invalid model harness')
    if not isinstance(value.get('model'), str) or not TOKEN.fullmatch(value['model']):
        raise ValueError('invalid model name')
    for key in ('effort', 'provider', 'executable', *launch_fields):
        if key in value and value[key] is not None and (not isinstance(value[key], str) or not value[key]):
            raise ValueError(f'invalid model {key}')
    for key in ('max_tokens', 'context_window'):
        if key in value and value[key] is not None and (type(value[key]) is not int or value[key] <= 0):
            raise ValueError(f'invalid model {key}')
    if 'no_fallback' in value and type(value['no_fallback']) is not bool:
        raise ValueError('invalid model no_fallback')
    result = dict(value)
    if result['harness'].lower() in ('oc', 'opencode'):
        result['harness'] = 'opencode'
        if '/' in result['model'] and not result.get('provider'):
            result['provider'], result['model'] = result['model'].split('/', 1)
    if 'fallbacks' in value:
        if not isinstance(value['fallbacks'], list):
            raise ValueError('model fallbacks must be a list')
        result['fallbacks'] = [normalize_spec(v) for v in value['fallbacks']]
    return result
