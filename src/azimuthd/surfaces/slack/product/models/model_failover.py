"""Legacy terminal-only Codex failover. Each Route is a single task walk.

Canonical source is the Slack repository; QQ builds distribute this same file.
The adapter owns cancellation, confirmed terminal/final boundaries and delivery.
"""
from azimuthd.core.edge.ports import paths
import json
from pathlib import Path
import tomllib

VERSION = '2026-10-26-terminal-failover-v1'
DEFAULT_POLICY = Path(paths.setting('CORTEX_MODEL_FAILOVER_POLICY', paths.resolve_state_dir() / 'model-fallback/policy.json'))
CAPACITY = {'serverOverloaded', 'server_overloaded', 'server_is_overloaded', 'flexUnavailable'}
RATE = {'rateLimitExceeded', 'rate_limit_exceeded'}
WRAPPERS = {'responseTooManyFailedAttempts', 'responseStreamConnectionFailed',
            'responseStreamDisconnected', 'httpConnectionFailed'}
BLOCKED = {'usageLimitExceeded', 'sessionBudgetExceeded', 'unauthorized',
           'insufficient_quota', 'billing_hard_limit_reached', 'quota_exceeded'}
# Only these levels have an established relative order. Catalog capabilities
# are open-ended, and an exact supported effort never needs an ordering.
EFFORT_RANK = {level: index for index, level in enumerate(
    ('none', 'minimal', 'low', 'medium', 'high', 'xhigh', 'max', 'ultra'))}


def error_details(error):
    error = error if isinstance(error, dict) else {}
    info = error.get('codexErrorInfo', error.get('codex_error_info', error.get('code')))
    code, status = info, None
    if isinstance(info, dict) and len(info) == 1:
        code, detail = next(iter(info.items()))
        if isinstance(detail, dict):
            status = detail.get('httpStatusCode')
    return code if isinstance(code, str) else None, status if type(status) is int else None


def error_eligible(error):
    code, status = error_details(error)
    # Explicit structured quota/auth information takes precedence over a wrapper.
    def blocked(value):
        if isinstance(value, dict):
            return any((k in ('code', 'type', 'codexErrorInfo') and isinstance(v, str)
                        and v in BLOCKED) or blocked(v) for k, v in value.items())
        if isinstance(value, list):
            return any(blocked(v) for v in value)
        return False
    if blocked(error) or code in BLOCKED or status in (401, 403):
        return False
    return code in CAPACITY | RATE or code in WRAPPERS and status == 429


def atomic_write(path, value):
    from azimuthd.core.authority.grants.files import atomic_write_json
    atomic_write_json(path, value, mode=0o640, preserve_mode=False, indent=None, sort_keys=True)


def validate_policy(value):
    order, models = value['order'], value['models']
    if (not isinstance(order, list) or not order or len(set(order)) != len(order)
            or not isinstance(models, dict) or any(m not in models for m in order)):
        raise ValueError('invalid model order/catalog')
    for model, metadata in models.items():
        efforts = metadata['efforts']
        if (not isinstance(model, str) or not isinstance(efforts, list) or not efforts
                or any(not isinstance(e, str) or not e.strip() for e in efforts)):
            raise ValueError('invalid model capabilities')
    return value


def select_effort(metadata, desired):
    efforts = metadata['efforts']
    if desired in efforts:
        return desired
    default = metadata.get('default_effort')
    ranked = [e for e in efforts if e in EFFORT_RANK]
    if desired is None or not ranked:
        return default if default in efforts else ('medium' if 'medium' in efforts else efforts[0])
    wanted = EFFORT_RANK[desired] if isinstance(desired, str) and desired in EFFORT_RANK else EFFORT_RANK['medium']
    return max((e for e in ranked if EFFORT_RANK[e] <= wanted),
               key=EFFORT_RANK.__getitem__, default=ranked[0])


class Route:
    def __init__(self, model, effort, home, policy_path=None):
        native_config = {}
        try:
            native_config = tomllib.loads((Path(home or Path.home() / '.codex') / 'config.toml').read_text())
        except (OSError, ValueError):
            pass
        model = model or native_config.get('model')
        self.model, self.effort = model, effort
        self.preferred = model
        self.requested_effort = effort
        self.enabled = False
        self.available = True
        self.warnings = []
        self.path = Path(policy_path or DEFAULT_POLICY)
        try:
            self.policy = validate_policy(json.loads(self.path.read_text()))
        except FileNotFoundError:
            return
        except (ValueError, KeyError, TypeError, OSError) as exc:
            self.warnings.append('policy_' + type(exc).__name__)
            return
        if model is None and self.policy.get('native_default_model'):
            model = self.policy['native_default_model']
            self.model = self.preferred = model
        known_order = self.policy.get('previous_order', self.policy['order'])
        retired = self.policy.get('retired_successors', {})
        if not self.policy.get('enabled', True) or (model not in self.policy['order'] and model not in known_order and model not in retired):
            return
        if effort is None:
            self.requested_effort = native_config.get('model_reasoning_effort')
        self.enabled = True
        self.order = list(self.policy['order'])
        if model in self.order:
            self.index = self.order.index(model)
        else:
            # A removed configured model remains a recognized managed entry,
            # not an unmanaged provider. Keep only its surviving successors.
            successors = set(retired[model] if model in retired else known_order[known_order.index(model) + 1:])
            self.order = [m for m in self.order if m in successors]
            self.index = 0
        self.available = self._select(self.index)

    def _select(self, index):
        if index >= len(self.order):
            return False
        self.index = index
        self.model = self.order[index]
        self.effort = select_effort(self.policy['models'][self.model], self.requested_effort)
        return True

    def failure(self, error):
        if not self.enabled or not error_eligible(error):
            return False
        self.available = self._select(self.index + 1)
        return self.available
