"""IM-independent, terminal-only Codex failover. No transcript or credential storage.

Canonical source is the Slack repository; QQ builds distribute this same file.
The adapter owns cancellation, confirmed terminal/final boundaries and delivery.
"""
from azimuthd.core import paths
from contextlib import contextmanager
import fcntl
import hashlib
import json
import os
from pathlib import Path
import tempfile
import subprocess
import time
import tomllib
import uuid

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
    from azimuthd.core.files import atomic_write_json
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
    for key, default in (('cooldown_seconds', 300), ('probe_seconds', 60)):
        v = value.get(key, default)
        if type(v) not in (int, float) or not 0 < v <= 86400:
            raise ValueError('invalid cooldown/probe duration')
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


def authentication_scope(home):
    """Opaque credential-domain key. Never persists or reports credential values.

    Identical copied auth files share cooldown, unrelated accounts/providers do not.
    Token rotation may temporarily split a domain, which is safer than conflating it.
    """
    home = Path(home or Path.home() / '.codex')
    auth = home / 'auth.json'
    try:
        credential = auth.read_bytes()
    except FileNotFoundError:
        credential = str(auth.resolve()).encode()
    try:
        config = tomllib.loads((home / 'config.toml').read_text())
    except FileNotFoundError:
        config = {}
    provider = config.get('model_provider', 'openai')
    endpoint = config.get('model_providers', {}).get(provider, {}).get('base_url', '')
    return hashlib.sha256(credential + b'\0' + str((provider, endpoint)).encode()).hexdigest()[:24]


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
        self.selected_at = time.time()
        self.enabled = False
        self.available = True
        self.wait_seconds = 0
        self.warnings = []
        self.notifications_pending = False
        self.token = uuid.uuid4().hex
        self.probes = set()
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
        try:
            self.scope = authentication_scope(home)
        except (ValueError, OSError) as exc:
            self.enabled = False
            self.warnings.append('authentication_scope_' + type(exc).__name__)
            return
        self.state_path = self.path.with_name('availability.json')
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

    @contextmanager
    def state(self):
        self.state_path.parent.mkdir(parents=True, exist_ok=True)
        with self.state_path.with_suffix('.lock').open('a') as lock:
            fcntl.flock(lock, fcntl.LOCK_EX)
            try:
                value = json.loads(self.state_path.read_text())
            except FileNotFoundError:
                value = {}
            except (ValueError, TypeError):
                self.warnings.append('availability_invalid')
                value = {}
            now = time.time()
            # Availability is ephemeral; prune expired credential domains rather
            # than keeping an unbounded history of rotated authentication tokens.
            if not isinstance(value, dict):
                self.warnings.append('availability_invalid')
                value = {}
            value = {k: v for k, v in value.items() if isinstance(v, dict)
                     and isinstance(v.get('models'), dict)
                     and isinstance(v.get('updated'), (int, float)) and v['updated'] > now - 86400}
            domain = value.setdefault(self.scope, {'updated': now, 'models': {}})
            domain['updated'] = now
            for model, health in list(domain['models'].items()):
                if (not isinstance(health, dict) or any(type(health.get(k, 0)) not in (int, float)
                        for k in ('until', 'probe_until', 'failed_at', 'failure_epoch', 'failure_count'))):
                    domain['models'].pop(model)
                    self.warnings.append('availability_invalid_model')
            yield domain['models']
            atomic_write(self.state_path, value)

    def _select(self, start):
        now = time.time()
        deadlines = []
        with self.state() as states:
            for index in range(start, len(self.order)):
                model = self.order[index]
                status = states.get(model, {})
                if not isinstance(status, dict):
                    status = {}
                if status.get('until', 0) > now or status.get('probe_until', 0) > now:
                    deadlines.append(max(status.get('until', 0), status.get('probe_until', 0)))
                    continue
                if status and not status.get('healthy'):
                    status.update(probe=self.token, probe_until=now + self.policy.get('probe_seconds', 60))
                    self.probes.add(model)
                self.index, self.model = index, model
                self.selected_at = now
                self.effort = select_effort(self.policy['models'][model], self.requested_effort)
                self.wait_seconds = 0
                return True
        self.wait_seconds = max(.1, min(deadlines) - now) if deadlines else 0
        return False

    def refresh(self):
        """Acquire an initial candidate after cooling, without resetting a task walk."""
        if self.enabled and not self.available:
            self.available = self._select(self.index)
        return self.available

    def failure(self, error):
        if not self.enabled or not error_eligible(error):
            return False
        now = time.time()
        self.notifications_pending = True
        with self.state() as states:
            old = states.get(self.model, {})
            states[self.model] = {'until': now + self.policy.get('cooldown_seconds', 300),
                'failed_at': now, 'code': error_details(error)[0],
                'failure_epoch': old.get('failure_epoch', now) if not old.get('healthy') else now,
                'failure_count': old.get('failure_count', 0) + 1 if not old.get('healthy') else 1}
        return self._select(self.index + 1)

    def success(self, evidence=None):
        if self.enabled:
            with self.state() as states:
                # A slow successful request cannot erase a newer peer failure.
                if states.get(self.model, {}).get('failed_at', 0) <= self.selected_at:
                    previous = states.get(self.model)
                    if previous and not previous.get('healthy'):
                        self.notifications_pending = True
                        states[self.model] = {**previous, 'healthy': True, 'until': 0,
                            'probe_until': 0, 'probe': '',
                            'recovered_at': time.time(), 'evidence': evidence or {'completed_model_turn': True}}

    def notify(self):
        """Bounded existing incident intake; failed intake remains retryable state."""
        command = self.policy.get('incident_command') if self.enabled else None
        if not command or not self.notifications_pending:
            return
        try:
            subprocess.run([*command, '--policy', str(self.path)], timeout=10,
                           check=True, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
            self.notifications_pending = False
        except (OSError, subprocess.SubprocessError) as exc:
            self.warnings.append('incident_' + type(exc).__name__)

    def close(self):
        if self.enabled and self.probes:
            with self.state() as states:
                for model in self.probes:
                    state = states.get(model, {})
                    if state.get('probe') == self.token:
                        state.pop('probe', None)
                        state.pop('probe_until', None)
