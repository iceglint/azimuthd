"""Native terminal capacity recovery, shared by all IM execution paths.

The policy is migrated unchanged from the former Slack execution host. Only a
confirmed failed native turn is resumable; RPC/transport errors are not receipts.
"""
from dataclasses import dataclass
import math
import random
import re

from azimuthd.core.edge.ports.contracts import CortexError
from azimuthd.harnesses.common.errors import classify_harness_error

CAPACITY_CODES = {'serverOverloaded', 'server_overloaded', 'server_is_overloaded'}
def error_details(error):
    error = error if isinstance(error, dict) else {}
    info = error.get('codexErrorInfo', error.get('codex_error_info', error.get('code')))
    status = None
    if isinstance(info, dict) and len(info) == 1:
        code, detail = next(iter(info.items()))
        status = detail.get('httpStatusCode') if isinstance(detail, dict) else None
    else:
        code = info
    code = code if isinstance(code, str) and re.fullmatch(r'[A-Za-z0-9_]{1,100}', code) else None
    status = status if type(status) is int and 100 <= status <= 599 else None
    return code, status


def retry_after_seconds(error):
    if getattr(error, 'uncertain', True):
        return None
    return classify_harness_error(error).retry_after


def quota_reset_seconds(error):
    if getattr(error, 'uncertain', True):
        return None
    return classify_harness_error(error).quota_reset


@dataclass(frozen=True)
class Policy:
    max_retries: int = 5
    initial_delay_seconds: float = 15
    max_delay_seconds: float = 240

    @classmethod
    def load(cls, cfg):
        values = cfg.get('model_capacity_recovery', {})
        if not isinstance(values, dict):
            raise ValueError('model_capacity_recovery must be an object')
        count = values.get('max_retries', 5) if values.get('enabled', True) else 0
        first, maximum = values.get('initial_delay_seconds', 15), values.get('max_delay_seconds', 240)
        if (type(count) is not int or not 0 <= count <= 20 or
                any(type(x) not in (int, float) or not math.isfinite(x) or x <= 0
                    for x in (first, maximum)) or first > maximum):
            raise ValueError('invalid model capacity retry limits')
        return cls(count, first, maximum)

    @classmethod
    def load_transient(cls, cfg):
        values = cfg.get('transient_retry', cfg.get('model_capacity_recovery', {}))
        if not isinstance(values, dict):
            raise ValueError('transient_retry must be an object')
        return cls.load({'model_capacity_recovery': {
            'max_retries': 3, 'initial_delay_seconds': 2, 'max_delay_seconds': 60, **values,
        }})

    def delay(self, retry, *, transient=False):
        multiplier = (1, 2.5, 5)[min(retry, 3) - 1] * 2 ** max(0, retry - 3) if transient else 2 ** (retry - 1)
        base = min(self.max_delay_seconds, self.initial_delay_seconds * multiplier)
        return min(self.max_delay_seconds, base * random.uniform(1, 1.1))


def quota_outlasts_retry(error, policy=None):
    """True when a confirmed refusal's own quota reset lies beyond the longest same-turn backoff.

    A short per-minute retry hint can accompany a weekly/daily exhaustion; retrying
    inside the turn then only re-hits the same exhausted quota for minutes.
    """
    reset = quota_reset_seconds(error)
    return reset is not None and reset > (policy or Policy()).max_delay_seconds


def continuation(error):
    return ('Infrastructure recovery of the existing owner-authorized task. '
            'This is not a new owner instruction. The previous model turn ended with '
            'a confirmed model-capacity error. Continue only unfinished work in this '
            'same session, respecting the original task, current user corrections, '
            'scope and authorization. Inspect existing results and action outcomes '
            'before continuing. Preserve completed work; do not repeat external '
            'writes or messages, or restart the original request. Previously delivered '
            'commentary is already visible. Provide the remaining final response.\n'
            'Previous turn: ' + error.turn_id)


class NativeTurnError(CortexError):
    """Keep the native receipt structured across Worker/Core serialization."""
    def __init__(self, thread_id, turn, *, retries=0, stop_reason=None):
        self.turn_id = turn['id']
        code, http_status = error_details(turn.get('error'))
        status = turn.get('status')
        self.capacity = status == 'failed' and code in CAPACITY_CODES
        self.native_terminal = {'thread_id': thread_id, 'turn_id': self.turn_id,
                                'status': status, 'error': turn.get('error'),
                                'error_code': code, 'http_status': http_status,
                                'continuation_retries': retries, 'stop_reason': stop_reason}
        message = (turn.get('error') or {}).get('message', '') if isinstance(turn.get('error'), dict) else str(turn.get('error') or '')
        detail = f"Native turn {status}: {code or status}. {message}"
        if self.capacity:
            detail += f' Same-session continuations: {retries}; stopped: {stop_reason or "native_failure"}.'
        if status == 'interrupted' or stop_reason == 'user_interrupt':
            cortex_code = 'interrupted'
        elif status == 'failed':
            failure = classify_harness_error(message, code=code, http_status=http_status)
            cortex_code = 'turn_failed' if self.capacity else failure.code
        else:
            cortex_code = 'turn_failed'
        super().__init__(cortex_code, detail, category='harness', uncertain=False)

    def to_dict(self):
        return {**super().to_dict(), 'native_terminal': self.native_terminal}
