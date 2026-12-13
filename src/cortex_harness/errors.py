"""Normalize provider diagnostics separately from replay and routing policy."""
from dataclasses import dataclass
import asyncio
import errno
import math
import re
import subprocess

from cortex.provider_refusal import PROVIDER_CONTENT_REFUSAL_CODES


TIMEOUT_CODES = frozenset({'turn_timeout', 'print_timeout', 'TimeoutError', 'TimeoutExpired'})
INVALID_NATIVE_MEDIA = 'invalid_native_media'
_INVALID_MEDIA_DETAIL = 'the file or media data is empty, corrupted, or malformed'
_QUOTA = {'quota_exhausted', 'usagelimitexceeded', 'usage_limit_exceeded',
          'sessionbudgetexceeded', 'insufficient_quota', 'quota_exceeded',
          'billing_hard_limit_reached'}
_NATIVE_QUOTA_CODES = _QUOTA | {'provider.quota'}
GOOGLE_AI_ULTRA_MONTHLY_QUOTA_DETAIL = 'Google AI Ultra monthly third-party app allowance exhausted.'
_AUTH = {'auth_failed', 'authentication_required', 'unauthorized', 'unauthenticated', 'invalid_grant'}
_LOCAL = {code.lower(): code for code in (
    'model_unavailable', 'model_not_found', 'invalid_request', 'badRequest',
    'contextWindowExceeded', 'input_too_large', *PROVIDER_CONTENT_REFUSAL_CODES, 'unexpected_tool_call',
    'invalid_structured_output', 'resume_mismatch', 'workspace_mismatch', 'interrupted',
    'canceled', 'tooManyDenials',
    'image_modality_unavailable', 'internal_input_not_supported', 'mixed_c2c_no_reply',
    'argument_list_too_long', 'validation_error', 'policy_stop', 'delivery_error',
    'unknown_harness', 'concurrent_turn', 'audio_not_prepared',
)}
_TRANSIENT = {code.lower(): code for code in (
    'process_exited', 'invalid_init', 'mcp_preload_failed', 'NO_ADAPTER',
    'transport_error', 'connection_reset', 'native_execution_failed',
    'turn_failed', 'rpc_error', 'protocol_error', 'empty_response', 'empty_response_after_thinking', 'turn_incomplete',
)}
_TRANSIENT_CAPACITY = {
    'capacity_unavailable', 'transient_capacity', 'resource_exhausted',
    'serveroverloaded', 'server_overloaded', 'server_is_overloaded',
    'ratelimitexceeded', 'rate_limit_exceeded', 'overloaded',
}


def _rx(pattern):
    return re.compile(pattern, re.I)


_STATUS = _rx(r'(?:^\s*|\b(?:HTTP(?:/\d(?:\.\d)?)?|status(?:[_ ]code)?|httpStatusCode|error|code)["\x27:=\s]+)'
              r'(400|401|402|403|413|422|429|500|502|503|504)\b|\b(400|401|402|403|413|422|429|500|502|503|504)\s+'
              r'(?:unauthorized|forbidden|too many requests|bad gateway|service unavailable)\b')
_GATEWAY_STATUS = _rx(r'\b(?:turn|request) failed:\s*(401|403)\s*:')
_GOOGLE_AI_ULTRA_MONTHLY_QUOTA = _rx(
    r'\breached your monthly Google AI Ultra allowance in third-party apps\b')
_QUOTA_TEXT = _rx(r'\b(?:individual quota reached|third-party quota reached|(?:AI credits )?balance is too low|'
                  r'insufficient balance|usage limit exceeded|hit your usage limit|'
                  + '|'.join(sorted(_QUOTA)) + r')\b')
_AUTH_TEXT = _rx(
    r'\b(?:authentication (?:required|failed|error)|authentication_required|invalid_grant|'
    r'unauthenticated|unauthorized|not logged in|login required|neither auth\.json nor config\.toml)\b'
    r'|\b(?:invalid|missing|required|expired|rejected|empty|no)\s+(?:an?\s+)?'
    r'(?:oauth (?:access )?token|access token|api[_ ]key)\b'
    r'|\b(?:oauth (?:access )?token|access token|api[_ ]key)(?:\s+is)?\s+'
    r'(?:invalid|missing|required|expired|rejected|not[_ ]set|empty)\b'
    r"|\bmissing environment variable\s*[:=]?\s*[`'\"]?[A-Z0-9_]*(?:API_KEY|TOKEN)\b")
_KEY_FAILURE = _rx(
    r'\b(?:invalid|missing|expired|revoked|incorrect)[ _-]+(?:api[ _-]+key|(?:oauth|access)[ _-]+token)\b'
    r'|\b(?:api[ _-]+key|(?:oauth|access)[ _-]+token)(?:\s+is)?[ _-]+'
    r'(?:invalid|missing|expired|revoked|incorrect)\b|(?:访问令牌|认证令牌|密钥)\s*(?:无效|已过期)')
_MODEL_TEXT = _rx(r'\b(?:invalid model selection|model_unavailable|model_not_found|'
                  r'model[^\n]{0,160}? (?:is not recognized as a known model|is not supported)|'
                  r'pi-ai provider [^\n]+ has no configured model)\b')
_CONTENT_REFUSAL = _rx(r'\b(?:refused to answer under (?:its|the) content safety review|'
                      r'content[_ ]safety[_ ](?:review|filters?)|content[_ ]refused)\b')
_CAPACITY_TEXT = _rx(r'\b(?:no capacity available|insufficient capacity|exhausted your capacity|'
                     r'rate limit(?:ed| exceeded)?|too many requests|'
                     + '|'.join(sorted(_TRANSIENT_CAPACITY)) + r')\b')
_CONNECTION = _rx(r'\b(?:connection reset(?: by peer)?|EOF(?:Error)?|BrokenPipeError|ConnectionError|broken pipe)\b')
_TIMEOUT_TEXT = _rx(r'\b(?:timed out|timeout|turn_timeout|print_timeout|deadline_exceeded)\b')
_RETRY_AFTER = (_rx(r'\bplease\s+retry\s+in\s+(\d+(?:\.\d+)?)\s*s(?:econds?)?\b'),
                _rx(r'\bretryDelay["\s]*:["\s]*(\d+(?:\.\d+)?)s\b'))
_RESETS_IN = _rx(r'\bresets?\s+in\s+((?:\d+(?:\.\d+)?\s*[dhms]\b\s*|\d+(?:\.\d+)?\s*[dhms](?=\d))+)')
_DURATION = _rx(r'(\d+(?:\.\d+)?)\s*([dhms])')
_RESET_UNITS = dict(d=86400, h=3600, m=60, s=1)


@dataclass(frozen=True)
class ErrorClassification:
    kind: str
    code: str
    retryable: bool = False
    retry_after: float | None = None
    quota_reset: float | None = None

    @property
    def cooldown_eligible(self):
        return self.kind in {'quota_exhausted', 'auth_failed', 'model_forbidden'}


def is_content_refusal(value):
    return bool(_CONTENT_REFUSAL.search(str(value or '')))


def is_google_ai_ultra_monthly_quota(text):
    return bool(_GOOGLE_AI_ULTRA_MONTHLY_QUOTA.search(text))


def _retry_delay(text):
    values = (float(x) for pattern in _RETRY_AFTER for x in pattern.findall(text))
    return max((x for x in values if math.isfinite(x)), default=None)


def _quota_reset(text):
    spans = _RESETS_IN.findall(text)
    if not spans:
        return None
    seconds = sum(float(amount) * _RESET_UNITS[unit.lower()]
                  for amount, unit in _DURATION.findall(spans[-1]))
    return seconds if math.isfinite(seconds) and seconds > 0 else None


def classify_harness_error(exc_or_text, *, code=None, http_status=None, rpc_error=None, gateway=False):
    """Classify evidence, not permission to retry a particular native turn.

    Local explicit errors and deadlines take precedence over arbitrary text
    embedded in their diagnostics. A bare 429/RESOURCE_EXHAUSTED is transient,
    even when its legacy adapter tagged it capacity_unavailable.
    """
    exc = exc_or_text
    if isinstance(exc, (asyncio.CancelledError, KeyboardInterrupt)):
        return ErrorClassification('local_config_error', 'canceled')
    if getattr(exc, '_verified_stage', None) == 'delivery':
        return ErrorClassification('local_config_error', 'delivery_error')
    native_terminal = getattr(exc, 'native_terminal', {}) if gateway else {}
    cause = getattr(exc, '__cause__', None) if gateway else None
    rpc = (rpc_error or getattr(exc, 'rpc_error', None) or getattr(exc, 'error', None)
           or getattr(cause, 'rpc_error', None) or getattr(cause, 'error', None))
    rpc = rpc if isinstance(rpc, dict) else {}
    data = rpc.get('data')
    data = data if isinstance(data, dict) else {}
    native = data.get('input_error_code') or data.get('codexErrorInfo') or data.get('code')
    if isinstance(native, dict) and len(native) == 1:
        native, info = next(iter(native.items()))
        if isinstance(info, dict):
            http_status = http_status or info.get('httpStatusCode')
    code = code or getattr(exc, 'code', None) or native or rpc.get('code')
    text = str(getattr(exc, 'detail', None) or rpc.get('message') or exc or '').strip()
    key = str(code or text).lower()
    native_key = str(native or '').lower()
    status = (http_status or getattr(exc, 'http_status', None)
              or data.get('httpStatusCode') or data.get('http_status')
              or native_terminal.get('http_status'))
    if not status:
        match = _GATEWAY_STATUS.search(text) if gateway else None
        if match:
            status = int(match.group(1))
        else:
            match = _STATUS.search(text)
            status = int(match.group(1) or match.group(2)) if match else None

    if key in _LOCAL or native_key in _LOCAL:
        local = _LOCAL.get(key) or _LOCAL[native_key]
        return ErrorClassification('local_config_error', 'model_unavailable' if local == 'model_not_found' else local)
    if key == INVALID_NATIVE_MEDIA or (
        _INVALID_MEDIA_DETAIL in text.casefold()
        and (str(status) == '400' or native_key == 'invalid_argument'
             or re.search(r'\binvalid_argument\b', text, re.I))
    ):
        return ErrorClassification('local_config_error', INVALID_NATIVE_MEDIA)
    if key == 'cancelled' or re.fullmatch(r'(?:(?:request|operation|turn) )?(?:cancelled|canceled|interrupted)(?: by (?:the )?(?:caller|user|owner))?\.?', text, re.I):
        return ErrorClassification('local_config_error', 'interrupted' if key == 'interrupted' else 'canceled')
    if isinstance(exc, ValueError) or getattr(exc, 'errno', None) == errno.E2BIG:
        return ErrorClassification('local_config_error', 'argument_list_too_long' if getattr(exc, 'errno', None) == errno.E2BIG else 'validation_error')
    if is_content_refusal(text):
        return ErrorClassification('local_config_error', 'content_refused')
    if str(status) in {'400', '413', '422'}:
        return ErrorClassification('local_config_error', 'input_too_large' if str(status) == '413' else 'invalid_request')
    if gateway:
        if str(status) == '401' or _KEY_FAILURE.search(text):
            return ErrorClassification('auth_failed', 'authentication_required')
        if str(status) == '403' or key == 'model_forbidden':
            return ErrorClassification('model_forbidden', 'model_forbidden')
        if key in _AUTH or native_key in _AUTH or _AUTH_TEXT.search(text):
            return ErrorClassification('auth_failed', 'authentication_required')
    if _MODEL_TEXT.search(text):
        return ErrorClassification('local_config_error', 'model_unavailable')
    if str(code) in {'-32600', '-32601', '-32602'} or rpc.get('code') in (-32600, -32601, -32602):
        return ErrorClassification('local_config_error', 'invalid_request')
    if key in {c.lower() for c in TIMEOUT_CODES} or isinstance(exc, (TimeoutError, subprocess.TimeoutExpired)):
        return ErrorClassification('transient_error', 'turn_timeout', True)

    reset = _quota_reset(text)
    # A Google RPC can say "Quota exceeded for metric" for a TPM/RPM
    # rate limit. Explicit short-window evidence is not a hard quota refusal.
    per_minute = re.search(r'\b(?:per[ _-]minute|requests_per_minute|tokens_per_minute)\b', text, re.I)
    generic_quota = not per_minute and re.search(r'\bquota exceeded\b', text, re.I)
    if key in _NATIVE_QUOTA_CODES or native_key in _NATIVE_QUOTA_CODES or reset:
        return ErrorClassification('quota_exhausted', 'quota_exhausted', quota_reset=reset)
    if not gateway and (key in _AUTH or native_key in _AUTH or str(status) in {'401', '403'} or _AUTH_TEXT.search(text)):
        return ErrorClassification('auth_failed', 'authentication_required')
    if _QUOTA_TEXT.search(text) or generic_quota or is_google_ai_ultra_monthly_quota(text):
        return ErrorClassification('quota_exhausted', 'quota_exhausted')

    hint = _retry_delay(text)
    if key in _TRANSIENT_CAPACITY or native_key in _TRANSIENT_CAPACITY or str(status) in {'429', '500', '502', '503', '504'} or hint is not None or per_minute or _CAPACITY_TEXT.search(text):
        return ErrorClassification('transient_error', 'transient_capacity', True, hint)
    if _CONNECTION.search(text) or isinstance(exc, (ConnectionError, EOFError)):
        return ErrorClassification('transient_error', 'connection_reset', True)
    if _TIMEOUT_TEXT.search(text):
        return ErrorClassification('transient_error', 'turn_timeout', True)
    if key in _TRANSIENT:
        # empty_response_after_thinking already exhausted AgyHarness's internal
        # same-session recovery; do not stack outer transient retries on top.
        return ErrorClassification('transient_error', _TRANSIENT[key], key != 'empty_response_after_thinking')
    if isinstance(exc, OSError):
        return ErrorClassification('transient_error', 'transport_error', True)
    if re.search(r'\b(?:stopped by owner goal control|identity mismatch|unexpected_candidate_tool|allowlist violation)\b', text, re.I):
        return ErrorClassification('local_config_error', 'policy_stop')
    # Unrecognized exceptions/text are not evidence of provider unavailability.
    return ErrorClassification('transient_error', str(code or 'turn_failed'))


def cooldown_reason(exc, failure):
    """Project recognized diagnostic fragments, never arbitrary credential-bearing text."""
    text = str(getattr(exc, 'detail', None) or exc or '')
    pattern = _QUOTA_TEXT if failure.kind == 'quota_exhausted' else _AUTH_TEXT
    named = pattern.search(text)
    if not named and failure.kind == 'quota_exhausted':
        named = re.search(r'\bquota exceeded\b', text, re.I)
    evidence = [match.group(0) for match in (named, _STATUS.search(text),
                                            _RESETS_IN.search(text)) if match]
    return ' · '.join(dict.fromkeys(evidence or [failure.code]))[:240]


def agy_envelope_diagnostic(envelope, returncode, stderr, stdout):
    """Prefer CLI JSON failure evidence to logs, even on a non-zero exit."""
    if isinstance(envelope, dict):
        status = envelope.get('status')
        finished = envelope.get('finished_reason')
        err = envelope.get('error')
        if returncode or err or (status and status != 'SUCCESS') or finished == 'error':
            return str(err or finished or (status if status != 'SUCCESS' else '') or
                       stderr or f'exit {returncode}')
    if returncode:
        return stderr or stdout or f'exit {returncode}'
    return None
