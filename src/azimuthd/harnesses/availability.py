"""Scoped provider availability and explicitly configured structured failover."""
from azimuthd.tools.environment import env_value
from azimuthd.core.paths import setting as deployment_setting
from azimuthd.core import paths
from collections.abc import Mapping
import asyncio
from contextlib import closing, contextmanager, nullcontext
import fcntl
from functools import lru_cache
import inspect
import json
import os
from pathlib import Path
import re
import shutil
import signal
import sqlite3
import tempfile
import time
import tomllib

from azimuthd.harnesses.agy_acp import AgyAcpError as AgyError, failure_code as agy_failure_code
from azimuthd.harnesses.common import load_env_value
from .agy_models import AGY_FAST_MODEL, AGY_REVIEW_MODEL, DEFAULT_AGY_MODEL
from .errors import agy_envelope_diagnostic, classify_harness_error, cooldown_reason
from azimuthd.harnesses.custom_provider import definition, upstream_model_id
from azimuthd.harnesses.dsh_provider import DEFAULT_DSH_PROVIDER
from azimuthd.harnesses.dsh_driver import (
    DshDriver, DshError, DEFAULT_DSH_EXECUTABLE, DEFAULT_DSH_HOME,
    DEFAULT_DSH_API_KEY_FILE, DEFAULT_DSH_MODEL,
)

VERSION = '2026-12-01-provider-failover-v3'


def default_fallbacks(primary):
    """Compatibility API. Unconfigured routes never acquire backup harnesses."""
    return []


def agy_family_fallback_model(cfg, model, route_provider=None):
    """Retired compatibility hook. Cross-model routes use declarative fallbacks."""
    return None


def configured_backend_model(cfg, harness, backend=None):
    """Resolve the effective model configured for ``backend`` (or preferred harness)."""
    cfg_map = cfg or {}
    target = backend or cfg_map.get('preferred_harness') or harness
    route = (cfg_map.get('harnesses') or {}).get(target)
    model = route.get('model') if isinstance(route, dict) else None
    if target == harness and cfg_map.get('model'):
        model = cfg_map['model']
    return model


def reconcile_fallback_harnesses(
    cfg,
    *,
    harness,
    backend=None,
    model=None,
    explicit_disable=False,
):
    """Preserve accepted legacy chains. Never generate or rotate a chain."""
    if explicit_disable:
        cfg['fallback_harnesses'] = []
    return cfg.get('fallback_harnesses')


DEFAULT_STATE_PATH = paths.resolve_state_dir() / 'model-fallback/provider-availability.json'
DEFAULT_EXECUTABLES = {
    'codex': paths.resolve_codex_executable(),
    'agy': paths.resolve_agy_executable(),
    'dsh': DEFAULT_DSH_EXECUTABLE,
}


def default_agy_model(*configs) -> str | None:
    """Return the configured default AGY model, falling back to DEFAULT_AGY_MODEL."""
    for cfg in configs:
        if not isinstance(cfg, Mapping):
            continue
        direct = cfg.get('default_agy_model')
        if isinstance(direct, str) and direct.strip() not in ('', 'default'):
            return direct.strip()
        harnesses = cfg.get('harnesses')
        if isinstance(harnesses, Mapping):
            agy_cfg = harnesses.get('agy')
            if isinstance(agy_cfg, Mapping):
                model = agy_cfg.get('model')
                if isinstance(model, str) and model.strip() not in ('', 'default'):
                    return model.strip()
        agy_section = cfg.get('agy')
        if isinstance(agy_section, Mapping):
            model = agy_section.get('model')
            if isinstance(model, str) and model.strip() not in ('', 'default'):
                return model.strip()
    env_override = env_value('AZIMUTH_DEFAULT_AGY_MODEL', '').strip()
    return env_override if env_override not in ('', 'default') else DEFAULT_AGY_MODEL


DEFAULT_DEEPSEEK_HTTP_URL = 'https://api.deepseek.com/chat/completions'
ROLE_MODELS = {
    'execution': {'codex': None, 'agy': DEFAULT_AGY_MODEL, 'dsh': DEFAULT_DSH_MODEL},
    'fast': {'deepseek_http': 'deepseek-chat', 'codex': None, 'agy': AGY_FAST_MODEL, 'dsh': DEFAULT_DSH_MODEL},
}
QUOTA_AUTH_COOLDOWN = 900.0
PROBE_SECONDS = 180.0

class ProviderStructuredOutputError(RuntimeError):
    """Raised when a provider returns malformed/non-schema JSON in structured mode."""
    def __init__(self, provider, detail, *, correctable=True):
        self.provider = provider
        self.code = 'invalid_structured_output'
        self.correctable = correctable
        super().__init__(f'{provider}: invalid structured output ({detail})')


class ProviderStructuredToolError(RuntimeError):
    """This isolated request violated its output contract, not provider health."""
    def __init__(self, code, detail=None):
        self.code = code
        super().__init__(f'{code}: {detail}' if detail else code)


def state_path_for(cfg=None, explicit=None):
    if explicit is not None:
        return Path(explicit)
    if isinstance(cfg, dict) and cfg.get('provider_failover_state'):
        return Path(cfg['provider_failover_state'])
    env_override = deployment_setting('SLACK_PROVIDER_FAILOVER_STATE')
    if env_override:
        return Path(env_override)
    return DEFAULT_STATE_PATH


def classify_provider_error(provider, exc):
    """Auxiliary attempt eligibility is distinct from shared cooldown eligibility."""
    failure = classify_harness_error(exc)
    usable = not getattr(exc, 'uncertain', False) and (
        failure.cooldown_eligible or failure.retryable
        or failure.code == 'invalid_structured_output' or isinstance(exc, ProviderStructuredToolError))
    cooldown = (failure.quota_reset or QUOTA_AUTH_COOLDOWN) if failure.cooldown_eligible else 0.0
    return usable, failure.code, cooldown


def provider_error_eligible(provider, exc):
    return classify_provider_error(provider, exc)[0]


@contextmanager
def _locked_state(path):
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True, mode=0o700)
    lock_file = path.with_suffix(path.suffix + '.lock')
    fd = os.open(lock_file, os.O_CREAT | os.O_RDWR, 0o600)
    handle = os.fdopen(fd, 'a+')
    try:
        fcntl.flock(handle.fileno(), fcntl.LOCK_EX)
        yield path
    finally:
        try:
            fcntl.flock(handle.fileno(), fcntl.LOCK_UN)
        finally:
            handle.close()


def _read_state_unlocked(path):
    if not path.exists():
        return {'version': 1, 'providers': {}}
    try:
        data = json.loads(path.read_text())
        if isinstance(data, dict) and isinstance(data.get('providers'), dict):
            return data
    except (ValueError, OSError):
        pass
    return {'version': 1, 'providers': {}}


def _write_state_unlocked(path, data):
    tmp = path.with_name(f'.{path.name}.{os.getpid()}.{time.time_ns()}.tmp')
    fd = os.open(tmp, os.O_CREAT | os.O_WRONLY | os.O_TRUNC, 0o600)
    try:
        with os.fdopen(fd, 'w') as out:
            json.dump(data, out, ensure_ascii=False, indent=2, sort_keys=True)
            out.write('\n')
            out.flush()
            os.fsync(out.fileno())
        os.replace(tmp, path)
    finally:
        tmp.unlink(missing_ok=True)


def gateway_auth_domain(provider, route_provider, cfg=None):
    """Stable credential scope shared by both protocols; ignores legacy 403 pollution."""
    if provider == 'opencode':
        return f'opencode:{route_provider or "unknown"}:auth'
    if provider in {'codex', 'dsh'} and route_provider:
        entry = definition(route_provider, cfg)
        if entry:
            return f'custom-provider:{route_provider}:auth'
    return None


def candidate_config(base, backend, spec):
    """Overlay a declared model candidate on its backend's effective config."""
    config = dict(base)
    route_fields = ('model', 'effort', 'provider', 'context_window', 'max_tokens')
    selected = {field: spec[field] for field in route_fields if spec.get(field) is not None}
    if selected.get('model') == 'default':
        selected.pop('model')
    for field in route_fields:
        config.pop(field, None)
    config.update(selected)
    # Adapters may read nested launch defaults. Apply the same route there
    # without losing unrelated settings or inheriting the previous provider.
    harnesses = config.get('harnesses') or {}
    nested = harnesses.get(backend) or {}
    config['harnesses'] = {**harnesses, backend: {
        **{key: value for key, value in nested.items() if key not in route_fields},
        **selected,
    }}
    if spec.get('executable'):
        config[backend + '_executable'] = spec['executable']
        if backend == 'codex':
            # Prefix is otherwise authoritative at launch.
            config.pop('codex_prefix', None)
    if backend == 'codex' and spec.get('codex_home'):
        config['codex_home'] = spec['codex_home']
    return config


def codex_launcher(cfg):
    prefix = cfg.get('codex_prefix')
    return str(prefix[0] if prefix else paths.resolve_codex_executable(cfg))


@lru_cache(maxsize=128)
def _codex_config_identity(path, mtime_ns, size):
    with path.open('rb') as stream:
        data = tomllib.load(stream)
    return data.get('model_provider'), data.get('model')


def _safe_route_label(value):
    # These are route identifiers, not arbitrary text or URLs from failures.
    return (value if isinstance(value, str) and
            re.fullmatch(r'[A-Za-z0-9][A-Za-z0-9._-]{0,79}(?:/[A-Za-z0-9][A-Za-z0-9._-]{0,79})?(?:\[1m\])?', value)
            else None)


def _domain_name(value):
    return re.sub(r'[^a-z0-9._-]+', '-', str(value).lower()).strip('-')[:80] or 'unknown'


def _codex_domain(model, cfg):
    # Assembled routes have flat launch fields; older diagnostics can supply
    # CODEX_HOME under the nested backend's environment.
    provider = (cfg.get('codex_overrides') or {}).get('model_provider')
    if provider is not None and str(provider).lower() not in {'openai', 'codex'}:
        return 'codex:config:' + _domain_name(provider)
    config_unreadable = False
    configured_model = None
    if provider is None:
        env = cfg.get('environment', (cfg.get('harnesses') or {}).get('codex', {}).get('environment')) or {}
        # Match the worker's home precedence, including inherited CODEX_HOME.
        config_path = paths.resolve_codex_home({**cfg, 'environment': env})
        if not (cfg.get('codex_home') or env.get('CODEX_HOME') or os.environ.get('CODEX_HOME')):
            if env.get('HOME'):
                config_path = Path(env['HOME']) / '.codex'
        try:
            config_path = config_path / 'config.toml'
            stat = config_path.stat()
            configured_provider, configured_model = _codex_config_identity(
                config_path, stat.st_mtime_ns, stat.st_size)
            if configured_provider is not None and str(configured_provider).lower() != 'openai':
                return 'codex:config:' + _domain_name(configured_provider)
        except FileNotFoundError:
            pass  # A fresh Codex home uses the built-in default.
        except (OSError, ValueError):
            config_unreadable = True
    launcher = codex_launcher(cfg)
    basename = Path(launcher).name
    if basename != 'codex' and launcher != paths.resolve_codex_executable():
        return 'codex:exec:' + _domain_name(basename)
    selected_model = model or cfg.get('model')
    if selected_model in (None, 'default'):
        selected_model = (cfg.get('codex_overrides') or {}).get('model') or configured_model
    name = str(selected_model or '').lower().rsplit('/', 1)[-1]
    for family in ('glm', 'deepseek', 'claude', 'gemini', 'qwen', 'kimi', 'doubao', 'minimax'):
        if name == family or name.startswith(family + '-') or (
            family in {'qwen', 'minimax'} and name.startswith(family)
        ):
            return 'codex:model:' + family
    return 'codex:config:unreadable' if config_unreadable else 'codex'


def availability_domain(provider, model=None, route_provider=None, *, account=None, cfg=None):
    """Return the cooldown key for one provider/model route.

    Independent DSH endpoints have independent credentials and quotas. Multi-family
    gateways and AGY expose Gemini, Claude, DeepSeek, GLM,
    etc. with independent upstream channels/quotas. Keep auth/transport cooldowns
    on the endpoint/provider key; model-scoped failures use the family key.
    """
    if provider == 'opencode':
        return f'opencode:{route_provider or "unknown"}:{model or "default"}'
    if gateway_auth_domain(provider, route_provider, cfg):
        return f'{provider}:{route_provider}:{upstream_model_id(model, route_provider)}'
    if provider == 'dsh':
        base = 'dsh:' + (route_provider or DEFAULT_DSH_PROVIDER)
        if route_provider not in {None, DEFAULT_DSH_PROVIDER, 'volcengine-ark'} and isinstance(model, str) and model.strip():
            wire = upstream_model_id(model.strip().lower(), route_provider)
            for prefix, family in (
                ('gemini-', 'gemini'),
                ('claude-', 'claude'),
                ('deepseek-', 'deepseek'),
                ('glm-', 'glm'),
                ('qwen', 'qwen'),
                ('kimi-', 'kimi'),
                ('doubao-', 'doubao'),
            ):
                if wire == family or wire.startswith(prefix):
                    return f'{base}:{family}'
        return base
    if provider == 'codex':
        if route_provider and route_provider.lower() not in {'openai', 'codex'}:
            return 'codex:' + route_provider
        cfg = cfg or {}
        return _codex_domain(model, cfg)
    if provider != 'agy':
        return provider
    # API routes use independent credentials, not the primary OAuth account.
    account = account or ('gemini-api' if route_provider == 'gemini-api' else None)
    name = str(model or DEFAULT_AGY_MODEL or 'gemini').lower().rsplit('/', 1)[-1]
    family = next((f for f in ('claude', 'gemini', 'gpt-oss')
                   if name == f or name.startswith(f + '-')), 'unknown')
    return 'agy:' + family + ('@acct:' + account if account and account != 'primary' else '')


def _route_scope(provider, domain, auth_domain=None):
    """Return (quota key, auth key, account for audit, family for audit)."""
    if provider == 'agy':
        quota = domain if domain and domain.startswith('agy:') else availability_domain('agy')
        base, _, suffix = quota.partition('@acct:')
        return quota, 'agy:auth' + ('@acct:' + suffix if suffix else ''), suffix or 'primary', base[4:]
    quota = domain or availability_domain(provider)
    auth = auth_domain or (':'.join(quota.split(':')[:2]) + ':auth' if provider == 'opencode'
                           else ':'.join(quota.split(':')[:2]) if provider == 'dsh' else quota)
    family = quota.rsplit(':', 1)[-1] if quota != auth else None
    return quota, auth, None, family


class ProviderAvailability:
    """Host-shared cross-provider cooldown & single-probe lease coordinator."""

    def __init__(self, path=None, *, probe_seconds=PROBE_SECONDS):
        self.path = state_path_for(explicit=path)
        self.probe_seconds = float(probe_seconds)

    def snapshot(self):
        # Atomic replacement lets read-only callers avoid even creating a lock file.
        return _read_state_unlocked(self.path)

    def cooldown(self, provider, model=None, route_provider=None, *, now=None, domain=None,
                 auth_domain=None, cfg=None):
        """Return active scoped cooldown/evidence for a route."""
        domain = domain or availability_domain(provider, model, route_provider, cfg=cfg)
        auth_domain = auth_domain or gateway_auth_domain(provider, route_provider, cfg)
        ts = time.time() if now is None else float(now)
        entries = self._route_entries(self.snapshot()['providers'], provider, domain, auth_domain)
        return self._active_cooldown(entries, ts)

    @staticmethod
    def _active_cooldown(entries, ts):
        active = [(key, entry) for key, entry in entries
                  if max(float(entry.get('until', 0)), float(entry.get('probe_until', 0))) > ts]
        if not active:
            return None
        key, entry = max(active, key=lambda item: max(float(item[1].get('until', 0)),
                                                      float(item[1].get('probe_until', 0))))
        return {**entry, 'domain': key}

    def _route_entries(self, providers, provider, domain, auth_domain=None):
        quota, auth, _, _ = _route_scope(provider, domain, auth_domain)
        entries = []
        for key in dict.fromkeys((quota, auth)):
            entry = providers.get(key)
            if not isinstance(entry, dict) or not entry.get('until'):
                continue
            # Scope-specific kinds are normalized at write time. Keep legacy
            # diagnostic decoding for entries written before this schema.
            if (auth_domain and entry.get('kind') in {'auth_failed', 'model_forbidden', 'quota_exhausted'}
                    or classify_harness_error(entry.get('reason') or '',
                        code=entry.get('kind') or entry.get('code')).cooldown_eligible):
                entries.append((key, entry))
        return entries

    def candidates(self, order=(), *, now=None, claim_probe=False, limit=None,
                   domains=None, backends=None, auth_domains=None, skipped=None):
        """Skip active cooldowns; only interactive callers lease expired routes.

        A lease belongs to the selected attempt. Read-only callers neither claim
        nor clear leases, and do not make forced calls to still-cooled routes.
        """
        ts = time.time() if now is None else float(now)
        domains, backends, auth_domains = domains or {}, backends or {}, auth_domains or {}
        with (_locked_state(self.path) if claim_probe else nullcontext(self.path)) as path:
            data = _read_state_unlocked(path)
            providers = data['providers']
            ready = []
            dirty = False
            for name in dict.fromkeys(order):
                entries = self._route_entries(providers, backends.get(name, name), domains.get(name),
                                              auth_domains.get(name))
                cooling = self._active_cooldown(entries, ts)
                if cooling:
                    if skipped is not None:
                        skipped[name] = cooling
                    continue
                if claim_probe and not ready:
                    for _, entry in entries:
                        entry['probe_until'] = ts + self.probe_seconds
                        dirty = True
                ready.append((name, ts))
                if limit is not None and len(ready) >= limit:
                    break
            if dirty:
                providers.pop('agy', None)
                _write_state_unlocked(path, data)
            return ready

    def select_initial_backend(self, order=(), *, now=None):
        available = self.candidates(order=order, now=now, claim_probe=False)
        return available[0][0] if available else next(iter(order), None)

    def record_failure(self, provider, exc_or_code, *, cooldown=None, selected_at=None, now=None,
                       domain=None, auth_domain=None, source='interactive',
                       trigger_model=None, trigger_provider=None, trigger_launcher=None):
        failure = classify_harness_error(exc_or_code, gateway=bool(auth_domain))
        if not failure.cooldown_eligible or getattr(exc_or_code, 'uncertain', False):
            return False
        ts = time.time() if now is None else float(now)
        duration = (failure.quota_reset or QUOTA_AUTH_COOLDOWN) if cooldown is None else float(cooldown)
        if duration <= 0:
            return False
        quota, auth, account, family = _route_scope(provider, domain, auth_domain)
        key = auth if failure.kind == 'auth_failed' else quota
        with _locked_state(self.path) as path:
            data = _read_state_unlocked(path)
            providers = data['providers']
            providers.pop('agy', None)
            # A later failure with a shorter horizon must not shorten an
            # independently observed cooldown already in effect.
            previous = dict(self._route_entries(providers, provider, domain, auth_domain)).get(key, {})
            if float(previous.get('until', 0)) > ts + duration:
                return False
            providers[key] = {
                'failed_at': ts, 'until': ts + duration, 'probe_until': 0.0,
                'code': failure.code, 'kind': failure.kind, 'source': source,
                'account': account, 'family': family, 'reason': cooldown_reason(exc_or_code, failure),
            }
            for field, value in (('trigger_model', trigger_model), ('trigger_provider', trigger_provider),
                                 ('trigger_launcher', Path(str(trigger_launcher)).name if trigger_launcher else None)):
                if label := _safe_route_label(value):
                    providers[key][field] = label
            _write_state_unlocked(path, data)
        return True

    def release_probe(self, provider, *, selected_at, domain=None, auth_domain=None, recovered=True):
        """Settle only this attempt's probe; never erase a newer failure/lease."""
        if selected_at is None or not self.path.is_file():
            return
        with _locked_state(self.path) as path:
            data = _read_state_unlocked(path)
            providers = data['providers']
            dirty = False
            for key, entry in self._route_entries(providers, provider, domain, auth_domain):
                if (float(entry.get('probe_until', 0)) == selected_at + self.probe_seconds
                        and float(entry.get('until', 0)) <= selected_at
                        and float(entry.get('failed_at', 0)) <= selected_at):
                    if recovered:
                        providers.pop(key)
                    else:
                        entry['probe_until'] = 0.0
                    dirty = True
            if dirty:
                providers.pop('agy', None)
                _write_state_unlocked(path, data)


def _strip_json_fence(raw):
    text = (raw or '').strip()
    if text.startswith('```'):
        text = re.sub(r'^```(?:json)?\s*|\s*```$', '', text, flags=re.I).strip()
    return text


def _validate_basic_schema(value, schema, provider):
    if not schema:
        return value
    expected_type = schema.get('type')
    if expected_type == 'object':
        if not isinstance(value, dict):
            raise ProviderStructuredOutputError(provider, 'expected JSON object')
        required = schema.get('required') or []
        missing = [k for k in required if k not in value]
        if missing:
            raise ProviderStructuredOutputError(provider, f'missing required keys: {missing}')
        if schema.get('additionalProperties') is False and isinstance(schema.get('properties'), dict):
            extras = set(value) - set(schema['properties'])
            if extras:
                raise ProviderStructuredOutputError(provider, f'unexpected keys: {sorted(extras)}')
    elif expected_type == 'array' and not isinstance(value, list):
        raise ProviderStructuredOutputError(provider, 'expected JSON array')
    return value


def _validate_prompt_schema(value, schema, provider):
    _validate_basic_schema(value, schema, provider)
    if schema is not None:
        from azimuthd.core.simple_schema import FieldValidator, supports
        if supports(schema) and FieldValidator(schema).is_valid(value):
            return value
        # Preserve the complete schema language and exact path/rule diagnostics
        # for validation failures and uncommon schemas.
        import jsonschema
        try:
            jsonschema.validate(value, schema)
        except jsonschema.ValidationError as exc:
            # Identify the failing field and rule without echoing its value.
            location = exc.json_path
            rule = exc.validator
            expected = f' (expected {exc.validator_value})' if rule == 'type' else ''
            raise ProviderStructuredOutputError(
                provider, f'JSON schema violation at {location}: {rule}{expected}',
            ) from exc
    return value


AGY_INLINE_PROMPT_BYTES = 65536
AGY_PART_MAX_BYTES = 38000
AGY_PART_MAX_LINES = 600


def _write_agy_prompt_parts(work: Path, raw_prompt: bytes, *,
                            max_bytes: int = AGY_PART_MAX_BYTES,
                            max_lines: int = AGY_PART_MAX_LINES) -> list[Path]:
    """Split an oversized UTF-8 prompt losslessly into read_file-safe part files."""
    payload_dir = work / 'payload'
    payload_dir.mkdir(exist_ok=True, mode=0o700)
    parts: list[Path] = []
    pos = 0
    total = len(raw_prompt)
    idx = 1
    while pos < total:
        end = min(total, pos + max_bytes)
        if end < total:
            while end > pos and (raw_prompt[end] & 0xC0) == 0x80:
                end -= 1
            if end <= pos:
                end = min(total, pos + max_bytes)
        window = raw_prompt[pos:end]
        if window.count(b'\n') > max_lines:
            cut = pos
            for _ in range(max_lines):
                nl = raw_prompt.find(b'\n', cut, end)
                if nl < 0:
                    break
                cut = nl + 1
            if cut > pos:
                end = cut
        elif end < total:
            nl = raw_prompt.rfind(b'\n', pos, end)
            if nl >= pos:
                end = nl + 1
        dest = payload_dir / f'part_{idx:03d}.txt'
        dest.write_bytes(raw_prompt[pos:end])
        parts.append(dest)
        pos = end
        idx += 1
    return parts


async def run_agy_structured(prompt, *, system_prompt='', schema=None,
                             model=AGY_FAST_MODEL,
                             executable=DEFAULT_EXECUTABLES['agy'],
                             cwd=None, timeout=90, images=(), env=None, temp_root=None, no_tools=False,
                             prompt_schema=False, first_output_timeout=None, stream_idle_timeout=None):
    """Run a single-shot read-only, tool-denied structured JSON call via native AGY.

    Always executes in a clean isolated temporary directory outside any workspace
    tree so workspace AGENTS.md / skills cannot induce tool calls during pure
    structured classification/review. Prompts larger than AGY_INLINE_PROMPT_BYTES
    are staged losslessly into bounded part files inside the temp dir so native
    AGY's ~128 KiB <USER_REQUEST> stdin truncation cannot drop tail evidence.
    """
    temp_dir = tempfile.TemporaryDirectory(prefix='agy-structured-', dir=temp_root)
    work = Path(temp_dir.name)
    try:
        raw_prompt = prompt.encode('utf-8')
        if no_tools and (images or len(raw_prompt) > AGY_INLINE_PROMPT_BYTES):
            raise ValueError('AGY text-only input exceeds its inline transport limit')
        if len(raw_prompt) > AGY_INLINE_PROMPT_BYTES:
            part_paths = _write_agy_prompt_parts(work, raw_prompt)
            no_tool_guard = (
                'CRITICAL SYSTEM OVERRIDE: You are running in an offline read-only JSON classifier/review mode. '
                'Because native stdin truncates large inputs, the complete input payload has been split losslessly '
                f'across {len(part_paths)} ordered UTF-8 part files listed below (each <= {AGY_PART_MAX_BYTES} bytes '
                f'and <= {AGY_PART_MAX_LINES} lines so a single read_file call returns each file completely without '
                'truncation). Call `read_file` on ALL listed payload part files in parallel (passing each exact file '
                'path without extra quotes, and inspecting any listed local image files if present), reconstruct the '
                'exact input by concatenating `part_001.txt` .. `part_NNN.txt` in order (ignoring only the line-number '
                'display prefix `N: ` added by `read_file`), do NOT invoke any shell, edit, write, search, or subagent '
                'tool, keep internal reasoning concise, and return the final JSON result immediately once all part files are read.'
            )
            parts = [no_tool_guard]
            if system_prompt and system_prompt.strip():
                parts.append(system_prompt.strip())
            parts.append(
                'Read ALL ordered input payload part files in full before producing the JSON output:\n'
                + '\n'.join(str(p) for p in part_paths)
            )
        else:
            if images:
                no_tool_guard = (
                    'CRITICAL SYSTEM OVERRIDE: You are running in an offline JSON classifier mode. '
                    'Do NOT invoke any shell, edit, write, search, or directory tool; only inspect '
                    'the listed local image files if needed and output the final JSON result immediately.'
                )
            else:
                no_tool_guard = (
                    'CRITICAL SYSTEM OVERRIDE: You are running in a pure offline JSON classifier mode '
                    'with ZERO filesystem or shell access. Do NOT invoke ANY tool except `finish` '
                    '(never call run_command, view_file, list_dir, grep_search, find_by_name, or any '
                    'other tool). Classify strictly from the input below and return the JSON result immediately.'
                )
            parts = [no_tool_guard]
            if system_prompt and system_prompt.strip():
                parts.append(system_prompt.strip())
            parts.append(prompt)
        full_prompt = '\n\n'.join(parts)
        if prompt_schema and schema is not None:
            full_prompt += ('\n\nReturn only a complete JSON object matching this schema:\n'
                            + json.dumps(schema, ensure_ascii=False))
        deny = ['command(*)', 'edit(*)', 'write(*)', 'web_fetch(*)', 'web_search(*)']
        if no_tools:
            deny.extend(f'{action}(*)' for action in (
                'read_file', 'write_file', 'read_url', 'execute_url', 'download_url',
                'unsandboxed', 'mcp',
            ))
        if images:
            img_dir = work / 'images'
            img_dir.mkdir(exist_ok=True, mode=0o700)
            refs = []
            for idx, img in enumerate(images):
                src = Path(img).resolve(strict=True)
                dest = img_dir / f'image_{idx}{src.suffix or ".png"}'
                shutil.copy2(src, dest)
                refs.append(str(dest))
            full_prompt += '\n\nInspect these local image files before answering:\n' + '\n'.join(refs)
        settings = json.dumps({'permissions': {'deny': deny}})
        cmd = [str(executable), *(['--model', str(model)] if model not in (None, 'default') else []), '--input-format', 'text',
               '--output-format', 'stream-json' if stream_idle_timeout else 'json',
               '--disable-slash-commands', '--settings', settings]
        if no_tools:
            agent = work / '.agents/agents/calibration.md'
            agent.parent.mkdir(parents=True)
            agent.write_text(
                '---\nname: calibration\ndescription: Text-only preference calibration\n'
                'tools: []\nmainAgent: true\nsubagent: false\ncommandExecutionPolicy: off\n'
                'mcpServers: []\nskills: []\nplugins: []\n---\n'
                'Answer with one JSON object. Do not use tools.\n',
                encoding='utf-8',
            )
            cmd += ['--sandbox', '--agent', 'calibration']
        if schema is not None and not prompt_schema:
            cmd.extend(['--json-schema', json.dumps(schema, ensure_ascii=False)])
        proc_env = {k: v for k, v in (env or os.environ).items()
                    if not k.startswith(('STATION_', 'QQ_AGENT_'))}
        proc = await asyncio.create_subprocess_exec(
            *cmd, cwd=str(work), env=proc_env,
            stdin=asyncio.subprocess.PIPE,
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.PIPE,
            start_new_session=True,
        )
        try:
            async with asyncio.timeout(timeout):
                if stream_idle_timeout:
                    envelope, stderr_b = await _agy_stream_result(
                        proc, full_prompt.encode('utf-8'),
                        first_output_timeout or timeout, stream_idle_timeout)
                    stdout_b = json.dumps(envelope, ensure_ascii=False).encode() if envelope else b''
                else:
                    stdout_b, stderr_b = await proc.communicate(full_prompt.encode('utf-8'))
        except BaseException:
            if proc.returncode is None:
                try:
                    os.killpg(proc.pid, signal.SIGKILL)
                except ProcessLookupError:
                    pass
                await asyncio.gather(proc.communicate() if stream_idle_timeout else proc.wait(),
                                     return_exceptions=True)
            raise
        stdout_text = stdout_b.decode('utf-8', errors='replace').strip()
        stderr_text = stderr_b.decode('utf-8', errors='replace').strip()
        try:
            envelope = json.loads(stdout_text)
        except ValueError as exc:
            if not proc.returncode:
                raise ProviderStructuredOutputError('agy', f'invalid outer JSON: {exc}', correctable=False) from exc
            envelope = None
        diagnostic = agy_envelope_diagnostic(envelope, proc.returncode, stderr_text, stdout_text)
        if diagnostic:
            raise AgyError(agy_failure_code(diagnostic), detail=diagnostic,
                           status=envelope.get('status') if isinstance(envelope, dict) else None)
        if not isinstance(envelope, dict):
            raise ProviderStructuredOutputError('agy', 'outer envelope not an object', correctable=False)
        if 'structured_output' in envelope and envelope['structured_output'] is not None:
            parsed = envelope['structured_output']
        else:
            raw_resp = _strip_json_fence(str(envelope.get('response') or ''))
            try:
                parsed = json.loads(raw_resp)
            except ValueError as exc:
                raise ProviderStructuredOutputError('agy', f'response not JSON: {exc}') from exc
        validate = _validate_prompt_schema if prompt_schema else _validate_basic_schema
        return validate(parsed, schema, 'agy')
    finally:
        if temp_dir is not None:
            temp_dir.cleanup()


async def _agy_stream_result(proc, prompt, first_output_timeout, idle_timeout):
    """Drain both pipes, keeping only the result; renew idle time on response deltas."""
    async def send():
        try:
            proc.stdin.write(prompt)
            await proc.stdin.drain()
        except (BrokenPipeError, ConnectionResetError):
            pass
        finally:
            proc.stdin.close()

    async def read():
        loop = asyncio.get_running_loop()
        result = None
        buffered = b''
        async with asyncio.timeout(first_output_timeout) as progress:
            while True:
                chunk = await proc.stdout.read(65536)
                if not chunk and not buffered:
                    break
                lines = (buffered + chunk).split(b'\n')
                buffered = lines.pop() if chunk else b''
                for raw in lines:
                    try:
                        event = json.loads(raw)
                    except (ValueError, UnicodeError):
                        continue
                    if not isinstance(event, dict):
                        continue
                    if event.get('event') == 'result':
                        result = event.get('result')
                    elif event.get('event') == 'step_update':
                        step = event.get('step_update')
                        if (isinstance(step, dict) and step.get('step_type') == 'agent_response'
                                and step.get('text_delta')):
                            progress.reschedule(loop.time() + idle_timeout)
                if not chunk:
                    break
        return result

    tasks = [asyncio.create_task(coro) for coro in (send(), proc.stderr.read(), read())]
    try:
        _, stderr, result = await asyncio.gather(*tasks)
    finally:
        for task in tasks:
            task.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)
    await proc.wait()
    return result, stderr


async def run_deepseek_http_structured(
    prompt,
    *,
    system_prompt='',
    schema=None,
    model='deepseek-chat',
    api_key_file=DEFAULT_DSH_API_KEY_FILE,
    base_url=DEFAULT_DEEPSEEK_HTTP_URL,
    timeout=10.0,
    max_tokens=800,
    images=(),
    env=None,
    allow_trailing_data=False,
):
    """Low-latency direct HTTP JSON-mode completion via DeepSeek API (no CLI subprocess cold start)."""
    if images:
        raise DshError('image_modality_unavailable', detail='deepseek_http does not accept images')
    env_map = env if env is not None else os.environ
    api_key = str(env_map.get('DEEPSEEK_API_KEY') or '').strip()
    if not api_key and api_key_file:
        api_key = str(load_env_value(Path(api_key_file), 'DEEPSEEK_API_KEY') or '').strip()
    if not api_key:
        raise DshError('authentication_required', detail='missing DEEPSEEK_API_KEY for deepseek_http')

    user_content = str(prompt or '')
    if schema is not None:
        user_content += (
            '\n\nReturn ONLY a single valid JSON object matching this JSON Schema:\n'
            + json.dumps(schema, ensure_ascii=False)
        )
    else:
        user_content += '\n\nReturn ONLY a single valid JSON object.'
    messages = []
    if system_prompt and str(system_prompt).strip():
        messages.append({'role': 'system', 'content': str(system_prompt).strip()})
    messages.append({'role': 'user', 'content': user_content})
    payload = {
        'model': str(model or 'deepseek-chat'),
        'temperature': 0,
        'max_tokens': int(max_tokens),
        'response_format': {'type': 'json_object'},
        'messages': messages,
    }

    import httpx

    try:
        async with httpx.AsyncClient(timeout=float(timeout), trust_env=False) as client:
            resp = await client.post(
                str(base_url),
                headers={
                    'Authorization': f'Bearer {api_key}',
                    'Content-Type': 'application/json',
                },
                json=payload,
            )
    except httpx.TimeoutException as exc:
        raise TimeoutError(f'deepseek_http timeout after {timeout}s') from exc
    except httpx.HTTPError as exc:
        raise DshError('transport_error', detail=f'deepseek_http transport error: {exc}') from exc

    if resp.status_code in (401, 403):
        err = DshError('unauthorized', detail=f'deepseek_http HTTP {resp.status_code}')
        err.http_status = resp.status_code
        raise err
    if not resp.is_success:
        err = DshError('http_error', detail=f'deepseek_http HTTP {resp.status_code}: {resp.text[:300]}')
        err.http_status = resp.status_code
        raise err

    try:
        body = resp.json()
        raw = _strip_json_fence(str(body['choices'][0]['message']['content'] or ''))
    except (KeyError, IndexError, TypeError, ValueError) as exc:
        raise ProviderStructuredOutputError(
            'deepseek_http', f'invalid response envelope: {exc}', correctable=False,
        ) from exc
    try:
        if allow_trailing_data and raw.startswith('{'):
            # The first object must be complete and pass the same schema
            # validation below. Do not hunt for objects past a broken prefix.
            parsed, _ = json.JSONDecoder().raw_decode(raw)
        else:
            parsed = json.loads(raw)
    except ValueError as exc:
        raise ProviderStructuredOutputError('deepseek_http', f'response not valid JSON: {exc}') from exc
    return _validate_basic_schema(parsed, schema, 'deepseek_http')


_DSH_HOST_KEY_DEFAULT = object()


async def run_dsh_structured(prompt, *, system_prompt='', schema=None,
                             model=DEFAULT_DSH_MODEL,
                             executable=DEFAULT_EXECUTABLES['dsh'],
                             dsh_home=DEFAULT_DSH_HOME,
                             api_key_file=_DSH_HOST_KEY_DEFAULT,
                             dsh_provider=None, provider_config=None,
                             allow_host_defaults=True, explicit_base_url=None,
                             cwd=None, timeout=90, images=(), env=None, temp_root=None):
    """Run a single-shot read-only, tool-denied structured JSON call via native DSH ACP."""
    if images:
        raise DshError('image_modality_unavailable', detail='DSH read-only structured mode does not accept images')
    temp_dir = tempfile.TemporaryDirectory(prefix='dsh-structured-', dir=temp_root)
    work = Path(temp_dir.name)
    full_prompt = prompt
    if schema is not None:
        full_prompt += (
            '\n\nReturn ONLY a single valid JSON value matching this JSON Schema '
            '(no markdown fences, no commentary, no tool calls):\n'
            + json.dumps(schema, ensure_ascii=False)
        )
    else:
        full_prompt += '\n\nReturn ONLY valid JSON (no markdown fences, no commentary, no tool calls).'
    effective_key_file = api_key_file
    if api_key_file is _DSH_HOST_KEY_DEFAULT:
        effective_key_file = DEFAULT_DSH_API_KEY_FILE if allow_host_defaults else None
    if allow_host_defaults and dsh_provider and dsh_provider != DEFAULT_DSH_PROVIDER and effective_key_file == DEFAULT_DSH_API_KEY_FILE:
        effective_key_file = None
    driver = None
    try:
        driver = DshDriver(
            executable=executable,
            cwd=str(work),
            model=model,
            env=env,
            dsh_home=dsh_home,
            api_key_file=effective_key_file,
            provider=dsh_provider or DEFAULT_DSH_PROVIDER,
            provider_config=provider_config,
            allow_host_defaults=allow_host_defaults,
            explicit_base_url=explicit_base_url,
            permission_mode='read-only',
            disallow_tools=True,
            system_prompt=system_prompt,
        )
        try:
            res = await driver.run(full_prompt, timeout=timeout)
        except DshError as exc:
            if exc.code != 'unexpected_tool_call':
                raise
            raise ProviderStructuredToolError(exc.code, exc.detail) from exc
        raw = _strip_json_fence(res.get('response', ''))
        try:
            parsed = json.loads(raw)
        except ValueError as exc:
            raise ProviderStructuredOutputError('dsh', f'response not JSON: {exc}') from exc
        return _validate_basic_schema(parsed, schema, 'dsh')
    finally:
        if driver is not None:
            await driver.close()
        temp_dir.cleanup()


def _effective_structured_timeout(prompt: str, timeout: float, per_provider_timeout) -> float:
    base = float(timeout)
    if per_provider_timeout is not None or base < 90.0:
        return base
    raw_bytes = len(prompt.encode('utf-8'))
    if raw_bytes <= AGY_INLINE_PROMPT_BYTES:
        return base
    part_count = max(1, (raw_bytes + AGY_PART_MAX_BYTES - 1) // AGY_PART_MAX_BYTES)
    return min(900.0, base + part_count * 20.0)


async def run_structured_with_failover(
    *,
    prompt,
    system_prompt='',
    schema=None,
    role='fast',
    codex_call=None,
    provider_order=None,
    timeout=120,
    per_provider_timeout=None,
    timeout_scope='chain',
    provider_timeouts=None,
    agy_prompt_schema=False,
    agy_stream_idle_timeout=None,
    images=(),
    state_path=None,
    executables=None,
    models=None,
    model_resolvers=None,
    dsh_home=DEFAULT_DSH_HOME,
    dsh_api_key_file=DEFAULT_DSH_API_KEY_FILE,
    dsh_provider=None,
    provider_config=None,
    cwd=None,
    env=None,
    temp_root=None,
    on_invalid_output=None,
):
    """Execute a structured read-only call across ordered healthy providers.

    Returns `(parsed_result, provider_name, model_name)`. Optional async model
    resolvers run lazily inside that provider's attempt budget. ``provider``
    timeout scope gives each backup the same adaptive budget; the default
    ``chain`` scope retains existing caller deadlines. Terminal errors
    retain the original type/code plus each attempted route's diagnostics.
    An opt-in ``on_invalid_output(error) -> bool`` lets the caller spend its
    output correction budget on one same-route retry before normal failover.

    ``codex_call(timeout, spec)`` (also keyword-only ``spec``) receives the full
    selected route, including provider, model, effort and executable. Legacy
    ``codex_call(timeout)`` represents only the first configured Codex route.
    Distinct Codex backups require the spec-aware contract and are skipped by
    legacy callbacks, without executing or recording them as provider failures.
    """
    exec_map = {**DEFAULT_EXECUTABLES, **(executables or {})}
    model_map = {**ROLE_MODELS.get(role, ROLE_MODELS['fast']), **(models or {})}
    planned = {}
    if provider_order is None:
        from azimuthd.core.model_roles import role_spec, fallback_policy
        config = provider_config or {}
        selected = role_spec(config, role)
        policy = fallback_policy(config, selected)
        planned = {f'configured:{index}': spec for index, spec in enumerate([selected, *policy['fallbacks']])}
        provider_order = list(planned)
        for name, spec in planned.items():
            model_map[name] = spec['model'] if spec['model'] != 'default' else None
            if spec.get('executable'):
                exec_map[name] = spec['executable']
    if timeout_scope not in ('chain', 'provider'):
        raise ValueError('timeout_scope must be chain or provider')
    if provider_timeouts and timeout_scope != 'provider':
        raise ValueError('provider_timeouts requires provider timeout scope')
    backends = {name: spec['harness'] for name, spec in planned.items()}
    order = [p for p in provider_order if backends.get(p, p) != 'codex' or codex_call is not None]
    codex_mode = 'legacy'
    if codex_call is not None:
        signature = inspect.signature(codex_call)
        try:
            signature.bind(1, spec={})
            codex_mode = 'keyword'
        except TypeError:
            try:
                signature.bind(1, {})
                codex_mode = 'positional'
            except TypeError:
                signature.bind(1)
    codex_routes = [name for name in order if backends.get(name, name) == 'codex']
    unsupported = []
    if codex_routes and codex_mode == 'legacy':
        primary = planned.get(codex_routes[0], {})
        unsupported = [name for name in codex_routes if planned.get(name, {}) != primary]
        order = [name for name in order if name not in unsupported]
    if images:
        # Preserve image fidelity: skip text-only DSH/HTTP fallback when visual input is required.
        order = [p for p in order if backends.get(p, p) not in ('dsh', 'deepseek_http')]
    availability = ProviderAvailability(state_path)
    dsh_routes = {'dsh': dsh_provider,
                  **{name: spec.get('provider') for name, spec in planned.items()}}
    resolvers = dict(model_resolvers or {})
    base_config = provider_config or {}
    route_configs = {}
    for name in order:
        backend = backends.get(name, name)
        cfg = {**base_config, **(base_config.get('harnesses') or {}).get(backend, {})}
        spec = planned.get(name)
        if spec:
            cfg = candidate_config(cfg, backend, spec)
        if backend == 'codex':
            chosen_exec = ((spec or {}).get('executable') or (executables or {}).get(name)
                           or (executables or {}).get(backend))
            if chosen_exec:
                cfg['codex_executable'] = chosen_exec
                cfg.pop('codex_prefix', None)
            exec_map[name] = paths.resolve_codex_executable(cfg)
        route_configs[name] = cfg
    auth_domains = {name: gateway_auth_domain(backends.get(name, name), dsh_routes.get(name), route_configs[name])
                    for name in order}
    domains = {
        name: availability_domain(backends.get(name, name), model_map.get(name, model_map.get(backends.get(name, name))),
                                  route_provider=dsh_routes.get(name),
                                  cfg=route_configs[name])
        for name in order
    }
    # A dynamic model can use a different family than the role default.
    # Skip known account failures before resolution, then check the actual
    # quota domain without acquiring a probe or spending a provider call.
    initial_domains = {name: _route_scope(backends.get(name, name), domain, auth_domains.get(name))[1]
                       if name in resolvers else domain
                       for name, domain in domains.items()}
    candidates = availability.candidates(order, domains=initial_domains, claim_probe=False, auth_domains=auth_domains,
                                         backends=backends)
    effective_timeout = _effective_structured_timeout(prompt, timeout, per_provider_timeout)
    deadline = time.monotonic() + effective_timeout
    last_exc = None
    attempts = []

    async def call_provider(name, provider, route_provider, chosen_model, attempt_timeout, attempt_prompt):
        if provider == 'codex':
            spec = {**planned.get(name, {}), 'harness': provider,
                    'model': chosen_model or planned.get(name, {}).get('model', 'default'),
                    'executable': exec_map.get(name, exec_map[provider])}
            if route_provider is not None:
                spec['provider'] = route_provider
            if codex_mode == 'keyword':
                pending = codex_call(attempt_timeout, spec=spec)
            elif codex_mode == 'positional':
                pending = codex_call(attempt_timeout, spec)
            else:
                pending = codex_call(attempt_timeout)
            return await asyncio.wait_for(pending, timeout=attempt_timeout)
        if provider == 'agy':
            return await run_agy_structured(
                attempt_prompt, system_prompt=system_prompt, schema=schema,
                model=chosen_model, executable=exec_map.get(name, exec_map['agy']),
                cwd=cwd, timeout=attempt_timeout, images=images, env=env,
                **({'prompt_schema': True,
                    'no_tools': not images and len(attempt_prompt.encode('utf-8')) <= AGY_INLINE_PROMPT_BYTES}
                   if agy_prompt_schema else {}),
                **({'first_output_timeout': effective_timeout,
                    'stream_idle_timeout': agy_stream_idle_timeout}
                   if agy_stream_idle_timeout else {}),
                **({'temp_root': temp_root} if temp_root is not None else {}),
            )
        if provider == 'deepseek_http':
            return await run_deepseek_http_structured(
                attempt_prompt, system_prompt=system_prompt, schema=schema,
                model=chosen_model, api_key_file=dsh_api_key_file,
                timeout=attempt_timeout, images=images, env=env,
            )
        if provider == 'dsh':
            return await run_dsh_structured(
                attempt_prompt, system_prompt=system_prompt, schema=schema,
                model=chosen_model, executable=exec_map.get(name, exec_map['dsh']),
                dsh_home=dsh_home, api_key_file=dsh_api_key_file,
                dsh_provider=route_provider,
                **({'provider_config': provider_config} if provider_config is not None else {}),
                cwd=cwd, timeout=attempt_timeout, images=images, env=env,
                **({'temp_root': temp_root} if temp_root is not None else {}),
            )
        raise ValueError(f'unsupported structured provider: {provider}')

    def record_attempt(provider, domain, model, exc, started, budget):
        eligible, code, cooldown = classify_provider_error(provider, exc)
        attempts.append({
            'provider': provider, 'domain': domain, 'model': model,
            'error_type': type(exc).__name__, 'code': code,
            'detail': str(exc), 'elapsed_seconds': time.monotonic() - started,
            'timeout_seconds': budget,
        })
        exc.provider_attempts = list(attempts)
        return eligible, cooldown

    for idx, (name, _) in enumerate(candidates):
        provider = backends.get(name, name)
        route_provider = dsh_routes.get(name)
        remaining = (max(effective_timeout, (provider_timeouts or {}).get(provider, 0))
                     if timeout_scope == 'provider' else deadline - time.monotonic())
        if remaining <= 0.05 and idx > 0:
            break
        if per_provider_timeout is not None:
            cap = per_provider_timeout
        elif timeout_scope == 'chain' and idx < len(candidates) - 1:
            cap = max(remaining * 0.65, min(remaining, 1.0))
        else:
            cap = remaining
        attempt_timeout = max(0.05, min(remaining, cap))
        chosen_model = model_map.get(name, model_map.get(provider, provider))
        attempt_started = time.monotonic()
        attempt_budget = attempt_timeout
        domain = domains[name]
        try:
            resolver = resolvers.get(name)
            if resolver is not None:
                chosen_model = await asyncio.wait_for(resolver(), timeout=attempt_timeout)
                domain = availability_domain(provider, chosen_model,
                                             route_provider=route_provider,
                                             cfg=route_configs[name])
                if not availability.candidates((name,), domains={name: domain}, claim_probe=False,
                                               auth_domains=auth_domains, backends=backends):
                    continue
                attempt_timeout = max(0.05, attempt_budget - (time.monotonic() - attempt_started))
            prompt_schema_provider = provider in ('dsh', 'deepseek_http') or (provider == 'agy' and agy_prompt_schema)

            async def infer(draft_prompt, budget):
                result = await call_provider(name, provider, route_provider, chosen_model, budget, draft_prompt)
                # AGY prompt-schema already applies full schema validation at its transport boundary.
                if on_invalid_output is not None and provider in ('dsh', 'deepseek_http'):
                    return _validate_prompt_schema(result, schema, provider)
                return result

            try:
                parsed = await infer(prompt, attempt_timeout)
            except ProviderStructuredOutputError as exc:
                retry_timeout = (attempt_budget if timeout_scope == 'provider'
                                 else min(attempt_budget, deadline - time.monotonic()))
                if (not prompt_schema_provider or not exc.correctable or retry_timeout <= 0.05
                        or on_invalid_output is None or not on_invalid_output(exc)):
                    raise
                record_attempt(provider, domain, chosen_model, exc, attempt_started, attempt_budget)
                attempt_started = time.monotonic()
                attempt_budget = retry_timeout
                corrected_prompt = (
                    prompt + '\n\nOUTPUT VALIDATION FEEDBACK: The previous response failed validation. '
                    'Use this quoted diagnostic only to identify the output error: '
                    + json.dumps(str(exc), ensure_ascii=False)
                    + '. Return the complete corrected JSON matching the requested schema, with all required '
                      'fields, no unlisted fields, and no surrounding text.'
                )
                parsed = await infer(corrected_prompt, retry_timeout)
            if provider == 'codex' and isinstance(parsed, tuple) and len(parsed) == 2:
                parsed, chosen_model = parsed
            return parsed, provider, chosen_model
        except BaseException as exc:
            last_exc = exc
            if unsupported:
                exc.unsupported_codex_candidates = [planned[name] for name in unsupported]
            eligible, cooldown = record_attempt(provider, domain, chosen_model, exc, attempt_started, attempt_budget)
            if not eligible:
                raise
            if idx == len(candidates) - 1:
                raise
    if last_exc is not None:
        if unsupported:
            last_exc.unsupported_codex_candidates = [planned[name] for name in unsupported]
        raise last_exc
    if unsupported:
        raise RuntimeError('no structured providers available: legacy codex_call cannot express distinct Codex candidates')
    raise RuntimeError('no structured providers available')


def codex_isolated_command(codex_executable: str | Path, native_state: str | Path) -> list[str]:
    """Build an isolated read-only Codex app-server command without tools, MCP, or plugins."""
    overrides = {
        'mcp_servers': {},
        'plugins': {},
        'features.apps': False,
        'features.plugins': False,
        'features.shell_tool': False,
        'web_search': 'disabled',
        'sqlite_home': str(native_state),
    }
    cmd = [str(codex_executable), 'app-server']
    for name, value in overrides.items():
        cmd += ['-c', f'{name}={json.dumps(value)}']
    return cmd


async def run_codex_ephemeral_json(
    *,
    codex_executable: str | Path,
    native_state: str | Path,
    cwd: str | Path,
    env: dict[str, str],
    model: str,
    system_prompt: str,
    prompt: str,
    schema: dict | None = None,
    effort: str = 'low',
    images: tuple[str, ...] | list[str] = (),
    attempt_timeout: float = 120.0,
    rpc_timeout_cap: float = 45.0,
    first_output_timeout: float | None = None,
    stream_idle_timeout: float | None = None,
    unexpected_tool_error: str = 'unexpected_ephemeral_tool_call',
    dynamic_reader=None,
    config_overrides=None,
):
    """Run one ephemeral read-only Codex JSON turn with unified fence stripping and error mapping."""
    from azimuthd.core.contracts import CortexError
    from azimuthd.harnesses.app_server import AsyncJsonlAppServer, decline_server_request

    cmd = codex_isolated_command(codex_executable, native_state)
    for key, value in (config_overrides or {}).items():
        cmd.extend(['-c', f'{key}={json.dumps(value)}'])
    work_cwd = Path(cwd)
    thread = turn_id = None
    reader_spec, read_input = dynamic_reader if dynamic_reader else (None, None)

    def reader_call(value):
        return (reader_spec is not None and value.get('tool') == reader_spec['name']
                and value.get('namespace') is None)

    async def server_request(method, params):
        if method != 'item/tool/call':
            return await decline_server_request(method, params, allowed_servers=())
        success = False
        value = {'error': 'unexpected input reader call'}
        if (reader_call(params) and thread is not None and params.get('threadId') == thread
                and params.get('turnId') and (turn_id is None or params['turnId'] == turn_id)):
            try:
                value = read_input(params.get('arguments'))
                success = True
            except (ValueError, KeyError, IndexError):
                value = {'error': 'invalid input path or page; inspect the parent and retry'}
        return {'success': success, 'contentItems': [
            {'type': 'inputText', 'text': json.dumps(value, ensure_ascii=False)},
        ]}

    server = AsyncJsonlAppServer(cmd, cwd=work_cwd, env=env,
                                 **({'server_request_handler': server_request} if dynamic_reader else {}))
    rpc_timeout = min(float(rpc_timeout_cap), float(attempt_timeout))
    try:
        await server.start()
        await server.initialize()
        thread = (
            await server.request(
                'thread/start',
                {
                    'cwd': str(work_cwd),
                    'model': model,
                    'approvalPolicy': 'never',
                    'sandbox': 'read-only',
                    'ephemeral': True,
                    'developerInstructions': system_prompt,
                    **({'dynamicTools': [reader_spec]} if dynamic_reader else {}),
                },
                timeout=rpc_timeout,
            )
        )['thread']['id']
        inputs = [{'type': 'text', 'text': prompt}, *[{'type': 'localImage', 'path': str(p)} for p in images]]
        params = {
            'threadId': thread,
            'model': model,
            'effort': effort,
            'approvalPolicy': 'never',
            'sandboxPolicy': {'type': 'readOnly'},
            'input': inputs,
        }
        if schema:
            params['outputSchema'] = schema
        turn_id = (await server.request('turn/start', params, timeout=rpc_timeout))['turn']['id']
        finals: dict[str, str] = {}
        loop = asyncio.get_running_loop()
        progress_deadline = loop.time() + min(first_output_timeout or attempt_timeout, attempt_timeout)
        while True:
            remaining = progress_deadline - loop.time()
            if stream_idle_timeout is not None and remaining <= 0:
                raise TimeoutError('Codex structured turn stopped producing assistant output')
            note = await server.next_notification(
                timeout=remaining if stream_idle_timeout is not None else attempt_timeout)
            p = note.get('params', {})
            if p.get('threadId') != thread:
                continue
            if (stream_idle_timeout is not None and note.get('method') == 'item/agentMessage/delta'
                    and p.get('turnId') == turn_id and p.get('delta')):
                progress_deadline = loop.time() + stream_idle_timeout
            item = p.get('item', {})
            if note.get('method') in ('item/started', 'item/completed') and item.get('type') in (
                'commandExecution', 'fileChange', 'mcpToolCall',
                'webSearch', 'collabAgentToolCall', 'imageGeneration',
            ):
                raise ProviderStructuredToolError(unexpected_tool_error)
            if (note.get('method') in ('item/started', 'item/completed')
                    and item.get('type') == 'dynamicToolCall' and not reader_call(item)):
                raise ProviderStructuredToolError(unexpected_tool_error)
            if note.get('method') == 'item/completed' and item.get('type') == 'agentMessage' and item.get('phase') != 'commentary':
                finals[item.get('id', 'final')] = item.get('text', '')
            if note.get('method') == 'turn/completed':
                native = p['turn']
                if native.get('id') != turn_id or native.get('status') != 'completed':
                    if native.get('id') != turn_id:
                        raise CortexError('resume_mismatch', 'Structured turn receipt ID mismatch')
                    from .capacity import NativeTurnError
                    raise NativeTurnError(thread, native)
                for it in native.get('items', []):
                    if it.get('type') == 'agentMessage' and it.get('phase') != 'commentary':
                        finals[it.get('id', 'final')] = it.get('text', '')
                raw = re.sub(r'^```(?:json)?\s*|\s*```$', '', '\n'.join(finals.values()).strip(), flags=re.I)
                parsed = json.loads(raw)
                if schema:
                    from azimuthd.core.simple_schema import FieldValidator, supports
                    if not supports(schema) or not FieldValidator(schema).is_valid(parsed):
                        import jsonschema
                        jsonschema.validate(parsed, schema)
                return parsed, model
    finally:
        await server.close(close_process_group=True)


def run_structured_with_failover_sync(**kwargs):
    return asyncio.run(run_structured_with_failover(**kwargs))
