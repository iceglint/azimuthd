"""Shared, redacted credential checks and last-mile native HOME projection."""
from __future__ import annotations

from azimuthd.core.authority.grant import Audience
from azimuthd.harnesses.common.execution import (
    explicit_credential_isolation, execution_grant, access_level, scoped_credentials as scoped,
)
import asyncio
from contextlib import AsyncExitStack, asynccontextmanager
from dataclasses import dataclass, field, replace
import hashlib
import json
import os
import tomllib
from pathlib import Path

from azimuthd.core.edge.ports import paths
from azimuthd.tools.process.config_guard import config_lock
from azimuthd.core.edge.ports.contracts import CortexError
from azimuthd.core.policy.routes.route_view import account_policy

from azimuthd.harnesses.common.auth_accounts import Accounts, CredentialError, KEYS, NATIVE, account_ids, atomic_bytes, private_bytes, private_dir, validate_native


def native_file(cfg, harness, *, ambient=True):
    env = cfg.get('environment') or {}
    if harness == 'codex':
        home = cfg.get('codex_home') or env.get('CODEX_HOME')
        return (Path(home).expanduser() if home else paths.resolve_codex_home(cfg)) / 'auth.json' if home or ambient else None
    if harness == 'agy':
        directory = cfg.get('agy_cli_dir')
        home = cfg.get('agy_home') or env.get('HOME')
        if directory:
            return Path(directory).expanduser() / NATIVE[harness].name
        if home:
            root = Path(home).expanduser()
            return root / (NATIVE[harness].name if root.name == 'antigravity-cli' else NATIVE[harness])
        return paths.resolve_agy_cli_dir(cfg) / NATIVE[harness].name if ambient else None
    if harness == 'claude':
        directory = env.get('CLAUDE_CONFIG_DIR') or (os.environ.get('CLAUDE_CONFIG_DIR') if ambient else None)
        home = env.get('HOME') or (Path.home() if ambient else None)
        return (Path(directory).expanduser() / NATIVE[harness].name if directory else
                Path(home).expanduser() / NATIVE[harness] if home else None)
    if harness == 'opencode':
        if not ambient:
            if not cfg.get('profile_dir') and not cfg.get('opencode_profile_dir'):
                return None
            return Path(cfg.get('profile_dir') or cfg['opencode_profile_dir']).expanduser() / NATIVE[harness]
        return Path(os.environ.get('XDG_DATA_HOME') or Path.home() / '.local/share') / 'opencode/auth.json'
    return None


@dataclass(frozen=True)
class Binding:
    account: str | None = None
    method: str | None = None
    data: str | bytes | None = field(default=None, repr=False)
    generation: str | None = None


class CredentialBinder:
    def __init__(self, cfg, harness, *, environ=None):
        nested = (cfg.get('harnesses') or {}).get(harness) or {}
        self.cfg = {**cfg, **nested, **{k: cfg[k] for k in ('provider', 'account', 'account_pool', 'turn_grant', 'access') if k in cfg}}
        self.harness = harness
        self.accounts = Accounts(self.cfg)
        ambient = os.environ if environ is None else environ
        if execution_grant(cfg) is not None:
            # Account selection re-reads nested settings after fallback. It must
            # not copy a named host profile back into the projected CODEX_HOME.
            self.cfg.pop('codex_permission_profile', None)
        self.env = {**ambient, **(cfg.get('environment') or {}), **(nested.get('environment') or {})}

    def check(self, *, legacy=True, target=None):
        """No writes and no network. A selected account must be suitable and ready."""
        ids = account_ids(self.cfg)
        if self.harness not in NATIVE.keys() | KEYS.keys():
            return Binding()
        from azimuthd.harnesses.common.providers import selected
        gateway = selected(self.cfg, self.harness)
        if ids:
            rows = self.accounts.read()
            issues = []
            for ident in ids:
                row = rows.get(ident)
                if not row or row['harness'] != self.harness:
                    issues.append(f'{ident}: missing or assigned to another Harness')
                    continue
                try:
                    method = row['method']
                    if gateway and gateway[1].get('auth', 'bearer') != 'none' and method == 'native':
                        raise CredentialError('selected gateway requires an API-key account, not a native login')
                    data = self.accounts.read_source(ident, row, self.env, validate=False)
                    binding = Binding(ident, method, data, self.accounts.generation(ident))
                    if method == 'native':
                        self._validate(data)
                    return binding
                except CredentialError as exc:
                    issues.append(f'{ident}: {exc}')
            raise CredentialError(f'{self.harness}: ' + '; '.join(issues))
        if not legacy or not scoped(self.cfg) or self.harness not in NATIVE:
            return Binding()
        if access_level(self.cfg) != Audience.PUBLIC and not explicit_credential_isolation(self.cfg):
            # A semi-public presentation alone does not imply a private native
            # HOME. Preserve existing native login unless this route has its own HOME.
            explicit = native_file(self.cfg, self.harness, ambient=False)
            host = native_file({}, self.harness)
            if explicit is None or (host and explicit.resolve() == host.resolve()):
                return Binding()
        # An explicitly configured gateway has its own credentials and never
        # needs a copy of the host's native login state.
        if self.harness == 'agy' and self.cfg.get('provider') == 'gemini-api':
            return Binding()
        if gateway:
            return Binding()
        # The established Codex deployment-provider route already owns auth.
        if self.harness == 'codex':
            from azimuthd.harnesses.common.custom_provider import codex_route_provider, definition
            if definition(codex_route_provider(self.cfg), self.cfg):
                return Binding()
        source = native_file(self.cfg, self.harness, ambient=False)
        if not source:
            raise CredentialError(f'{self.harness}: isolated route needs its own credential home or an account binding')
        result = private_bytes(source, legacy_link=True)
        self._validate(result)
        return Binding(method='legacy')

    def account_home(self, target, account, *, generation=None):
        """Deterministic account residence; no credential material or writer lease needed."""
        scope = hashlib.sha256(f'{target.platform}:{target.channel}'.encode()).hexdigest()[:24]
        root = self.accounts.state / 'credential-homes' / scope / account
        return root / ('.login-' + generation) if generation else root

    def home(self, binding, target):
        """Credential homes are isolated by target and account, even after rotation."""
        root = self.account_home(target, binding.account, generation=binding.generation)
        if binding.method == 'native' and not _needs_writer(binding, self.harness):
            # An API-key projection can race an OAuth rebind without a lease;
            # do not allow either mode to overwrite the other's native file.
            root = root / '.read-only-login'
        return root

    def selection(self, account):
        if account not in account_ids(self.cfg):
            raise CredentialError('account is not bound to the effective route')
        return type(self)(dict(self.cfg, account=account, account_pool=None), self.harness, environ=self.env)

    def candidates(self):
        """Configured attempt identities, independent of credential readiness."""
        return account_ids(self.cfg)

    def _validate(self, raw):
        provider = None
        if self.harness == 'opencode':
            from azimuthd.harnesses.common.providers import selected
            if not selected(self.cfg, 'opencode'):
                from azimuthd.harnesses.opencode.opencode_profile import model_target
                provider, _ = model_target(self.cfg)
        validate_native(raw, self.harness, provider=provider)

    @staticmethod
    def _version(data):
        return hashlib.sha256(data).hexdigest().encode()

    def codex_policy(self):
        """Return the one named policy to project; explicit argv can supply it."""
        profile = self.cfg.get('codex_permission_profile')
        if self.harness != 'codex' or not scoped(self.cfg) or not profile:
            return None
        source = native_file(self.cfg, 'codex', ambient=False)
        policy = None
        if source:
            try:
                permissions = tomllib.loads((source.parent / 'config.toml').read_text()).get('permissions', {})
                if not isinstance(permissions, dict):
                    raise ValueError
                policy = permissions.get(profile)
                if policy is not None and not isinstance(policy, dict):
                    raise ValueError
            except FileNotFoundError:
                pass
            except (OSError, ValueError):
                raise CredentialError('could not read the isolated Codex permission profiles') from None
        if policy is not None:
            from azimuthd.harnesses.common.custom_provider import toml_value
            return ('permissions = ' + toml_value({profile: policy}) + '\n').encode()

        overrides = dict(self.cfg.get('codex_overrides') or {})
        args = iter(self.cfg.get('codex_raw_args') or ())
        for flag in args:
            if flag in ('-c', '--config'):
                option = next(args, '')
            elif flag.startswith(('-c=', '--config=')):
                option = flag.split('=', 1)[1]
            else:
                continue
            name, sep, value = option.partition('=')
            if sep:
                overrides[name.strip()] = value.strip()
        if any(_codex_key(key)[:2] == ['permissions', profile] and value is not None
               for key, value in overrides.items()):
            return None
        raise CredentialError('isolated Codex permission profile is not declared')

    def project(self, binding, target, workspace):
        if not binding.account or binding.method != 'native':
            return {}
        harness = self.harness
        root = self.home(binding, target)
        if root.resolve().is_relative_to(Path(workspace).resolve()):
            raise CredentialError('credential HOME must be outside the execution workspace')
        parent = self.accounts.state
        relative = NATIVE[harness]
        dest = root / relative
        for name in dest.parent.relative_to(parent).parts:
            parent = private_dir(parent / name, create=True)
        with config_lock(dest):
            self._validate(binding.data)
            if not dest.exists() and not dest.is_symlink() or private_bytes(dest) != binding.data:
                atomic_bytes(dest, binding.data)
            if harness == 'codex':
                config = root / 'config.toml'
                try:
                    policy = self.codex_policy()
                    projected_args = {}
                    if scoped(self.cfg) and (profile := self.cfg.get('codex_permission_profile')):
                        from azimuthd.harnesses.common.capabilities import _codex_profile
                        from azimuthd.harnesses.common.custom_provider import toml_value
                        _, effective = _codex_profile(self.cfg)
                        filesystem = dict(effective.get('filesystem') or {})
                        for hidden in (root, self.accounts.state / 'credential-homes', self.accounts.credentials,
                                       self.accounts.state / 'credential-locks', self.accounts.path):
                            filesystem[str(hidden.resolve())] = 'none'
                        sealed = [Path(path) for path, mode in filesystem.items()
                                  if path.startswith('/') and mode == 'none']
                        # A deny on the directory already hides its children.
                        # Do not ask bwrap to add a mount inside a masked tree.
                        filesystem = {path: mode for path, mode in filesystem.items() if not (
                            path.startswith('/') and any(parent != Path(path) and Path(path).is_relative_to(parent)
                                                         for parent in sealed))}
                        prefix = ['permissions', profile, 'filesystem']
                        def is_filesystem(key):
                            return _codex_key(key)[:3] == prefix
                        argv = []
                        raw = iter(self.cfg.get('codex_raw_args') or ())
                        for flag in raw:
                            pair = [flag, next(raw, '')] if flag in ('-c', '--config') else [flag]
                            assignment = pair[-1] if len(pair) == 2 else flag.partition('=')[2] if flag.startswith(('-c=', '--config=')) else ''
                            if not assignment or not is_filesystem(assignment.partition('=')[0]):
                                argv.extend(pair)
                        import re
                        profile_key = profile if re.fullmatch(r'[A-Za-z0-9_-]+', profile) else json.dumps(profile)
                        argv += ['-c', f'permissions.{profile_key}.filesystem=' + toml_value(filesystem)]
                        projected_args = {'codex_raw_args': argv, 'codex_overrides': {
                            k: v for k, v in (self.cfg.get('codex_overrides') or {}).items() if not is_filesystem(k)}}
                except CredentialError:
                    config.unlink(missing_ok=True)
                    raise
                if policy is None:
                    config.unlink(missing_ok=True)
                elif not config.exists() or config.is_symlink() or private_bytes(config) != policy:
                    atomic_bytes(config, policy)
                out = {'codex_home': str(root),
                       '_credential_policy_revision': self._version(policy).decode() if policy is not None else None,
                       **projected_args}
                return out
        if harness == 'agy':
            if scoped(self.cfg) and (base := self.cfg.get('agy_home')):
                from azimuthd.harnesses.agy.agy_accounts import _seed_isolated_config
                _seed_isolated_config(root, Path(base).resolve())
            return {'agy_home': str(root), 'agy_cli_dir': str(dest.parent),
                    'environment': {**(self.cfg.get('environment') or {}), 'HOME': str(root)}}
        if harness == 'claude':
            return {'environment': {**(self.cfg.get('environment') or {}), 'CLAUDE_CONFIG_DIR': str(dest.parent)}}
        marker = root / '.azimuthd-opencode-profile'
        if not marker.exists():
            atomic_bytes(marker, b'')
        return {'opencode_profile_dir': str(root), 'profile_dir': str(root)}


def _codex_key(key):
    parts = tomllib.loads(key + '=0')
    names = []
    while isinstance(parts, dict):
        name, parts = next(iter(parts.items()))
        names.append(name)
    return names


def check_route(cfg, harness, target, *, purpose='main', selected_attempt=False):
    """Public Harness SPI for doctor and policy checks. Never return secrets."""
    from azimuthd.harnesses.common.providers import selected
    from azimuthd.harnesses.common.provider_runtime import endpoint_for
    try:
        binder = CredentialBinder(cfg, harness)
        attempts = []
        for attempt in (cfg,) if selected_attempt else attempt_configs(cfg, harness, purpose=purpose):
            binder = CredentialBinder(attempt, harness)
            try:
                binding = binder.check(target=target)
                if binding.account and purpose == 'fast_role' and harness == 'dsh' and scoped(binder.cfg):
                    fast_endpoint(binder.cfg, binding.account)
                if binding.method == 'native':
                    binder.codex_policy()
                    if (_needs_writer(binding, harness) and account_policy(binder.cfg.get('account_policy', {}),
                            purpose=purpose)['contention'] == 'exclusive'
                            and _exclusive_conflict(binder.cfg, target, binding.account)):
                        raise CredentialError('the native account is reserved for one route')
                if gateway := selected(binder.cfg, harness):
                    endpoint_for(binder.cfg, harness, binder.env, gateway,
                                 route_key=binding.data if isinstance(binding.data, str) else None)
                attempts.append({'ok': True, 'account': binding.account, 'method': binding.method})
            except (ValueError, OSError) as exc:
                result = {'ok': False, 'account': attempt.get('account'),
                          'detail': str(exc) if isinstance(exc, ValueError) else 'credential source is unreadable'}
                if isinstance(exc, OSError) and not isinstance(exc, (FileNotFoundError, NotADirectoryError, PermissionError)):
                    # A failed observation is not an account revocation. The
                    # real launch must still reopen and validate the material.
                    result['retryable'] = True
                attempts.append(result)
        failures = [row['detail'] for row in attempts if not row['ok']]
        if failures:
            return {'ok': False, 'detail': '; '.join(failures), 'attempts': attempts}
        return {**attempts[0], 'attempts': attempts}
    except (ValueError, OSError) as exc:
        return {'ok': False, 'detail': str(exc) if isinstance(exc, ValueError) else 'credential source is unreadable'}


def attempt_configs(cfg, harness, purpose='main'):
    """Expand the effective binding without loading any credential bytes."""
    policy = account_policy(cfg.get('account_policy', {}), purpose=purpose)
    if 'account' in policy or 'account_pool' in policy:
        bound = account_ids(cfg)
        requested = account_ids(policy)
        if scoped(cfg) and not set(requested).issubset(set(bound) | set(_fast_grant(cfg, harness, purpose))):
            raise CredentialError('purpose binding is outside the scoped route account grant')
        cfg = {**cfg, 'account': policy.get('account'), 'account_pool': policy.get('account_pool')}
    binder = CredentialBinder(cfg, harness)
    ids = binder.candidates()
    if ids and purpose != 'main' and 'account' not in policy and 'account_pool' not in policy:
        rows = binder.accounts.read()
        ids = tuple(ident for ident in ids if not rows.get(ident) or rows[ident]['harness'] == harness)
        if not ids:
            return (dict(cfg, account=None, account_pool=None),)
    return tuple(dict(cfg, account=ident, account_pool=None) for ident in ids) if ids else (cfg,)


def ranked_accounts(cfg, harness, *, runtime_priority=None):
    """Declared account order, with an optional runtime-only health/sticky sort."""
    attempts = attempt_configs(cfg, harness)
    if runtime_priority is not None:
        attempts = sorted(attempts, key=lambda attempt: runtime_priority(attempt.get('account')))
    return tuple(enumerate(attempts))


def ordered_attempts(attempts, policy, *, rank):
    """Account-first exhausts a model; model-first interleaves equal ranks."""
    return sorted(attempts, key=rank) if policy['switch_order'] == 'model_first' else list(attempts)


def _fast_grant(cfg, harness, purpose):
    if purpose != 'fast_role' or harness != 'dsh':
        return ()
    from azimuthd.harnesses.dsh.dsh_provider import route_provider
    grant = (cfg.get('fast_provider_access') or {}).get(route_provider(cfg)) or {}
    return account_ids(grant) if grant.get('base_url') else ()


def fast_endpoint(cfg, ident):
    from azimuthd.harnesses.common.custom_provider import base_url
    from azimuthd.harnesses.dsh.dsh_provider import route_provider
    if ident not in _fast_grant(cfg, 'dsh', 'fast_role'):
        raise CredentialError('scoped fast provider endpoint is not authorized for this account')
    return base_url(cfg['fast_provider_access'][route_provider(cfg)]['base_url'])


def check_purposes(cfg, harness, target):
    """Validate each explicitly configured auxiliary account on its actual Harness."""
    rows = Accounts(cfg).read()
    results = {}
    for purpose, override in (cfg.get('account_policy') or {}).get('purpose_overrides', {}).items():
        ids = account_ids(override)
        kinds = {rows[ident]['harness'] for ident in ids if ident in rows}
        if any(ident not in rows for ident in ids) or len(kinds) > 1 or (
                purpose == 'main' and kinds and kinds != {harness}):
            results[purpose] = {'ok': False, 'detail': 'purpose accounts are missing or assigned to the wrong Harness'}
            continue
        backend = next(iter(kinds), harness)
        if ids and purpose != 'main' and backend not in {'codex', 'agy', 'dsh'}:
            results[purpose] = {'ok': False, 'detail': 'the configured Harness cannot serve this purpose'}
            continue
        if ids and purpose == 'audio' and backend == 'agy' and scoped(cfg):
            results[purpose] = {'ok': False, 'detail': 'standalone AGY speech is not available for scoped routes'}
            continue
        results[purpose] = check_route(cfg, backend, target, purpose=purpose)
    return results


def explain_attempts(cfg, harness, target, *, purpose='main'):
    """Redacted output for trusted route consumers, never an auth payload."""
    return check_route(cfg, harness, target, purpose=purpose).get('attempts', ())


def _needs_writer(binding, harness):
    if binding.method != 'native':
        return False
    data = json.loads(binding.data)
    if harness == 'codex':
        return not (data.get('OPENAI_API_KEY') and not data.get('tokens'))
    if harness == 'opencode':
        return any(isinstance(entry, dict) and entry.get('type') == 'oauth' for entry in data.values())
    return True


def _exclusive_conflict(cfg, target, account):
    from azimuthd.core.policy.routes.routes import RouteTable
    from azimuthd.core.policy.routes.route_view import RouteView
    file = cfg.get('routes_file') or cfg.get('routes_path') or paths.resolve_state_dir(cfg) / 'routes.json'
    if not Path(file).is_file():
        return False
    table = RouteTable(Path(file), root=cfg)
    view = RouteView.compile(table.data, normalized=True)
    for surface, area in view.surfaces.items():
        for channel, facts in (*area.entries.items(), ('*', area.fallback)):
            if not facts.route or facts.route.get('archive_only') or (surface, channel) == (target.platform, target.channel):
                continue
            policy = facts.policy.get('account_policy') or {}
            ids = set(account_ids(facts.policy))
            for purpose in ('main', 'fast_role', 'audio', 'structured'):
                ids.update(account_ids(account_policy(policy, purpose=purpose)))
            if account in ids:
                return True
    return False

def bind_session(session, *, legacy=True):
    binder = CredentialBinder(session.config, session.harness)
    return _bind_session(session, binder, legacy=legacy)


def _bind_session(session, binder, binding=None, *, legacy=True):
    cfg = session.config
    if session.harness not in NATIVE.keys() | KEYS.keys():
        return session
    try:
        if binding is None:
            binding = binder.check(legacy=legacy, target=session.target)
        if not binding.account:
            if '_credential_account' in cfg:
                fresh = dict(cfg)
                fresh.pop('_credential_account')
                return replace(session, config=fresh)
            return session
        projected = binder.project(binding, session.target, session.workspace)
    except (OSError, ValueError) as exc:
        detail = str(exc) if isinstance(exc, ValueError) else 'credential HOME could not be projected'
        raise CortexError('local_credentials_missing', f'{session.harness}: {detail}', category='configuration') from None
    # Runtime only. Do not put credential bytes or resolved env values on a Session.
    return replace(session, config={**cfg, **projected, '_credential_account': binding.account,
                                    '_credential_source_revision': binder._version(binding.data).decode()
                                    if binding.method == 'native' else None})


@asynccontextmanager
async def open_session(session, *, deadline, stop_writer, purpose='main'):
    """Project the exact attempt, then settle its credential with the writer stopped.

    The pending marker deliberately survives an interrupted or failed shutdown.
    A successor must not replay the possibly consumed refresh grant.
    """
    binder = CredentialBinder(session.config, session.harness)
    binding = binder.check(legacy=False, target=session.target)
    if not _needs_writer(binding, session.harness):
        yield _bind_session(session, binder, binding)
        return
    ident = binding.account
    accounts = binder.accounts
    policy = account_policy(binder.cfg.get('account_policy', {}), purpose=purpose)
    if policy['contention'] == 'exclusive' and _exclusive_conflict(binder.cfg, session.target, ident):
        raise CortexError('account_scope_conflict', 'The native account is reserved for one route.',
                          category='configuration')
    give_up = asyncio.get_running_loop().time() + policy['wait_timeout_seconds']
    async with AsyncExitStack() as stack:
        try:
            await stack.enter_async_context(accounts.lease(
                ident, deadline=min(deadline, give_up) if deadline is not None else give_up,
                wait=policy['contention'] != 'skip_busy'))
        except TimeoutError:
            raise CortexError('account_busy', 'The model account is currently in use.', category='harness') from None
        binding = binder.check(legacy=False, target=session.target)
        if ident != binding.account:
            raise CredentialError('account changed while opening the credential lease')
        if not _needs_writer(binding, session.harness):
            await stack.aclose()
            yield _bind_session(session, binder, binding)
            return
        if stop_writer is None:
            raise CredentialError('native credential attempt requires writer supervision')
        row = accounts.read()[ident]
        marker = accounts.pending(ident)
        if marker.exists() or marker.is_symlink():
            raise CredentialError('previous native refresh did not settle; resolve the pending login before retrying')
        accounts.assert_unique_native(ident, session.harness, binding.data)
        # Hold the lease across projection, launch and settlement. Pending is
        # outside tool-visible HOME and is set before native code can run.
        projected = _bind_session(session, binder, binding)
        atomic_bytes(marker, b'native-writer\n')
        async def settle(*, voice_write_failed):
            await stop_writer()
            recovery = accounts.refresh_recovery(ident, binding.generation)
            if recovery.exists() or recovery.is_symlink():
                raise CortexError('voice_credential_settlement_uncertain',
                                  'Voice refresh needs credential recovery before retrying.',
                                  category='harness', uncertain=True)
            if voice_write_failed:
                # Do not mark the original OAuth grant reusable just because
                # even the recovery write failed after a native submission.
                return
            path = binder.home(binding, session.target) / NATIVE[session.harness]
            dest = binder.home(binding, session.target)
            private_dir(dest)
            for part in NATIVE[session.harness].parts[:-1]:
                dest = private_dir(dest / part)
            raw = private_bytes(path)
            binder._validate(raw)
            accounts.commit_refresh(ident, row, binding.data, raw)
            marker.unlink(missing_ok=True)

        voice_write_failed = False
        try:
            yield projected
        except CortexError as exc:
            voice_write_failed = exc.code == 'voice_credential_settlement_uncertain'
            raise
        finally:
            settlement = asyncio.create_task(settle(voice_write_failed=voice_write_failed))
            cancelled = False
            while not settlement.done():
                try:
                    await asyncio.shield(settlement)
                except asyncio.CancelledError:
                    cancelled = True
            settlement.result()
            if cancelled:
                raise asyncio.CancelledError


@asynccontextmanager
async def open_native_history(session):
    """Do not switch the principal that owns the native history being opened."""
    current = session.config.get('_credential_account')
    if current is None:
        yield session
        return
    config = CredentialBinder(session.config, session.harness).selection(current).cfg

    async def already_closed():
        # The registered history adapter joins its subprocess before returning.
        return None

    async with open_session(replace(session, config=config), deadline=None, stop_writer=already_closed) as bound:
        yield bound


def mount_session(session):
    """Validate explicit bindings when attaching a route; legacy is checked on launch."""
    # Check every member without creating re-usable credential copies.
    try:
        candidates = attempt_configs(session.config, session.harness)
    except (OSError, ValueError) as exc:
        raise CortexError('local_credentials_missing', str(exc), category='configuration') from None
    for candidate in candidates:
        ident = candidate.get('account')
        if not ident:
            continue
        try:
            selected = CredentialBinder(candidate, session.harness)
            binding = selected.check(legacy=False, target=session.target)
            if binding.method == 'native':
                selected.codex_policy()
                if (_needs_writer(binding, session.harness)
                        and account_policy(selected.cfg.get('account_policy', {}), purpose='main')['contention'] == 'exclusive'
                        and _exclusive_conflict(selected.cfg, session.target, ident)):
                    raise CredentialError('the native account is reserved for one route')
        except (OSError, ValueError) as exc:
            raise CortexError('local_credentials_missing', f'{session.harness}/{ident}: {exc}',
                              category='configuration') from None
    return session


def active_key(cfg, harness, env):
    if account := cfg.get('_credential_account'):
        accounts = Accounts(cfg)
        row = accounts.read().get(account)
        if not row or row['harness'] != harness:
            raise CredentialError('selected account is no longer available')
        if row['method'] != 'native':
            return accounts.read_source(account, row, env)
        from azimuthd.harnesses.common.providers import selected
        if (gateway := selected(cfg, harness)) and gateway[1].get('auth', 'bearer') != 'none':
            raise CredentialError('selected gateway requires an API-key account, not a native login')
    return None


def validate_native_launch(session):
    """Enforce legacy isolated login validity at the actual adapter boundary."""
    cfg = session.config
    if cfg.get('_credential_account'):
        return
    try:
        if attempt_configs(cfg, session.harness)[0].get('account'):
            raise CredentialError('managed model account was not bound before native launch')
        if scoped(cfg):
            CredentialBinder(cfg, session.harness).check(target=session.target)
    except (ValueError, OSError) as exc:
        detail = str(exc) if isinstance(exc, ValueError) else 'credential source is unreadable'
        raise CortexError('local_credentials_missing', detail, category='configuration') from None
