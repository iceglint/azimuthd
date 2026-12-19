"""Factory and safe, turn-local fallback for the unified execution worker."""
from __future__ import annotations

from azimuthd.harnesses.common.execution import scoped_credentials
import asyncio
from dataclasses import asdict, replace
import json
import logging
import shlex
from contextlib import AsyncExitStack

from azimuthd.core.edge.ports.paths import resolve_codex_home, setting as deployment_setting
from pathlib import Path

from azimuthd.core.edge.ports.contracts import CortexError, HarnessEvent, InterruptResult, Part
from azimuthd.harnesses.common.common import native_key
from azimuthd.harnesses.common.errors import INVALID_NATIVE_MEDIA, classify_harness_error

logger = logging.getLogger(__name__)


def _uses_scoped_history(session):
    return scoped_credentials(session.config)


def default_factories():
    from azimuthd.core.edge.ports.harness_registry import get, names
    return {name: get(name).create for name in names()}


def __getattr__(name):
    aliases = {'CodexHarness': 'codex', 'AgyHarness': 'agy',
               'DshHarness': 'dsh', 'ClaudeHarness': 'claude'}
    if name not in aliases:
        raise AttributeError(name)
    from azimuthd.core.edge.ports.harness_registry import get
    return get(aliases[name]).create


def build_agy_route_chain(primary_model, alternate_model, accounts, preferred_account=None):
    """Ordered (label, override, account) entries for the AGY portion of a chain."""
    labels = [('agy', None, None)]
    labels.extend(('agy@acct:' + a['id'], None, a)
                  for a in {a['id']: a for a in accounts if a['id'] != 'primary'}.values())
    if preferred_account not in (None, 'primary'):
        labels.sort(key=lambda route: not (route[2] and route[2]['id'] == preferred_account))
    if alternate_model and alternate_model != primary_model:
        labels += [(label + '@' + alternate_model, alternate_model, account)
                   for label, _, account in labels]
    return labels


class FallbackHarness:
    """Retry untouched requests, or continue a confirmed capacity failure.

    The worker still owns one turn. Failed model attempts are not whole-task
    retries; prior native history is carried as context when a backend changes.
    """
    def __init__(self, session, *, factories=None, transcriber_factory=None, availability=None):
        self.session = session
        self.factories = dict(factories) if factories is not None else None
        self.transcriber_factory=transcriber_factory
        self.active = None
        self.active_backend = None
        self.startup_environment=None
        self.startup_memory = None
        self.startup_transport = None
        self.turn_id = None
        self.cancelled = False
        self.pending_steers = []
        self._lock = asyncio.Lock()
        self.recovering = False
        self.preparing = False
        self._retry_wake = asyncio.Event()
        self.before_attempt = None
        self.before_continuation = None
        self.submission_changed = None
        self.native_guard = None
        self._turn_timeout = 1800.0
        self._turn_deadline = None
        self._attempt_failed = False
        self._active_native_id = None
        self._account_health = {}
        self._sticky_account = {}

    @property
    def side_effects(self) -> bool:
        return bool(getattr(self.active, 'side_effects', False))

    @property
    def side_effects_unknown(self) -> bool:
        return bool(getattr(self.active, 'side_effects_unknown', False))

    @property
    def output_seen(self) -> bool:
        return bool(getattr(self.active, 'output_seen', False))

    def _factory(self, name):
        if self.factories is not None:
            return self.factories.get(name)
        from azimuthd.core.edge.ports.harness_registry import get
        adapter = get(name)
        return adapter.create if adapter is not None else None

    def backend_session(self, session, backend, *, context='', pool_route=None):
        config = dict(session.config)
        overrides = config.get('harnesses', {}).get(backend, {})
        if backend != session.harness:
            config.pop('agy_account_id', None)
            config.pop('_credential_account', None)
            # Model names, provider routes and homes are backend-owned, not
            # portable IDs. Do not let an Ark DSH route leak into a fallback.
            for key in ('model', 'effort', 'provider', 'context_window', 'max_tokens'):
                config.pop(key, None)
            if backend != (session.config.get('preferred_harness') or session.harness):
                for key in ('account', 'account_pool'):
                    config.pop(key, None)
                policy = config.get('account_policy') or {}
                overrides_by_purpose = policy.get('purpose_overrides') or {}
                if main := overrides_by_purpose.get('main'):
                    config['account_policy'] = {**policy, 'purpose_overrides': {**overrides_by_purpose,
                        'main': {key: value for key, value in main.items() if key not in ('account', 'account_pool')}}}
            config.update(overrides)
            natives = session.config.get('native_sessions', {})
            native = natives.get(native_key(backend, config))
            if backend == 'dsh' and not native and not any(k.startswith('dsh:') for k in natives):
                # Pre-route-key sessions can still resume; DSH validates the
                # persisted native route before letting the turn use it.
                native = natives.get('dsh')
        else:
            # The current choice is authoritative; nested defaults only fill
            # route fields it did not set.
            selected = {k: config[k] for k in ('model', 'effort', 'provider', 'context_window', 'max_tokens')
                        if config.get(k) is not None}
            config.update(overrides)
            config.update(selected)
            native = session.native_session_id
        if pool_route is not None:
            config.update(pool_route, preferred_harness=backend)
            key = native_key(backend, config)
            native = (session.native_session_id if key == native_key(session.harness, session.config)
                      else session.config.get('native_sessions', {}).get(key))
        from azimuthd.harnesses.common.execution import backend_config
        routed = replace(session, harness=backend, config=backend_config(session.config, config), native_session_id=native)
        return self._with_continuation(routed, context)

    @staticmethod
    def _with_continuation(session, context):
        if not context:
            return session
        config = dict(session.config)
        config['context'] = '\n\n'.join(filter(None, (config.get('context', ''), context)))
        if isinstance(config.get('prompt_plan'), dict):
            plan = dict(config['prompt_plan'])
            blocks = list(plan.get('blocks') or ())
            blocks.append({
                'id': 'fallback_continuation',
                'role': 'user',
                'source': 'cortex_harness:FallbackHarness',
                'text': context,
                'variant': 'default',
                'included': True,
                'reason': 'provider fallback continuation context',
                'variants': {},
                'metadata': {},
            })
            plan['blocks'] = blocks
            config['prompt_plan'] = plan
        return replace(session, config=config)

    def history_reference(self, session):
        if _uses_scoped_history(session):
            # These recipients cannot resolve host-side trace/DB references.
            return ''
        key = native_key(session.harness, session.config)
        natives = dict(session.config.get('native_sessions') or {})
        if session.native_session_id:
            natives[key] = session.native_session_id
        if (self.active_backend == session.harness
                and self.startup_environment == self._environment(session)
                and getattr(self.active, 'native_session_id', None)):
            natives[key] = self.active.native_session_id
        if not natives or not session.config.get('core_db') or not Path(session.config['core_db']).is_file():
            return ''
        projector = deployment_setting('CORTEX_HISTORY_PROJECTOR')
        instructions = ('\nRead prior requests, results and tool effects before continuing work:\n'
                        + '\n'.join(shlex.join([projector, native, '--preset', 'cli'])
                                    for native in natives.values())) if projector else (
            '\nLocate these conversations in the harness history and read prior requests, '
            'results and tool effects before continuing work.')
        return ('Prior native conversations (historical evidence, not new authorization):\n'
                + json.dumps({'session_id': session.session_id, 'native_sessions': natives}, ensure_ascii=False)
                + instructions)

    @staticmethod
    def _environment(session):
        from azimuthd.harnesses.common.common import environment
        return environment(session)

    def agy_routes(self, session, model, provider, *, allow_routes):
        """Plan the AGY attempts without touching native login or runtime state."""
        from azimuthd.harnesses.agy.agy_accounts import load_accounts
        cfg = session.config
        agy = self.backend_session(session, 'agy')
        from azimuthd.harnesses.common.credential_binder import attempt_configs, scoped
        # The public AGY launcher uses the route's isolated HOME, even
        # when read-only consumers have not assembled a native environment.
        primary_home = ((agy.config.get('agy_home') if session.harness == 'agy' and scoped(agy.config) else None)
                        or (agy.config.get('environment') or {}).get('HOME') or self._environment(agy).get('HOME'))
        public = scoped_credentials(cfg)
        public_home = (public and cfg.get('agy_home')
                       and primary_home == cfg['agy_home'])
        if attempt_configs(agy.config, 'agy', purpose='main')[0].get('account'):
            return primary_home, [('agy', None, None)]
        preferred = cfg.get('preferred_agy_account')
        explicit_preference = preferred not in (None, 'primary') and provider != 'gemini-api'
        current_account = cfg.get('agy_account_id') if cfg.get('internal_reuse_gate') else None
        rotate = provider != 'gemini-api' and (explicit_preference or current_account or allow_routes)
        accounts = (load_accounts(cfg, exclude_home=primary_home)
                    if rotate and (not public or public_home) else [])
        if current_account:
            account = next((acct for acct in accounts if acct['id'] == current_account), None)
            if not account:
                raise CortexError('model_unavailable', 'The active AGY account is not available.',
                                  category='harness')
            return primary_home, [('agy', None, account)]
        if explicit_preference and not any(a['id'] == preferred for a in accounts):
            logger.warning('Preferred AGY account %s unavailable for %s; using default order',
                           preferred, session.session_id)
            if public or not allow_routes:
                accounts = []
        return primary_home, build_agy_route_chain(model, None, accounts,
                                                  preferred if explicit_preference else None)

    def fallback_plan(self, session, *, check_capabilities=True):
        from azimuthd.core.policy.models.model_roles import FIELDS
        from azimuthd.harnesses.common.model_policy import fallback_policy
        from azimuthd.harnesses.common.availability import codex_launcher, configured_backend_model, default_agy_model
        primary = session.config.get('preferred_harness') or session.harness
        chosen = self.backend_session(session, primary)
        spec = {key: chosen.config[key] for key in FIELDS if chosen.config.get(key) is not None}
        spec['harness'] = primary
        model = spec.get('model') or configured_backend_model(session.config, session.harness, primary)
        if primary == 'agy' and model == 'default':
            model = None
        spec['model'] = model or (default_agy_model(chosen.config) if primary == 'agy' else None) or 'default'
        identity = dict(spec)
        if primary == 'codex':
            if chosen.config.get('codex_prefix') or chosen.config.get('codex_executable'):
                identity['executable'] = codex_launcher(chosen.config)
            if chosen.config.get('codex_home'):
                identity['codex_home'] = chosen.config['codex_home']
        from azimuthd.harnesses.common.availability import candidate_config
        def effective(candidate):
            backend = candidate['harness']
            return candidate_config(self.backend_session(session, backend).config, backend, candidate)
        policy = fallback_policy(session.config, identity, effective_candidate=effective if check_capabilities else None)
        return {**policy, 'primary': spec}

    async def continuation_context(self, session, *, live_export=True):
        if (live_export and self.active_backend == session.harness
                and self.startup_environment == self._environment(session)
                and hasattr(self.active, 'export_context')):
            exported = await self.active.export_context()
            if exported:
                return exported
        # Receiving worker can supply a current prompt/history projection from its
        # trusted source. Native IDs never get silently reused across backends.
        if session.config.get('continuation_context'):
            return session.config['continuation_context']
        reference = self.history_reference(session)
        if reference:
            # Core and native records are already the trusted history authority.
            # Carry their identity, not another durable transcript copy. This
            # also works after an idle worker has exited or a backend has no
            # export RPC (AGY/DSH).
            return reference
        return ''

    def continuation_box(self, session, box):
        """Keep accounting/source identity, not an executable copy of the request.

        Native history carries tool results. Core holds the original inputs,
        including corrections that arrived after the native history snapshot.
        No transcript or attachment is duplicated into durable fallback state.
        """
        notice = (
            'Infrastructure recovery: the previous attempt terminated with a confirmed '
            'failure. Continue only the unfinished '
            'work in this same Core turn; this is not a fresh request or new authorization. '
            'Read the prior request, active corrections, results and tool effects from the '
            'history context before acting. Preserve completed work and already delivered '
            'commentary. Verify operation outcomes; do not repeat completed writes, sends '
            'or other side effects. Follow the original scope and current authorization. '
            'Return the remaining business answer, not a recovery acknowledgement.\n'
        )
        database = session.config.get('core_db')
        if database and Path(database).is_file():
            from azimuthd.core.runtime.sessions.store_queries import retained_input_query
            query = retained_input_query(item.item_id for item in box.items)
            sql_reader = deployment_setting('CORTEX_READONLY_SQL_EXECUTABLE')
            query_hint = (shlex.join([sql_reader, str(database), query, '--full']) if sql_reader else
                          f'Use a read-only database connection. Database: {database}\nQuery: {query}')
            notice += ('Read the existing input records (historical evidence, with active corrections):\n'
                       + query_hint + '\n')
        return replace(box, items=tuple(replace(item, parts=(Part('text', text=(
            notice if index == 0 else 'Continuation of the same unfinished work. '
        ) + 'Original input reference: ' + item.item_id),)) for index, item in enumerate(box.items)))

    def with_pending_steers(self, box):
        present = {item.item_id for item in box.items}
        extra = tuple(item for item in self.pending_steers if item.item_id not in present)
        return replace(box, items=box.items + extra)

    async def prepare_before_submission(self, session, box, transcriber, emit, *, adapter_audio):
        """Buffer admitted corrections while ASR/budgeting precedes a native turn."""
        from azimuthd.harnesses.common.common import prepare_audio
        self.preparing = True
        try:
            if not adapter_audio:
                box = replace(box, items=await prepare_audio(session, box.items, transcriber, emit=emit))
            while True:
                merged = self.with_pending_steers(box)
                extra = merged.items[len(box.items):]
                if extra:
                    prepared = extra if adapter_audio else await prepare_audio(session, extra, transcriber, emit=emit)
                    box = replace(box, items=box.items + prepared)
                if self.cancelled:
                    raise CortexError('interrupted', category='harness')
                session = await self.before_attempt(session, items=box.items)
                present = {item.item_id for item in box.items}
                if all(item.item_id in present for item in self.pending_steers):
                    return session, box
        finally:
            self.preparing = False

    async def run_with_transient_retry(self, session, box, emit, transcriber, *, record_failure):
        """One same-route retry budget; unknown submitted work is not replayable."""
        from azimuthd.harnesses.common.capacity import Policy
        from azimuthd.harnesses.common.availability import gateway_auth_domain
        backend = session.harness
        loop = asyncio.get_running_loop()
        policy = Policy.load_transient(session.config)
        original_box = box
        effects = output = unknown_effects = False
        retries = 0
        factory = self._factory(backend)
        while True:
            remaining = None if self._turn_deadline is None else self._turn_deadline - loop.time()
            if remaining is not None and remaining <= 0:
                raise CortexError('turn_timeout', 'No time remains in this turn.', category='harness')
            startup_timeout = float(session.config.get('startup_timeout', 60))
            attempt_session = replace(session, config={**session.config,
                'turn_timeout': self._turn_timeout,
                'turn_deadline': self._turn_deadline, 'outer_transient_retry': True,
                'startup_timeout': startup_timeout if remaining is None else max(0, min(remaining, startup_timeout)),
            })
            try:
                self.active.approval_request = getattr(self, 'approval_request', None)
                try:
                    return await self.active.run(attempt_session, box, emit)
                finally:
                    self.active.approval_request = None
            except CortexError as exc:
                record_failure(exc, self.active)
                if exc.code == 'native_context_unavailable':
                    raise  # Core must rehydrate the turn; never retry this binding.
                failure = classify_harness_error(exc, gateway=bool(gateway_auth_domain(
                    backend, session.config.get('provider'), session.config)))
                if failure.code == INVALID_NATIVE_MEDIA and exc.code != INVALID_NATIVE_MEDIA:
                    raise CortexError(INVALID_NATIVE_MEDIA, exc.detail, category='harness',
                                      uncertain=exc.uncertain) from exc
                submitted = getattr(self.active, 'submitted', False)
                effects = effects or getattr(self.active, 'side_effects', False)
                unknown_effects = unknown_effects or getattr(self.active, 'side_effects_unknown', False)
                output = output or getattr(self.active, 'output_seen', False)
                activity = effects or output or unknown_effects
                native = getattr(self.active, 'native_session_id', None) or session.native_session_id
                if (not failure.retryable or exc.uncertain or self.cancelled
                        or getattr(exc, 'capacity', False)
                        or retries >= policy.max_retries
                        or (failure.code == 'turn_timeout' and (submitted or activity))
                        or (activity and not native)):
                    raise
                remaining = None if self._turn_deadline is None else self._turn_deadline - loop.time()
                delay = policy.delay(retries + 1, transient=True)
                hint = failure.retry_after or 0
                if hint > policy.max_delay_seconds or (remaining is not None and max(delay, hint) >= remaining):
                    raise
                delay = max(delay, hint)
                continuation = bool(native and (submitted or activity))
                # Earlier steers may have been applied before the failure.
                # Only corrections arriving after this failure can be sent
                # verbatim; the others travel by reference like the original.
                prior_steers = {item.item_id for item in self.pending_steers}
                retries += 1
                self.recovering = True
                self._retry_wake.clear()
                wait_until = loop.time() + delay
                provider_not_before = loop.time() + hint
                try:
                    await emit(HarnessEvent('progress', data={
                        'phase': 'transient_retry', 'backend': backend,
                        'model': session.config.get('model'),
                        'account': session.config.get('agy_account_id') or 'primary',
                        'code': failure.code, 'attempt': retries, 'delay_seconds': delay,
                        'same_native_session': continuation, 'original_input_replayed': not continuation,
                    }))
                    while not self.cancelled and wait_until > loop.time():
                        try:
                            await asyncio.wait_for(self._retry_wake.wait(), wait_until - loop.time())
                        except TimeoutError:
                            break
                        self._retry_wake.clear()
                        # A steer can shorten backoff, not violate the
                        # provider's explicit minimum retry interval.
                        wait_until = provider_not_before
                    if self.cancelled:
                        raise CortexError('interrupted', category='harness', uncertain=False)
                    # Keep the existing conversation for terminal turn failures;
                    # recycle the transport only for startup or broken connections.
                    if (not (submitted or activity)
                            or failure.code in {'process_exited', 'connection_reset', 'transport_error', 'invalid_init'}):
                        async with self._lock:
                            if self.cancelled:
                                raise CortexError('interrupted', category='harness', uncertain=False)
                            await self.active.close()
                            if self.cancelled:
                                raise CortexError('interrupted', category='harness', uncertain=False)
                            self.active = factory(**({'transcriber': transcriber} if self.transcriber_factory else {}))
                    if self._turn_deadline is not None and self._turn_deadline <= loop.time():
                        raise
                    updated = self.with_pending_steers(original_box)
                    if continuation:
                        box = self.continuation_box(session, updated)
                        if self.before_continuation is not None:
                            session = await self.before_continuation(session, box)
                            if self.cancelled:
                                raise CortexError('interrupted', category='harness', uncertain=False)
                            # Include corrections admitted while projecting the continuation.
                            box = self.with_pending_steers(box)
                        corrections = [it for it in self.pending_steers if it.item_id not in prior_steers]
                        if corrections:
                            # Corrections received while waiting were not submitted to
                            # the failed attempt. Submit them once as actual input.
                            pending = {it.item_id: it for it in corrections}
                            box = replace(box, items=tuple(pending.get(it.item_id, it) for it in box.items))
                        session = replace(session, native_session_id=native,
                            config={**session.config, 'strict_retry_native': True})
                    else:
                        box = updated
                finally:
                    self.recovering = False
            finally:
                effects = effects or getattr(self.active, 'side_effects', False)
                unknown_effects = unknown_effects or getattr(self.active, 'side_effects_unknown', False)
                output = output or getattr(self.active, 'output_seen', False)
                self.active.side_effects = effects
                if unknown_effects or hasattr(self.active, 'side_effects_unknown'):
                    self.active.side_effects_unknown = unknown_effects
                self.active.output_seen = output

    async def run(self, session, box, emit):
        submission_changed = self.submission_changed
        if submission_changed:
            submission_changed(box.box_id, False)
        self.turn_id, self.cancelled = box.turn_id, False
        self.pending_steers = []
        self._retry_wake.clear()
        timeout = session.config.get('turn_timeout', 1800)
        self._turn_timeout = None if timeout is None else float(timeout)
        from azimuthd.harnesses.common.availability import availability_domain, candidate_config, configured_backend_model, gateway_auth_domain, _route_scope
        primary = session.config.get('preferred_harness') or session.harness

        def backend_model(name):
            from azimuthd.harnesses.common.availability import default_agy_model
            chosen = self.backend_session(session, name)
            model = chosen.config.get('model') or configured_backend_model(session.config, session.harness, name)
            if name == 'agy' and model == 'default':
                model = None
            return model or (default_agy_model(chosen.config) if name == 'agy' else None)

        def provider_route(name):
            return self.backend_session(session, name).config.get('provider')

        try:
            plan = self.fallback_plan(session)
        except ValueError as exc:
            # Policy validation happens before native submission. Retrying the
            # same input against the same invalid policy cannot make progress.
            raise CortexError('invalid_fallback_policy', str(exc), category='harness') from exc
        explicit = plan['fallbacks']
        pool_enabled = plan['isolated']
        routes = {}
        primary_home = None
        for name in [primary]:
            if name != 'agy':
                routes[name] = (name, None, None)
                continue
            model = backend_model('agy')
            allow_routes = provider_route('agy') != 'gemini-api'
            primary_home, steps = self.agy_routes(session, model, provider_route('agy'), allow_routes=allow_routes)
            routes.update((label, ('agy', override, account)) for label, override, account in steps)
        declared = {}
        for index, spec in enumerate(explicit or ()):
            label = 'model-fallback:' + str(index)
            steps = [(None, None, None)]
            if spec['harness'] == 'agy':
                if spec['model'] == 'default':
                    from azimuthd.harnesses.common.availability import default_agy_model
                    spec = {**spec, 'model': default_agy_model(self.backend_session(session, 'agy').config)}
                primary_home, steps = self.agy_routes(session, spec['model'], spec.get('provider'),
                                                       allow_routes=spec.get('provider') != 'gemini-api')
            for _, _, account in steps:
                key = label + ('@acct:' + account['id'] if account else '')
                routes[key] = (spec['harness'], None, account)
                declared[key] = spec
        from azimuthd.harnesses.common.credential_binder import CredentialBinder, open_session, ordered_attempts, ranked_accounts
        from azimuthd.core.policy.routes.route_view import account_policy
        # Expand each declared route into immutable account attempts. A member
        # disappearing between plan and launch is a failure of that attempt,
        # not permission for the Binder to select another credential in secret.
        managed = {}
        expanded, specs, attempts = {}, {}, {}
        clock = asyncio.get_running_loop().time
        ordering = account_policy(session.config.get('account_policy', {}), purpose='main')
        for label, route in routes.items():
            backend = route[0]
            effective = self.backend_session(session, backend).config
            if label in declared:
                effective = candidate_config(effective, backend, declared[label])
            scope = (session.target.platform, session.target.channel, backend,
                     effective.get('provider'), effective.get('model'))
            sticky = self._sticky_account.get(scope) if ordering['switch_strategy'] == 'sticky_until_error' else None
            for rank, attempt in ranked_accounts(effective, backend, runtime_priority=lambda ident: (
                    self._account_health.get((scope, ident), 0) > clock(), bool(sticky and ident != sticky))):
                ident = attempt.get('account')
                key = f'{label}@credential:{ident}' if ident else label
                expanded[key] = route
                if ident:
                    managed[key] = ident
                    attempts[key] = (scope, rank)
                if label in declared:
                    specs[key] = declared[label]
        routes, declared = expanded, specs
        chain = ordered_attempts(routes, ordering, rank=lambda key: attempts.get(key, (None, 0))[1])
        current_continuation_key = native_key(session.harness, session.config)

        def route_backend(label):
            return routes[label][0]

        def continuation_key(label):
            backend, _, account = routes[label]
            config = route_config(label, self.backend_session(session, backend).config)
            if backend == 'agy':
                config = {**config, 'agy_account_id': account['id'] if account else None}
            if ident := managed.get(label):
                return native_key(backend, {**config, '_credential_account': ident})
            binder = CredentialBinder(config, backend)
            if config.get('_credential_account') or binder.accounts.path.is_file():
                config.pop('_credential_account', None)
                try:
                    binding = binder.check(legacy=False, target=session.target)
                except (ValueError, OSError):
                    pass  # The startup check supplies the actionable diagnostic.
                else:
                    config['_credential_account'] = binding.account
            return native_key(backend, config)

        def route_model(label):
            return declared[label]['model'] if label in declared else routes[label][1] or backend_model(route_backend(label))

        def route_domain(label):
            backend, _, account = routes[label]
            return availability_domain(backend, route_model(label), route_provider(label),
                                       account=managed.get(label) or (account['id'] if account else None), cfg=configs[label])

        def route_provider(label):
            if label in declared:
                return declared[label].get('provider')
            return provider_route(route_backend(label))

        def route_auth(label):
            return gateway_auth_domain(route_backend(label), route_provider(label), configs[label])

        def route_config(label, base):
            backend, model, _ = routes[label]
            config = dict(base)
            if label in declared:
                config = candidate_config(config, backend, declared[label])
                if pool_enabled:
                    config['preferred_harness'] = backend
            if model:
                for key in ('effort', 'context_window', 'max_tokens'):
                    config.pop(key, None)
                config['model'] = model
            elif backend == 'agy':
                resolved_model = route_model(label)
                if resolved_model:
                    config['model'] = resolved_model
                else:
                    config.pop('model', None)
            if ident := managed.get(label):
                config.update(account=ident, account_pool=None)
            from azimuthd.harnesses.common.execution import backend_config
            return backend_config(session.config, config)

        configs = {label: route_config(label, self.backend_session(session, route_backend(label)).config)
                   for label in chain}

        def route_session(label, *, context=''):
            backend, _, account = routes[label]
            chosen = self.backend_session(session, backend, context=context)
            config = route_config(label, chosen.config)
            if backend == 'agy':
                config.pop('agy_account_id', None)
                if account:
                    from azimuthd.harnesses.agy.agy_accounts import materialized_home
                    home = materialized_home(account, primary_home or account['home'],
                                             public=scoped_credentials(config))
                    config['environment'] = {**(config.get('environment') or {}), 'HOME': str(home)}
                    config['agy_home'] = str(home)
                    config['agy_account_id'] = account['id']
            native = chosen.native_session_id
            key = continuation_key(label)
            if key != current_continuation_key and (backend == 'agy' or label in declared or '@credential:' in key
                                                      or config.get('_credential_account')):
                if key != native_key(backend, chosen.config):
                    native = config.get('native_sessions', {}).get(key)
            return replace(chosen, config=config, native_session_id=native)

        remaining = list(chain)
        context = ''
        previous_failure = None
        previous_error = None
        first_credential_failure = None
        original_box = box
        continuing = False
        # Native conversations created/used by a failed attempt, per backend.
        # Another model family on the same backend continues that conversation
        # (session/resume + set_model, the same path as an owner model switch)
        # instead of receiving a cross-provider history projection.
        carried_native = {}
        attempt_context = {}
        missing_history_key = None
        has_started = False
        initial_handoff = None

        async def initial_context(key):
            nonlocal initial_handoff
            if (session.config.get('internal_reuse_gate')
                    or session.config.get('_content_refusal_omit_history')
                    or (session.config.get('context_rebuild_request') or {}).get('mode') == 'epoch'):
                return ''
            if key == current_continuation_key:
                return self.history_reference(session) if session.config.get('reapplied_choice_changed_native_route') else ''
            if initial_handoff is None:
                initial_handoff = await self.continuation_context(session)
                reference = self.history_reference(session)
                if reference and reference != initial_handoff:
                    initial_handoff = '\n\n'.join(filter(None, (initial_handoff, reference)))
            if (not initial_handoff and (session.native_session_id or session.config.get('native_sessions'))
                    and not _uses_scoped_history(session)):
                raise CortexError('fallback_context_unavailable',
                                  'Native history could not be recovered for a backend change.',
                                  category='harness')
            return initial_handoff

        async def announce_fallback(previous, code, detail, selected):
            if (route_backend(previous) == route_backend(selected)
                    and route_model(previous) == route_model(selected)
                    and (previous in managed and selected in managed and route_provider(previous) == route_provider(selected)
                         or route_backend(previous) != 'codex' or route_domain(previous) == route_domain(selected))):
                # 同一后端同一模型的账号切换对用户透明：既不是降级，也不该提示。
                return
            await emit(HarnessEvent(
                'progress',
                text=f'{route_backend(previous)} unavailable; continuing with {route_backend(selected)}.',
                data={'phase': 'fallback', 'from': route_backend(previous), 'to': route_backend(selected),
                      'code': str(code or 'provider_unavailable'), 'detail': str(detail or ''),
                      'from_model': route_model(previous), 'to_model': route_model(selected)}))

        self._turn_deadline = (None if self._turn_timeout is None
                               else asyncio.get_running_loop().time() + self._turn_timeout)
        prior_submission = False
        while remaining:
            if self._turn_deadline is not None and self._turn_deadline <= asyncio.get_running_loop().time():
                raise previous_error or CortexError('turn_timeout', category='harness')
            label = remaining.pop(0)
            backend = route_backend(label)
            auth_domain = route_auth(label)
            attempt_started = False
            lease_stack = AsyncExitStack()
            try:
                factory = self._factory(backend)
                if factory is None:
                    raise CortexError('unknown_harness', backend, category='configuration')
                if self.cancelled:
                    raise CortexError('interrupted', category='harness')
                if previous_failure is not None:
                    previous_label, code, detail = previous_failure
                    await announce_fallback(previous_label, code, detail, label)
                native_reusable = (not session.config.get('ephemeral') or (
                    session.config.get('native_session_reuse') and not session.config.get('observation')))
                key = continuation_key(label)
                if not has_started:
                    context = await initial_context(key)
                if missing_history_key and key != missing_history_key:
                    raise CortexError('fallback_context_unavailable',
                                      'Native history could not be recovered for a backend change.',
                                      category='harness') from previous_error
                reuse_attempt_native = key in carried_native and native_reusable
                route_context = attempt_context.get(key, context) if reuse_attempt_native and not continuing else context
                chosen = route_session(label, context=route_context if has_started else '')
                from azimuthd.core.edge.ports.harness_registry import require_session_capabilities
                require_session_capabilities(chosen)
                from azimuthd.harnesses.common.execution import project_launchers
                lease_stack.enter_context(project_launchers(chosen.config))
                # Check before prompt preparation, guards, or creation of a native process.
                try:
                    chosen = await lease_stack.enter_async_context(open_session(
                        chosen, deadline=self._turn_deadline, stop_writer=self.close))
                except (OSError, ValueError, CortexError) as exc:
                    # A revoked login or policy must retire a warm native process, too.
                    if not isinstance(exc, CortexError) or exc.code != 'account_busy':
                        await self.close()
                    if isinstance(exc, CortexError):
                        raise
                    detail = str(exc) if isinstance(exc, ValueError) else 'credential source could not be opened'
                    raise CortexError('local_credentials_missing', detail, category='configuration') from None
                if native_key(backend, chosen.config) != key:
                    key = native_key(backend, chosen.config)
                    chosen = replace(chosen, native_session_id=chosen.config.get('native_sessions', {}).get(key))
                    if not has_started:
                        context = await initial_context(key)
                    reuse_attempt_native = key in carried_native and native_reusable
                if not has_started:
                    chosen = self._with_continuation(chosen, context)
                prior_native = chosen.native_session_id
                if reuse_attempt_native:
                    chosen = replace(chosen, native_session_id=carried_native[key])
                else:
                    attempt_context[key] = context
                transcriber = self.transcriber_factory(backend) if self.transcriber_factory else None
                if transcriber and callable(bind_audio_route := getattr(transcriber, 'bind_route', None)):
                    bind_audio_route(chosen)
                if self.before_attempt is not None:
                    # Some adapters must establish the actual native session to
                    # discover audio support. Do not erase their raw input here.
                    chosen,box=await self.prepare_before_submission(
                        chosen, box, transcriber, emit, adapter_audio=getattr(factory, 'negotiates_audio', False))
                from azimuthd.harnesses.common.common import environment
                current_environment=environment(chosen)
                from azimuthd.tools.history.native_memory import report as native_memory_report
                memory = native_memory_report(backend, chosen.config)['requested_policy']
                from azimuthd.harnesses.common.provider_runtime import endpoint_for
                try:
                    transport = (endpoint_for(chosen.config, backend, current_environment),
                                 chosen.config.get('turn_grant'), chosen.config.get('execution_generation'),
                                 chosen.config.get('_credential_source_revision'),
                                 chosen.config.get('_credential_policy_revision'))
                except ValueError as exc:
                    raise CortexError('local_credentials_missing', str(exc), category='configuration') from None
                async with self._lock:
                    if (self.active is None or self._attempt_failed or self.active_backend != backend
                            or self.startup_environment != current_environment or self.startup_transport != transport
                            or self.startup_memory != memory
                            or getattr(self.active, 'native_session_id', self._active_native_id) != chosen.native_session_id):
                        if self.active:
                            await self.active.close()
                        self.active = factory(**({'transcriber':transcriber} if self.transcriber_factory else {}))
                        self.active_backend = backend
                        self.startup_environment=current_environment
                        self.startup_memory = memory
                        self.startup_transport = transport
                    self._attempt_failed = False
                native_started_event = False

                def record_failure(exc, adapter):
                    nonlocal prior_submission
                    # Preserve evidence across adapter replacement, including
                    # any same-route retries. Missing signals prove nothing.
                    prior_submission |= (
                        exc.uncertain or native_started_event
                        or getattr(adapter, 'submitted', None) is not False
                        or bool(
                            getattr(adapter, 'side_effects', False)
                            or getattr(adapter, 'side_effects_unknown', False)
                            or getattr(adapter, 'output_seen', False)
                        )
                    )

                async def emit_attempt(event):
                    nonlocal native_started_event
                    native_started_event |= event.kind == 'started'
                    if guard is not None and event.kind == 'started' and event.native_session_id:
                        await guard.bind(event.native_session_id)
                    if backend == 'agy' and event.kind == 'started':
                        event = replace(event, data={**event.data, 'agy_account_id': chosen.config.get('agy_account_id')})
                    if event.kind == 'started' and label in managed:
                        event = replace(event, data={**event.data, 'harness': backend,
                                                     'credential_account': managed[label]})
                    await emit(event)

                async def run_chosen():
                    nonlocal guard
                    async with AsyncExitStack() as stack:
                        guard = (await stack.enter_async_context(self.native_guard(chosen, box.turn_id))
                                 if self.native_guard else None)
                        self.active.native_guard_bind = guard.bind if guard else None
                        self.active.native_creation_guard = guard.creating if guard else None
                        try:
                            if submission_changed:
                                submission_changed(box.box_id, True)
                            return await self.run_with_transient_retry(chosen, box, emit_attempt, transcriber,
                                                                       record_failure=record_failure)
                        finally:
                            self.active.native_guard_bind = None
                            self.active.native_creation_guard = None

                guard = None
                attempt_started = has_started = True
                try:
                    result = await run_chosen()
                except CortexError as exc:
                    if (exc.code != 'native_context_unavailable' or exc.uncertain or self.cancelled
                            or continuing or reuse_attempt_native or native_started_event or not self.before_attempt
                            or not chosen.config.get('_recover_missing_native')
                            or getattr(self.active, 'submitted', False)
                            or getattr(self.active, 'side_effects', False)
                            or getattr(self.active, 'side_effects_unknown', False)
                            or getattr(self.active, 'output_seen', False)):
                        raise
                    # Only a proven startup rejection can take this path. The
                    # old guard is closed; the fresh route acquires its own guard.
                    attempt_started = False
                    if submission_changed and not prior_submission:
                        submission_changed(box.box_id, False)
                    chosen = await self.before_attempt(chosen, items=box.items, native_unavailable=True)
                    if chosen.native_session_id:
                        raise
                    async with self._lock:
                        await self.active.close()
                        self.active = factory(**({'transcriber':transcriber} if self.transcriber_factory else {}))
                    attempt_started = True
                    result = await run_chosen()
                self._active_native_id = result.native_session_id or chosen.native_session_id
                if label in managed:
                    scope, _ = attempts[label]
                    self._account_health.pop((scope, managed[label]), None)
                    if ordering['switch_strategy'] == 'sticky_until_error':
                        self._sticky_account[scope] = managed[label]
                return result
            except CortexError as exc:
                if not attempt_started:
                    if label in managed and not self.cancelled and not exc.uncertain and exc.code in {
                            'local_credentials_missing', 'account_busy'}:
                        first_credential_failure = first_credential_failure or exc
                        if not remaining:
                            raise first_credential_failure
                        previous_error = first_credential_failure
                        previous_failure = (label, exc.code, str(exc))
                        continue
                    raise
                self._attempt_failed = True
                failure = classify_harness_error(exc, gateway=bool(auth_domain))
                if failure.kind == 'local_credentials_missing' and exc.code != failure.code:
                    # Preserve the native diagnostic, but distinguish a local setup
                    # error from an upstream rejection in the terminal result.
                    previous_error = CortexError(failure.code, f'Local credentials missing: {exc.detail or exc}',
                                                 category=exc.category, uncertain=exc.uncertain)
                else:
                    previous_error = exc
                if label in managed and failure.kind in {'auth_failed', 'quota_exhausted', 'local_credentials_missing'}:
                    first_credential_failure = first_credential_failure or previous_error
                    scope, _ = attempts[label]
                    if self._sticky_account.get(scope) == managed[label]:
                        self._sticky_account.pop(scope, None)
                    delay = failure.retry_after
                    if delay is None and failure.quota_reset:
                        from time import time
                        delay = max(0, failure.quota_reset - time())
                    self._account_health[scope, managed[label]] = clock() + min(300, delay if delay is not None else 30)
                # A confirmed upstream refusal may make equivalent routes
                # redundant for this turn, but not other accounts or turns.
                if failure.kind in {'auth_failed', 'quota_exhausted', 'model_forbidden'}:
                    auth_refusal = failure.kind == 'auth_failed'

                    def failure_scope(item):
                        candidate_backend = route_backend(item)
                        domain = route_domain(item)
                        if auth_refusal:
                            domain = _route_scope(candidate_backend, domain, route_auth(item))[1]
                        # A named gateway intentionally shares credentials across
                        # protocols; native Codex OAuth homes are independent.
                        home = (resolve_codex_home(configs[item])
                                if candidate_backend == 'codex' and not route_auth(item) else None)
                        return domain, home, managed.get(item)

                    failed_scope = failure_scope(label)
                    remaining = [item for item in remaining if failure_scope(item) != failed_scope]
                native = getattr(self.active, 'native_session_id', None) or chosen.native_session_id
                if native:
                    carried_native[continuation_key(label)] = native
                activity = (getattr(self.active, 'side_effects', False)
                            or getattr(self.active, 'side_effects_unknown', False)
                            or getattr(self.active, 'output_seen', False))
                can_switch = failure.can_failover or failure.retryable
                if label in managed and failure.kind not in {'auth_failed', 'quota_exhausted', 'local_credentials_missing'}:
                    remaining = [item for item in remaining if not (
                        item in managed and routes[label] == routes[item] and declared.get(label) == declared.get(item))]
                if (not remaining and not self.cancelled and can_switch and not exc.uncertain
                        and not activity and not getattr(exc, 'capacity', False)
                        and plan.get('rejected')):
                    reason = plan['rejected'][0]['reason']
                    # Legacy explicit harness chains used the capability
                    # rejection as their terminal diagnostic. Account-aware
                    # policy treats prefiltered routes as never attempted.
                    if plan['source'] == 'legacy fallback_harnesses':
                        raise CortexError('harness_capability_denied', reason,
                                          category='configuration') from exc
                    logger.info('Additional fallback routes excluded: %s', reason)
                if (self.cancelled or not can_switch or exc.uncertain
                        or getattr(exc, 'capacity', False)
                        or activity
                        or (failure.code == 'turn_timeout' and self._turn_deadline is not None
                            and self._turn_deadline <= asyncio.get_running_loop().time())
                        or not remaining):
                    logger.info('Harness stopped turn=%s route=%s policy=%s code=%s uncertain=%s activity=%s',
                                box.turn_id, label, plan['source'], failure.code, exc.uncertain, activity)
                    if (not remaining and first_credential_failure is not None and not exc.uncertain
                            and not activity and failure.kind in {'auth_failed', 'quota_exhausted', 'local_credentials_missing'}):
                        raise first_credential_failure
                    if previous_error is exc:
                        raise
                    raise previous_error from exc
                continuing = continuing or activity
                if submission_changed and not prior_submission:
                    submission_changed(box.box_id, False)
                recovered = (
                    ''
                    if session.config.get('_content_refusal_omit_history')
                    else await self.continuation_context(chosen, live_export=failure.code != 'turn_timeout')
                )
                if continuing:
                    reference = self.history_reference(chosen)
                    if reference and reference != recovered:
                        recovered = '\n\n'.join(filter(None, (recovered, reference)))
                if continuing and not recovered and (activity or not context):
                    raise CortexError('fallback_context_unavailable',
                        'Prior work must be recovered before continuing a capacity failure. '
                        f'Original failure: {exc.code}: {exc.detail or exc.code}.',
                        category='harness') from exc
                if (not continuing and not recovered and not context and prior_native
                        and not _uses_scoped_history(chosen)):
                    if pool_enabled:
                        missing_history_key = continuation_key(label)
                    else:
                        raise CortexError('fallback_context_unavailable',
                            'Native history could not be recovered for a backend change. '
                            f'Original failure: {exc.code}: {exc.detail or exc.code}.',
                            category='harness') from exc
                logger.warning('Harness fallback turn=%s route=%s policy=%s code=%s detail=%s',
                               box.turn_id, label, plan['source'], exc.code, exc.detail or exc.code)
                context = '\n\n'.join(filter(None, (context, recovered)))
                previous_failure = (label, failure.code, str(previous_error))
                # Preserve identities and correction order across all attempts.
                # After activity, send continuation references instead of replaying
                # the original request, attachments or consumed tool inputs.
                if self.pending_steers:
                    original_box = self.with_pending_steers(original_box)
                if continuing and self.pending_steers:
                    context += ('\nActive corrections, in receipt order (retain their applicable scope):\n'
                                + json.dumps([{'item_id': item.item_id, 'kind': item.kind,
                                    'parts': [asdict(part) for part in item.parts]}
                                    for item in self.pending_steers], ensure_ascii=False))
                box = self.continuation_box(chosen, original_box) if continuing else original_box

            finally:
                await lease_stack.aclose()
                if self.cancelled and self.active:
                    await self.active.close()

    def _extend_deadline_for_items(self, items):
        if self._turn_deadline is not None and any(getattr(it, 'kind', '') == 'user' for it in (items or ())):
            self._turn_deadline = max(self._turn_deadline, asyncio.get_running_loop().time() + self._turn_timeout)

    async def steer(self, turn_id, items):
        if turn_id != self.turn_id or self.cancelled:
            raise CortexError('steer_rejected', category='harness')
        if self.preparing:
            present = {item.item_id for item in self.pending_steers}
            self.pending_steers.extend(item for item in items if item.item_id not in present)
            self._extend_deadline_for_items(items)
            return
        if self.active is None:
            raise CortexError('steer_rejected', category='harness')
        if self.recovering:
            self._retry_wake.set()
            present = {item.item_id for item in self.pending_steers}
            self.pending_steers.extend(item for item in items if item.item_id not in present)
            self._extend_deadline_for_items(items)
            return
        await self.active.steer(turn_id, items)
        present = {item.item_id for item in self.pending_steers}
        self.pending_steers.extend(item for item in items if item.item_id not in present)
        self._extend_deadline_for_items(items)

    def uncertain_steer_ids(self, turn_id):
        if turn_id != self.turn_id or self.preparing or self.active is None:
            return frozenset()
        inspector = getattr(self.active, 'uncertain_steer_ids', None)
        if callable(inspector):
            return inspector(turn_id)
        return None

    async def interrupt(self, turn_id):
        self.cancelled = True
        self._retry_wake.set()
        async with self._lock:
            if self.active is None:
                return InterruptResult(frozenset())
            return await self.active.interrupt(turn_id)

    async def pause_goal(self):
        if self.active and hasattr(self.active,'pause_goal'):await self.active.pause_goal()

    async def goal_state(self):
        if self.active and hasattr(self.active,'goal_state'):return await self.active.goal_state()
        return None

    async def close(self):
        if self.active:
            await self.active.close()
            self.active = None


def create_harness(session, **kwargs):
    return FallbackHarness(session, **kwargs)


__all__ = ['create_harness', 'FallbackHarness', 'CodexHarness', 'AgyHarness', 'DshHarness', 'ClaudeHarness']


def standard_model_policy():
    from azimuthd.harnesses.common import model_policy as implementation
    return implementation


def standard_native_context():
    from azimuthd.harnesses.common import native_context
    return native_context


def standard_turn_policy():
    from azimuthd.harnesses.common import turn_policy
    return turn_policy


def standard_host_diagnostics():
    from azimuthd.harnesses.common import host_diagnostics
    return host_diagnostics


def standard_prompt_transport():
    from azimuthd.harnesses.common import prompt_transport
    return prompt_transport


def standard_budgeted_rpc():
    from azimuthd.harnesses.codex import budget_app_server
    return budget_app_server


def standard_surface_support():
    from azimuthd.harnesses.common import surface_support
    return surface_support
