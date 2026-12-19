"""OpenCode v2 serve transport with durable per-input consumption receipts."""
from __future__ import annotations

from azimuthd.harnesses.common.execution import scoped_credentials
import asyncio
from contextlib import suppress
import json
import logging
import os
import re
import signal
from time import monotonic as _poll_clock
from urllib.parse import urlencode
from uuid import NAMESPACE_URL, uuid5

import httpx

from azimuthd.core.edge.ports.contracts import CortexError, HarnessEvent, InterruptResult
from azimuthd.core.edge.ports.harness_registry import HarnessRegistration
from azimuthd.harnesses.common.common import Consumption, NO_REPLY_MARKERS, prepare_audio, prompt_for, render_user_context, static_system_prompt, render_turn_instructions
from azimuthd.harnesses.opencode.opencode_profile import executable, managed_environment, options, profile_dir, profile_initialized
from azimuthd.harnesses.claude.claude import _release_text, _secret_filter

ALIASES = frozenset({'oc', 'opencode'})
_LISTENING = re.compile(r'http://127\.0\.0\.1:(\d+)')
_TOOL_OPERATIONS = {'shell': 'execute', 'bash': 'execute', 'execute': 'execute',
    'read': 'read', 'write': 'edit', 'edit': 'edit', 'patch': 'edit',
    'glob': 'search', 'grep': 'search', 'websearch': 'search', 'webfetch': 'fetch'}


def normalize_harness(value):
    value = str(value or '').strip().lower()
    return 'opencode' if value in ALIASES else value or None


def permissions(cfg):
    if scoped_credentials(cfg):
        raise CortexError('policy_stop', 'OpenCode is private-scope only.', category='harness')
    mode = (cfg.get('sandbox') or 'danger-full-access')
    if mode not in ('danger-full-access', 'workspace-write', 'read-only'):
        raise CortexError('validation_error', 'Unsupported OpenCode sandbox mode.', category='harness')
    rules = []
    if mode == 'danger-full-access':
        rules.append({'action': '*', 'resource': '*', 'effect': 'allow'})
    configured = cfg.get('opencode_permissions', [])
    if not isinstance(configured, list) or any(not isinstance(rule, dict) for rule in configured):
        raise CortexError('validation_error', 'OpenCode permissions must be a list.', category='harness')
    rules.extend(configured)
    if mode == 'read-only':
        rules.extend({'action': action, 'resource': '*', 'effect': 'deny'}
                     for action in ('edit', 'write', 'shell'))
    return rules


def wire_model(session):
    route = {**options(session.config), **{key: session.config[key] for key in ('provider', 'model', 'effort')
                                         if session.config.get(key) is not None}}
    from azimuthd.harnesses.opencode.opencode_profile import model_target
    provider, model = model_target(session.config)
    if not provider or not model or model == 'default':
        raise CortexError('model_unavailable', 'Select an explicit OpenCode provider and model with !m oc/<model>.', category='harness')
    return {'providerID': str(provider), 'id': model, **({'variant': route['effort']} if route.get('effort') else {})}


def _msg_id(value):
    return 'msg_' + uuid5(NAMESPACE_URL, str(value)).hex


def _text(message):
    return ''.join(str(part.get('text') or '') for part in message.get('content', ()) if part.get('type') == 'text')


log = logging.getLogger(__name__)
_POLL_RETRY_DELAYS = (.25, .5)
# The observed host I/O stall lasted 96 s. Budget a continuous read outage,
# not the whole turn; actual native progress renews the window.
_POLL_OUTAGE_SECONDS = 120
_POLL_MAX_BACKOFF = 2
_RECONCILE_INTERVAL = 2
_LIVE_MESSAGE_LIMIT = 4
# Let a slow local response finish without multiplying large reads. The
# connect/write limits and the turn/outage budgets are separate.
_MESSAGE_READ_TIMEOUT = 30
_TERMINAL_EVENTS = {
    'session.execution.succeeded', 'session.execution.failed',
    'session.execution.interrupted',
}
_RECONCILE_EVENTS = _TERMINAL_EVENTS | {'permission.asked'}


class _LocalRequestTimeout(CortexError):
    """Connect/read timeout before the loopback API returned an envelope."""


def _storage_failure(error):
    # v2.5.1 flattens SQLite query errors (including BUSY) to this envelope.
    # Other unknown errors do not establish that the failure came from storage.
    return (isinstance(error, dict) and error.get('type') == 'unknown'
            and error.get('message') in {'Failed to execute statement', 'database is locked'})


def _failure(error, *, uncertain=False):
    from azimuthd.harnesses.common.errors import GOOGLE_AI_ULTRA_MONTHLY_QUOTA_DETAIL, classify_harness_error, is_google_ai_ultra_monthly_quota
    kind = str(error.get('type') or error.get('code') or '') if isinstance(error, dict) else ''
    if kind == 'provider.no-route':
        return CortexError('model_unavailable', 'OpenCode provider/model has no configured route.', category='harness', uncertain=uncertain)
    if _storage_failure(error):
        return CortexError('native_execution_failed', 'OpenCode could not persist native execution.',
                           category='harness', retryable=True, uncertain=uncertain)
    diagnostic = json.dumps(error)
    classified = classify_harness_error(diagnostic, code=kind if kind == 'provider.quota' else None)
    code = 'provider_invalid_output' if 'malformed_tool_call' in str(error) or kind == 'provider.invalid-output' else classified.code
    # Native diagnostics can contain provider settings. Expose only the classification.
    detail = 'OpenCode execution failed.'
    if code == 'quota_exhausted':
        detail = (GOOGLE_AI_ULTRA_MONTHLY_QUOTA_DETAIL if is_google_ai_ultra_monthly_quota(diagnostic)
                  else 'OpenCode provider quota exhausted.')
    return CortexError(code, detail, category='harness', retryable=classified.retryable, uncertain=uncertain)


class OpenCodeHarness(Consumption):
    def __init__(self, *, transcriber=None):
        super().__init__()
        self.transcriber = transcriber
        self.proc = self.client = self.events_task = self.output_task = None
        self.accepting = False
        self.terminal = False
        self.events = asyncio.Queue()
        self.event_ready = asyncio.Event()
        self._submit_lock = asyncio.Lock()
        self._wire_inputs = {}
        self._submitted_ids = set()
        self._seen_events = set()
        self._interrupted = False
        self.secrets = ()
        self.provider_relay = None
        self._text_pending = ''
        self._prior_messages = set()
        self._streamed = {}
        self._tools = {}
        self._assistant_text = ''
        self._assistant_sent = 0
        self._sse_gap = False
        self._reconcile_due = False
        self._gap_checkpoint = set()
        self._poll_progress_at = 0.0
        self._interrupt_stopped = asyncio.Event()

    async def _request(self, method, path, payload=None):
        client = self.client
        if client is None or client.is_closed:
            raise CortexError('transport_error', 'OpenCode transport is closed.', category='harness', retryable=True)
        try:
            timeout = client.timeout
            if path in {'provider', 'model', 'config', 'integration'}:
                cfg = self._turn_session.config
                timeout = float(cfg.get('opencode_catalog_timeout',
                                       options(cfg).get('catalog_timeout', 20)))
            elif method == 'GET' and '/message?' in path:
                timeout = httpx.Timeout(timeout)
                timeout.read = _MESSAGE_READ_TIMEOUT
            response = await client.request(method, path, json=payload, timeout=timeout)
            response.raise_for_status()
            if response.status_code == 204:
                return {}
            value = response.json()
            if not isinstance(value, dict) and not (path == 'config' and isinstance(value, list)):
                raise ValueError('invalid API envelope')
            return value
        except httpx.HTTPStatusError as exc:
            raise CortexError('transport_error' if exc.response.status_code >= 500 else 'validation_error',
                              'OpenCode API rejected the request.', category='harness',
                              retryable=exc.response.status_code >= 500) from None
        except (httpx.ConnectTimeout, httpx.ReadTimeout) as exc:
            raise _LocalRequestTimeout('transport_error', type(exc).__name__, category='harness',
                                       retryable=True) from None
        except (httpx.HTTPError, ValueError, RuntimeError) as exc:
            raise CortexError('transport_error', type(exc).__name__, category='harness', retryable=True) from None

    async def _poll(self, path, *, active_turn=False):
        """Retry a read only; never restart the child or replay a write."""
        started = _poll_clock()
        attempts = 0
        backoff = _POLL_RETRY_DELAYS[0]
        endpoint = path.partition('?')[0].rsplit('/', 1)[-1]
        while True:
            if self.proc is None or self.proc.returncode is not None:
                raise CortexError('process_exited', category='harness', retryable=True)
            if attempts and self._interrupt_stopped.is_set():
                raise CortexError('interrupted', category='harness')
            attempts += 1
            try:
                if active_turn:
                    return await self._read_while_streaming(path)
                return await self._request('GET', path)
            except _LocalRequestTimeout as exc:
                if self.proc is None or self.proc.returncode is not None:
                    raise CortexError('process_exited', category='harness', retryable=True) from None
                if active_turn:
                    while not self.events.empty():
                        await self._event(self.events.get_nowait())
                    quiet = _poll_clock() - max(started, self._poll_progress_at)
                    if attempts > 1 and quiet >= _POLL_OUTAGE_SECONDS:
                        raise CortexError('transport_error',
                            f'{exc.detail}: OpenCode GET {endpoint} failed after {attempts} attempts '
                            f'({quiet:.1f}s without native progress).',
                            category='harness', retryable=True) from None
                    delay = min(backoff, max(.05, _POLL_OUTAGE_SECONDS - quiet))
                    backoff = min(_POLL_MAX_BACKOFF, backoff * 2)
                elif attempts <= len(_POLL_RETRY_DELAYS):
                    delay = _POLL_RETRY_DELAYS[attempts - 1]
                else:
                    raise
                if attempts == 1:
                    log.warning('OpenCode loopback GET %s timed out (%s); retrying without resubmission',
                                endpoint, exc.detail)
                await asyncio.sleep(delay)

    async def _read_while_streaming(self, path):
        # Keep receipts, tools and text flowing even while a local GET is slow.
        # Use the same event consumer as the main loop, not a competing pump.
        read = asyncio.create_task(self._request('GET', path))
        stopped = asyncio.create_task(self._interrupt_stopped.wait())
        event = None
        try:
            while not read.done():
                event = asyncio.create_task(self.events.get())
                await asyncio.wait((read, event, stopped), return_when=asyncio.FIRST_COMPLETED)
                if stopped.done():
                    raise CortexError('interrupted', category='harness')
                if event.done():
                    await self._event(event.result())
                    event = None
            return read.result()
        finally:
            tasks = (event, read, stopped) if event is not None else (read, stopped)
            for task in tasks:
                if not task.done():
                    task.cancel()
            await asyncio.gather(*tasks, return_exceptions=True)

    def _note_poll_progress(self, value):
        data = value.get('data') or {}
        if (self.native_session_id and data.get('sessionID') == self.native_session_id
                and (not value.get('id') or value['id'] not in self._seen_events)
                and data.get('assistantMessageID') not in self._prior_messages
                and value.get('type') in _TERMINAL_EVENTS | {'session.text.delta', 'session.tool.called',
                    'session.tool.progress', 'session.tool.success', 'session.tool.failed'}):
            self._poll_progress_at = _poll_clock()

    async def _events(self):
        while self.client:
            client = self.client
            try:
                async with client.stream('GET', 'event', timeout=None) as response:
                    response.raise_for_status()
                    self.event_ready.set()
                    async for line in response.aiter_lines():
                        if line.startswith('data:'):
                            value = json.loads(line[5:])
                            self._note_poll_progress(value)
                            await self.events.put(value)
            except (httpx.HTTPError, ValueError, RuntimeError):
                pass
            # Keep this marker ordered with the deltas received before/after it.
            await self.events.put({'type': 'azimuthd.core.sse.gap'})
            await asyncio.sleep(.2)

    async def _drain_output(self):
        while await self.proc.stdout.read(8192):
            pass

    async def _start(self, session, *, include_mcp=True):
        permissions(session.config)
        if self.proc and self.proc.returncode is None:
            return
        await self.close()
        from azimuthd.harnesses.common.provider_runtime import ProviderRelay, endpoint_for, source_environment, strip_gateway_sources
        from azimuthd.harnesses.common.providers import selected
        from azimuthd.harnesses.common.credential_binder import active_key
        cfg = session.config
        ambient = source_environment(cfg)
        choice = selected(cfg, 'opencode')
        try:
            provider_config = None
            if choice:
                endpoint = endpoint_for(cfg, 'opencode', ambient, choice)
                self.provider_relay = ProviderRelay(endpoint)
                base = await self.provider_relay.start()
                name, entry = choice
                model_ids = list(entry.get('models', ()))
                if cfg.get('model') not in (None, 'default'):
                    from azimuthd.harnesses.common.custom_provider import upstream_model_id
                    model_ids.append(upstream_model_id(cfg['model'], name))
                provider_config = (name, {
                    'name': name, 'npm': '@ai-sdk/openai-compatible',
                    'settings': {'baseURL': base, 'apiKey': self.provider_relay.token},
                    'models': {model: {'name': model} for model in model_ids}})
            env = managed_environment(session, include_mcp=include_mcp, provider_config=provider_config)
            if choice:
                strip_gateway_sources(env, choice)
                endpoint.network_environment(env)
            elif key := active_key(cfg, 'opencode', ambient):
                names = {'openai': 'OPENAI_API_KEY', 'anthropic': 'ANTHROPIC_API_KEY',
                         'deepseek': 'DEEPSEEK_API_KEY', 'opencode': 'OPENCODE_API_KEY'}
                env[names.get(cfg.get('provider'), 'OPENCODE_API_KEY')] = key
        except BaseException:
            await self.close()
            raise
        config = options(session.config).get('config') or session.config.get('opencode_config') or {}
        transport_secrets = {value for key, value in env.items() if value and any(
            word in key.upper() for word in ('API_KEY', 'AUTH_TOKEN', 'SERVER_PASSWORD', 'ACCESS_TOKEN', 'REFRESH_TOKEN'))}
        for provider in (config.get('providers') or {}).values():
            settings = provider.get('settings') or {}
            transport_secrets.update(str(settings[key]) for key in ('apiKey', 'token', 'password') if settings.get(key))
        if self.provider_relay:
            transport_secrets.add(self.provider_relay.token)
        self.secrets = tuple(sorted(transport_secrets, key=len, reverse=True))
        try:
            self.proc = await asyncio.create_subprocess_exec(executable(session.config), 'serve', '--hostname', '127.0.0.1', '--port', '0',
                cwd=session.workspace, env=env, start_new_session=True, stdin=asyncio.subprocess.DEVNULL,
                stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.DEVNULL)
            async with asyncio.timeout(float(session.config.get('opencode_startup_timeout', 30))):
                while True:
                    line = await self.proc.stdout.readline()
                    if not line:
                        raise CortexError('process_exited', 'OpenCode exited during startup.', category='harness', retryable=True)
                    match = _LISTENING.search(line.decode(errors='replace'))
                    if match:
                        break
                self.client = httpx.AsyncClient(base_url=f'http://127.0.0.1:{match[1]}/api/', trust_env=False,
                    auth=('opencode', env['OPENCODE_SERVER_PASSWORD']), timeout=10)
                health = await self._poll('session?limit=1')
                if not isinstance(health.get('data'), list):
                    raise CortexError('invalid_init', category='harness', retryable=True)
            self.output_task = asyncio.create_task(self._drain_output())
            self.event_ready.clear()
            self.events_task = asyncio.create_task(self._events())
            await asyncio.wait_for(self.event_ready.wait(), 10)
        except BaseException as exc:
            await self.close()
            if isinstance(exc, FileNotFoundError):
                raise CortexError('NO_ADAPTER', 'OpenCode executable not found.', category='harness', retryable=True) from None
            raise

    async def _catalog_rows(self, *, target=None):
        cfg = self._turn_session.config
        configured = set((options(cfg).get('config') or cfg.get('opencode_config') or {}).get('providers') or {})
        providers, rows = [], []
        self._catalog_allowed = set()
        timeout = cfg.get('opencode_catalog_timeout', options(cfg).get('catalog_timeout', 20))
        try:
            async with asyncio.timeout(float(timeout)):
                while True:
                    if target is None:
                        documents = await self._request('GET', 'config')
                        for document in documents:
                            configured.update((document.get('info') or {}).get('providers') or {})
                    providers = (await self._request('GET', 'provider')).get('data') or []
                    rows = (await self._request('GET', 'model')).get('data') or []
                    if target is not None:
                        if any(row.get('providerID') == target['providerID']
                               and (row.get('modelID') or row.get('id')) == target['id']
                               and row.get('enabled') for row in rows):
                            return providers, rows
                    else:
                        integrations = (await self._request('GET', 'integration')).get('data') or []
                        connected = {row['id'] for row in integrations if row.get('connections')}
                        disabled = {row['id'] for row in providers if row.get('activation') == 'disabled'}
                        mapped = {row.get('integrationID', row['id']) for row in providers}
                        expected = configured | (connected - mapped) | {row['id'] for row in providers
                            if row.get('integrationID', row['id']) in connected}
                        expected -= disabled
                        self._catalog_allowed = expected
                        ready = {row.get('providerID') for row in rows if row.get('enabled')}
                        if expected and expected <= ready and expected <= {row['id'] for row in providers}:
                            return providers, rows
                        # An empty integration registry is also a startup snapshot.
                        if not expected and providers and integrations:
                            return providers, rows
                    await asyncio.sleep(.1)
        except TimeoutError:
            healthy = any(row.get('enabled') and row.get('providerID') in self._catalog_allowed
                          for row in rows)
            if target is not None or healthy:
                return providers, rows
            raise

    async def _validate_model(self, model):
        _, rows = await self._catalog_rows(target=model)
        entry = next((row for row in rows if row.get('providerID') == model['providerID']
                      and (row.get('modelID') or row.get('id')) == model['id'] and row.get('enabled')), None)
        if entry is None:
            raise CortexError('model_unavailable', category='harness')
        if model.get('variant') and model['variant'] not in {v['id'] for v in entry.get('variants', ())}:
            raise CortexError('validation_error', 'OpenCode model does not support this effort.', category='harness')

    async def _wait_mcp(self, session):
        from azimuthd.harnesses.claude.claude import mcp_servers
        expected = set(mcp_servers(session))
        if not expected:
            return
        try:
            async with asyncio.timeout(float(session.config.get('opencode_mcp_timeout', 20))):
                while True:
                    servers = (await self._poll('mcp')).get('data') or []
                    statuses = {row['name']: row.get('status', {}).get('status') for row in servers}
                    if any(statuses.get(name) in ('failed', 'disabled', 'needs_auth') for name in expected):
                        raise CortexError('mcp_preload_failed', 'OpenCode task MCP could not connect.', category='harness', retryable=True)
                    if all(statuses.get(name) == 'connected' for name in expected):
                        return
                    await asyncio.sleep(.1)
        except TimeoutError:
            raise CortexError('mcp_preload_failed', 'OpenCode task MCP connection timed out.', category='harness', retryable=True) from None

    async def _reconcile(self, *, active_turn=False):
        native = self.native_session_id
        inbox = None
        if not active_turn or self._submitted_ids - self.consumed:
            inbox = (await self._poll(f'session/{native}/inbox', active_turn=active_turn)).get('data') or []
        limit = _LIVE_MESSAGE_LIMIT if active_turn else 100
        page = await self._poll(f'session/{native}/message?limit={limit}', active_turn=active_turn)
        rows = list(page.get('data') or [])
        idle = bool(rows and rows[0].get('type') == 'idle' and rows[0]['id'] not in self._prior_messages)
        if idle and inbox is None:
            inbox = (await self._poll(f'session/{native}/inbox', active_turn=active_turn)).get('data') or []
        queued = {row['id'] for row in inbox or ()}
        found = {row['id'] for row in rows if row.get('type') == 'user'}
        needed = {key for key, item in self._wire_inputs.items() if item not in self.consumed} - queued
        seen = {row['id'] for row in rows}
        checkpoint = {row['id'] for row in rows}
        # On a storage failure, include the beginning of this turn before
        # deciding that continuation cannot duplicate arbitrary tool effects.
        storage_failed = idle and _storage_failure(rows[0].get('error'))
        first_input = next(iter(self._wire_inputs), None)
        # Only expand for an unconfirmed receipt, terminal boundary, or gap.
        # An earlier gap snapshot is sufficient for streaming repair, never
        # for proving terminal custody.
        while (page.get('cursor') or {}).get('next') and (
            needed - found or (storage_failed and first_input is not None and first_input not in found) or (
                not found.intersection(self._wire_inputs)
                and ((not active_turn or idle) or (
                    self._sse_gap and not seen.intersection(self._gap_checkpoint | self._prior_messages)
                ))
            )
        ):
            query = urlencode({'limit':100, 'cursor':page['cursor']['next']})
            page = await self._poll(f'session/{native}/message?{query}', active_turn=active_turn)
            rows.extend(page.get('data') or [])
            found.update(row['id'] for row in rows if row.get('type') == 'user')
            seen.update(row['id'] for row in page.get('data') or [])
        if self._sse_gap:
            self._gap_checkpoint = checkpoint
        await self.confirm(self._wire_inputs[key] for key in found if key in self._wire_inputs)
        # Native inbox entries survive interruption and execute on the next turn.
        self._uncertain_steer_ids = frozenset(self._submitted_ids - self.consumed)
        return rows, inbox or []

    async def _release_delta(self, message_id, delta):
        self.output_seen |= bool(delta)
        self._streamed[message_id] = self._streamed.get(message_id, '') + delta
        safe, self._text_pending = _release_text(self._text_pending + delta, self.secrets)
        if safe:
            await self._assistant_progress(safe)

    async def _assistant_progress(self, text):
        self._assistant_text += text
        if any(marker.startswith(self._assistant_text.strip()) for marker in NO_REPLY_MARKERS):
            return
        await self.response_progress(self._assistant_text[self._assistant_sent:], self._assistant_text, phase='assistant')
        self._assistant_sent = len(self._assistant_text)

    async def _sync_text(self, rows):
        for row in reversed(rows):
            if row.get('type') != 'assistant' or row['id'] in self._prior_messages:
                continue
            raw = ''
            for part in row.get('content', ()):
                if part.get('type') == 'text':
                    raw += str(part.get('text') or '')
                    streamed = self._streamed.get(row['id'], self._streamed.get('', ''))
                    if raw.startswith(streamed):
                        await self._release_delta(row['id'], raw[len(streamed):])
                elif part.get('type') == 'tool':
                    state = part.get('state') or {}
                    if state.get('status') != 'streaming':
                        await self._tool_event({**state, 'id': part['id'], 'name': part.get('name'),
                            'executed': part.get('executed')},
                            {'completed': 'success', 'error': 'failed'}.get(state.get('status'), 'called'))

    async def _tool_event(self, data, kind):
        call_id = str(data.get('id') or '')
        previous = self._tools.get(call_id, {})
        current = {**previous, **{key: value for key, value in _secret_filter(data, self.secrets).items() if value is not None}}
        current['metadata'] = {**previous.get('metadata', {}), **(current.get('metadata') or {})}
        self._tools[call_id] = current
        self.side_effects |= bool(data.get('executed')) and current.get('name') not in (
            'read', 'glob', 'grep', 'websearch', 'webfetch')
        if kind == 'input.started':
            return
        # Late SSE and persistent snapshots describe the same call. A terminal
        # snapshot may fill a missing name/input, but cannot roll it back.
        phase = {'success': 'completed', 'failed': 'failed', 'error': 'failed'}.get(kind, 'running')
        if previous.get('_phase') in {'completed', 'failed'}:
            phase = previous['_phase']
        current['_phase'] = phase
        name = current.get('name') or 'tool'
        arguments = current.get('input') or {}
        operation = _TOOL_OPERATIONS.get(name, 'other')
        resource = next((arguments[key] for key in ('path', 'filePath', 'pattern', 'query', 'url')
                         if arguments.get(key)), '')
        output = current.get('error') or current.get('content')
        if isinstance(output, list):
            output = '\n'.join(str(part.get('text') or '') for part in output if part.get('type') == 'text') or output
        if operation == 'execute':
            arguments = {**arguments, 'cwd': arguments.get('workdir') or arguments.get('cwd') or self._turn_session.workspace}
        update = _secret_filter({
            'toolCallId': call_id, 'name': name, 'kind': operation, 'status': phase,
            'title': name + (' ' + str(resource) if resource else ''),
            'rawInput': arguments, 'rawOutput': output, 'metadata': current['metadata']}, self.secrets)
        if update == previous.get('_activity'):
            return
        current['_activity'] = update
        await self.progress('', phase='tool', update=update)
        self._assistant_text = ''
        self._assistant_sent = 0

    def _guidance(self, session):
        from azimuthd.core.cognition.projection.prompt_receipts import scope_for
        from azimuthd.core.cognition.projection.prompts import _text_version

        session = self.with_prompt_receipt(session, task_mcp=bool(session.config.get('native_http_context')), has_input_images=False)
        static = static_system_prompt(session)
        version = _text_version(static)
        seen = session.config.get('prompt_static_seen', {}) if session.native_session_id == self.native_session_id else {}
        prior = seen.get('opencode:instructions')
        if prior == version:
            static = ''
        elif prior and not static:
            static = 'The previously supplied Cortex base and developer instructions have been withdrawn.'
        receipt = self.prompt_static_receipt or {'scope': scope_for(session, self.native_session_id), 'blocks': {}}
        receipt['blocks']['opencode:instructions'] = version
        self.prompt_static_receipt = receipt
        return '\n\n'.join(filter(None, (static,
            render_user_context(session, task_mcp=bool(session.config.get('native_http_context'))),
            render_turn_instructions(session), session.config.get('public_controller_context_text'))))

    async def _submit(self, items, guidance=''):
        items = await prepare_audio(self._turn_session, items, self.transcriber, emit=self.emit)
        async with self._submit_lock:
            if not self.accepting or self._interrupted:
                raise CortexError('steer_rejected', category='harness')
            self.add_inputs(items)
            for index, item in enumerate(items):
                message_id = _msg_id(self._turn_session.session_id + ':' + item.item_id)
                self._wire_inputs[message_id] = item.item_id
                self._submitted_ids.add(item.item_id)
                self._uncertain_steer_ids = None
                self.submitted = True
                await self._request('POST', f'session/{self.native_session_id}/prompt', {
                    'id': message_id, 'text': prompt_for((item,), guidance if index == 0 else ''),
                    'resume': index == len(items) - 1, 'delivery': 'steer', 'model': self.model})

    async def _reject_permissions(self):
        pending = (await self._poll(f'session/{self.native_session_id}/permission', active_turn=True)).get('data') or []
        for request in pending:
            approve = getattr(self, 'approval_request', None)
            cfg = self._turn_session.config
            allowed = False
            if (approve and (cfg.get('sandbox') or 'danger-full-access') == 'workspace-write'
                    and request.get('action') and request.get('resources')):
                allowed = await approve(request['id'], 'opencode.' + request['action'],
                                        {k: request[k] for k in ('resources', 'metadata') if k in request})
            if not allowed:
                await self.progress('OpenCode permission request declined in headless execution.', phase='permission')
            await self._request('POST', f'session/{self.native_session_id}/permission/{request["id"]}/reply',
                                {'decision': 'once'} if allowed else
                                {'decision': 'reject', 'message': 'Headless execution cannot approve this action.'})

    async def _event(self, value):
        if value.get('type') == 'azimuthd.core.sse.gap':
            if not self._sse_gap:
                self._reconcile_due = True
            self._sse_gap = True
            return
        data = value.get('data') or {}
        if data.get('sessionID') != self.native_session_id or value.get('id') in self._seen_events:
            return
        if data.get('assistantMessageID') in self._prior_messages:
            return
        if value.get('id'):
            self._seen_events.add(value['id'])
        kind = value.get('type', '')
        if kind in _RECONCILE_EVENTS:
            self._reconcile_due = True
        if kind == 'session.inbox.delivered' and data.get('inboxID') in self._wire_inputs:
            await self.confirm((self._wire_inputs[data['inboxID']],))
        elif kind == 'session.text.delta':
            # Post-gap SSE has no offsets, so queued deltas cannot be aligned
            # safely. Stream persistent prefixes for the rest of this turn.
            if not self._sse_gap:
                await self._release_delta(data.get('assistantMessageID') or '', str(data.get('delta') or ''))
        elif kind.startswith('session.tool.'):
            tool_kind = kind.removeprefix('session.tool.')
            if tool_kind in {'input.started', 'called', 'progress', 'success', 'failed', 'error'}:
                await self._tool_event(data, tool_kind)
        if 'retry' in kind:
            await self._retry(max(1, int(data.get('attempt') or 2) - 1))

    async def _retry(self, attempt):
        if attempt > self.retries:
            self.retries = attempt
            await self.progress('OpenCode is retrying the provider request.', phase='retry', attempt=attempt)
        if self.retries > int(self._turn_session.config.get('opencode_max_retries', 3)):
            raise CortexError('provider_retry_exhausted', category='harness')

    async def _wait_reconcile(self):
        loop = asyncio.get_running_loop()
        deadline = loop.time() + _RECONCILE_INTERVAL
        while loop.time() < deadline and not (self._reconcile_due or self._interrupted):
            try:
                async with asyncio.timeout_at(deadline):
                    event = await self.events.get()
            except TimeoutError:
                break
            await self._event(event)

    async def _resume_storage_failure(self, native, box, rows):
        first_input = next(iter(self._wire_inputs), None)
        for row in rows:
            if row.get('type') == 'user' and row['id'] == first_input:
                break
            if row.get('type') == 'assistant' and (
                    row.get('finish') == 'tool-calls'
                    or any(part.get('type') == 'tool' for part in row.get('content', ()))):
                return False
        else:
            return False
        async with self._submit_lock:
            if self._interrupted or self.pending - self.consumed or self._tools or self.side_effects:
                return False
            stored_model = ((await self._poll(f'session/{native}')).get('data') or {}).get('model') or {}
            if any(stored_model.get(key) != value for key, value in self.model.items()):
                return False
            # No second prompt or change of route. The original user input
            # remains in the native transcript with its original receipt.
            await self.progress('OpenCode storage write failed; continuing once in the same session.',
                                phase='retry', attempt=1)
            if self._interrupted:
                return False
            await self._request('POST', f'session/{native}/synthetic', {
                'id': _msg_id(f'{self._turn_session.session_id}:{box.turn_id}:storage-recovery'),
                'text': 'The previous attempt stopped because of a native storage error. Continue the existing request.',
                'description': 'OpenCode storage recovery', 'resume': True, 'delivery': 'steer'})
            return True

    async def _run(self, session, box, emit):
        self.init_turn_deadline(session)
        self.terminal = self._interrupted = False
        self.retries = 0
        self._submitted_ids.clear()
        self._wire_inputs.clear()
        self._seen_events.clear()
        self._text_pending = ''
        self._streamed.clear()
        self._tools.clear()
        self._assistant_text = ''
        self._assistant_sent = 0
        self._sse_gap = False
        self._reconcile_due = False
        self._gap_checkpoint.clear()
        self._poll_progress_at = 0.0
        self._interrupt_stopped.clear()
        try:
            async with self.turn_timeout_scope():
                await self._start(session)
                self.model = wire_model(session)
                await self._validate_model(self.model)
                await self._wait_mcp(session)
                native = session.native_session_id or self.native_session_id
                if native:
                    rules = permissions(session.config)
                    existing = (await self._poll(f'session/{native}')).get('data') or {}
                    if existing.get('permissions') != rules:
                        await self._request('PATCH', f'session/{native}', {'permissions': rules})
                        existing = (await self._poll(f'session/{native}')).get('data') or {}
                        if existing.get('permissions') != rules:
                            raise CortexError('resume_mismatch', 'OpenCode session permissions could not be updated.', category='harness')
                else:
                    native = (await self._request('POST', 'session', {'title': 'Cortex session', 'model': self.model,
                        'permissions': permissions(session.config)})).get('data', {}).get('id')
                if not native:
                    raise CortexError('invalid_init', category='harness', retryable=True)
                self.native_session_id = native
                baseline = (await self._poll(f'session/{native}/message?limit=100')).get('data') or []
                self._prior_messages = {row['id'] for row in baseline}
                while not self.events.empty():
                    self.events.get_nowait()
                self.accepting = True
                await emit(HarnessEvent('started', native_session_id=native, data={'harness': 'opencode', **self.model}))
                from azimuthd.core.cognition.projection.context_rebuild.control import add_hint
                items = add_hint(session, box.items, session.config.get('_context_tail_metrics'))
                await self._submit(items, self._guidance(session))
                retried_idle = None
                while True:
                    if self._interrupt_stopped.is_set():
                        raise CortexError('interrupted', category='harness')
                    while not self.events.empty():
                        await self._event(self.events.get_nowait())
                    self._reconcile_due = False
                    try:
                        rows, inbox = await self._reconcile(active_turn=not self._interrupted)
                    except CortexError as exc:
                        if not self._interrupted or exc.code == 'process_exited':
                            raise
                        await asyncio.sleep(.05)
                        continue
                    if self._sse_gap:
                        await self._sync_text(rows)
                    current = []
                    found_input = False
                    for row in rows:
                        if row.get('type') == 'user' and row.get('id') in self._wire_inputs:
                            found_input = True
                            break
                        current.append(row)
                    for row in current:
                        if row.get('type') == 'assistant' and row.get('retry'):
                            await self._retry(max(1, int(row['retry']['attempt']) - 1))
                    idle = current[0] if current and current[0].get('type') == 'idle' else None
                    complete = not inbox and self.pending <= self.consumed
                    if found_input and idle and idle['id'] != retried_idle and (complete or self._interrupted):
                        if self._interrupted or idle.get('outcome') == 'interrupted':
                            self.terminal = True
                            self.accepting = False
                            raise CortexError('interrupted', category='harness')
                        recovery_rows = current
                        if retried_idle:
                            # A failed attempt's assistant cannot satisfy the
                            # recovery attempt, even if no new assistant exists.
                            for index, row in enumerate(current):
                                if row['id'] == retried_idle:
                                    recovery_rows = current[:index]
                                    break
                        assistant = next((row for row in recovery_rows if row.get('type') == 'assistant'), {})
                        if idle.get('outcome') != 'succeeded':
                            error = idle.get('error') or {}
                            storage_failed = _storage_failure(error)
                            durable_reply = (storage_failed and assistant.get('finish') == 'stop'
                                             and (assistant.get('time') or {}).get('completed')
                                             and not assistant.get('error') and _text(assistant).strip()
                                             and not any(part.get('type') == 'tool'
                                                         for part in assistant.get('content', ())))
                            if not durable_reply:
                                if (storage_failed and retried_idle is None
                                        and await self._resume_storage_failure(native, box, rows)):
                                    retried_idle = idle['id']
                                    continue
                                self.terminal = True
                                self.accepting = False
                                if self._interrupted:
                                    raise CortexError('interrupted', category='harness')
                                raise _failure(error)
                            await self.progress('OpenCode recovered the completed reply after a storage write failure.',
                                                phase='storage_reply_recovered')
                        self.terminal = True
                        self.accepting = False
                        actual = assistant.get('model') or {}
                        if any(actual.get(key) != value for key, value in self.model.items()):
                            raise CortexError('resume_mismatch', 'OpenCode response model differs from the selected route.', category='harness')
                        reply = _secret_filter(_text(assistant), self.secrets)
                        if assistant.get('error') or assistant.get('finish') == 'error' or assistant.get('rawFinish') == 'malformed_tool_call':
                            raise _failure(assistant.get('error') or {'type': 'provider.invalid-output'})
                        await self.progress('OpenCode usage', phase='usage', tokens=assistant.get('tokens') or {})
                        while not self.events.empty():
                            await self._event(self.events.get_nowait())
                        await self._sync_text(current)
                        safe, self._text_pending = _release_text(self._text_pending, self.secrets, done=True)
                        if safe:
                            await self._assistant_progress(safe)
                        self.note_reply(reply, str(assistant.get('id')))
                        return self.result(reply, native, source='opencode')
                    if not self._interrupted:
                        await self._reject_permissions()
                    if self.proc.returncode is not None:
                        raise CortexError('process_exited', category='harness', uncertain=bool(self.pending - self.consumed))
                    if self._interrupted:
                        await asyncio.sleep(.05)
                    else:
                        await self._wait_reconcile()
        except CortexError as exc:
            if self.submitted and not self.terminal:
                self._uncertain_steer_ids = None
                with suppress(CortexError, TimeoutError):
                    async with asyncio.timeout(2):
                        await self._reconcile()
                exc.uncertain = True
            if self._interrupted:
                raise CortexError('interrupted', category='harness', uncertain=bool(self.pending - self.consumed)) from None
            raise
        except TimeoutError:
            raise CortexError('turn_timeout', category='harness', uncertain=self.submitted and not self.terminal) from None
        finally:
            self.accepting = False
            await self.close()

    async def steer(self, turn_id, items):
        if turn_id != getattr(self, 'control_turn_id', None) or not self.accepting or self._interrupted:
            raise CortexError('steer_rejected', category='harness')
        self.extend_turn_deadline_for_items(items)
        try:
            await self._submit(items)
        except CortexError:
            with suppress(CortexError):
                await self._reconcile()
            raise

    async def interrupt(self, turn_id):
        if turn_id != getattr(self, 'control_turn_id', None):
            raise CortexError('turn_mismatch', category='harness')
        self.accepting = False
        self._interrupted = True
        if self.client and self.native_session_id:
            try:
                async with asyncio.timeout(float(self._turn_session.config.get('interrupt_timeout', 3))):
                    sent = False
                    while True:
                        try:
                            if not sent and not self.terminal:
                                sent = True
                                await self._request('POST', f'session/{self.native_session_id}/interrupt', {})
                            rows, inbox = await self._reconcile()
                            if self.terminal or (rows and rows[0].get('type') == 'idle'
                                                 and rows[0].get('id') not in self._prior_messages):
                                self.terminal = True
                                self._interrupt_stopped.set()
                                uncertain = inbox or self._submitted_ids - self.consumed or self._uncertain_steer_ids
                                return InterruptResult(None if uncertain else frozenset(self.consumed))
                        except CortexError:
                            if self.terminal:
                                return InterruptResult(None)
                        await asyncio.sleep(.05)
            except TimeoutError:
                if self.proc:
                    with suppress(ProcessLookupError):
                        os.killpg(self.proc.pid, signal.SIGKILL)
        self._interrupt_stopped.set()
        return InterruptResult(None)

    async def close(self):
        self.accepting = False
        for task in (self.events_task, self.output_task):
            if task:
                task.cancel()
                await asyncio.gather(task, return_exceptions=True)
        self.events_task = self.output_task = None
        if self.client:
            await self.client.aclose()
            self.client = None
        if self.proc:
            with suppress(ProcessLookupError):
                os.killpg(self.proc.pid, signal.SIGTERM)
            try:
                await asyncio.wait_for(self.proc.wait(), 3)
            except asyncio.TimeoutError:
                pass
            with suppress(ProcessLookupError):
                os.killpg(self.proc.pid, signal.SIGKILL)
            await self.proc.wait()
            self.proc = None
        if self.provider_relay:
            await self.provider_relay.close()
            self.provider_relay = None


async def catalog(session):
    permissions(session.config)
    profile_dir(session.config, initialize=False)
    config = options(session.config).get('config') or session.config.get('opencode_config') or {}
    if not config.get('providers') and not profile_initialized(session.config):
        return {}
    run = OpenCodeHarness()
    run._turn_session = session
    try:
        await run._start(session, include_mcp=False)
        _, rows = await run._catalog_rows()
        rows = [row for row in rows if row.get('enabled') and row.get('providerID') in run._catalog_allowed]
        counts = {}
        for row in rows:
            model = row.get('modelID') or row['id']
            counts[model] = counts.get(model, 0) + 1
        result = {}
        for row in rows:
            provider, model = row['providerID'], row.get('modelID') or row['id']
            key = f'oc/{model}' if counts[model] == 1 else f'oc/{provider}/{model}'
            result[key] = {'backend': 'opencode', 'provider': provider, 'model': model,
                           'opencode_variants': [v['id'] for v in row.get('variants', ())]}
        return result
    finally:
        await run.close()


from azimuthd.harnesses.common.capabilities import private_only as capability_declaration
from azimuthd.harnesses.common.native_binding import provider_key

ADAPTER = HarnessRegistration(OpenCodeHarness, prepare_local=lambda session: session, fork=None, local_failure_uncertain=True, capabilities=capability_declaration, binding_identity=lambda config: provider_key('opencode', config), provider_binding=True)
