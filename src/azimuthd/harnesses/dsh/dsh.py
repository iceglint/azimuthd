"""Native DSH ACP with official command hooks and observed request consumption."""
from __future__ import annotations

from azimuthd.harnesses.common.execution import isolated, execution_grant
import asyncio
import base64
from importlib.resources import files
import json
import logging
from pathlib import Path
import shlex
import shutil
import sys
import tempfile

from azimuthd.harnesses.dsh.dsh_driver import DshDriver
from azimuthd.harnesses.dsh.dsh_provider import DEFAULT_DSH_MODEL, configured_key_file, provider as provider_spec, route_provider
from azimuthd.harnesses.common.stream_diff import StreamFileChanges
from azimuthd.harnesses.common.turn_diff import AcpFileChanges
from azimuthd.core.runtime.sessions.native_mcp_config import normalize_native_mcp_servers
from azimuthd.core.edge.ports.harness_registry import HarnessRegistration
from azimuthd.core.edge.ports.contracts import CortexError, HarnessEvent, InterruptResult, Part, TurnResult
from azimuthd.harnesses.common.common import task_mcp_command
from azimuthd.harnesses.common.tool_replay import ToolReplay
from azimuthd.harnesses.common.common import Consumption, classify_failure_code, environment, prepare_audio, prompt_for, resolve_turn_guidance, settle, static_system_prompt, steer_notice_for


# MemoryLoader supplies generation-pinned resources in workers, including when
# this adapter is imported lazily after the checkout has changed.
_HOOK_SOURCE = files(__package__).joinpath('dsh_hook.py').read_bytes()
_OBSERVER_SOURCE = files(__package__).joinpath('dsh_observer.mjs').read_bytes()

# One prompt sentence per image: an inline batch is validated by dsh-acp and by
# the attachment store behind it, so a host-side cap keeps one huge image from
# turning the whole turn into an ACP invalid-params failure.
INLINE_IMAGE_MAX_BYTES = 8 * 1024 * 1024
INLINE_IMAGE_TOTAL_BYTES = 24 * 1024 * 1024
log = logging.getLogger(__name__)
MCP_TASK_TOOL_PREFIX = 'mcp__cortex_task__'
# A rebuilt native session has no earlier turns; say so once instead of letting
# the model assume continuity it cannot observe.
RESUME_REBUILD_NOTICE = (
    '[Cortex] The previous native session could not be resumed and a fresh one was '
    'created; earlier native turns are not part of this session. Continue from the '
    'current request and the Cortex task records.'
)


def _inline_image_blocks(items):
    """Return ACP image blocks for this turn, or [] when they cannot be inline."""
    from azimuthd.core.authority.grants.files import sniff_image_mime_path

    blocks, total = [], 0
    for item in items:
        for part in item.parts:
            if part.kind != 'image':
                continue
            if str(part.path).startswith('asset://'):
                continue
            if not part.path:
                return []
            path = Path(part.path)
            try:
                size = path.stat().st_size
            except OSError:
                return []
            media_type = part.media_type or sniff_image_mime_path(path)
            if (size <= 0 or size > INLINE_IMAGE_MAX_BYTES or total + size > INLINE_IMAGE_TOTAL_BYTES
                    or not media_type.startswith('image/')):
                return []
            try:
                data = base64.b64encode(path.read_bytes()).decode('ascii')
            except OSError:
                return []
            total += size
            blocks.append({'type': 'image', 'mimeType': media_type, 'data': data})
    return blocks


class SteerBridge:
    def __init__(self, owner):
        self.owner = owner
        self.directory = None
        self.server = None
        self._pending: list[tuple[str, tuple[str, ...]]] = []
        self.socket_path = None
        self.closing = False

    async def start(self, directory=None):
        if self.server:
            return
        # DSH workspace-write replaces /tmp with a private tmpfs. Put the
        # hook executable and socket in the workspace so the sandboxed hook
        # can still reach the live Cortex bridge. Other modes keep /tmp.
        parent = str(directory) if directory else None
        self.directory = Path(tempfile.mkdtemp(prefix='.cortex-dsh-', dir=parent))
        self.socket_path = self.directory / 's.sock'
        self.server = await asyncio.start_unix_server(self.handle, path=self.socket_path)

    def _owns(self, session_id):
        owner = self.owner.native_session_id
        return bool(owner) and session_id == owner

    def enqueue(self, text: str, item_ids: tuple[str, ...] = ()) -> None:
        self._pending.append((text, item_ids))

    def clear(self) -> None:
        self._pending.clear()

    def queued_item_ids(self) -> set[str]:
        return {item_id for _, ids in self._pending for item_id in ids}

    def hook(self, event, session_id):
        if not self._owns(session_id) or self.closing or not self._pending:
            return {}
        if event not in {'PostToolUse', 'Stop'}:
            return {}
        text = '\n\n'.join(text for text, _ in self._pending)
        self.clear()
        if event == 'PostToolUse':
            return {'hookSpecificOutput': {'hookEventName': event, 'additionalContext': text}}
        return {'decision': 'block', 'reason': text}

    async def handle(self, reader, writer):
        try:
            async def record():
                chunks = []
                while True:
                    chunk = await reader.read(65536)
                    if not chunk:
                        raise ConnectionError('Incomplete DSH observer record')
                    chunks.append(chunk)
                    if b'\n' in chunk:
                        return b''.join(chunks).split(b'\n', 1)[0]
            raw = await asyncio.wait_for(record(), 10)
            value = json.loads(raw)
            action = value.get('action')
            response = {}
            if action == 'hook':
                response = self.hook(value.get('event'), value.get('sessionId'))
            elif action == 'stream_retry' and self._owns(value.get('sessionId')):
                response = await self.owner.stream_retry(value.get('code'), value.get('retryAfterMs'))
            elif action in {'request', 'step_receipt', 'tool'}:
                if not self._owns(value.get('sessionId')):
                    response = {'ignored': 'other_session'}
                elif action in {'request', 'step_receipt'}:
                    ids = value.get('ids', [])
                    recovered = action == 'step_receipt' and bool(set(ids) & (self.owner.pending - self.owner.consumed))
                    await self.owner.confirm(ids)
                    if recovered:
                        log.info('DSH recovered a missing request receipt from a committed native step')
                else:
                    self.owner.side_effects = self.owner._tool_replay.observe({
                        'toolCallId': value.get('callId'), 'name': value.get('name'),
                        'rawInput': value.get('arguments'),
                        'status': ('in_progress' if value.get('stage') == 'before'
                                   else 'failed' if value.get('isError') else 'completed')})
                    changes = getattr(self.owner, 'stream_file_changes', None)
                    if changes is not None:
                        payload = {'stepIdx': value.get('callId'),
                                   'toolCall': {'name': value.get('name'), 'args': value.get('arguments')},
                                   'error': value.get('isError', False)}
                        if value.get('stage') == 'before':
                            changes.before(payload)
                        elif value.get('stage') == 'after':
                            changes.after(payload)
                    if value.get('stage') != 'after':
                        # The native observer has the real tool identity and
                        # arguments; ACP can label even Bash merely "other".
                        # Use the same native call ID so its later ACP result
                        # completes this call instead of making a second card.
                        await self.owner.progress('', phase='tool', update={
                            'toolCallId':value.get('callId'), 'name':value.get('name'),
                            'title':value.get('name'), 'rawInput':value.get('arguments'),
                            'kind':'execute' if value.get('name')=='bash' else 'other',
                            'status':'in_progress'})
            writer.write((json.dumps(response, ensure_ascii=False) + '\n').encode())
            await writer.drain()
        finally:
            writer.close()
            await writer.wait_closed()

    async def close(self):
        self.closing = True
        if self.server:
            self.server.close()
            await self.server.wait_closed()
            self.server = None
        if self.directory:
            shutil.rmtree(self.directory)
            self.directory = None


class HookedDriver(DshDriver):
    def __init__(self, *args, bridge, **kwargs):
        super().__init__(*args, **kwargs)
        self.bridge = bridge

    def _hooks_codex_specifier(self) -> str:
        exe = Path(self.executable)
        resolved = exe.resolve() if exe.exists() else exe
        if resolved.name == 'dsh' and resolved.parent.name == 'bin':
            candidate = resolved.parents[1] / 'node_modules/@deepseek-ai/dsh-hooks-codex/lib/index.js'
            if candidate.is_file():
                return str(candidate)
        return '@deepseek-ai/dsh-hooks-codex'

    def _write_patch_file(self):
        patch = super()._write_patch_file()
        # Materialize only these tiny protocol helpers, not a source snapshot.
        # A long-running DSH subprocess then never opens a switched checkout file.
        # Public tool shells intentionally cannot see the host interpreter.
        # Native callbacks run only fixed bridge logic, outside the tool shell;
        # they do not execute model-supplied commands or change the tool policy.
        native_steer = bool(self.public_fence)
        observer = self._runtime_dir / 'observer.mjs'
        observer.write_bytes(_OBSERVER_SOURCE)
        if not native_steer:
            hook = (self.bridge.directory or self._runtime_dir) / 'hook.py'
            hook.write_bytes(_HOOK_SOURCE)
            hook_config = self._runtime_dir / 'hooks.json'
            commands = {event: [{'hooks': [{'type': 'command', 'command': shlex.join(
                        [sys.executable, '-S', str(hook), str(self.bridge.socket_path), event]), 'timeout': 10}]}]
                        for event in ('PostToolUse', 'Stop')}
            hook_config.write_text(json.dumps({'hooks': commands}))
        with patch.open('a') as stream:
            stream.write('- insert:\n')
            if not native_steer:
                stream.write('    - id: cortex-hooks\n      name: ' + json.dumps(self._hooks_codex_specifier()) + '\n      config:\n')
                stream.write('        configPath: ' + json.dumps(str(hook_config)) + '\n')
                stream.write('        model: ' + json.dumps(self.wire_model) + '\n')
            stream.write('    - id: cortex-consumption\n      name: ' + json.dumps(str(observer)) + '\n      config:\n')
            stream.write('        socketPath: ' + json.dumps(str(self.bridge.socket_path)) + '\n')
            stream.write('        nativeSteer: ' + json.dumps(native_steer) + '\n')
        return patch


class DshHarness(Consumption):
    def __init__(self, *, driver_factory=HookedDriver, transcriber=None):
        super().__init__()
        self._tool_replay = ToolReplay('dsh')
        self.driver_factory, self.transcriber = driver_factory, transcriber
        self.driver = None
        self.bridge = SteerBridge(self)
        self.session = None
        self.turn_id = None
        self.run_task = None
        self.terminal = False
        self.cancel_requested = False
        self.resume_recovered = None

    def enqueue_nudge(self, text: str) -> None:
        if not self.terminal and not self.bridge.closing:
            # Local guidance is not an inbox item and never needs a receipt.
            self.bridge.enqueue(text)

    @staticmethod
    def mcp_servers(session):
        """The task MCP plus the workspace's own published MCP servers.

        The task server mirrors the AGY adapter's single definition; the
        workspace servers come from `.agents/mcp_config.json` through the same
        host policy AGY reads, so no list is duplicated here.
        """
        cfg = session.config
        servers = []
        task_http = cfg.get('native_http_context') or {}
        if task_http.get('database') and task_http.get('session_id'):
            servers.append({
                'name': 'cortex_task', **task_mcp_command(task_http),
                'env': {},
            })
        grant = execution_grant(cfg)
        if isolated(cfg) or grant and (not grant.allows('host_ops') or grant.managed_origin):
            return servers
        for spec in normalize_native_mcp_servers(cfg.get('native_mcp_servers'), cfg) or ():
            if not isinstance(spec, dict):
                continue
            name = str(spec.get('name') or '')
            command = str(spec.get('command') or '')
            if not name or not command:
                continue
            servers.append({
                'name': name, 'command': command,
                'args': [str(value) for value in (spec.get('args') or ())],
                'env': {str(k): '' if v is None else str(v)
                        for k, v in (spec.get('env') or {}).items()},
            })
        return servers

    async def start(self, session):
        from azimuthd.harnesses.common.execution import layout_for, native_session
        session = native_session(session)
        cfg = session.config
        # Only the turn that recreated the native session carries the notice.
        self.resume_recovered = None
        sandbox = (cfg.get('sandbox') or 'danger-full-access')
        provider = route_provider(cfg)
        route = cfg.get('harnesses', {}).get('dsh', {})
        route = route if isinstance(route, dict) else {}
        model = cfg.get('model') or route.get('model') or DEFAULT_DSH_MODEL
        context_window = cfg.get('context_window', route.get('context_window'))
        max_tokens = cfg.get('max_tokens', route.get('max_tokens'))
        servers = self.mcp_servers(session)
        fence = layout_for(session).wire() if isolated(cfg) else None
        # The isolated per-group DSH home owns the native store: changing it
        # must restart the native process instead of reusing a conversation
        # that lives in the previous home.
        private_project = cfg.get('native_project_dir') if not fence else None
        from azimuthd.harnesses.dsh.dsh_provider import model_capabilities
        from azimuthd.harnesses.dsh.dsh_driver import upstream_model_id
        from azimuthd.core.authority.identity.web_authority import current_web_authorizer
        spec = provider_spec(provider, cfg)
        modalities, efforts = model_capabilities(spec, upstream_model_id(model, spec.name), cfg)
        grant = execution_grant(cfg)
        # The room may carry managed defaults even on a fully privileged turn.
        # A live policy may narrow a managed grant, never mint web.search.
        search = grant.allows('web.search') if grant else True
        web_authorizer = current_web_authorizer.get() if grant and search else None
        managed_web = bool(grant and search and (grant.managed_origin or web_authorizer is not None))
        loaded = (str(Path(session.workspace).resolve()), cfg.get('effort'),
                  cfg.get('base_instructions'), cfg.get('developer_instructions'), sandbox,
                  model, provider, context_window, max_tokens, cfg.get('dsh_home'),
                  json.dumps(modalities), json.dumps(efforts, sort_keys=True), managed_web,
                  json.dumps(servers, sort_keys=True),
                  json.dumps(fence, sort_keys=True) if fence else None,
                  search, private_project,
                  cfg.get('execution_generation'), cfg.get('native_http_context'), cfg.get('turn_grant'),
                  cfg.get('_credential_policy_revision'), cfg.get('_credential_source_revision'))
        if self.driver:
            if (getattr(self, '_loaded_base', None) == loaded
                    and session.native_session_id == self.native_session_id):
                self.driver.web_authorizer = web_authorizer
                self.driver.approval_request = getattr(self, 'approval_request', None)
                return
            await self.close()
        # Only the legacy command hook needs a socket inside its shell
        # namespace. Public tool sandboxes need no access to the bridge.
        bridge_dir = Path(session.workspace) if sandbox == 'workspace-write' and not fence else None
        await self.bridge.start(bridge_dir)
        kwargs = {'cwd': session.workspace, 'env': environment(session), 'conversation': session.native_session_id,
                  'system_prompt': static_system_prompt(session), 'bridge': self.bridge,
                  'model': model, 'provider': provider, 'permission_mode': sandbox,
                  'mcp_servers': servers, 'public_fence': fence}
        if grant is not None:
            kwargs.update(public_web_search=search, workspace_grant=grant)
        if managed_web:
            kwargs.update(managed_web=True, web_authorizer=web_authorizer)
        if cfg.get('effort') is not None:
            kwargs['effort'] = cfg['effort']
        if modalities is not None:
            kwargs['input_modalities'] = modalities
        if efforts is not None:
            kwargs['reasoning_efforts'] = efforts
        if fence:
            kwargs['workspace_transport'] = (cfg.get('native_http_context') or {}).get('exposure') or {}
        if private_project:
            kwargs['private_project'] = private_project
        if context_window is not None:
            kwargs['context_window'] = context_window
        if max_tokens is not None:
            kwargs['max_tokens'] = max_tokens
        if cfg.get('dsh_home'):
            kwargs['dsh_home'] = cfg['dsh_home']
        if spec.custom is not None:
            kwargs['provider_config'] = cfg
            from azimuthd.harnesses.common.provider_runtime import endpoint_for, strip_gateway_sources
            from azimuthd.harnesses.common.providers import selected
            if choice := selected(cfg, 'dsh'):
                kwargs['unified_endpoint'] = endpoint_for(cfg, 'dsh', kwargs['env'], choice)
                strip_gateway_sources(kwargs['env'], choice)
        key_file = configured_key_file(spec, cfg)
        if key_file or cfg.get('api_key_file'):
            kwargs['api_key_file'] = key_file or cfg.get('api_key_file')
        if cfg.get('dsh_executable'):
            kwargs['executable'] = cfg['dsh_executable']
        if cfg.get('native_fork_event'):
            kwargs['strict_resume'] = True
        self.driver = self.driver_factory(**kwargs)
        self.driver.recover_missing_native = bool(cfg.get('_recover_missing_native')
                                                  and not cfg.get('native_fork_event'))
        self.driver.approval_request = getattr(self, 'approval_request', None)
        self.driver.native_guard_bind = getattr(self, 'native_guard_bind', None)
        self.driver.native_creation_guard = getattr(self, 'native_creation_guard', None)
        try:
            self.native_session_id = await self.driver.start()
            self.resume_recovered = getattr(self.driver, 'resume_recovered', None)
            self._loaded_base = loaded
        except BaseException:
            await self.close()
            raise

    def started_data(self, session):
        """Runtime identity reported with `started`; Core rebinds this id."""
        data = {'harness': 'dsh', 'provider': self.driver.provider.name,
                'model': self.driver.model, 'mcp_servers': [s['name'] for s in self.driver.mcp_servers],
                'public_fence': bool(self.driver.public_fence),
                'effort': session.config.get('effort'),
                'applied_effort': getattr(self.driver, 'applied_effort', None),
                'effort_status': getattr(self.driver, 'effort_status', 'unadvertised')}
        if self.resume_recovered:
            data['native_recovery'] = self.resume_recovered
        return data

    def _prompt_payload(self, session, items):
        """Build the turn prompt: task-API naming, guidance, and native images."""
        cfg = session.config
        task_mcp = any(server['name'] == 'cortex_task' for server in self.driver.mcp_servers)
        prefix = MCP_TASK_TOOL_PREFIX if task_mcp else 'cortex_task'
        restricted = isolated(cfg)
        has_images = any(part.kind == 'image' for item in items for part in item.parts)
        inline = []
        if has_images:
            caps = (self.driver.init.get('agentCapabilities') or {}).get('promptCapabilities') or {}
            modalities = getattr(self.driver, 'input_modalities', None)
            if caps.get('image') and (modalities is None or 'image' in modalities):
                inline = _inline_image_blocks(items)
        guided = self.with_prompt_receipt(
            session, task_mcp=task_mcp, has_input_images=bool(has_images and not inline))
        guidance = resolve_turn_guidance(
            guided, system_prompt_applied=True, task_mcp=task_mcp,
            has_input_images=bool(has_images and not inline),
            tool_prefix=prefix, file_read_image=not restricted)
        if self.resume_recovered:
            guidance = '\n\n'.join(filter(None, (RESUME_REBUILD_NOTICE, guidance)))
        text = prompt_for(
            items, guidance, native_images=bool(inline),
            image_tools=bool(has_images and not inline and task_mcp),
            image_uris=bool(has_images and not inline and not task_mcp),
            tool_prefix=prefix)
        return {'sessionId': self.native_session_id,
                'prompt': [{'type': 'text', 'text': text}, *inline]}

    async def _run(self, session, box, emit):
        self.session = session
        items = await prepare_audio(session, box.items, self.transcriber, emit=emit)
        if '_context_tail_metrics' in session.config:
            from azimuthd.core.cognition.projection.context_rebuild.control import add_hint
            items = add_hint(session, items, session.config['_context_tail_metrics'])
        self.reset(items, emit)
        self._tool_replay = ToolReplay('dsh')
        self.turn_id, self.terminal = box.turn_id, False
        self.submitted = False
        self.stream_retry_used = False
        self.bridge.closing = False
        self.bridge.clear()
        file_changes = AcpFileChanges(session.workspace) if self._turn_diff_enabled() else None
        self.stream_file_changes = StreamFileChanges(Path(session.workspace), file_changes.observe) if file_changes is not None else None
        submitted = False
        chunks, segments = [], []
        prompt_task = None
        wait_update = None
        unconfirmed = None
        receipt_check_started = False
        try:
            await self.start(session)
            # Session resume can replay history. The observer identities distinguish
            # this turn's inputs; drain stale ACP presentation updates first.
            while not self.driver._updates.empty():
                self.driver._updates.get_nowait()
            await emit(HarnessEvent('started', native_session_id=self.native_session_id,
                                    data=self.started_data(session)))
            self.init_turn_deadline(session)
            self.submitted = True
            prompt_task = asyncio.create_task(self.driver._request(
                'session/prompt', self._prompt_payload(session, items), timeout=None))
            submitted = True
            async with self.turn_timeout_scope():
                while not prompt_task.done() or not self.driver._updates.empty():
                    if self.driver._protocol_failure is not None:
                        raise self.driver._protocol_failure
                    if self.driver._updates.empty():
                        wait_update = asyncio.create_task(self.driver._updates.get())
                        done, _ = await asyncio.wait({prompt_task, wait_update}, return_when=asyncio.FIRST_COMPLETED)
                        if wait_update not in done:
                            wait_update.cancel(); await asyncio.gather(wait_update, return_exceptions=True)
                            continue
                        message = wait_update.result()
                    else:
                        message = self.driver._updates.get_nowait()
                    if '_eof' in message:
                        raise message['_eof']
                    params = message.get('params', {})
                    if params.get('sessionId') != self.native_session_id:
                        continue
                    update = params.get('update', {})
                    tag = update.get('sessionUpdate')
                    content = update.get('content', {})
                    text = content.get('text', '') if isinstance(content, dict) else ''
                    if tag == 'agent_message_chunk':
                        self.output_seen = True
                        chunks.append(text)
                        await self.response_progress(text, ''.join(chunks), phase='assistant')
                    elif tag == 'agent_thought_chunk':
                        await self.progress(text, phase='thinking')
                    elif tag in {'tool_call', 'tool_call_update'}:
                        self.side_effects = self._tool_replay.observe(update)
                        if chunks:
                            segment = ''.join(chunks)
                            self.note_reply(segment, 'segment:' + str(len(segments)))
                            segments.append(segment); chunks.clear()
                            if segment.strip():
                                await emit(HarnessEvent('commentary', text=segment, data={
                                    'segment_id': f'{self.turn_id}:dsh:{len(segments)}', 'complete': True}))
                        await self.progress('', phase='tool', update=update)
                result = await prompt_task
                self.terminal = self.bridge.closing = True
                reason = result.get('stopReason')
                if reason in {'cancelled', 'canceled'}:
                    raise CortexError('interrupted', category='harness', uncertain=self.side_effects)
                if reason not in {'end_turn', 'endturn', 'completed', 'complete', 'stop'}:
                    code = classify_failure_code(reason)
                    raise CortexError(code if code == 'model_unavailable' else 'turn_failed',
                                      str(reason), category='harness', uncertain=self.side_effects)
                receipt_check_started = True
                unconfirmed = self._unconfirmed_submitted_ids()
                if unconfirmed:
                    # A response alone cannot prove consumption. Items still in
                    # the bridge never left Cortex; let Core requeue them in FIFO order.
                    raise CortexError('consumption_unconfirmed', category='harness', uncertain=True)
                if self.bridge.queued_item_ids():
                    log.warning('DSH steer missed the native injection boundary; deferring to the next turn')
                if chunks:
                    self.note_reply(''.join(chunks), 'segment:' + str(len(segments)))
                text = ''.join(chunks) or (segments[-1] if segments else '')
                if self.stream_file_changes is not None:
                    self.stream_file_changes.finish()
                return self.result(text, self.native_session_id, patch=file_changes.patch() if file_changes is not None else '', source='DSH')
        except asyncio.CancelledError:
            raise
        except BaseException as exc:
            # ACP may have ended the turn without a receipt for something
            # already handed to a native hook. That is not safe to replay.
            receipt_snapshot_failed = False
            if submitted and unconfirmed is None:
                if not receipt_check_started:
                    try:
                        unconfirmed = self._unconfirmed_submitted_ids()
                    except Exception:
                        log.exception('Failed to reconcile DSH input receipts')
                # Do not replace the original failure or replay unknown input
                # if its reconciliation also failed.
                if unconfirmed is None:
                    receipt_snapshot_failed = True
                    unconfirmed = frozenset(self.pending - self.consumed)
            self._uncertain_steer_ids = unconfirmed if submitted else frozenset()
            error = self.error(exc, submitted=submitted)
            if receipt_snapshot_failed and unconfirmed and not error.uncertain:
                raise CortexError(error.code, error.detail, category=error.category, uncertain=True) from exc
            raise error from exc
        finally:
            self.bridge.closing = True
            if self.driver:
                self.driver.web_authorizer = None
            if wait_update is not None and not wait_update.done():
                wait_update.cancel()
                await asyncio.gather(wait_update, return_exceptions=True)
            if prompt_task and not prompt_task.done():
                if self.driver and self.driver.process and self.driver.process.returncode is None:
                    try:
                        await self.driver._send({'jsonrpc': '2.0', 'method': 'session/cancel', 'params': {'sessionId': self.native_session_id}})
                    except Exception:
                        pass
                prompt_task.cancel()
                await asyncio.gather(prompt_task, return_exceptions=True)
            if self.stream_file_changes is not None:
                self.stream_file_changes.clear()
                self.stream_file_changes = None

    async def stream_retry(self, code, retry_after_ms):
        """Authorize a retry within the open native step, never a second ACP prompt."""
        if (code != 'STREAM_CLOSED' or self.stream_retry_used or not self.submitted
                or self.terminal or self.bridge.closing or self.cancel_requested
                or self.output_seen or self.side_effects or self._unconfirmed_submitted_ids()):
            return {}
        from azimuthd.harnesses.common.capacity import Policy
        policy = Policy.load_transient(self.session.config)
        if not policy.max_retries:
            return {}
        delay = policy.delay(1, transient=True)
        if type(retry_after_ms) in (int, float) and retry_after_ms > 0:
            delay = max(delay, retry_after_ms / 1000)
        if (delay > policy.max_delay_seconds or (self._turn_deadline is not None
                and asyncio.get_running_loop().time() + delay >= self._turn_deadline)):
            return {}
        self.stream_retry_used = True
        await self.emit(HarnessEvent('progress', data={
            'phase': 'transient_retry', 'backend': 'dsh', 'code': code,
            'model': self.session.config.get('model'), 'attempt': 1,
            'delay_seconds': delay, 'same_native_session': True, 'original_input_replayed': False,
        }))
        return {'delayMs': delay * 1000}

    def _unconfirmed_submitted_ids(self):
        return frozenset(self.pending - self.consumed - self.bridge.queued_item_ids())

    def uncertain_steer_ids(self, turn_id):
        if turn_id != self.turn_id:
            return frozenset()
        if getattr(self, '_uncertain_steer_ids', None) is not None:
            return self._uncertain_steer_ids
        if not getattr(self, 'submitted', False) or self.terminal:
            return frozenset()
        return self._unconfirmed_submitted_ids()

    async def steer(self, turn_id, items):
        if turn_id != self.turn_id or self.bridge.closing or self.terminal or self.cancel_requested:
            raise CortexError('steer_rejected', category='harness')
        prev_deadline = self._turn_deadline
        self.extend_turn_deadline_for_items(items)
        try:
            items = await prepare_audio(self.session, items, self.transcriber, emit=self.emit)
        except BaseException:
            self._restore_turn_deadline(prev_deadline)
            raise
        if turn_id != self.turn_id or self.bridge.closing or self.terminal or self.cancel_requested:
            raise CortexError('steer_rejected', category='harness')
        self.extend_turn_deadline_for_items(items)
        self.add_inputs(items)
        task_mcp = self.driver is not None and any(
            server['name'] == 'cortex_task' for server in self.driver.mcp_servers)
        prefix = MCP_TASK_TOOL_PREFIX if task_mcp else 'cortex_task'
        has_images = any(part.kind == 'image' for item in items for part in item.parts)
        # A steered image travels through the task MCP: the hook channel only
        # carries text, so it is inspectable via input_images/view_image.
        text = prompt_for(
            items, steer_notice_for(items, self.input_kinds),
            image_tools=bool(has_images and task_mcp), tool_prefix=prefix)
        self.bridge.enqueue(text, tuple(item.item_id for item in items))

    async def interrupt(self, turn_id):
        preparing = await self.stop_preparation(turn_id)
        if preparing is not None:
            return preparing
        if turn_id != self.turn_id:
            raise CortexError('turn_mismatch', category='harness')
        self.cancel_requested = self.bridge.closing = True
        if self.driver and not self.terminal:
            await self.driver._send({'jsonrpc': '2.0', 'method': 'session/cancel', 'params': {'sessionId': self.native_session_id}})
        stopped = await settle(self.run_task, self.session.config.get('interrupt_timeout', 10))
        if not stopped:
            await self.close()
            return InterruptResult(None)
        return InterruptResult(frozenset(self.consumed)) if self.terminal else InterruptResult(None)

    async def close(self):
        driver, self.driver = self.driver, None
        self.native_session_id = None
        if driver:
            await driver.close()
        await self.bridge.close()


def _prepare_local(session):
    from dataclasses import replace
    settings = {**session.config, 'preferred_harness': 'dsh'}
    if executable := (settings.get('harnesses') or {}).get('dsh', {}).get('executable'):
        settings.setdefault('dsh_executable', executable)
    return replace(session, config=settings)


async def _fork_point(session, point, *, request_key, lease_values):
    from uuid import NAMESPACE_URL, uuid5
    from azimuthd.harnesses.dsh import dsh_fork
    marker = ({'input_id': point.input_id} if point.input_id else
              {'turn_input_ids': point.input_ids, 'assistant_id': point.item_id,
               'assistant_text': point.text})
    return await dsh_fork.fork(session, marker, str(uuid5(NAMESPACE_URL, request_key)),
                               lease_values=lease_values)


from azimuthd.harnesses.common.capabilities import dsh as capability_declaration
from azimuthd.harnesses.common.native_binding import dsh_key

ADAPTER = HarnessRegistration(DshHarness, prepare_local=_prepare_local, fork=_fork_point, capabilities=capability_declaration, binding_identity=dsh_key)
