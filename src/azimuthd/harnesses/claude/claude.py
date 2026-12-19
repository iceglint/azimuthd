"""Claude Code headless stream-json adapter."""
from __future__ import annotations

from azimuthd.harnesses.common.execution import scoped_credentials
import asyncio
from dataclasses import replace
from importlib.resources import files
import json
import os
from pathlib import Path
import re
import signal
import sys
import tempfile
from uuid import UUID, uuid4

from azimuthd.core.runtime.sessions.native_mcp_config import normalize_native_mcp_servers
from azimuthd.core.edge.ports.harness_registry import HarnessRegistration
from azimuthd.core.edge.ports.contracts import CortexError, HarnessEvent, InterruptResult, ToolActivityEvent
from azimuthd.core.cognition.projection.prompts import PromptPlan

from azimuthd.harnesses.claude.claude_config import claude_command, claude_config, claude_environment, claude_keys, require_claude_auth
from azimuthd.harnesses.common.tool_replay import named_task_tool_replay_safe
from azimuthd.harnesses.common.common import NO_REPLY_MARKERS, Consumption, prepare_audio, prompt_for, render_user_context, static_system_prompt, steer_notice_for, render_turn_instructions
from azimuthd.harnesses.common.errors import classify_harness_error
from azimuthd.harnesses.common.common import task_mcp_command

_TASK_SERVER = 'cortex_task'
_TASK_PREFIX = 'mcp__cortex_task__'
_READ_TOOLS = ('Read', 'Glob', 'Grep')
_EDIT_TOOLS = ('Edit', 'Write', 'NotebookEdit')
_OPERATIONS = dict.fromkeys(_READ_TOOLS, 'read') | dict.fromkeys(_EDIT_TOOLS, 'edit') | {'Bash': 'execute'}
_RESUME_MISSING = re.compile(r'(?im)^\s*(?:Error:\s*)?(?:No conversation found with session ID|Session not found)\b')
_REBUILD = (
    'The previous Claude Code conversation could not be resumed. This is a rebuilt '
    'session, not a new request or new authorization. Use the supplied conversation '
    'context, if available, and do not repeat completed work.'
)


class ResumeMissing(Exception):
    pass


def mcp_servers(session):
    cfg = session.config
    servers = {}
    for spec in normalize_native_mcp_servers(cfg.get('native_mcp_servers'), cfg) or ():
        if isinstance(spec, dict) and spec.get('name') not in (None, '', _TASK_SERVER) and spec.get('command'):
            servers[spec['name']] = {k: spec[k] for k in ('command', 'args', 'env') if k in spec}
    task = cfg.get('native_http_context') or {}
    if all(task.get(k) for k in ('database', 'session_id', 'api_url')):
        servers[_TASK_SERVER] = {
            **task_mcp_command(task),
            # Claude forwards its environment to stdio servers; credentials belong
            # to the model transport, not the task server.
            'env': {name: '' for name in ('ANTHROPIC_API_KEY', 'ANTHROPIC_AUTH_TOKEN')},
        }
    for spec in servers.values():
        spec['env'] = {**(spec.get('env') or {}), 'ANTHROPIC_API_KEY': '', 'ANTHROPIC_AUTH_TOKEN': ''}
    return servers


def permissions(cfg):
    if scoped_credentials(cfg):
        raise CortexError('policy_stop', 'Claude Code has no host isolation for scoped sessions.', category='harness')
    mode = (cfg.get('sandbox') or 'danger-full-access')
    if mode == 'danger-full-access':
        native = cfg.get('permission_mode', 'bypassPermissions')
        if native not in ('bypassPermissions', 'default', 'dontAsk', 'plan', 'acceptEdits'):
            raise CortexError('validation_error', 'Unsupported Claude permission_mode.', category='harness')
        return ['--permission-mode', native]
    if mode == 'read-only':
        return ['--permission-mode', 'dontAsk', '--tools', ','.join(_READ_TOOLS),
                '--allowedTools', ','.join(_READ_TOOLS)]
    if mode == 'workspace-write':
        return ['--permission-mode', 'acceptEdits', '--tools', ','.join((*_READ_TOOLS, *_EDIT_TOOLS)),
                '--allowedTools', ','.join(_READ_TOOLS)]
    raise CortexError('validation_error', 'Unsupported Claude sandbox mode.', category='harness')


def _secret_filter(value, secrets):
    if isinstance(value, str):
        for secret in secrets:
            value = value.replace(secret, '[redacted]')
        return value
    if isinstance(value, list):
        return [_secret_filter(v, secrets) for v in value]
    if isinstance(value, dict):
        return {_secret_filter(k, secrets): _secret_filter(v, secrets) for k, v in value.items()}
    return value


def _release_text(pending, secrets, *, done=False):
    """Redact complete matches and hold only a possible partial key suffix."""
    safe = _secret_filter(pending, secrets)
    if done:
        return safe, ''
    for size in range(min(len(safe), max(map(len, secrets), default=0) - 1), 0, -1):
        if any(secret.startswith(safe[-size:]) for secret in secrets):
            return safe[:-size], safe[-size:]
    return safe, ''


def _kill_group(proc, sig):
    try:
        os.killpg(proc.pid, sig)
        return True
    except ProcessLookupError:
        return False


async def _stop_process(proc):
    if _kill_group(proc, signal.SIGTERM):
        # Signal the subreaper, not the CLI: tools may start new sessions.
        # Keep draining stdout so pipe backpressure cannot delay reaping.
        try:
            async with asyncio.timeout(2):
                await _drain(proc.stdout)
                await proc.wait()
        except TimeoutError:
            _kill_group(proc, signal.SIGKILL)
    if proc.stdout:
        await _drain(proc.stdout)
    await proc.wait()


async def _stderr(stream):
    tail = b''
    while chunk := await stream.read(8192):
        tail = (tail + chunk)[-16384:]
    return tail.decode(errors='replace')


async def _drain(stream):
    while await stream.read(65536):
        pass


async def _records(stream):
    """Read complete NDJSON records, including large native image tool results."""
    fragments = []
    while chunk := await stream.read(65536):
        *lines, tail = chunk.split(b'\n')
        for line in lines:
            if fragments:
                yield b''.join((*fragments, line))
                fragments.clear()
            else:
                yield line
        if tail:
            fragments.append(tail)
    if fragments:
        yield b''.join(fragments)


async def _reap(proc, stderr):
    async def cleanup():
        await _stop_process(proc)
        await stderr

    task = asyncio.create_task(cleanup())
    try:
        await asyncio.shield(task)
    except asyncio.CancelledError:
        await task
        raise


class ClaudeHarness(Consumption):
    def __init__(self, *, transcriber=None):
        super().__init__()
        self.transcriber = transcriber
        self.proc = None
        self.run_task = None
        self.accepting = False
        self.inflight = frozenset()
        self.queued = []

    async def _run(self, session, box, emit):
        from azimuthd.harnesses.common.execution import backend_config
        cfg = backend_config(session.config, claude_config(session.config))
        session = replace(session, config=cfg)
        self.native_session_id = session.native_session_id
        self.terminal = False
        self.inflight = frozenset()
        self.provider_activity = False
        self.queued.clear()
        self.init_turn_deadline(session)
        if sys.platform != 'linux':
            raise CortexError('validation_error', 'Claude Code process isolation requires Linux.', category='harness')
        flags = permissions(cfg)
        restricted = (cfg.get('sandbox') or 'danger-full-access') != 'danger-full-access'
        if restricted:
            # A mode with neither shell nor MCP must not render shell
            # instructions or a task-lease token into the provider prompt.
            plan = cfg.get('prompt_plan')
            if isinstance(plan, dict):
                plan = PromptPlan.from_dict(plan)
            if isinstance(plan, PromptPlan):
                cfg = {**cfg, 'prompt_plan': replace(
                    plan, blocks=tuple(b for b in plan.blocks if b.id != 'task_api'))}
            elif isinstance(cfg.get('context'), str):
                cfg = {**cfg, 'context': cfg['context'].partition('[Cortex task API]')[0]}
            session = replace(session, config=cfg)
        from azimuthd.harnesses.common.provider_runtime import ProviderRelay, endpoint_for, source_environment
        relay = None
        try:
            endpoint = endpoint_for(cfg, 'claude', source_environment(cfg))
            env = claude_environment(cfg, gateway=endpoint is not None)
            if endpoint is None and not claude_keys(env):
                await asyncio.to_thread(require_claude_auth, cfg, env)
        except ValueError as exc:
            raise CortexError('validation_error', str(exc), category='harness') from None
        # MCP commands can have effects outside the workspace, independently
        # of Claude's built-in file tool permissions.
        servers = {} if restricted else mcp_servers(session)
        self.task_mcp = _TASK_SERVER in servers
        self.accepting = True
        try:
            if endpoint:
                from azimuthd.harnesses.common.custom_provider import ensure_direct_no_proxy
                relay = ProviderRelay(endpoint)
                local_url = await relay.start()
                env.update(ANTHROPIC_BASE_URL=local_url, ANTHROPIC_AUTH_TOKEN=relay.token)
                ensure_direct_no_proxy(endpoint.network_environment(env), local_url)
            self.secrets = claude_keys(env)
            async with self.turn_timeout_scope():
                items = await prepare_audio(session, box.items, self.transcriber, emit=emit)
                if '_context_tail_metrics' in cfg:
                    from azimuthd.core.cognition.projection.context_rebuild.control import add_hint
                    items = add_hint(session, items, cfg['_context_tail_metrics'])
                with tempfile.TemporaryDirectory(prefix='azimuth-claude-') as tmp:
                    driver = Path(tmp) / 'child.py'
                    driver.write_bytes(files(__package__).joinpath('_claude_child.py').read_bytes())
                    args = [
                        sys.executable, '-I', str(driver), str(os.getpid()),
                        claude_command(cfg), '-p', '--verbose', '--input-format', 'stream-json',
                        '--output-format', 'stream-json', '--include-partial-messages',
                        '--setting-sources', '', '--strict-mcp-config', *flags,
                    ]
                    if servers:
                        file = Path(tmp) / 'mcp.json'
                        file.write_text(json.dumps({'mcpServers': servers}), encoding='utf-8')
                        args += ['--mcp-config', str(file)]
                    if system := static_system_prompt(session):
                        args += ['--append-system-prompt', system]
                    model = cfg.get('model')
                    if model and model != 'default':
                        args += ['--model', str(model)]
                    if effort := cfg.get('effort'):
                        args += ['--effort', str(effort)]
                    native = session.native_session_id
                    if native:
                        try:
                            native = str(UUID(native))
                        except (TypeError, ValueError, AttributeError):
                            raise CortexError('resume_mismatch', 'Invalid Claude native session ID.', category='harness') from None
                    try:
                        return await self._attempt(session, items, args, env, native)
                    except ResumeMissing:
                        self.submitted = False
                        self.inflight = frozenset()
                        self.native_session_id = None
                        cfg = {**cfg, 'prompt_static_seen': {}}
                        fresh = replace(session, native_session_id=None, config=cfg)
                        return await self._attempt(fresh, items, args, env, None, rebuilding=True)
        except TimeoutError:
            raise self._failure('turn_timeout') from None
        finally:
            self.accepting = False
            self.secrets = ()
            if relay:
                await relay.close()

    def _failure(self, code, diagnostic='', *, refused=False):
        failure = classify_harness_error(diagnostic, code=code)
        unknown = (bool(self.inflight - self.consumed) and not refused
                   or self.provider_activity and not self.terminal)
        return CortexError(failure.code, category='harness',
                           retryable=failure.retryable and not (unknown or self.side_effects or self.output_seen),
                           uncertain=unknown or (not self.terminal and (self.side_effects or self.output_seen)),
                           retry_after=failure.retry_after or 1)

    def _text(self, items, guidance):
        prefix = _TASK_PREFIX if self.task_mcp else 'cortex_task'
        if self.task_mcp and any(p.kind == 'image' for i in items for p in i.parts):
            guidance = '\n\n'.join(filter(None, (guidance, 'Inspect input images using mcp__cortex_task__input_images and mcp__cortex_task__view_image, or use the local path supplied with the input.')))
        # Claude's Read tool can open image files; compatible endpoints still
        # need a vision-capable model to reason about the returned pixels.
        return prompt_for(items, guidance, tool_prefix=prefix)

    async def _send(self, items, text):
        payload = {'type': 'user', 'uuid': str(uuid4()), 'parent_tool_use_id': None,
                   'message': {'role': 'user', 'content': [{'type': 'text', 'text': text}]}}
        self.inflight = frozenset(i.item_id for i in items)
        self.submitted = True
        self.proc.stdin.write((json.dumps(payload, ensure_ascii=False) + '\n').encode())
        await self.proc.stdin.drain()

    async def _attempt(self, session, items, args, env, native, *, rebuilding=False):
        if native:
            args = [*args, '--resume', native]
        elif bind := getattr(self, 'native_guard_bind', None):
            # Claude consumes stdin before reporting its generated identity.
            # Supply and lock the identity before starting the process instead.
            native = str(uuid4())
            await bind(native)
            args = [*args, '--session-id', native]
        # Shield process creation: an interrupt at spawn must still reap the
        # process that was allocated by the OS.
        spawning = asyncio.create_task(asyncio.create_subprocess_exec(
            *args, cwd=session.workspace, env=env, start_new_session=True,
            stdin=asyncio.subprocess.PIPE, stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.PIPE))
        try:
            proc = await asyncio.shield(spawning)
        except asyncio.CancelledError:
            outcomes = await asyncio.gather(spawning, return_exceptions=True)
            if isinstance(outcomes[0], asyncio.subprocess.Process):
                proc = outcomes[0]
                reader = asyncio.create_task(_stderr(proc.stderr))
                await _reap(proc, reader)
            raise
        except FileNotFoundError:
            raise CortexError('NO_ADAPTER', 'Claude executable or workspace not found.', category='harness', retryable=True) from None
        except OSError as exc:
            raise self._failure(classify_harness_error(exc).code) from None

        self.proc = proc
        stderr = asyncio.create_task(_stderr(proc.stderr))
        self.terminal = False
        resumed_id = native
        launched_id = None
        tools = {}
        streamed = {}
        batch_text = ''
        thinking = False
        result = None
        diagnostic = ''
        has_images = any(p.kind == 'image' for item in items for p in item.parts)
        try:
            # Build against the incoming native identity; for a new session
            # stage static receipts when init reports the actual identity.
            context = render_user_context(session, task_mcp=self.task_mcp, tool_prefix=_TASK_PREFIX,
                                          has_input_images=False, file_read_image=False)
            if self.task_mcp:
                context = context.replace(_TASK_PREFIX + '.', _TASK_PREFIX)
            turn = render_turn_instructions(session) or session.config.get('public_controller_context_text')
            history = session.config.get('continuation_context') if rebuilding else None
            guidance = '\n\n'.join(filter(None, (_REBUILD if rebuilding else '', history, turn, context)))
            try:
                await self._send(items, self._text(items, guidance))
            except (BrokenPipeError, ConnectionResetError):
                pass  # Read the process's own error/exit evidence below.
            async for raw in _records(proc.stdout):
                if self.cancel_requested:
                    raise asyncio.CancelledError
                try:
                    event = json.loads(raw)
                except (ValueError, UnicodeError):
                    continue
                if not isinstance(event, dict):
                    continue
                kind = event.get('type')
                if kind == 'system' and event.get('subtype') == 'init':
                    launched_id = event.get('session_id')
                    try:
                        launched_id = str(UUID(launched_id))
                    except (TypeError, ValueError, AttributeError):
                        raise CortexError('invalid_init', category='harness', uncertain=True) from None
                    if resumed_id and launched_id != resumed_id:
                        raise CortexError('resume_mismatch', category='harness', uncertain=True)
                    continue
                if kind == 'assistant' and (event.get('error') or event.get('isApiErrorMessage')):
                    diagnostic += json.dumps(event, ensure_ascii=False)
                    continue
                if kind == 'result':
                    if event.get('is_error') or event.get('subtype') != 'success':
                        diagnostic += json.dumps(event, ensure_ascii=False)
                        break
                    if not launched_id or event.get('session_id') != launched_id:
                        raise CortexError('invalid_init', category='harness', uncertain=True)
                    await self._used(session, launched_id, has_images)
                    result = _secret_filter(str(event.get('result') or batch_text), self.secrets)
                    if not self.queued:
                        # No await between checking the queue and closing
                        # admission, so a successful steer cannot fall through.
                        self.accepting = False
                        self.terminal = True
                        break
                    pending, self.queued = self.queued, []
                    if result.strip() and result.strip() not in NO_REPLY_MARKERS:
                        await self.progress(result, phase='commentary')
                    staged = tuple(pending)
                    await self._send(staged, self._text(staged, steer_notice_for(staged, self.input_kinds)))
                    batch_text, result, thinking = '', None, False
                    streamed.clear()
                    continue
                if not launched_id or event.get('session_id') != launched_id:
                    continue
                if event.get('parent_tool_use_id'):
                    # Subagent text isn't top-level commentary or final output.
                    continue
                if kind == 'stream_event':
                    stream = event.get('event') or {}
                    event_kind = stream.get('type')
                    index = stream.get('index')
                    delta = stream.get('delta') or {}
                    if event_kind == 'message_start':
                        streamed.clear()
                    elif event_kind == 'content_block_delta':
                        if delta.get('type') == 'thinking_delta' and not thinking:
                            await self._used(session, launched_id, has_images)
                            thinking = True
                            await self.progress(phase='thinking')
                        elif delta.get('type') == 'text_delta':
                            await self._used(session, launched_id, has_images)
                            prefix, tail = streamed.get(index, ('', ''))
                            text, tail = _release_text(tail + str(delta.get('text') or ''), self.secrets)
                            visible = await self._delta(text, prefix)
                            streamed[index] = (visible, tail)
                    elif event_kind == 'content_block_stop' and index in streamed:
                        prefix, tail = streamed.pop(index)
                        await self._delta(_release_text(tail, self.secrets, done=True)[0], prefix)
                    continue
                if kind not in ('assistant', 'user'):
                    continue
                message = event.get('message') or {}
                blocks = message.get('content') or ()
                if not isinstance(blocks, list):
                    continue
                for block in blocks:
                    if not isinstance(block, dict):
                        continue
                    block = _secret_filter(block, self.secrets)
                    if kind == 'assistant' and block.get('type') == 'text':
                        await self._used(session, launched_id, has_images)
                        batch_text += block.get('text') or ''
                    elif kind == 'assistant' and block.get('type') == 'tool_use':
                        call_id, name = block.get('id'), block.get('name')
                        self.side_effects |= not (
                            name in ('Read', 'Glob', 'Grep', 'WebSearch', 'WebFetch')
                            or named_task_tool_replay_safe(name, block.get('input')))
                        await self._used(session, launched_id, has_images)
                        if call_id and name and call_id not in tools:
                            tools[call_id] = name
                            # Text flushed immediately before tool_use is
                            # commentary, not part of the final answer.
                            if batch_text.strip() and batch_text.strip() not in NO_REPLY_MARKERS:
                                await self.progress(batch_text, phase='commentary')
                            batch_text = ''
                            await self._tool(session, call_id, name, 'running', arguments=block.get('input'))
                    elif kind == 'user' and block.get('type') == 'tool_result':
                        call_id = block.get('tool_use_id')
                        if call_id in tools:
                            await self._tool(session, call_id, tools.pop(call_id),
                                             'failed' if block.get('is_error') else 'completed')
            if proc.stdin:
                proc.stdin.close()
            if result is not None:
                # Let Claude flush the native journal and close MCP cleanly.
                try:
                    async with asyncio.timeout(2):
                        await _drain(proc.stdout)
                        await proc.wait()
                except TimeoutError:
                    pass  # finally closes the whole process group
                if self.cancel_requested:
                    raise asyncio.CancelledError
                self.note_reply(result, 'claude-final')
                return self.result(result, self.native_session_id, source='claude')

            # A native error result can precede the exit/stderr. Closing stdin
            # lets the CLI terminate and deliver its final diagnostic.
            try:
                async with asyncio.timeout(2):
                    await _drain(proc.stdout)
                    diagnostic += '\n' + await asyncio.shield(stderr)
                    await proc.wait()
            except TimeoutError:
                pass
            if native and not launched_id and _RESUME_MISSING.search(diagnostic) and not (
                    self.consumed or self.side_effects or self.output_seen):
                raise ResumeMissing
            error = classify_harness_error(diagnostic)
            refused = error.kind in {'auth_failed', 'quota_exhausted'} or error.code in {
                'transient_capacity', 'model_unavailable', 'content_refused'}
            if proc.returncode == 127 and diagnostic.strip() == 'Claude executable unavailable':
                raise CortexError('NO_ADAPTER', 'Claude executable not found.', category='harness', retryable=True)
            code = error.code if error.code != 'turn_failed' else 'process_exited'
            raise self._failure(code, diagnostic, refused=refused)
        except (BrokenPipeError, ConnectionResetError, ValueError):
            raise self._failure('protocol_error') from None
        finally:
            try:
                await _reap(proc, stderr)
            finally:
                self.proc = None

    async def _used(self, session, native, has_images):
        if not native:
            raise CortexError('invalid_init', category='harness', uncertain=True)
        if not self.provider_activity:
            self.provider_activity = True
            self.native_session_id = native
            self.with_prompt_receipt(session, task_mcp=self.task_mcp, has_input_images=has_images and self.task_mcp)
            await self.emit(HarnessEvent('started', native_session_id=native,
                                         data={'harness': 'claude', 'model': session.config.get('model')}))
        await self.confirm(self.inflight)

    async def _delta(self, delta, prefix):
        # Buffer only a possible silent-control marker, not ordinary output.
        if prefix is None:
            text = delta
        else:
            text = prefix + delta
            if any(marker.startswith(text.strip()) for marker in NO_REPLY_MARKERS):
                return text
        if text:
            self.output_seen = True
            await self.emit(HarnessEvent('delta', text=text, native_session_id=self.native_session_id))
        return None

    async def _tool(self, session, call_id, name, phase, *, arguments=None):
        await self.emit(ToolActivityEvent(call_id=call_id, tool_name=name, title=name, phase=phase,
                                         native_session_id=self.native_session_id,
                                         operation=_OPERATIONS.get(name, 'other'),
                                         cwd=session.workspace, input=arguments))

    async def steer(self, turn_id, items):
        if turn_id != self.control_turn_id or not self.accepting or self.cancel_requested:
            raise CortexError('steer_rejected', category='harness')
        items = await prepare_audio(self._turn_session, items, self.transcriber, emit=self.emit)
        if turn_id != self.control_turn_id or not self.accepting or self.cancel_requested:
            raise CortexError('steer_rejected', category='harness')
        items = tuple(item for item in items if item.item_id not in self.pending)
        self.extend_turn_deadline_for_items(items)
        self.add_inputs(items)
        self.queued.extend(items)

    def uncertain_steer_ids(self, turn_id):
        if turn_id != getattr(self, 'control_turn_id', None) or self.terminal:
            return frozenset()
        return self.inflight - self.consumed

    async def interrupt(self, turn_id):
        if turn_id != getattr(self, 'control_turn_id', None):
            raise CortexError('turn_mismatch', category='harness')
        self.cancel_requested = True
        self.accepting = False
        task = self.run_task
        if task and task is not asyncio.current_task() and not task.done():
            if not getattr(self, '_stopping', None) is task:
                self._stopping = task
                task.cancel()
            await asyncio.gather(task, return_exceptions=True)
        uncertain = self.uncertain_steer_ids(turn_id)
        return InterruptResult(None if uncertain else frozenset(self.consumed))

    async def close(self):
        if self.run_task is not None and not self.run_task.done():
            await self.interrupt(self.control_turn_id)


from azimuthd.harnesses.common.capabilities import claude as capability_declaration
from azimuthd.harnesses.common.native_binding import provider_key

ADAPTER = HarnessRegistration(ClaudeHarness, prepare_local=lambda session: session, capabilities=capability_declaration,
                              binding_identity=lambda config: provider_key('claude', config), provider_binding=True)
