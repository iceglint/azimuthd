"""Codex app-server v2 adapter with native input identities and cancel reconciliation."""
from __future__ import annotations

import asyncio
from dataclasses import asdict, replace
import json
import logging
import re
from pathlib import Path
import sys
import uuid

from azimuthd.core.edge.ports.harness_registry import HarnessRegistration
from azimuthd.core.edge.ports.contracts import CortexError, HarnessEvent, InterruptResult, Part, TurnResult
from azimuthd.harnesses.codex.app_server import AppServerError, AsyncJsonlAppServer, AppServerResponseError
from azimuthd.harnesses.codex.app_server import decline_server_request
from azimuthd.harnesses.common.capacity import NativeTurnError, Policy, continuation
from azimuthd.harnesses.common.common import task_mcp_command, render_turn_instructions
from azimuthd.harnesses.common.tool_replay import task_tool_replay_safe
from azimuthd.harnesses.common.common import NO_REPLY, NO_REPLY_MARKERS, Consumption, environment, item_text, render_user_context, settle, steer_notice_for
from azimuthd.harnesses.common import native_audio
from azimuthd.harnesses.common.custom_provider import codex_launch_command, codex_route_provider, start_codex_stream_guard, upstream_model_id

logger = logging.getLogger(__name__)


def rollout_unavailable(exc) -> bool:
    """True when app-server has no rollout for the bound thread id.

    `thread/resume` cannot recreate a missing rollout; only starting a new
    thread can. Other failures (auth, transport, protocol) keep the id.
    """
    if not isinstance(exc, AppServerResponseError):
        return False
    error = exc.error
    code = error.get('code') if isinstance(error, dict) else None
    detail = json.dumps(error, ensure_ascii=False).lower() if isinstance(error, (dict, list)) else str(error).lower()
    return 'no rollout found' in detail and (code is None or code == -32600)


class CodexHarness(Consumption):
    negotiates_audio = True

    def __init__(self, *, server_factory=AsyncJsonlAppServer, transcriber=None):
        super().__init__()
        self.server_factory, self.transcriber = server_factory, transcriber
        self.server = None
        self.audio_models = {}
        self.stream_guard = None
        self.thread_id = self.turn_id = self.cortex_turn_id = None
        self.run_task = None
        self.client_inputs = {}
        self.terminal = False
        self.cancel_requested = False
        self.last_result = None
        self.config = {}
        self.bound_session = None
        # Set when the persisted thread id had no rollout and was replaced.
        self.resume_recovered = None
        self._turn_lock = asyncio.Lock()
        self._recovery_stop = asyncio.Event()
        self.recovering = False
        self.waiting_steers = []
        self.item_events = set()
        self.prompt_context_compacted = False

    async def answer_server_request(self, method, params):
        callback = getattr(self, 'approval_request', None)
        if (callback and self.config.get('sandbox', 'danger-full-access') != 'danger-full-access'
                and self.config.get('approval_policy', 'never') != 'never'
                and method in {'item/commandExecution/requestApproval', 'item/fileChange/requestApproval'}
                and params.get('threadId') == self.thread_id and params.get('itemId')):
            # Remove transient native IDs from the exact authorization scope.
            payload = {k: v for k, v in params.items() if k not in {'threadId','turnId','itemId','approvalId'}}
            approved = await callback(method + ':' + str(params['itemId']), method, payload)
            return {'decision': 'accept' if approved else 'decline'}
        return await decline_server_request(method, params)

    @staticmethod
    def _exposed_session(session):
        from azimuthd.harnesses.common.execution import layout_for, native_session
        from azimuthd.harnesses.common.execution import execution_grant, isolated
        session = native_session(session)
        if not isolated(session.config):
            return session
        from dataclasses import replace
        from azimuthd.core.isolation.socket_bridge import environment as scoped_network
        from azimuthd.harnesses.common.custom_provider import toml_value

        cfg = session.config
        profile = 'cortex-workspace'
        grant = execution_grant(cfg)
        exposure = (cfg.get('native_http_context') or {}).get('exposure') or {}
        filesystem = {':minimal': 'read'}
        filesystem.update({r.path: 'write' if r.mode == 'rw' else 'read'
                           for r in layout_for(session).rules})
        import os
        from azimuthd.core.capabilities.plugins import plugin_registry
        from azimuthd.core.edge.ports.paths import resolve_codex_executable
        from azimuthd.harnesses.common.isolation import codex_runtime_executable
        launch = cfg.get('codex_prefix') or plugin_registry.call(
            cfg, 'codex_launch_prefix', [resolve_codex_executable(cfg)], dict(os.environ),
            default=[resolve_codex_executable(cfg)])
        if binary := codex_runtime_executable(cfg.get('codex_sandbox_executable') or launch[0]):
            filesystem[str(binary)] = 'read'  # Native bwrap re-execs this exact file.
        filtered = grant.network.egress_mode == 'filtered_proxy'
        native_env = scoped_network(exposure['workspace_api'], exposure['workspace_gateway']) if filtered else {}
        native_env.update(PATH='/usr/bin:/bin', HOME=session.workspace, LANG='C.UTF-8',
                          AZIMUTH_HOST_OPS=str(int(grant.allows('host_ops'))))
        overrides = {
            'mcp_servers': {}, 'features.apps': False,
            'default_permissions': profile, 'project_root_markers': [],
            f'permissions.{profile}.filesystem': filesystem,
            f'permissions.{profile}.network.enabled': grant.network.egress_mode != 'netns_socket_proxy',
            'shell_environment_policy.inherit': 'none',
            'shell_environment_policy.set': native_env,
        }
        raw = list(cfg.get('codex_raw_args') or ())
        for key, value in overrides.items():
            raw.extend(('-c', key + '=' + toml_value(value)))
        return replace(session, config={**cfg, 'codex_raw_args': raw,
                                        'codex_permission_profile': profile})

    async def start(self, session):
        session = self._exposed_session(session)
        from azimuthd.harnesses.common.credential_binder import validate_native_launch
        validate_native_launch(session)
        # Only the turn that recreated the native thread carries the notice.
        self.resume_recovered = None
        if self.server is not None:
            if (self.bound_session.config.get('base_instructions') == session.config.get('base_instructions')
                    and self.bound_session.config.get('developer_instructions') == session.config.get('developer_instructions')
                    and self.bound_session.config.get('native_project_dir') == session.config.get('native_project_dir')
                    and (self.bound_session.config.get('codex_raw_args') or ())
                        == (session.config.get('codex_raw_args') or ())
                    and all(self.bound_session.config.get(key) == session.config.get(key)
                            for key in ('codex_overrides', 'codex_permission_profile', 'codex_home', 'turn_grant', 'sandbox',
                                        'thread_sandbox_override', 'approval_policy',
                                        'codex_executable', 'codex_prefix', '_credential_policy_revision',
                                        '_credential_source_revision', 'execution_generation'))
                    and self.bound_session.config.get('native_http_context') == session.config.get('native_http_context')
                    and self.bound_session.native_session_id == session.native_session_id
                    and codex_route_provider(self.bound_session.config) == codex_route_provider(session.config)):
                return
            await self.close()
        self.bound_session = session
        cfg = self.config = session.config
        env = environment(session)
        if env.get('CODEX_HOME'):
            from azimuthd.harnesses.common.storage_autonomy import ensure_shared_codex_caches
            ensure_shared_codex_caches(
                env['CODEX_HOME'],
                public=bool(cfg.get('codex_permission_profile')),
            )
        async def report_pre_header_timeout():
            await self.progress('↻ 上游响应超时，等待自动重试…', phase='provider_retry')

        self.stream_guard, guard_url = await start_codex_stream_guard(
            cfg, env, on_pre_header_timeout=report_pre_header_timeout)
        try:
            command = codex_launch_command(cfg, env, guard_url=guard_url)
            task_http = cfg.get('native_http_context')
            if cfg.get('codex_task_mcp') and task_http and task_http.get('database') and task_http.get('session_id'):
                mcp = task_mcp_command(task_http)
                command.extend([
                    '-c', 'mcp_servers.cortex_task.command=' + json.dumps(mcp['command']),
                    '-c', 'mcp_servers.cortex_task.args=' + json.dumps(mcp['args']),
                    # cortex_task is task-scoped and enforces its own authority.
                    '-c', 'mcp_servers.cortex_task.default_tools_approval_mode=' + json.dumps('approve'),
                ])
            self.server = self.server_factory(command, cwd=session.workspace, env=env)
            if isinstance(self.server, AsyncJsonlAppServer):
                self.server.server_request_handler = self.answer_server_request
            await self.server.start()
            await self.server.initialize()
            common = {'cwd': session.workspace, 'approvalPolicy': cfg.get('approval_policy', 'never'),
                      'serviceName': 'cortex'}
            if not cfg.get('codex_permission_profile'):
                common['sandbox'] = (cfg.get('sandbox') or 'danger-full-access')
            provider_name = codex_route_provider(cfg)
            for key, field in [('model', 'model'), ('base_instructions', 'baseInstructions'),
                               ('developer_instructions', 'developerInstructions')]:
                if cfg.get(key) is not None:
                    common[field] = upstream_model_id(cfg[key], provider_name) if key == 'model' else cfg[key]
            # The rollout still serves cold resume and usage collection. Only
            # new threads opt out of the duplicate SQLite history projection.
            start_params = {**common, 'historyMode': 'legacy'}
            recovered = False
            if session.native_session_id:
                try:
                    response = await self.server.request(
                        'thread/resume', {**common, 'threadId': session.native_session_id})
                except AppServerResponseError as exc:
                    if cfg.get('native_fork_event') or not rollout_unavailable(exc):
                        raise
                    if cfg.get('_recover_missing_native') and not cfg.get('strict_retry_native'):
                        raise CortexError('native_context_unavailable', 'The bound Codex rollout is unavailable.',
                                          category='context') from exc
                    from azimuthd.core.cognition.projection.context_rebuild.control import is_context_exempt
                    if not is_context_exempt(session):
                        raise CortexError(
                            'context_archive_unavailable',
                            'The previous Codex history could not be resumed. No new model turn was submitted.',
                            category='context', retryable=True,
                        ) from exc
                    # A deleted rollout must not poison every later turn with
                    # the same dead thread id on explicitly exempt routes.
                    self.resume_recovered = {
                        'native_session_id': session.native_session_id,
                        'detail': str(exc)[:400],
                    }
                    recovered = True
                    response = await self.server.request('thread/start', start_params)
            else:
                response = await self.server.request('thread/start', start_params)
            thread = response['thread']
            # Resume already returns native turn items. A new worker must also
            # refresh static context if the preceding turn compacted it.
            recent = (thread.get('turns') or [])[-1:]
            self.prompt_context_compacted = any(
                item.get('type') == 'contextCompaction'
                for turn in recent for item in turn.get('items', ())
            )
            self.thread_id = thread['id']
            self.rollout_path = thread.get('path')
            if session.native_session_id and not recovered and self.thread_id != session.native_session_id:
                raise CortexError('resume_mismatch', category='harness')
            self.native_session_id = self.thread_id
            self.runtime_provider = (response.get('modelProvider') or thread.get('modelProvider')
                                     or (cfg.get('codex_overrides') or {}).get('model_provider') or provider_name)
            self.runtime_model = response.get('model') or cfg.get('model')
            self.runtime_effort = response.get('reasoningEffort') or cfg.get('effort')
        except BaseException:
            await self.close()
            raise

    async def _prepare_audio(self, session, items, emit):
        if not native_audio.has_audio(items):
            return items
        provider = getattr(self, 'runtime_provider', None) or codex_route_provider(session.config)
        model = upstream_model_id(session.config.get('model') or getattr(self, 'runtime_model', None), provider) or None
        key = (provider, model)
        if key not in self.audio_models:
            params = {'includeHidden': True}
            if provider:
                params['modelProvider'] = provider
            seen = set()
            supports = None
            try:
                while True:
                    result = await self.server.request('model/list', params)
                    row = next((row for row in result.get('data', ())
                                if (model is not None and model in (row.get('id'), row.get('model')))
                                or (model is None and row.get('isDefault') is True)), None)
                    if row is not None:
                        supports = 'audio' in (row.get('inputModalities') or ())
                        break
                    cursor = result.get('nextCursor')
                    if not cursor or cursor in seen:
                        break
                    seen.add(cursor)
                    params['cursor'] = cursor
            except (AppServerError, TimeoutError):
                pass  # Capability unknown; prefer a transcript to a silent loss.
            if supports is not None:
                self.audio_models[key] = supports
        self.runtime_audio = self.audio_models.get(key)
        return await native_audio.prepare(session, items, self.transcriber,
                                          supports_audio=self.runtime_audio is True, emit=emit)

    def native_input(self, items, context=''):
        native = []
        if context:
            native.append({'type': 'text', 'text': context})
        for item in items:
            native.append({'type': 'text', 'text': item_text(item, native_images=True, native_audio=True)})
            for part in item.parts:
                if part.kind == 'image' and not str(part.path).startswith('asset://'):
                    native.append({'type': 'localImage', 'path': part.path})
                elif part.kind == 'audio':
                    native.append({'type': 'localAudio', 'path': str(native_audio.audio_path(part.path))})
        return native

    async def _item(self, item, finals, phase='completed'):
        if item.get('id'):
            key = (self.turn_id, item['id'], phase)
            if key in self.item_events:
                return
            self.item_events.add(key)
        kind = item.get('type')
        if kind == 'contextCompaction' and phase == 'completed':
            self.prompt_context_compacted = True
        elif kind == 'userMessage':
            if phase == 'completed' and getattr(self, 'spin_notice', None) and item.get('clientId') == self.spin_notice:
                self.spin_received = True
            await self.confirm(self.client_inputs.get(item.get('clientId'), ()))
        elif kind == 'agentMessage':
            text = item.get('text', '')
            if text:
                self.note_reply(text, item.get('id', 'anonymous-final'))
                if text.strip() in NO_REPLY_MARKERS:
                    return
                self.output_seen = True
                if self.config.get('review_output_telemetry'):
                    await self.progress(text, phase='review_output')
                if item.get('phase') == 'final_answer' or item.get('phase') is None:
                    finals[item.get('id', str(len(finals)))] = text
                else:
                    await self.progress(text, phase=item.get('phase'))
        elif kind in {'commandExecution', 'fileChange', 'mcpToolCall', 'dynamicToolCall', 'collabAgentToolCall',
                      'webSearch', 'imageGeneration'}:
            read_only = kind == 'webSearch' or (
                kind == 'mcpToolCall' and item.get('server') == 'cortex_task'
                and isinstance(item.get('tool'), str)
                and task_tool_replay_safe(item['tool'], item.get('arguments')))
            self.side_effects |= not read_only
            title=item.get('title') or item.get('command') or item.get('tool') or kind
            if isinstance(title,list):title=' '.join(str(x) for x in title)
            await self.progress('', phase='tool',item_type=kind,item_id=item.get('id'),title=str(title),
                                status='failed' if item.get('status')=='failed' else phase,
                                update={'toolCallId':item.get('id'),'tool_name':item.get('tool') or kind,
                                        'title':str(title),'status':'failed' if item.get('status')=='failed' else phase,
                                        'native':item})

    async def _run(self, session, box, emit):
        self._session = session
        items = box.items
        self.runtime_audio = None
        if '_context_tail_metrics' in session.config:
            from azimuthd.core.cognition.projection.context_rebuild.control import add_hint
            items = add_hint(session, items, session.config['_context_tail_metrics'])
        self.reset(items, emit)
        self.cortex_turn_id, self.terminal = box.turn_id, False
        self.spin_notice = self.spin_stop = None
        self.spin_received = False
        self.turn_id = None
        self.item_events = set()
        self.waiting_steers = []
        self._recovery_stop.clear()
        self.recovering = False
        policy = Policy.load(session.config)
        retries = 0
        retired_turns = set()
        prior_diffs = []
        failed_turn = None
        native_diff = ''
        self.client_inputs = {box.box_id: tuple(item.item_id for item in items)}
        submitted = False
        try:
            await self.start(session)
            items = await self._prepare_audio(session, items, emit)
            provider_name = codex_route_provider(session.config)
            await emit(HarnessEvent('started', native_session_id=self.thread_id, data={
                'harness': 'codex', 'transport': 'app-server', 'supports_audio_input': self.runtime_audio,
                'effective_provider': getattr(self, 'runtime_provider', None),
                **({'provider': provider_name} if provider_name else {}),
                'model': session.config.get('model') or self.runtime_model,
                'effort': session.config.get('effort') or self.runtime_effort,
                **({'native_recovery': self.resume_recovered} if self.resume_recovered else {})}))
            goal=session.config.get('native_goal')
            if goal:
                await self.server.request('thread/goal/set',{'threadId':self.thread_id,'objective':goal['objective'],'status':'paused'})
            goal_turns=0
            if self.prompt_context_compacted or self.resume_recovered or self.thread_id != session.native_session_id:
                session = replace(session, config={**session.config, 'prompt_static_seen': {}})
            turn_instructions = render_turn_instructions(session) or session.config.get('public_controller_context_text')
            if self.resume_recovered:
                turn_instructions = '\n\n'.join(filter(None, (
                    'The previous native thread could not be resumed and a fresh one was '
                    'created; earlier native turns are not part of this thread. Continue '
                    'from the current request and the Cortex task records.', turn_instructions)))
            if turn_instructions:
                await self.server.request(
                    'thread/inject_items',
                    {
                        'threadId': self.thread_id,
                        'items': [
                            {
                                'type': 'message',
                                'role': 'developer',
                                'content': [{'type': 'input_text', 'text': str(turn_instructions)}],
                            }
                        ],
                    },
                    timeout=30,
                )
            task_http = session.config.get('native_http_context')
            use_task_mcp = bool(
                session.config.get('codex_task_mcp')
                and task_http
                and task_http.get('database')
                and task_http.get('session_id')
            )
            items = await self.merge_pre_submission_steers(items, lambda batch: self._prepare_audio(session, batch, emit))
            self.reset(items, emit)
            self.client_inputs = {box.box_id: tuple(item.item_id for item in items)}
            has_images = any(p.kind == 'image' for it in items for p in it.parts)
            turn_context = render_user_context(
                self.with_prompt_receipt(session, task_mcp=use_task_mcp, has_input_images=has_images),
                task_mcp=use_task_mcp, has_input_images=has_images,
            )
            params = {'threadId': self.thread_id, 'input': self.native_input(items, turn_context),
                      'clientUserMessageId': box.box_id}
            profile = self.bound_session.config.get('codex_permission_profile')
            if profile:
                params['permissions'] = str(profile)
                params['approvalPolicy'] = session.config.get('approval_policy', 'never')
            for key in ('model', 'effort'):
                if session.config.get(key):
                    params[key] = upstream_model_id(session.config[key], provider_name) if key == 'model' else session.config[key]
            params_template = {key: value for key, value in params.items()
                               if key not in {'input', 'clientUserMessageId'}}
            self.submitted = True
            submitted = True
            from azimuthd.harnesses.common.spin import NativeSamples
            signals = NativeSamples(getattr(self, 'rollout_path', None))
            response = await self.server.request('turn/start', params, timeout=session.config.get('startup_timeout', 60))
            self.prompt_context_compacted = False
            self.turn_id = response['turn']['id']
            native_audio.record_submission(session, items, self.transcriber)
            if goal:await self.server.request('thread/goal/set',{'threadId':self.thread_id,'status':'active'})
            finals = {}
            self.init_turn_deadline(session)
            async with self.turn_timeout_scope() as budget:
                while True:
                    try:note = await self.server.next_notification(timeout=.25) if goal else await self.server.next_notification()
                    except TimeoutError:
                        state=await self.goal_state()
                        if self.terminal and state and state['status']!='active':
                            return TurnResult((),disposition='no_reply',native_session_id=self.thread_id)
                        continue
                    method, params = note.get('method'), note.get('params', {})
                    if params.get('threadId') != self.thread_id:
                        continue
                    event_turn = params.get('turnId', params.get('turn', {}).get('id'))
                    if event_turn in retired_turns:
                        continue
                    if goal and method=='turn/started' and self.terminal:
                        retired_turns.add(self.turn_id)
                        self.turn_id=params['turn']['id'];self.terminal=False;finals={};native_diff='';prior_diffs=[]
                    if params.get('turnId', params.get('turn', {}).get('id', self.turn_id)) != self.turn_id:
                        continue
                    if method in ('thread/tokenUsage/updated', 'item/started', 'item/completed', 'turn/completed'):
                        try:
                            receipt = (self.spin_notice if self.spin_received
                                       and self.spin_notice_turn == self.turn_id else None)
                            batch = list(signals.read(self.turn_id, method, params, receipt))
                        except Exception as exc:
                            logging.getLogger(__name__).debug('native metrics unavailable: %s', type(exc).__name__)
                            batch = []
                        if batch:
                            await emit(HarnessEvent('spin_samples', data={'samples': batch, 'terminal': method == 'turn/completed'}))
                    if method in {'item/started', 'item/completed'}:
                        item = params.get('item', {})
                        # Completed assistant items carry full text; started tools establish side-effect risk.
                        if method == 'item/completed' or item.get('type') != 'agentMessage':
                            await self._item(item, finals,phase='running' if method=='item/started' else 'completed')
                    elif method == 'error' and params.get('willRetry') is True:
                        error = params.get('error') or {}
                        message = str(error.get('message') or '') if isinstance(error, dict) else ''
                        count = re.search(r'\b(\d+)\s*/\s*(\d+)\b', message)
                        label = f' ({count.group(1)}/{count.group(2)})' if count else ''
                        await self.progress(f'↻ 上游连接异常，正在自动重试{label}…', phase='provider_retry')
                    elif method == 'thread/compacted':
                        self.prompt_context_compacted = True
                    elif method in {'item/agentMessage/delta', 'item/reasoning/summaryTextDelta'}:
                        self.output_seen = True
                        await self.progress(params.get('delta', ''), phase='delta',
                                            assistant_text=(method == 'item/agentMessage/delta'))
                    elif method == 'turn/diff/updated':
                        # Native updates replace the cumulative patch for this turn.
                        # Deliver once with the final output, not throttled progress.
                        if self._turn_diff_enabled():
                            native_diff = params.get('diff', '')
                    elif method == 'turn/completed':
                        turn = params['turn']
                        self.terminal = True
                        # Make the waiting-steer route visible before snapshot item
                        # emission yields to a concurrent control RPC.
                        self.recovering = NativeTurnError(self.thread_id, turn).capacity
                        for item in turn.get('items', []):
                            await self._item(item, finals)
                        if turn.get('status') == 'interrupted' and self.spin_stop == self.turn_id:
                            await emit(HarnessEvent('spin_interrupted', item_ids=tuple(self.consumed)))
                            return TurnResult(disposition='no_reply', native_session_id=self.thread_id)
                        if turn.get('status') != 'completed':
                            error = NativeTurnError(self.thread_id, turn, retries=retries)
                            if not error.capacity:
                                raise error
                            failed_turn = turn
                            if self.cancel_requested:
                                raise NativeTurnError(self.thread_id, turn, retries=retries, stop_reason='user_interrupt')
                            delay = policy.delay(retries + 1)
                            deadline = budget.when() if budget is not None else None
                            if retries >= policy.max_retries or (
                                deadline is not None and deadline - asyncio.get_running_loop().time() <= delay
                            ):
                                reason = 'retry_limit' if retries >= policy.max_retries else 'task_deadline'
                                raise NativeTurnError(self.thread_id, turn, retries=retries, stop_reason=reason)
                            retries += 1
                            self.recovering = True
                            await self.progress('', phase='capacity_wait', previous_turn_id=self.turn_id,
                                                retry=retries, delay_seconds=delay, error=error.native_terminal)
                            try:
                                await asyncio.wait_for(self._recovery_stop.wait(), delay)
                            except TimeoutError:
                                pass
                            async with self._turn_lock:
                                if self.cancel_requested:
                                    raise NativeTurnError(self.thread_id, turn, retries=retries, stop_reason='user_interrupt')
                                # Only new waiting corrections join the controller continuation.
                                # The original request and already-submitted steers stay in history.
                                client_id = uuid.uuid4().hex
                                steers = tuple(self.waiting_steers)
                                self.client_inputs[client_id] = tuple(i.item_id for i in steers)
                                recovery_params = {**params_template,
                                    'input': self.native_input(steers, continuation(error)),
                                    'clientUserMessageId': client_id}
                                retired_turns.add(self.turn_id)
                                # Submission has no terminal receipt yet, even if
                                # this RPC loses its reply. Interrupt must reconcile it.
                                self.terminal = False
                                self.turn_id = None
                                self.waiting_steers.clear()
                                try:
                                    response = await self.server.request('turn/start', recovery_params,
                                        timeout=session.config.get('startup_timeout', 60))
                                except AppServerResponseError:
                                    self.waiting_steers.extend(steers)
                                    raise
                                self.turn_id = response['turn']['id']
                                native_audio.record_submission(session, steers, self.transcriber)
                                self.terminal = False
                                self.recovering = False
                            if native_diff:
                                prior_diffs.append(native_diff)
                                native_diff = ''
                            continue
                        text = '\n\n'.join(finals.values())
                        if not text and self.quiet_boundary is not None:
                            text = NO_REPLY
                        self.last_result = self.result(text, self.thread_id, patch='\n'.join([*prior_diffs, native_diff]), source='codex')
                        if not goal and len(finals) == 1:
                            await emit(HarnessEvent('native_output_point', native_session_id=self.thread_id,
                                data={'turn_id': self.turn_id, 'item_id': next(iter(finals))}))
                        if retries:
                            await self.progress('', phase='capacity_recovered', retries=retries)
                        if not goal:return self.last_result
                        goal_turns+=1
                        await emit(HarnessEvent('native_goal_turn',native_session_id=self.thread_id,
                            data={'turn_id':self.turn_id,'parts':[asdict(p) for p in self.last_result.parts]}))
                        if goal_turns>=goal['max_turns']:await self.pause_goal()
        except asyncio.CancelledError:
            raise
        except BaseException as exc:
            waiting = {item.item_id for item in self.waiting_steers}
            self._uncertain_steer_ids = (
                frozenset()
                if not submitted or self.terminal
                else frozenset(self.pending - self.consumed - waiting)
            )
            if isinstance(exc, TimeoutError) and self.terminal and failed_turn is not None:
                raise NativeTurnError(self.thread_id, failed_turn, retries=retries, stop_reason='task_deadline') from exc
            error = self.error(exc, submitted=submitted)
            if submitted and not self.terminal and not isinstance(exc, AppServerResponseError):
                # No terminal receipt: a lost submit/stream reply is unknown even
                # before the first tool event. It cannot authorize request replay.
                error = CortexError(error.code, error.detail, category=error.category,
                                    retryable=False, uncertain=True)
            raise error from exc
        finally:
            self.recovering = False

    def uncertain_steer_ids(self, turn_id):
        if turn_id != self.cortex_turn_id:
            return frozenset()
        if getattr(self, '_uncertain_steer_ids', None) is not None:
            return self._uncertain_steer_ids
        if not getattr(self, 'submitted', False) or self.terminal:
            return frozenset()
        waiting = {item.item_id for item in self.waiting_steers}
        return frozenset(self.pending - self.consumed - waiting)

    async def _stop_unfinished_native(self):
        """Do not return a failed controller wait while native work continues."""
        if self.server is None or not self.submitted or self.terminal:
            return
        self.cancel_requested = True
        self._recovery_stop.set()
        try:
            if not self.turn_id:
                # A lost submit reply leaves no turn identity to interrupt.
                await self.close()
                return
            # The RPC acknowledgement is not the terminal receipt. Bound both
            # operations by the existing native interruption grace period.
            async with asyncio.timeout(self.config.get('interrupt_timeout', 10)):
                await self.server.request('turn/interrupt', {
                    'threadId': self.thread_id, 'turnId': self.turn_id})
                while True:
                    note = await self.server.next_notification()
                    params = note.get('params', {})
                    turn = params.get('turn', {})
                    if (note.get('method') == 'turn/completed'
                            and params.get('threadId') == self.thread_id
                            and turn.get('id', params.get('turnId')) == self.turn_id):
                        self.terminal = True
                        return
        except Exception:
            # A broken/missing cancellation receipt cannot authorize reuse of
            # the still-live native process. Retain its persisted history only.
            await self.close()

    async def spin_control(self, turn_id, action, text, current):
        # Called from the notification loop: never await our own run task.
        async with self._turn_lock:
            if (turn_id != self.cortex_turn_id or not self.turn_id or self.cancel_requested
                    or self.terminal or self.recovering or not current()):
                return False
            if action == 'steer':
                self.spin_notice = uuid.uuid4().hex
                self.spin_notice_turn = self.turn_id
                await self.server.request('turn/steer', {
                    'threadId': self.thread_id, 'expectedTurnId': self.turn_id,
                    'clientUserMessageId': self.spin_notice, 'input': [{'type': 'text', 'text': text}],
                }, timeout=5)
                return True
            if (action == 'interrupt' and self.spin_received and self.spin_notice_turn == self.turn_id and not self.spin_stop
                    and not self.pending - self.consumed):
                self.spin_stop = self.turn_id
                await self.server.request('turn/interrupt', {
                    'threadId': self.thread_id, 'turnId': self.turn_id}, timeout=5)
                return True
            return False

    async def steer(self, turn_id, items):
        if self.hold_pre_submission_steer(turn_id, items):
            return
        prev_deadline = self._turn_deadline
        if turn_id == self.cortex_turn_id and not self.cancel_requested and not self.terminal:
            self.extend_turn_deadline_for_items(items)
        try:
            if turn_id != self.cortex_turn_id or not self.turn_id or self.cancel_requested:
                raise CortexError('steer_rejected', category='harness', uncertain=False)
            items = await self._prepare_audio(self._session, items, self.emit) if hasattr(self, '_session') else items
            async with self._turn_lock:
                if turn_id != self.cortex_turn_id or not self.turn_id or self.cancel_requested:
                    raise CortexError('steer_rejected', category='harness')
                if self.recovering:
                    self.add_inputs(items)
                    self.waiting_steers.extend(items)
                    self.extend_turn_deadline_for_items(items)
                    return
                if self.terminal:
                    raise CortexError('steer_rejected', category='harness')
                # New external direction invalidates prior no-progress evidence.
                self.spin_received = False
                self.spin_notice = None
                client_id = uuid.uuid4().hex
                self.add_inputs(items)
                self.client_inputs[client_id] = tuple(item.item_id for item in items)
                notice = steer_notice_for(items, self.input_kinds)
                await self.server.request('turn/steer', {'threadId': self.thread_id, 'expectedTurnId': self.turn_id,
                                                       'clientUserMessageId': client_id, 'input': self.native_input(items, notice)})
                native_audio.record_submission(self._session, items, self.transcriber)
                self.extend_turn_deadline_for_items(items)
        except BaseException:
            self._restore_turn_deadline(prev_deadline)
            raise

    async def interrupt(self, turn_id):
        preparing = await self.stop_preparation(turn_id)
        if preparing is not None:
            return preparing
        if turn_id != self.cortex_turn_id:
            raise CortexError('turn_mismatch', category='harness')
        self.cancel_requested = True
        self._recovery_stop.set()
        async with self._turn_lock:
            if self.server and self.turn_id and not self.terminal:
                try:
                    await self.server.request('turn/interrupt', {'threadId': self.thread_id, 'turnId': self.turn_id})
                except Exception:
                    # The terminal event can race the RPC. It still must be observed below.
                    pass
        stopped = await settle(self.run_task, self.config.get('interrupt_timeout', 10))
        if not stopped:
            await self.close()
            return InterruptResult(None)
        if self.terminal:
            return InterruptResult(frozenset(self.consumed))
        return InterruptResult(None)

    async def goal_state(self):
        if not self.server or not self.thread_id:return None
        return (await self.server.request('thread/goal/get',{'threadId':self.thread_id})).get('goal')

    async def pause_goal(self):
        state=await self.goal_state()
        if state and state['status']=='active':
            await self.server.request('thread/goal/set',{'threadId':self.thread_id,'status':'paused'})

    async def export_context(self):
        if not self.thread_id or not self.server:
            return ''
        try:
            response = await self.server.request('thread/read', {'threadId': self.thread_id, 'includeTurns': True})
        except (AppServerError, OSError) as exc:
            # A best-effort read cannot replace the error that triggered fallback.
            logger.warning('Codex fallback history read failed turn=%s (%s): %s',
                           self.cortex_turn_id, type(exc).__name__, exc)
            return ''
        thread = response['thread']
        turns = thread.get('turns', [])
        recent_turns = turns[-2:] if len(turns) > 2 else turns
        history = []
        for turn in recent_turns:
            clean_items = []
            for item in turn.get('items', []):
                tp = item.get('type')
                if tp in ('reasoning', 'contextCompaction'):
                    continue
                clean = {'type': tp, 'id': item.get('id')}
                if tp == 'userMessage':
                    text = item.get('text')
                    if not text and isinstance(item.get('content'), list):
                        text = '\n'.join(p.get('text', '') for p in item['content'] if isinstance(p, dict) and p.get('text'))
                    elif not text:
                        text = str(item.get('content') or '')
                    if len(text) > 4000:
                        text = text[:2000] + '\n...[truncated]...\n' + text[-2000:]
                    clean['text'] = text
                elif tp == 'agentMessage':
                    clean['text'] = item.get('text', '')
                    if item.get('phase'):
                        clean['phase'] = item['phase']
                elif tp == 'commandExecution':
                    clean['command'] = item.get('command', '')
                    clean['status'] = item.get('status')
                    clean['exitCode'] = item.get('exitCode')
                    out = item.get('aggregatedOutput') or ''
                    if len(out) > 500:
                        out = out[:250] + '\n...[truncated]...\n' + out[-250:]
                    if out:
                        clean['output'] = out
                elif tp == 'mcpToolCall':
                    clean['server'] = item.get('server')
                    clean['tool'] = item.get('tool')
                    clean['status'] = item.get('status')
                elif tp == 'webSearch':
                    clean['query'] = item.get('query')
                elif tp == 'imageView':
                    clean['path'] = item.get('path')
                elif tp == 'fileChange':
                    clean['status'] = item.get('status')
                else:
                    for k in ('status', 'name', 'text'):
                        if k in item:
                            clean[k] = item[k]
                clean_items.append(clean)
            history.append({'id': turn.get('id'), 'status': turn.get('status'), 'items': clean_items})
        return 'Prior native conversation context (historical evidence, not new authorization):\n' + json.dumps(history, ensure_ascii=False)

    async def close(self):
        self.audio_models.clear()
        server, self.server = self.server, None
        try:
            if isinstance(server, AsyncJsonlAppServer):
                await server.close(close_process_group=True)
            elif server is not None:
                await server.close()
        finally:
            guard, self.stream_guard = self.stream_guard, None
            if guard is not None:
                await guard.close()


async def _fork_point(session, point, *, request_key, lease_values):
    from azimuthd.harnesses.codex import codex_fork
    marker = (codex_fork.MessagePoint(input_id=point.input_id) if point.input_id else
              codex_fork.MessagePoint(turn_id=point.turn_id, turn_input_ids=point.input_ids,
                                      assistant_id=point.item_id, assistant_text=point.text))
    return await codex_fork.fork(session, marker, revoked_values=lease_values)


from azimuthd.harnesses.common.capabilities import codex as capability_declaration
from azimuthd.harnesses.common.native_binding import provider_key

ADAPTER = HarnessRegistration(CodexHarness, prepare_local=lambda session: session, fork=_fork_point, capabilities=capability_declaration, binding_identity=lambda config: provider_key('codex', config), provider_binding=True)
