"""Turn-local context, task authorization and output staging.

Reloaded only between runs; persistent native harness state lives in runner.
"""
from azimuthd.core.egress import Egress
from dataclasses import asdict, replace
import asyncio
import json
import logging
import re
import time
from .contracts import CortexError, InputBox, InputItem, Part, Target, TurnResult
from .egress.ledger_retry import retry_sqlite_write
from .instruction_sources import refresh_base
from .provider_refusal import CONTENT_REFUSAL_CODES, NATIVE_POLICY_REFUSAL_TEXT
from azimuthd.tools.environment import discard_env, env_value, mirror_env
from azimuthd.core.task_response import NO_REPLY_MARKERS
from azimuthd.core.provider_refusal import is_content_refusal
from .provider_refusal import (
    PROMPT_SAFETY_REFUSAL_TEXT,
    content_safety_refusal_kind,
    translate_content_safety_refusal,
)
from .harness_registry import turn_policy
from .runner import box_from_dict, part_from_dict, turn_start_error
from .runtime.control import register
from .store import TURN_LEASE_GRACE_SECONDS


log = logging.getLogger(__name__)


async def _renew_unlimited_turn_lease(store, turn_id):
    while True:
        await asyncio.sleep(TURN_LEASE_GRACE_SECONDS / 3)
        try:
            if not await retry_sqlite_write(store, store.extend_lease, turn_id):
                return
        except Exception:
            # A ledger outage is not an execution deadline. Try again while
            # this worker is still running the turn.
            log.exception('Could not renew the task lease for turn %s', turn_id)


async def _maybe_midturn_nudge(harness_root, workspace, *, announce_in_reply: bool = True):
    return await turn_policy()._maybe_midturn_nudge(harness_root, workspace, announce_in_reply=announce_in_reply)


def _has_pending_inbox(store, session_id: str) -> bool:
    try:
        row = store.db.execute(
            "SELECT 1 FROM inbox WHERE session_id=? AND turn_id IS NULL AND state IN ('queued','ready','staged','preparing') LIMIT 1",
            (session_id,),
        ).fetchone()
        return bool(row)
    except Exception:
        return False


def _is_background_scoped_item(source_context: dict) -> bool:
    return bool(
        source_context.get('caller_service')
        or str(source_context.get('execution_scope') or '').startswith(('incident:', 'companion:'))
    )


def _turn_notice_items(box, store=None) -> tuple[tuple[str, dict], ...]:
    """Collect (kind, source_context) for all inputs belonging to this turn.

    Combines initial box.items with inbox rows currently bound to box.turn_id,
    excluding pre-consumption steer_rejected rows deferred to a later turn.
    """
    by_id: dict[str, tuple[str, dict]] = {}
    anonymous: list[tuple[str, dict]] = []
    for item in (getattr(box, 'items', ()) or ()):
        kind = str(getattr(item, 'kind', '') or '')
        sctx = getattr(item, 'source_context', None) or {}
        item_id = getattr(item, 'item_id', None)
        if item_id:
            by_id[str(item_id)] = (kind, sctx if isinstance(sctx, dict) else {})
        else:
            anonymous.append((kind, sctx if isinstance(sctx, dict) else {}))
    turn_id = getattr(box, 'turn_id', None)
    if store is not None and turn_id:
        try:
            rows = store.db.execute(
                'SELECT item_id, kind, disposition, source_context FROM inbox WHERE turn_id=?',
                (turn_id,),
            ).fetchall()
        except Exception:
            rows = ()
        for row in rows:
            if row['disposition'] == 'steer_rejected':
                by_id.pop(str(row['item_id']), None)
                continue
            raw_ctx = row['source_context']
            try:
                sctx = json.loads(raw_ctx) if isinstance(raw_ctx, str) and raw_ctx else (raw_ctx if isinstance(raw_ctx, dict) else {})
            except ValueError:
                sctx = {}
            by_id[str(row['item_id'])] = (str(row['kind'] or ''), sctx if isinstance(sctx, dict) else {})
    return tuple(by_id.values()) + tuple(anonymous)


def _confirmed_quota_outage_notice(error: dict | None, items) -> bool:
    """Keep one notice for a C2C/scheduled thread whose pinned route is out for hours.

    Background C2C failures normally stay silent (wakeups, retries), but a confirmed
    provider quota refusal whose reset outlasts same-turn backoff means the thread's
    scheduled work will not happen until that reset; staying silent hides it.
    Service-scoped callers (incident/companion/caller_service) keep their own channels.
    """
    error = error or {}
    if (error.get('uncertain', True)
            or error.get('code') not in {'quota_exhausted', 'capacity_unavailable'}):
        return False
    if any(_is_background_scoped_item(sctx) for _kind, sctx in items):
        return False
    return turn_policy().quota_outage(error, items)


def _suppress_channel_error_notice(session, box, error: dict | None = None, *, store=None) -> bool:
    """Suppress IM channel error text spam for background/companion scopes and public-group system alerts.

    Ordinary interactive user sessions keep honest, escaped user-visible failure
    notices and ❌ reactions when all safe internal recovery paths are exhausted.
    A provider content-safety refusal is an answer to the user rather than a
    system fault, so even a public group gets one honest notice for it.
    """
    cfg = session.config
    error = error or {}
    code = str(error.get('code') or '')
    refusal = (code.lower() in CONTENT_REFUSAL_CODES
               or is_content_refusal(code) or is_content_refusal(error.get('detail')))
    if cfg.get('observation') or cfg.get('companion') or cfg.get('caller_service') or 'managed_capabilities' in cfg:
        return True
    scope = str(cfg.get('execution_scope') or '')
    if scope.startswith(('incident:', 'companion:')):
        return True
    if str(session.session_id or '').startswith('companion:'):
        return True
    items = _turn_notice_items(box, store=store)
    if items:
        has_interactive_user = any(
            kind == 'user' and not _is_background_scoped_item(sctx)
            for kind, sctx in items
        )
        if not has_interactive_user and not _confirmed_quota_outage_notice(error, items):
            from .platform_registry import behavior
            return not behavior(session.target.platform, 'show_background_turn_error',
                                session, box, error, store, default=False)
    if code in {'interrupted', 'canceled', 'inactive_turn'}:
        return True
    if refusal:
        return False
    if cfg.get('public') or cfg.get('semi_public'):
        return True
    return False


from .error_presentation import _ERROR_URL_RE, format_channel_error_notice as _format_channel_error_notice


def _format_fallback_notice(data: dict) -> str:
    """Explain an automatic downgrade with the failure that caused it."""
    previous = str(data.get('from') or '首选后端')
    selected = str(data.get('to') or '备用后端')
    code = str(data.get('code') or 'provider_unavailable').strip()
    detail = turn_policy().strip_retry_banners(str(data.get('detail') or '')).strip()
    if code == 'model_unavailable':
        detail = '供应方拒绝了所选模型，或该模型当前不可用。'
    elif code == 'quota_exhausted':
        detail = '上游模型额度已用尽。'
    elif code == 'authentication_required':
        detail = '上游凭据缺失、失效或被拒绝。'
    detail = _ERROR_URL_RE.sub(lambda m: m.group(1) or '', detail).strip()

    def labelled(backend, model):
        model = str(model or '').strip()
        return f'{backend}' + (f'（{model}）' if model else '')

    original = labelled(previous, data.get('from_model'))
    backup = labelled(selected, data.get('to_model'))
    if data.get('from_cooldown'):
        text = f'⚠️ 自动降级：{original} 命中既有共享冷却（本次未向原模型发起请求），本任务已改用 {backup}。'
        source = ' / '.join(str(data[key]) for key in ('trigger_provider', 'trigger_model', 'trigger_launcher')
                            if data.get(key))
        failed_at = data.get('failed_at')
        timestamp = (time.strftime('%m-%d %H:%M', time.localtime(failed_at))
                     if isinstance(failed_at, (int, float)) and failed_at > 0 else None)
        text += f'\n冷却域：{data.get("cooldown_domain") or "未知"}；记录原因：{code}'
        if source or timestamp:
            text += f'；触发来源：{source or "未记录"}' + (f'（{timestamp}）' if timestamp else '')
        text += '。'
    else:
        text = f'⚠️ 自动降级：{original} 本次调用失败（{code}），本任务已改用 {backup}。'
        if detail and detail != code:
            text += f'\n失败原因：{detail}'
    until = data.get('until')
    if isinstance(until, (int, float)) and until > time.time():
        # Weekly quota buckets can cool for days; show the date, and say what
        # actually happens: cooling routes are skipped until one probe succeeds.
        fmt = '%H:%M' if until - time.time() < 20 * 3600 else '%m-%d %H:%M'
        text += (f'\n故障冷却预计到 {time.strftime(fmt, time.localtime(until))}；'
                 '冷却结束后，下次请求会尝试恢复原模型。')
    else:
        text += '\n原模型设置保留，下一轮会先重试原后端。'
    return text


def _sanitize_turn_result(session, result: TurnResult) -> TurnResult:
    """Strip leaked AGY retry banners and translate raw content-safety refusals before staging."""
    if result.disposition != 'reply' or not result.parts:
        return result
    is_observation = bool(session.config.get('observation'))
    new_parts = []
    saw_text_part = False
    for part in result.parts:
        if part.kind in {'text', 'markdown'}:
            saw_text_part = True
            cleaned = turn_policy().strip_retry_banners(part.text or '').lstrip('\r\n').rstrip()
            if content_safety_refusal_kind(cleaned) is not None:
                if is_observation:
                    return replace(result, disposition='no_reply', parts=())
                cleaned = translate_content_safety_refusal(cleaned) or cleaned
            elif turn_policy().is_system_banner(cleaned):
                cleaned = ''
            cleaned = cleaned.lstrip('\r\n').rstrip()
            if cleaned.strip():
                new_parts.append(replace(part, text=cleaned) if cleaned != part.text else part)
        else:
            new_parts.append(part)
    if saw_text_part and not new_parts:
        return replace(result, disposition='no_reply', parts=())
    return replace(result, parts=tuple(new_parts))

async def _prepare_turn(self,payload):
    box=box_from_dict(payload['box'])
    from .model_selection import apply_choice, dialogue_choice, repair_retired_choice, retired_choice_replacement
    session=self.store.session(box.session_id)
    active=self.store.active_turn(box.session_id)
    if not active or active['turn_id']!=box.turn_id:
        raise CortexError('inactive_turn',category='state')
    if retired_choice_replacement(session):
        session=await retry_sqlite_write(self.store,repair_retired_choice,self.store,session)
    components=self.config.get('components',{}).get(session.target.platform,{})
    table = getattr(self.store, 'event_route_table', None)
    roles = {key: table.data[key] for key in ('model_roles', 'default_fallbacks', 'fallback_rules')
             if key in table.data} if table else {}
    if table:
        from .model_roles import roles_for_target
        roles['model_roles'] = roles_for_target(table.data, session.target.platform, session.target.channel)
        from .instructions.policy_packs import activate_shared_groups
        capabilities = {**session.config.get('prompt_capabilities', {})}
        capabilities['public-groups'] = activate_shared_groups(table)
        session = replace(session, config={**session.config, 'prompt_capabilities': capabilities})
        session = replace(session, config={key: value for key, value in session.config.items()
                                          if key not in ('default_fallbacks', 'fallback_rules')})
    plugins = {'plugins_enabled': self.config['plugins_enabled']} if 'plugins_enabled' in self.config else {}
    session=replace(session,config={**components,**session.config,**roles,**plugins})
    if callable(getattr(table, 'session_policy', None)):
        from .routes import sync_preferred_agy_account
        sync_preferred_agy_account(session.config, table.session_policy(session.target.platform, session.target.channel))
    session=refresh_base(session)
    choice = (dialogue_choice(self.store, session)
              if session.config.get('session_choice') or session.config.get('model_binding') else None)
    if choice:
        from .harness_registry import native_key
        before_choice = session
        session = apply_choice(session, choice)
        session = turn_policy().preserve_reapplied_account(before_choice, session)
        if native_key(before_choice.harness, before_choice.config) != native_key(session.harness, session.config):
            session = replace(session, config={**session.config, 'reapplied_choice_changed_native_route': True})
    from .plugin_registry import call
    session = call(session.config,'scope_execution_session',session,box,default=session)
    if active.get('target'):session=replace(session,target=Target(**__import__('json').loads(active['target'])))
    if 'context_policy' in payload:
        from .context_rebuild.control import with_surface_route
        session = with_surface_route(session, payload['context_policy'])
    self.session=session
    active=getattr(self.harness,'active',None)
    if active is not None and getattr(active,'native_session_id',None)!=session.native_session_id:
        await self.harness.close()
        from .harness_registry import create_session_runner
        from .audio import TurnTranscriber
        self.harness=create_session_runner(session,transcriber_factory=lambda backend:TurnTranscriber(session,backend))
    return box, session, components


async def run(self,payload,emit):
    try:
        box, session, components = await _prepare_turn(self,payload)
    except Exception as exc:
        raise turn_start_error('prepare turn', exc) from exc

    if session.config.get('receipt_bound_input'):
        from .plugin_registry import call
        if call(session.config, 'settle_receipt_bound_input', session, default=False):
            # The producer re-reads the real item from the Inbox. No model,
            # credentials or tool execution is needed to interpret this reply.
            result = TurnResult(disposition='no_reply')
            Egress(self.store).stage_output(box.turn_id, result)
            return asdict(result)
    publisher=None;publisher_task=None;lease_task=None
    projection = None
    projection_sequence = 0
    observer_turn = session.config.get('managed_origin') == 'observer'
    execution_started=False
    capacity_task=None
    fallback_attempts=[]
    from .live_policy import policy_from_config
    from .notices import Notice, notice_projection, project_notice
    from .web_authority import TurnWebAuthorizer, current_web_authorizer
    notice_policy = None
    web_context = current_web_authorizer.set(None)

    def send_notice(kind, code, key, summary, *, default, detail=None):
        notice = Notice(kind, code, box.turn_id, session.target, detail or {})
        return project_notice(self.store, notice, source_session=session.session_id, key=key,
                              projection=notice_projection(session, policy=notice_policy, default=default),
                              summary=summary)

    self.memory.active=True
    try:
        if self.config.get('control_socket') and not observer_turn:
            from .egress.activity import ActivityPublisher
            publisher=ActivityPublisher(self.config['control_socket'],session.session_id,box.turn_id)
            publisher_task=asyncio.create_task(publisher.run())
        if publisher:await publisher.publish({'kind':'lifecycle','phase':'started'})
        from .ingress.service import handle_pending
        effective=box
        session,effective=await handle_pending(self.store,session,effective)
        session=refresh_base(replace(session,config={**components,**session.config}))
        if observer_turn:
            from .observer import lock_observer_session
            session = lock_observer_session(session)
        from .prompts import is_isolated_review, review_session
        review = is_isolated_review(session)
        if review:
            session = review_session(session)
        review_activity = {'tools_started': False, 'substantive_output': False, 'evidence_complete': False}
        native_attempt = None
        turn_started = (self.store.active_turn(session.session_id) or {}).get('started') or time.time()

        async def annotate_context(fields):
            try:
                await retry_sqlite_write(self.store, self.store.annotate_context_decision, box.turn_id, fields)
            except Exception as exc:
                log.debug('turn telemetry write unavailable: %s', type(exc).__name__)

        async def settle_native(result=None, error=None):
            from .context_rebuild.native import EMPTY, observe
            metrics = dict(EMPTY)
            try:
                if native_attempt:
                    route, native_id = native_attempt
                    previous = self.store.db.execute(
                        'SELECT context_decision FROM turns WHERE session_id=? AND native_session_id=? '
                        'AND turn_id!=? AND finished IS NOT NULL AND context_decision IS NOT NULL '
                        'ORDER BY finished DESC LIMIT 1',
                        (session.session_id, native_id, box.turn_id),
                    ).fetchone()
                    metrics = await observe(route, native_id, turn_started, previous=previous,
                                            opening=(rebuild_record or {}).get('native_before_decision'))
            except Exception as exc:
                log.debug('turn native telemetry unavailable: %s', type(exc).__name__)
            if review:
                review_activity['substantive_output'] |= bool(
                    result is not None and result.disposition == 'reply' and result.parts)
                review_activity['evidence_complete'] = bool(
                    result is not None or (error and error.get('native_terminal')
                                           and not error.get('uncertain')))
                metrics['review_activity'] = review_activity
            await annotate_context(metrics)

        notice_policy = policy_from_config({**session.config, **self.config, '_policy_boundary': 'core.notice',
                                           '_policy_target': f'{session.target.platform}:{session.target.channel}',
                                           '_policy_on_demand': True})
        if 'managed_capabilities' in session.config:
            current_web_authorizer.set(TurnWebAuthorizer(
                self.store, notice_policy, session.session_id, box.turn_id))
        capacity_noticed = False

        async def publish_capacity(eta):
            nonlocal capacity_noticed
            if capacity_noticed:
                return
            remaining = max(0, round(eta - time.time()))
            if not remaining:
                return
            from datetime import datetime, timedelta, timezone
            retry_at = datetime.fromtimestamp(eta, timezone(timedelta(hours=8))).strftime('%H:%M:%S')
            began = '是' if review_activity['tools_started'] else '否'
            text = f'独立审阅正在等待同模型容量，预计北京时间 {retry_at}（约 {remaining} 秒后）续试。已开始执行工具：{began}。'
            try:
                await retry_sqlite_write(self.store, send_notice, 'capacity', 'capacity_wait',
                                         'review-capacity:' + box.turn_id, text,
                                         default='local_only' if 'managed_capabilities' in session.config else 'user_summary',
                                         detail={'retry_at': eta, 'tools_started': review_activity['tools_started']})
                capacity_noticed = True
            except Exception as exc:
                log.debug('review capacity notice unavailable: %s', type(exc).__name__)

        async def watch_codex_capacity(route, native_id):
            from .paths import resolve_codex_home
            from .interaction_telemetry import codex_capacity_retry
            while not capacity_noticed:
                eta = await asyncio.to_thread(codex_capacity_retry,
                                              resolve_codex_home(route.config), native_id, turn_started)
                if eta and eta > time.time():
                    await publish_capacity(eta)
                    return
                await asyncio.sleep(2)

        from .context_rebuild import prepare as prepare_rebuild
        rebuild_record=None
        self.session=session
        active=getattr(self.harness,'active',None)
        if active is not None and getattr(active,'native_session_id',None)!=session.native_session_id:
            await self.harness.close()
            from .harness_registry import create_session_runner
            from .audio import TurnTranscriber
            self.harness=create_session_runner(session,transcriber_factory=lambda backend:TurnTranscriber(self.session,backend))
        if session.config.get('turn_executor'):
            from .components import load
            self.execution=load(session.config['turn_executor'])(self.store,self.harness)
            prepare_box=getattr(self.execution,'prepare_box',None)
            if prepare_box and effective.items:
                initial_size=len(effective.items)
                session,effective=await prepare_box(session,effective)
                if len(effective.items)<initial_size:
                    box=effective
                self.session=session
        else:self.execution=self.harness
        from .native_lock import CoreNativeGuard
        from pathlib import Path
        state_dir = self.config.get('state_dir') or getattr(getattr(self, 'context', None), 'state_dir', None) or Path(self.store.path).parent
        self.harness.native_guard = lambda chosen, turn_id: CoreNativeGuard(
            self.store, state_dir, chosen, turn_id)
        profile = plan = None
        if effective.items:
            from .prompts import build_plan_async
            gen = getattr(self, 'generation', None)
            env = dict(session.config.get('environment') or {})
            mirror_env(env, 'CORTEX_SESSION_ID', str(session.session_id))
            admission = None
            extra_cfg = {'environment': env}
            if 'managed_capabilities' in session.config:
                discard_env(env, 'CORTEX_TASK_TOKEN')
            if self.config.get('control_socket'):
                admission = await register(self.config['control_socket'], session.session_id, box.turn_id)
                if session.config.get('turn_timeout', 1800) is None:
                    lease_task = asyncio.create_task(_renew_unlimited_turn_lease(self.store, box.turn_id))
                if 'managed_capabilities' in session.config and not admission.get('turn_origin'):
                    raise CortexError('managed_task_lease_unavailable', category='authorization')
                if session.config.get('native_http_client') or admission.get('turn_origin'):
                    client={'client':session.config.get('native_http_client'),'api_url':admission['api_base_url'],
                        'workspace':session.workspace,'database':str(self.store.path),'session_id':session.session_id}
                    if admission.get('turn_origin'):
                        extra_cfg.update(native_mcp_servers=[], codex_task_mcp=True)
                    else:
                        client['token'] = admission['task_token']
                    extra_cfg['native_http_context']=client
                if not admission.get('turn_origin'):
                    mirror_env(env, 'CORTEX_TASK_TOKEN', str(admission.get('task_token') or ''))
                mirror_env(env, 'CORTEX_API_BASE_URL', str(admission.get('api_base_url') or ''))
                extra_cfg['environment'] = env
            route_table = getattr(self.store, 'event_route_table', None)
            plan = await build_plan_async(
                session,
                box=effective,
                admission=admission,
                generation=gen,
                config_path=(getattr(route_table, 'root', None) or {}).get('_config_path'),
            )
            extra_cfg['context'] = plan.render_context(task_api_variant='shell')
            extra_cfg['turn_instructions'] = plan.render_turn_instructions()
            from .grants import projection
            grant_context = projection(self.store, session.session_id, box.turn_id)
            if grant_context:
                extra_cfg['turn_instructions'] += '\n\n' + grant_context
            extra_cfg['prompt_plan'] = plan.to_dict()
            profile = plan.get('profile_preferences')
            if (not any(session.config.get(k) for k in ('public', 'isolated_context', 'ephemeral'))
                    and not (profile and profile.metadata.get('isolated_context'))
                    and any(item.kind == 'user' and item.actor for item in effective.items)):
                from .interaction_telemetry import annotate_input

                effective = await asyncio.to_thread(annotate_input, self.store.path, session, effective)
            if isinstance(session.config.get('harnesses'), dict):
                harnesses_cfg = {}
                for h_name, h_spec in session.config['harnesses'].items():
                    if isinstance(h_spec, dict) and isinstance(h_spec.get('environment'), dict):
                        h_env = dict(h_spec['environment'])
                        mirror_env(h_env, 'CORTEX_SESSION_ID', env['CORTEX_SESSION_ID'])
                        if admission and admission.get('turn_origin'):
                            discard_env(h_env, 'CORTEX_TASK_TOKEN')
                        if (task_token := env_value('AZIMUTH_TASK_TOKEN', environ=env)) is not None:
                            mirror_env(h_env, 'AZIMUTH_TASK_TOKEN', task_token)
                            if (api_url := env_value('AZIMUTH_API_BASE_URL', environ=env)) is not None:
                                mirror_env(h_env, 'AZIMUTH_API_BASE_URL', api_url)
                        harnesses_cfg[h_name] = {**h_spec, 'environment': h_env}
                    else:
                        harnesses_cfg[h_name] = h_spec
                extra_cfg['harnesses'] = harnesses_cfg
            session = replace(session, config={**session.config, **extra_cfg})
            self.session = session
        if effective.items and admission and admission.get('turn_origin') and not observer_turn:
            from .egress.commentary import for_turn
            try:
                projection = for_turn(self.store, session, box.turn_id,
                                      self.config.get('live_policy_file') or session.config.get('live_policy_file'),
                                      policy_platforms=self.config.get('live_policy_platforms',
                                                                       session.config.get('live_policy_platforms', ())))
            except Exception:
                log.warning('Could not open configured commentary projection', exc_info=True)

        async def project_commentary(activity):
            nonlocal projection_sequence
            if projection is None or activity.get('kind') != 'commentary' or session.config.get('hidden_c2c'):
                return
            projection_sequence += 1
            try:
                await projection.observe({**activity, 'session_id':session.session_id, 'turn_id':box.turn_id,
                                          'sequence':projection_sequence})
            except Exception:
                log.warning('Commentary projection failed; continuing the turn', exc_info=True)

        personal_actor = profile.metadata.get('actor') if profile else None
        if plan and plan.get('bound_member_preferences'):
            from .native_actor_affinity import turn_actor
            personal_actor = turn_actor(effective)
        prepared_routes={}
        prepared_inputs={}
        prepared_sessions={}
        preparation_origins={}
        attempt_route=session
        async def prepare_attempt(chosen, *, items=None):
            nonlocal rebuild_record, attempt_route
            from .instruction_sources import without_foreign_base
            chosen = without_foreign_base(chosen)
            if observer_turn:
                chosen = lock_observer_session(chosen)
            from .harness_registry import require_session_capabilities
            require_session_capabilities(chosen)
            attempt_route=chosen
            if chosen.config.get('internal_reuse_gate'):
                return chosen
            from .harness_registry import native_key
            key=(native_key(chosen.harness,chosen.config), chosen.config.get('model'))
            attempt_items=effective.items if items is None else tuple(items)
            if key in prepared_routes:
                cached=prepared_routes[key]
                if cached.get('new_native') or prepared_inputs[key]==attempt_items:
                    # An in-turn tool-reuse followup resumes the started generation.
                    prior=rebuild_record
                    rebuild_record=cached
                    if prior is not rebuild_record:
                        rebuild_record['attempts']=prior.get('attempts',[])
                    prepared = prepared_sessions[key]
                    native = rebuild_record.get('new_native')
                    return replace(prepared, native_session_id=native) if native else prepared
                # Before native start, new admitted input changes the budget.
                # Re-evaluate the pristine route, not an already rebuilt prompt;
                # otherwise history would be duplicated or fresh-native bypassed.
                chosen=preparation_origins[key]
            else:
                preparation_origins[key]=chosen
            previous=rebuild_record
            import inspect as _inspect
            _prep_kw = {'items': attempt_items} if 'items' in _inspect.signature(prepare_rebuild).parameters else {}
            from .native_actor_affinity import separate
            from .prompt_receipts import separate_audience
            chosen, history, rebuild_record = separate_audience(self.store, chosen, box.turn_id)
            if rebuild_record is None:
                chosen, history, rebuild_record = separate(self.store, chosen, box.turn_id, personal_actor)
            if rebuild_record is None:
                chosen,history,rebuild_record=await prepare_rebuild(self.store,chosen,box.turn_id,**_prep_kw)
            if previous:
                rebuild_record['attempts']=previous.get('attempts',[])
                rebuild_record['preceding_decisions']=[*previous.get('preceding_decisions',[]),
                    {k:v for k,v in previous.items() if k not in ('attempts','preceding_decisions')}]
                from .context_rebuild import record as record_context
                record_context(self.store,box.turn_id,rebuild_record)
            if chosen.config.get('superseded_by'):
                from .lead_handoff import guidance, successor
                notice = guidance(successor(self.store, chosen).target)
                history = '\n\n'.join(filter(None, (history, notice)))
            prepared_routes[key]=rebuild_record
            prepared_inputs[key]=attempt_items
            if history:
                from .prompts import PromptBlock
                cfg=dict(chosen.config)
                cfg['context']='\n\n'.join(filter(None,(cfg.get('context'),history)))
                raw=dict(cfg['prompt_plan'])
                raw['blocks']=[*raw['blocks'],asdict(PromptBlock(id='rebuilt_history',role='user',
                    source='azimuthd.core.context_rebuild',text=history,reason='same-task native context reconstruction'))]
                cfg['prompt_plan']=raw
                chosen=replace(chosen,config=cfg)
            elif chosen.native_session_id and isinstance(chosen.config.get('prompt_plan'), dict):
                from .prompt_receipts import seen_blocks
                from .prompts import PromptPlan

                plan = PromptPlan.from_dict(chosen.config['prompt_plan'])
                has_images = any(p.kind == 'image' for it in attempt_items for p in it.parts)
                keys = set(plan.receipt_blocks(task_api_variant='shell')) | set(
                    plan.receipt_blocks(task_api_variant='native-tools', has_input_images=has_images))
                seen = seen_blocks(self.store.db, chosen, keys)
                if seen:
                    chosen = replace(chosen, config={**chosen.config, 'prompt_static_seen': seen})
            from .context_rebuild.control import add_hint, context_controls
            if context_controls(chosen):
                metrics = {
                    name: rebuild_record.get(name)
                    for name in ('context_input_tokens', 'active_watches_count', 'model', 'total_turns',
                                 'episode_turns', 'rebuild_count', 'snapshot_bytes', 'snapshot_over_target')
                }
                if (not any(chosen.config.get(k) for k in ('public', 'semi_public'))
                        and add_hint(chosen, attempt_items, metrics) != tuple(attempt_items)):
                    from .actor_trust import classify_c2c_provenance_detail
                    current, _, _ = classify_c2c_provenance_detail(
                        self.store, chosen.session_id, source_turn_id=box.turn_id, current_only=True)
                    if current != 'collaborator':
                        verdict, _, hops = classify_c2c_provenance_detail(
                            self.store, chosen.session_id, source_turn_id=box.turn_id)
                        metrics.update(outbound_c2c_provenance=verdict, outbound_c2c_hops=hops)
                chosen = replace(chosen, config={**chosen.config, '_context_tail_metrics': metrics})
            if profile and (preferences := profile.metadata.get('preference_projection')):
                # Register what this exact turn offers before the driver can make
                # tool calls; the read endpoint independently revalidates visibility.
                from .prompts import PromptPlan
                candidate = PromptPlan.from_dict(chosen.config['prompt_plan'])
                pref_receipt = candidate.get('profile_preferences').receipt('shell')
                reused = bool(pref_receipt and chosen.config.get('prompt_static_seen', {}).get(
                    pref_receipt[0]) == pref_receipt[1])
                prior = self.store.db.execute(
                    "SELECT json_extract(context_decision,'$.preference_read') FROM turns WHERE turn_id=?",
                    (box.turn_id,)).fetchone()
                if not prior or not prior[0]:
                    await annotate_context({'preference_read': {
                        **preferences, 'resume': reused,
                        'platform': chosen.target.platform, 'role': chosen.session_role or 'solo',
                        'model': chosen.config.get('model'), 'attempts': {}, 'successes': {},
                    }})
            prepared_sessions[key] = chosen
            return chosen
        if effective.items:
            if hasattr(self.harness,'before_attempt'):
                self.harness.before_attempt=prepare_attempt
            else:
                session=await prepare_attempt(session)
                self.session=session
        from .tool_reuse_guard import (
            audit_db_for_store,
            build_reuse_gate_prompt,
            defer_agy_reuse_audit,
            diff_workspace_bin,
            find_prior_one_off,
            is_adhoc_glue_command,
            merge_gate_continuation,
            record_reuse_audit,
            snapshot_workspace_bin,
            strip_inline_reuse_markers,
            strip_reuse_markers,
            validate_one_off_marker,
        )
        from azimuthd.core.tool_activity import normalize_tool_activity

        reuse_guard_enabled = (
            bool(effective.items)
            and not session.config.get('public')
            and not session.config.get('ephemeral')
            and not session.config.get('observation')
            and session.config.get('tool_reuse_guard', True) is not False
            and any(getattr(it, 'kind', '') == 'user' for it in effective.items)
        )
        from .plugin_registry import call
        announce_reuse_in_reply = (profile.metadata['announce_tool_reuse']
                                   if profile and 'announce_tool_reuse' in profile.metadata
                                   else call(session.config, 'announce_tool_reuse', session.config, default=False))
        bin_before = snapshot_workspace_bin(session.workspace) if reuse_guard_enabled else {}
        tracked_tools = {}
        adhoc_commands = []
        nudged = False
        assistant_chunks=[]
        native_seen=None
        started_seen=None
        from .spin_guard import SpinMonitor
        spin = SpinMonitor(box.turn_id, session.target, notice_policy)

        async def event(value):
            nonlocal native_seen, started_seen, nudged, capacity_task, native_attempt
            data = value.data or {}
            phase = data.get('phase')
            if value.kind == 'spin_samples':
                driver = getattr(self.execution, 'active', self.execution)
                if data.get('terminal') or box.turn_id in self.interrupting:
                    driver = None
                try:
                    await spin.observe(driver, data['samples'])
                except Exception as exc:
                    log.debug('spin observation unavailable: %s', type(exc).__name__)
                await annotate_context({'worker_spin_guard': spin.guard.snapshot()})
                return
            if value.kind == 'spin_interrupted':
                if not spin.guard.requested:
                    return
                spin.guard.metrics.spin_state = 'interrupted'
                await retry_sqlite_write(self.store, self.store.interrupt, box.turn_id,
                                         value.item_ids, spin.guard.snapshot())
                self.interrupting.add(box.turn_id)
                return
            if review:
                if value.kind == 'tool_activity' or (value.kind == 'progress' and phase == 'tool'):
                    review_activity['tools_started'] = True
                if (value.text or '').strip() not in ('', *NO_REPLY_MARKERS) and (
                    value.kind in {'commentary', 'subturn_final'}
                    or phase in {'assistant', 'commentary', 'review_output'}
                    or (phase == 'delta' and data.get('assistant_text'))
                ):
                    review_activity['substantive_output'] = True
                if value.kind == 'progress' and phase == 'capacity_wait' and data.get('delay_seconds'):
                    await publish_capacity(time.time() + float(data['delay_seconds']))
                if phase == 'review_output':
                    return
            if value.kind == 'native_output_point':
                from .platform_registry import behavior
                if behavior(session.target.platform, 'native_output_anchor', session, value, default=False):
                    if not value.native_session_id or not value.data.get('turn_id'):
                        return
                    anchor = {'native_id':value.native_session_id,
                              **{k:value.data[k] for k in ('turn_id','item_id') if value.data.get(k)}}
                    def save_native_output_point():
                        from .context_rebuild import ensure_schema
                        ensure_schema(self.store)
                        self.store.db.execute("""UPDATE turns SET context_decision=json_set(
                            coalesce(context_decision,'{}'),'$.native_output',json(?)) WHERE turn_id=?""",
                            (json.dumps(anchor),box.turn_id))
                    await retry_sqlite_write(self.store,save_native_output_point)
                return
            if value.kind == 'progress' and (value.data or {}).get('phase') == 'fallback':
                data = value.data or {}
                from .egress.activity import redact_credential
                fallback_attempts.append(redact_credential(
                    {key: data[key] for key in ('from', 'to', 'code', 'detail') if key in data},
                    env_value('AZIMUTH_TASK_TOKEN', environ=session.config.get('environment', {}))))
                if box.turn_id not in self.interrupting:
                    key = ('fallback-notice:' + box.turn_id + ':' + str(data.get('from'))
                           + ':' + str(data.get('to')))
                    code = str(data.get('code') or 'fallback')
                    hidden = _suppress_channel_error_notice(session, box, {'code': code}, store=self.store)
                    await retry_sqlite_write(
                        self.store, send_notice, 'fallback', code, key, _format_fallback_notice(data),
                        default='local_only' if hidden else 'user_summary',
                        detail={k: data[k] for k in ('from', 'to') if k in data})
                return
            if value.kind=='consumed':
                known_ids = tuple(
                    i for i in value.item_ids
                    if not str(i).startswith(('reuse-gate:', 'reuse-nudge:'))
                )
                if not known_ids:
                    return
                value = replace(value, item_ids=known_ids)
                await retry_sqlite_write(self.store,self.store.consumed,box.turn_id,known_ids)
                from .prompt_receipts import RECEIPT

                receipt = value.data.get(RECEIPT)
                if session.config.get('context_consumer'):
                    from .components import load

                    consumed_session = replace(session, config={**session.config, RECEIPT: receipt}) if receipt else session
                    try:load(session.config['context_consumer'])(consumed_session,box.turn_id,known_ids)
                    except Exception as exc:
                        await retry_sqlite_write(self.store,self.store.incident,'context:'+box.turn_id,
                                                 {'code':'context_receipt_failed','detail':str(exc)})
                if receipt:
                    value=replace(value,data={k:v for k,v in value.data.items() if k != RECEIPT})
                await emit(asdict(value))
                return
            from .harness_registry import native_key, provider_native
            backend = data.get('harness') or attempt_route.harness
            started = value.kind == 'started' and data.get('harness')
            runtime = data
            if started and provider_native(backend):
                fields = ('provider', 'model', 'effort', 'context_window', 'max_tokens')
                runtime = {**data, **{field: attempt_route.config.get(field) for field in fields}}
                # The adapter may know the effective provider or model even
                # when the selected attempt used its native defaults.
                for field in ('provider', 'model', 'effort'):
                    if data.get(field) is not None:
                        runtime[field] = data[field]
            route_cfg = {**attempt_route.config, **{k: runtime[k] for k in ('provider', 'model', 'agy_account_id')
                                                   if k in runtime}}
            identity = (backend, native_key(backend, route_cfg), value.native_session_id)
            bind_started = started and identity != started_seen
            if value.native_session_id and (identity != native_seen or bind_started):
                if personal_actor:
                    from .native_actor_affinity import mark_native
                    await retry_sqlite_write(self.store, mark_native, self.store, identity[0],
                                             value.native_session_id, personal_actor)
                if bind_started:
                    await retry_sqlite_write(self.store,self.store.bind_harness,session.session_id,
                                             backend,value.native_session_id,runtime=runtime)
                    started_seen=identity
                elif not started and not provider_native(backend):
                    await retry_sqlite_write(self.store,self.store.update_native,session.session_id,value.native_session_id)
                native_seen=identity
            if value.kind == 'started':
                if value.native_session_id:
                    native_attempt = (attempt_route, value.native_session_id)
                    if review and turn_policy().observe_review_capacity(attempt_route) and capacity_task is None:
                        capacity_task = asyncio.create_task(watch_codex_capacity(*native_attempt))
                from .context_rebuild import started as context_started
                def record_context_start():
                    with self.store.tx():
                        context_started(self.store,session.session_id,box.turn_id,rebuild_record,value.native_session_id,value.data)
                if rebuild_record:
                    await retry_sqlite_write(self.store, record_context_start)
                from .thread_runtime import announce
                await retry_sqlite_write(self.store,announce,self.store,session,runtime=runtime)
            from .egress.activity import standard_event,redact_credential
            phase=value.data.get('phase')
            if value.kind == 'subturn_final':
                assistant_chunks.clear()
                explicit_handled = session.config.get('explicit_final_turn_id') == box.turn_id
                from .platform_registry import behavior
                if behavior(session.target.platform, 'subturn_final', session, explicit_handled, default=False):
                    subturn_text = strip_inline_reuse_markers(turn_policy().strip_retry_banners(value.text or '')).lstrip('\r\n').rstrip()
                    subturn_text = redact_credential(subturn_text, env_value('AZIMUTH_TASK_TOKEN', environ=session.config.get('environment', {})))
                    if subturn_text.strip() and subturn_text.strip() not in NO_REPLY_MARKERS and not turn_policy().is_system_banner(subturn_text):
                        step_idx = (value.data or {}).get('step_index', 'auto')
                        turn_row = self.store.db.execute('SELECT target FROM turns WHERE turn_id=?', (box.turn_id,)).fetchone()
                        eff_target = Target(**json.loads(turn_row['target'])) if (turn_row and turn_row['target']) else session.target
                        await retry_sqlite_write(self.store,Egress(self.store).send,
                            session.session_id,
                            f'subturn-final:{box.turn_id}:{step_idx}',
                            eff_target,
                            (Part('markdown', text=subturn_text),),
                            request={'source_turn_id':box.turn_id,'native_output':{
                                'native_id':value.native_session_id,'item_id':str(step_idx)}},
                        )
                return
            if value.kind=='progress' and phase=='assistant':
                cleaned_chunk = turn_policy().strip_retry_banners(value.text or '')
                if cleaned_chunk and not turn_policy().is_system_banner(cleaned_chunk):
                    assistant_chunks.append(cleaned_chunk)
                return
            if value.kind == 'commentary':
                assistant_chunks.clear()
            raw_data = value.data if isinstance(value.data, dict) else {}
            raw_update = raw_data.get('update') if isinstance(raw_data.get('update'), dict) else {}
            is_closing_native_bg_wait = bool(
                raw_data.get('native_settled')
                or (
                    raw_data.get('native_background')
                    and (
                        getattr(value, 'phase', None) in {'completed', 'interrupted'}
                        or raw_update.get('status') in {'completed', 'interrupted'}
                    )
                )
            )
            if (
                not is_closing_native_bg_wait
                and (value.kind=='tool_activity' or (value.kind=='progress' and (phase=='tool' or raw_data.get('item_type'))))
                and assistant_chunks
            ):
                raw_commentary = ''.join(assistant_chunks)
                assistant_chunks.clear()
                commentary_text = strip_inline_reuse_markers(turn_policy().strip_retry_banners(raw_commentary)).lstrip('\r\n').rstrip()
                if commentary_text.strip() and not turn_policy().is_system_banner(commentary_text):
                    commentary={'kind':'commentary','text':commentary_text,'final':False}
                    commentary=redact_credential(commentary,env_value('AZIMUTH_TASK_TOKEN', environ=session.config.get('environment', {})))
                    if publisher and 'managed_capabilities' not in session.config:
                        await publisher.publish(commentary)
                    await emit(commentary)
                    await project_commentary(commentary)
            activity=redact_credential(standard_event(value),env_value('AZIMUTH_TASK_TOKEN', environ=session.config.get('environment', {})))
            if reuse_guard_enabled and isinstance(activity, dict) and activity.get('kind') == 'tool_activity':
                cid = str(activity.get('call_id') or '')
                merged_tool = normalize_tool_activity(activity, tracked_tools.get(cid))
                if cid:
                    tracked_tools[cid] = merged_tool
                if merged_tool.get('phase') == 'completed' and merged_tool.get('operation') == 'execute':
                    cmd_str = merged_tool.get('command')
                    if is_adhoc_glue_command(cmd_str, session.workspace):
                        if cmd_str not in adhoc_commands:
                            adhoc_commands.append(cmd_str)
                        if not nudged and turn_policy().reuse_nudge_allowed(identity[0]):
                            nudged = True
                            asyncio.create_task(_maybe_midturn_nudge(
                                self.harness,
                                session.workspace,
                                announce_in_reply=announce_reuse_in_reply,
                            ))
            if publisher and (activity.get('kind') != 'commentary' or 'managed_capabilities' not in session.config):
                await publisher.publish(activity)
            await emit(activity)
            await project_commentary(activity)
        execution_started = bool(effective.items)
        if effective.items and not hasattr(self.harness, 'before_attempt'):
            from .harness_registry import require_session_capabilities
            require_session_capabilities(session)
        from .approvals import ApprovalBroker

        async def native_approval(key, operation, payload):
            return await ApprovalBroker(self.store).request(session, box.turn_id, key, operation, payload)

        # This callback lives only in the trusted Python execution attempt.
        # It is not a provider config field, prompt, or serialized task option.
        self.harness.approval_request = native_approval
        try:
            result=(await self.execution.run(session,effective,event) if effective.items else TurnResult(disposition='no_reply'))
        finally:
            self.harness.approval_request = None
        result = _sanitize_turn_result(session, result)
        result, turn_markers = strip_reuse_markers(result)
        agy_audit = None
        if (
            reuse_guard_enabled
            and adhoc_commands
            and box.turn_id not in self.interrupting
            and result.disposition == 'reply'
        ):
            bin_after = snapshot_workspace_bin(session.workspace)
            new_bins = diff_workspace_bin(bin_before, bin_after)
            audit_path = audit_db_for_store(getattr(self.store, 'path', None))
            current_route = self.store.session(session.session_id)
            if turn_policy().defer_workspace_audit(current_route):
                agy_audit = audit_path, new_bins
            elif new_bins:
                record_reuse_audit(
                    audit_path,
                    session_id=session.session_id,
                    turn_id=box.turn_id,
                    workspace=session.workspace,
                    outcome='solidified_in_turn',
                    verdict='solidified',
                    bin_files=new_bins,
                )
            else:
                accepted_one_off = False
                falsified_prior = None
                for mk in turn_markers:
                    ok_mk, mk_target, mk_slug, mk_reason = validate_one_off_marker(mk)
                    if not ok_mk:
                        continue
                    prior = find_prior_one_off(
                        audit_path,
                        workspace=session.workspace,
                        target_slug=mk_slug,
                        current_turn_id=box.turn_id,
                    )
                    if prior is not None:
                        falsified_prior = prior
                        break
                    record_reuse_audit(
                        audit_path,
                        session_id=session.session_id,
                        turn_id=box.turn_id,
                        workspace=session.workspace,
                        outcome='accepted_one_off',
                        verdict='one-off',
                        target=mk_target,
                        target_slug=mk_slug,
                        reason=mk_reason,
                    )
                    accepted_one_off = True
                    break

                if not accepted_one_off and getattr(self.execution, 'job', None) is None and not _has_pending_inbox(self.store, session.session_id):
                    gate_prompt = build_reuse_gate_prompt(
                        session.workspace,
                        adhoc_commands,
                        falsified_prior=falsified_prior,
                        announce_in_reply=announce_reuse_in_reply,
                    )
                    gate_session = replace(
                        session,
                        harness=current_route.harness,
                        native_session_id=result.native_session_id or current_route.native_session_id,
                        config={**attempt_route.config, 'context': '', 'turn_instructions': '', 'prompt_plan': None,
                                'public_controller_context_text': '', 'internal_reuse_gate': True,
                                'preferred_harness': current_route.harness, 'fallback_harnesses': [],
                                'agy_account_id': current_route.config.get('agy_account_id')},
                    )
                    gate_box = InputBox(
                        box.box_id + ':reuse-gate',
                        box.turn_id,
                        session.session_id,
                        (
                            InputItem(
                                'reuse-gate:' + box.turn_id,
                                'provider',
                                'queue',
                                (Part('text', text=gate_prompt),),
                                actor='cortex',
                            ),
                        ),
                    )
                    async def silent_gate_event(_event):
                        # The follow-up can print tools and paths in commentary or
                        # intermediate finals as well as in its returned result.
                        # Neither belongs to user-visible egress in silent mode.
                        pass

                    try:
                        followup = await self.harness.run(
                            gate_session, gate_box, event if announce_reuse_in_reply else silent_gate_event,
                        )
                    except CortexError as gate_exc:
                        if gate_exc.code == 'interrupted' or box.turn_id in self.interrupting:
                            raise
                        record_reuse_audit(
                            audit_path,
                            session_id=session.session_id,
                            turn_id=box.turn_id,
                            workspace=session.workspace,
                            outcome='gate_degraded',
                            reason=gate_exc.code,
                        )
                    except Exception as gate_exc:
                        if box.turn_id in self.interrupting:
                            raise
                        record_reuse_audit(
                            audit_path,
                            session_id=session.session_id,
                            turn_id=box.turn_id,
                            workspace=session.workspace,
                            outcome='gate_degraded',
                            reason=type(gate_exc).__name__,
                        )
                    else:
                        gate_bins = diff_workspace_bin(bin_before, snapshot_workspace_bin(session.workspace))
                        result, post_markers = merge_gate_continuation(
                            result,
                            followup,
                            solidified_bins=gate_bins,
                            workspace=session.workspace,
                            announce_in_reply=announce_reuse_in_reply,
                        )
                        result, _ = strip_reuse_markers(result)
                        result = _sanitize_turn_result(session, result)
                        if gate_bins:
                            record_reuse_audit(
                                audit_path,
                                session_id=session.session_id,
                                turn_id=box.turn_id,
                                workspace=session.workspace,
                                outcome='solidified_via_gate' if not falsified_prior else 'solidified_after_falsification',
                                verdict='solidified',
                                target=(falsified_prior or {}).get('target', ''),
                                target_slug=(falsified_prior or {}).get('target_slug', ''),
                                bin_files=gate_bins,
                            )
                        else:
                            recorded_gate_oneoff = False
                            if not falsified_prior:
                                for pmk in post_markers:
                                    ok_p, p_tgt, p_slug, p_rsn = validate_one_off_marker(pmk)
                                    if ok_p:
                                        record_reuse_audit(
                                            audit_path,
                                            session_id=session.session_id,
                                            turn_id=box.turn_id,
                                            workspace=session.workspace,
                                            outcome='one_off_via_gate',
                                            verdict='one-off',
                                            target=p_tgt,
                                            target_slug=p_slug,
                                            reason=p_rsn,
                                        )
                                        recorded_gate_oneoff = True
                                        break
                            if not recorded_gate_oneoff:
                                record_reuse_audit(
                                    audit_path,
                                    session_id=session.session_id,
                                    turn_id=box.turn_id,
                                    workspace=session.workspace,
                                    outcome='gate_unsolidified',
                                    target=(falsified_prior or {}).get('target', ''),
                                    target_slug=(falsified_prior or {}).get('target_slug', ''),
                                )

        if box.turn_id not in self.interrupting:
            await settle_native(result=result)
            for part in result.parts:
                if part.kind=='diff':
                    from .contracts import DiffCapturedEvent
                    captured=asdict(DiffCapturedEvent(files=part.files,data={'source':part.source}))
                    if publisher:await publisher.publish(captured)
                    await emit(captured)
            # Durable raw output precedes rendering. The message service can
            # retry formatting without rerunning the model/tool task.
            stage_output = Egress(self.store).stage_output
            if fallback_attempts:
                def stage_recovered_output():
                    from .context_rebuild import ensure_schema
                    with self.store.tx():
                        if stage_output(box.turn_id, result):
                            ensure_schema(self.store)
                            self.store.db.execute("""UPDATE turns SET context_decision=json_set(
                                coalesce(context_decision,'{}'),'$.fallbacks',json(?)) WHERE turn_id=?""",
                                (json.dumps(fallback_attempts, ensure_ascii=False), box.turn_id))
                            return True
                    return False
                staged = await retry_sqlite_write(self.store, stage_recovered_output)
            else:
                staged = await retry_sqlite_write(self.store,stage_output,box.turn_id,result)
            if staged and projection is not None:
                from .egress.service import _final_reply_parts
                try:
                    await projection.finish('\n'.join(p.text for p in _final_reply_parts(result.parts)),
                                            quiet=result.disposition == 'no_reply')
                except Exception:
                    log.warning('Could not settle commentary projection', exc_info=True)
            if staged and agy_audit is not None:
                audit_path, bin_files = agy_audit
                defer_agy_reuse_audit(audit_path, session_id=session.session_id, turn_id=box.turn_id,
                                      workspace=session.workspace, markers=turn_markers, bin_files=bin_files)
            if publisher:await publisher.publish({'kind':'lifecycle','phase':'completed'})
        return asdict(result)
    except Exception as exc:
        if box.turn_id not in self.interrupting:
            error=exc.to_dict() if hasattr(exc,'to_dict') else {'code':type(exc).__name__,'detail':str(exc),'category':'worker','uncertain':True}
            if 'settle_native' in locals():
                await settle_native(error=error)
            if not execution_started:
                # Preparation failed before the initial input reached the harness.
                # Settle it as failed; treating it as an uncertain native failure
                # with a proven-unconsumed prompt would requeue it indefinitely.
                error = {**error, 'uncertain': False}
                uncertain_staged_ids = frozenset()
            else:
                inspector = getattr(self.execution, 'uncertain_steer_ids', None)
                uncertain_staged_ids = inspector(box.turn_id) if callable(inspector) else None
            def record_failure():
                with self.store.tx():
                    if not self.store.fail_turn(
                        box.turn_id,
                        error,
                        unknown=error.get('uncertain',False),
                        uncertain_staged_ids=uncertain_staged_ids,
                    ):
                        return False
                    incident_error = {**error, 'fallbacks': fallback_attempts} if fallback_attempts else error
                    self.store.incident('turn:'+box.turn_id,incident_error)
                    code = str(error.get('code') or 'turn_failed')
                    hidden = _suppress_channel_error_notice(session, box, error, store=self.store)
                    structured = code.lower() in CONTENT_REFUSAL_CODES
                    send_notice('provider_refusal' if structured else 'turn_error', code,
                                'turn-error:' + box.turn_id, _format_channel_error_notice(session, error),
                                default='local_only' if hidden else 'user_summary',
                                detail={'incident': 'turn:' + box.turn_id, 'uncertain': bool(error.get('uncertain'))})
                    return True
            failed=await retry_sqlite_write(self.store,record_failure)
            if failed and publisher:await publisher.publish({'kind':'lifecycle','phase':'failed','error':error})
        raise
    finally:
        current_web_authorizer.reset(web_context)
        if capacity_task is not None:
            capacity_task.cancel()
            await asyncio.gather(capacity_task, return_exceptions=True)
        if lease_task is not None:
            lease_task.cancel()
            await asyncio.gather(lease_task, return_exceptions=True)
        if publisher:
            publisher.stop.set()
        if publisher_task is not None:
            publisher_task.cancel()
            await asyncio.gather(publisher_task,return_exceptions=True)
            await publisher.flush()
        self.memory.active=False
        self.execution=None
