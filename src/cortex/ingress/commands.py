"""Shared typed control operations; neither IM syntax nor presentation."""
from copy import deepcopy
from dataclasses import asdict, replace
import json
import re

from ..contracts import (CortexError, Target, ControlResult, CatalogQuery, ModelCommand,
                         SetModelChoice, SpawnSession, InterruptTurn, QueueBarrier, ControlNotice,GoalCommand,UpdateCommand,HelpCommand)
from ..model_selection import (CLAUDE_MODEL_NAME, dialogue_choice, DSH_MODELS, GEMINI_API, SUPPORTED_HARNESSES, _match_dsh_model, baseline,
                               default_choice, default_harness_choice, dsh_catalog,
                               is_direct_claude_choice, is_direct_dsh_choice, apply_choice, read_catalog, resolve_spawn_choice,
                               channel_base, gemini_api_token, model_matches, model_shorthands,
                               opencode_choice, restricted_model_scope, model_effort_matches, apply_spawn_effort)
from ..sessions import derive_session
from ..store import dumps, uid


class ControlExecutor:
    def __init__(self, store, *, bindings=None, catalog=None, interrupt=None, force_stop=None, context=None, cutoff_ts=None, route_stage=None):
        self.store, self.bindings, self.catalog = store, bindings, catalog
        self.interrupt = interrupt
        self.force_stop = force_stop
        self.context = context
        self.cutoff_ts = cutoff_ts
        self.route_stage = route_stage

    def session(self, target, session_id=None):
        if session_id:
            session = self.store.session(session_id)
            if (session.target.platform, session.target.channel) != (target.platform, target.channel):
                raise CortexError('session_target_mismatch', category='routing')
            return session
        if self.bindings:
            value = self.bindings.resolve(target)
            if value:
                return value
        matches = self.store.sessions_at(target, durable=True)
        if len(matches) != 1:
            raise CortexError('session_route_not_unique', category='routing')
        return matches[0]

    async def execute(self, request):
        spawning = isinstance(request, SpawnSession)
        session = self.session((request.base_target or request.target) if spawning else request.target,
                               (request.base_session_id or request.session_id) if spawning else request.session_id)
        if request.workspace and request.workspace != session.workspace:
            raise CortexError('workspace_binding_mismatch', category='routing')
        if isinstance(request, ControlNotice):
            return ControlResult(True,'adapter_reply',{'text':request.text})
        if isinstance(request, UpdateCommand):
            from ..update.im_commands import control
            return await control(self.store, session, request, self.context)
        from ..plugin_registry import control as plugin_control
        if handler := plugin_control(session.config, type(request)):
            return await handler(self.store, session, request, self.context)
        if isinstance(request, HelpCommand):
            from ..self_help import render, snapshot
            data = await snapshot(self.store, session, actor=self.context.actor if self.context else None,
                                  topic=request.topic, catalog_reader=self.catalog)
            return ControlResult(True, 'adapter_reply', {'text': render(data)})
        if isinstance(request, GoalCommand):
            from ..goals import control
            return await control(self.store,session,request,self.context)
        if isinstance(request, ModelCommand):
            return await self.model(session, request)
        if isinstance(request, CatalogQuery):
            choices, notes = await read_catalog(session, self.catalog, store=self.store)
            return ControlResult(True, 'catalog', {'models': choices, 'aliases': model_shorthands(choices),
                'harnesses': sorted({c['backend'] for c in choices.values()}),
                'current_choice': dialogue_choice(self.store, session), 'notes': notes})
        if isinstance(request, SetModelChoice):
            if request.scope not in {'session', 'channel'}:
                raise CortexError('invalid_model_scope', category='command')
            choice = None if request.reset else request.choice
            if not request.reset:
                effort_catalog = self.catalog
                if choice and choice.get('provider') == GEMINI_API and restricted_model_scope(session):
                    return ControlResult(False, 'model_unavailable')
                if isinstance(choice, dict) and choice.get('backend') == 'opencode':
                    choices, notes = await read_catalog(session, self.catalog, store=self.store, include_efforts=True)
                    effort_catalog = lambda _: (choices, notes)
                    try:
                        token = str(choice.get('model', ''))
                        if choice.get('provider'):
                            token = str(choice['provider']) + '/' + token
                        expected = opencode_choice(token, choices)
                        if choice.get('effort') and choice['effort'] not in expected.get('opencode_variants', ()):
                            raise ValueError('unsupported_effort')
                    except ValueError as exc:
                        return ControlResult(False, str(exc), {'notes': notes})
                    choice = {**expected, **{k: choice[k] for k in ('effort', 'executable') if choice.get(k)}}
                elif choice and is_direct_dsh_choice(choice):
                    canonical = _match_dsh_model(choice['model'])
                    choice = {k: v for k, v in {**choice, 'backend': 'dsh', 'model': canonical}.items() if k != 'display_name'}
                elif isinstance(choice, dict) and is_direct_claude_choice(choice):
                    model = choice.get('model')
                    if not isinstance(model, str) or not CLAUDE_MODEL_NAME.fullmatch(model):
                        return ControlResult(False, 'invalid_model_name')
                    choice = {k: v for k, v in choice.items() if k != 'display_name'}
                else:
                    choices, notes = await read_catalog(session, self.catalog, store=self.store, include_efforts=True)
                    effort_catalog = lambda _: (choices, notes)
                    choices = {**choices, **{k: v for k, v in dsh_catalog().items() if k not in choices}}
                    key = (choice or {}).get('model')
                    if key not in choices:
                        return ControlResult(False, 'model_unavailable', {'notes': notes})
                    expected = choices[key]
                    if choice.get('backend') and choice['backend'] != expected['backend']:
                        return ControlResult(False, 'model_backend_mismatch')
                    if GEMINI_API in (expected.get('provider'), choice.get('provider')):
                        if choice.get('provider', expected.get('provider')) != expected.get('provider'):
                            return ControlResult(False, 'model_backend_mismatch')
                        if choice.get('effort') and expected.get('thinking') is False:
                            return ControlResult(False, 'unsupported_effort')
                    choice = {**expected, **choice}
                if choice and choice.get('effort'):
                    try:
                        choice = await apply_spawn_effort(self.store, session, choice, choice['effort'],
                                                          model=choice['model'], catalog=effort_catalog)
                    except ValueError as exc:
                        return ControlResult(False, str(exc))
                choice = {k: v for k, v in choice.items()
                          if k not in ('display_name', 'thinking', '_supported_efforts')}
            from ..model_roles import as_choice, choice_spec
            from ..model_selection import refresh_model
            from ..harness_registry import require_session_capabilities
            if choice:
                selected_spec = choice_spec(choice)
            elif request.scope == 'channel':
                from copy import deepcopy
                from ..model_roles import resolve_effective_model
                from ..platform_registry import activate
                routes = getattr(self.store, 'event_route_table', None)
                if routes is None:
                    return ControlResult(False, 'model_routes_unavailable')
                document = deepcopy(routes.data)
                adapter = activate(request.target.platform)
                entry = document['platforms'][request.target.platform][adapter.route_collection].get(request.target.channel)
                if entry:
                    entry.pop('model', None)
                selected_spec = resolve_effective_model(document, request.target.platform, request.target.channel)[0]
            else:
                selected_spec = choice_spec(default_choice(self.store, session, request.target))
            prospective = apply_choice(session, as_choice(selected_spec, 'precheck'))
            try:
                require_session_capabilities(prospective)
            except CortexError as exc:
                return ControlResult(False, exc.detail or exc.code)
            surface_data = {}
            if request.scope == 'channel':
                routes = getattr(self.store, 'event_route_table', None)
                if routes is None:
                    return ControlResult(False, 'model_routes_unavailable')
                from pathlib import Path
                workspace = {'workspace': session.workspace, 'codex_home': session.config.get('codex_home')}
                if not Path(session.workspace).is_absolute():
                    workspace = None
                after = as_choice(*routes.set_model(request.target.platform, request.target.channel,
                                  choice_spec(choice) if choice else None, workspace=workspace, stage=self.route_stage))
                from ..platform_registry import behavior
                surface_data = behavior(request.target.platform, 'channel_model_updated',
                                        self.store, session, after, default={})
            else:
                with self.store.tx():
                    session = self.store.session(session.session_id)
                    changed = refresh_model(self.store, session, override=choice, reset=choice is None)
                    mode = self.store.db.execute('SELECT default_mode FROM sessions WHERE session_id=?',
                                                 (session.session_id,)).fetchone()[0]
                    self.store.put_session(changed, default_mode=mode)
                    after = baseline(changed)
            return ControlResult(True, 'model_updated',
                                 {**surface_data, 'scope': request.scope, 'choice': choice, 'after': after})
        if spawning:
            selected = request.model_override
            if selected or request.model_name:
                req_model = request.model_name or selected['model']
                req_harness = selected.get('backend') if selected else None
                api = gemini_api_token(req_model)
                if api is not None:
                    try:
                        selected = await resolve_spawn_choice(self.store, session, target=request.target,
                            model=req_model, harness=req_harness, catalog=self.catalog)
                    except ValueError as exc:
                        return ControlResult(False, str(exc))
                    req_harness, req_model = 'agy', selected['model']
                elif re.match(r'^(?:oc|opencode)(?:[/:]|$)', req_model, re.I) or req_harness in ('oc', 'opencode'):
                    if selected and selected.get('provider') and not request.model_name:
                        req_model = selected['provider'] + '/' + req_model
                    try:
                        expected = await resolve_spawn_choice(self.store, session, target=request.target,
                            model=req_model, harness=req_harness, catalog=self.catalog)
                    except ValueError as exc:
                        return ControlResult(False, str(exc))
                    if selected and selected.get('effort'):
                        if selected['effort'] not in expected.get('opencode_variants', ()):
                            return ControlResult(False, 'unsupported_effort')
                        expected['effort'] = selected['effort']
                    selected = expected
                    req_harness, req_model = 'opencode', selected['model']
                for sep in ('/', ':'):
                    prefix, found, rest = req_model.partition(sep)
                    if found and prefix.lower() in SUPPORTED_HARNESSES and rest.strip():
                        if req_harness and req_harness != prefix.lower():
                            return ControlResult(False, 'model_backend_mismatch')
                        req_harness, req_model = prefix.lower(), rest.strip()
                        break
                if req_harness is None and req_model.lower() in SUPPORTED_HARNESSES:
                    selected = {**default_harness_choice(self.store, session, request.target, req_model.lower()), **(selected or {})}
                elif req_harness == 'opencode' or api is not None:
                    pass  # Already resolved against the provider's catalog.
                elif req_harness == 'claude':
                    try:
                        expected = await resolve_spawn_choice(self.store, session, target=request.target,
                            harness='claude', model=req_model, effort=(selected or {}).get('effort'), catalog=self.catalog)
                    except ValueError as exc:
                        return ControlResult(False, str(exc))
                    selected = {**expected, **(selected or {})}
                elif req_harness in (None, 'dsh') and _match_dsh_model(req_model) is not None:
                    canonical = _match_dsh_model(req_model)
                    selected = {'backend': 'dsh', 'model': canonical, **(selected or {})}
                else:
                    choices, notes = await read_catalog(session, self.catalog, store=self.store, include_efforts=True)
                    pool = ({k: v for k, v in choices.items() if v.get('backend') == req_harness}
                            if req_harness else choices)
                    matches, embedded = model_effort_matches(req_model, pool)
                    if len(matches) != 1:
                        if req_harness and not matches and model_effort_matches(req_model, choices)[0]:
                            return ControlResult(False, 'model_backend_mismatch')
                        return ControlResult(False, 'model_ambiguous' if matches else 'model_unavailable',
                                             {'matches': matches, 'notes': notes, 'requested': request.model_name})
                    expected = pool[matches[0]]
                    if selected and selected.get('backend', expected['backend']) != expected['backend']:
                        return ControlResult(False, 'model_backend_mismatch')
                    selected = {**expected, **(selected or {}), 'model': expected['model']}
                    if embedded:
                        explicit_effort = (request.model_override or {}).get('effort')
                        if explicit_effort and explicit_effort != embedded:
                            return ControlResult(False, 'conflicting_effort')
                        selected['effort'] = embedded
                    if selected.get('effort'):
                        try:
                            selected = await apply_spawn_effort(self.store, session, selected, selected['effort'],
                                                                catalog=lambda _: (choices, notes))
                        except ValueError as exc:
                            return ControlResult(False, str(exc))
                    if selected.get('provider') == GEMINI_API:
                        if selected.get('effort') and expected.get('thinking') is False:
                            return ControlResult(False, 'unsupported_effort')
                        selected.pop('thinking', None)
                if selected.get('provider') == GEMINI_API and restricted_model_scope(session):
                    return ControlResult(False, 'model_unavailable')
                selected = {k: v for k, v in selected.items() if k not in ('_supported_efforts', 'thinking')}
            with self.store.tx():
                factory = getattr(self.bindings, 'spawn_session', None)
                if factory and request.reuse_target and not request.new_session_id:
                    fresh = factory(session, request.target, selected)
                else:
                    fresh = derive_session(self.store, session, request.target, selected,
                        session_id=request.new_session_id, request_key=request.request_key, reuse_target=request.reuse_target)
                mode = fresh.config.get('input_mode') or self.store.db.execute('SELECT default_mode FROM sessions WHERE session_id=?', (session.session_id,)).fetchone()[0]
                if not self.store.db.execute('SELECT 1 FROM sessions WHERE session_id=?', (fresh.session_id,)).fetchone():
                    self.store.put_session(fresh, default_mode=mode)
                item = None
                if request.initial_input or request.initial_references:
                    from .messages import input_parts
                    parts = input_parts(request.initial_input, request.initial_references)
                    item = self.store.ingest(fresh.session_id, request.input_source_key or request.request_key or 'spawn:' + fresh.session_id,
                        parts, target=request.target, mode=request.input_mode, preparing=bool(request.initial_references),
                        actor=self.context.actor if self.context else None,
                        kind=self.context.kind if self.context else 'user',
                        source_context=self.context.source_context if self.context else None)
            return ControlResult(True, 'session_ready', {'session_id': fresh.session_id, 'item_id': item, 'current_choice': baseline(fresh)})
        if isinstance(request, InterruptTurn):
            actor = self.context.actor if self.context else None
            from ..platform_registry import behavior
            member_stop = behavior(session.target.platform, 'member_stop', session, self.context, default=False)
            expected_turn_id = request.expected_turn_id
            starter = behavior(session.target.platform, 'verified_starter', self.context) if member_stop else None
            if member_stop:
                from cortex.actor_trust import may_interrupt
                if expected_turn_id is None:
                    active = self.store.active_turn(session.session_id)
                    expected_turn_id = active['turn_id'] if active else ''
                if not may_interrupt(self.store, session, actor, expected_turn_id, verified_starter=starter):
                    return ControlResult(False, 'interrupt_forbidden')
            if request.force:
                if self.force_stop and not member_stop:
                    return await self.force_stop(session, request.expected_turn_id, request.cutoff_ts or self.cutoff_ts)
                return await force_stop_session(self.store, session,
                    expected_turn_id=expected_turn_id, cutoff_ts=request.cutoff_ts or self.cutoff_ts,
                    expected_owner=request.expected_owner, context=self.context,
                    member_actor=actor if member_stop else None, member_starter=starter)
            active = self.store.active_turn(session.session_id)
            if not active or (expected_turn_id is not None and active['turn_id'] != expected_turn_id):
                return ControlResult(True, 'already_idle')
            if self.interrupt is None:
                raise CortexError('interrupt_transport_unavailable', category='command')
            result = await self.interrupt(session, active['turn_id'])
            return ControlResult(True, 'interrupted', result or {})
        if isinstance(request, QueueBarrier):
            item = self.store.ingest(session.session_id, request.request_key or 'barrier:' + uid(), (),
                kind='control', mode='queue', target=request.target, control={'operation': 'barrier'})
            return ControlResult(True, 'barrier_queued', {'item_id': item})
        raise CortexError('unknown_control_operation', category='command')

    async def model(self, session, request):
        argument = request.argument.strip()
        if argument == 'list' and (session.config.get('public') or session.config.get('semi_public')):
            from ..self_help import render, snapshot
            data = await snapshot(self.store, session, actor=self.context.actor if self.context else None,
                                  topic='models', catalog_reader=self.catalog)
            return ControlResult(True, 'adapter_reply', {'text': render(data, full_catalog=True)})
        base = channel_base(self.store, session, request.target)
        before = default_choice(self.store, base, request.target) if request.scope == 'channel' else baseline(session)
        data = {'scope': request.scope, 'before': before, 'current_choice': dialogue_choice(self.store, session) or baseline(session), 'inherited': baseline(base)}
        if not argument:
            return ControlResult(True, 'model_status', data)
        if argument == 'reset':
            result = await self.execute(SetModelChoice(target=request.target, session_id=session.session_id, scope=request.scope, reset=True))
            return replace(result, data={**data, **result.data, 'after': result.data.get('after', baseline(base))})
        if argument == 'list':
            choices, notes = await read_catalog(session, self.catalog, store=self.store)
            choices = {**choices, **{k: v for k, v in dsh_catalog().items() if k not in choices}}
            data.update(models=choices, aliases=model_shorthands(choices), notes=notes)
            return ControlResult(True, 'catalog', data)
        api = gemini_api_token(argument)
        if api is not None and restricted_model_scope(session):
            return ControlResult(False, 'model_unavailable')
        if api is not None or re.match(r'^(?:oc|opencode)(?:[/:]|$)', argument, re.I):
            choices, notes = await read_catalog(session, self.catalog, store=self.store)
            try:
                choice = await resolve_spawn_choice(self.store, session if api is not None else base, target=request.target, model=argument,
                                                     catalog=lambda _: (choices, notes))
            except ValueError as exc:
                matches = model_matches(argument, choices)
                return ControlResult(False, str(exc), {**data, 'matches': matches,
                                                       'requested': argument, 'notes': notes})
            executor = ControlExecutor(self.store, catalog=lambda _: (choices, notes), context=self.context, route_stage=self.route_stage)
            result = await executor.execute(SetModelChoice(target=request.target, session_id=session.session_id,
                                                           scope=request.scope, choice=choice))
            return replace(result, data={**data, **result.data, 'after': result.data.get('after', choice)})
        req_harness, req_model = None, argument
        for sep in ('/', ':'):
            prefix, found, rest = req_model.partition(sep)
            if found and prefix.lower() in SUPPORTED_HARNESSES and rest.strip():
                req_harness, req_model = prefix.lower(), rest.strip()
                break
        if is_direct_dsh_choice(argument):
            canonical = _match_dsh_model(req_model)
            choice = {'backend': 'dsh', 'model': canonical}
            choices, notes = {**dsh_catalog(), canonical: choice}, []
            data.update(models=choices, aliases=model_shorthands(choices), notes=notes)
        elif is_direct_claude_choice(argument):
            try:
                choice = await resolve_spawn_choice(self.store, base, target=request.target, model=argument, catalog=self.catalog)
            except ValueError as exc:
                return ControlResult(False, str(exc))
            choices, notes = {'claude/' + choice['model']: choice}, []
            data.update(models=choices, aliases=model_shorthands(choices), notes=notes)
        else:
            choices, notes = await read_catalog(session, self.catalog, store=self.store, include_efforts=True)
            choices = {**choices, **{k: v for k, v in dsh_catalog().items() if k not in choices}}
            data.update(models=choices, aliases=model_shorthands(choices), notes=notes)
            if req_harness is None and req_model.lower() in SUPPORTED_HARNESSES:
                choice = default_harness_choice(self.store, base, request.target, req_model.lower())
                choices = {**choices, choice['model']: choice}
            else:
                pool = ({k: v for k, v in choices.items() if v.get('backend') == req_harness}
                        if req_harness else choices)
                exact_visible = False
                if req_harness and req_model in pool and (session.config.get('public') or session.config.get('semi_public')):
                    from ..self_help import shared_catalog_entry
                    exact_visible = shared_catalog_entry(req_model, pool[req_model])
                matches, embedded = ([req_model], None) if exact_visible else model_effort_matches(req_model, pool)
                if len(matches) != 1:
                    return ControlResult(False, 'model_ambiguous' if matches else 'model_unavailable',
                                         {**data, 'matches': matches, 'requested': argument})
                choice = choices[matches[0]]
                if embedded:
                    try:
                        choice = await apply_spawn_effort(self.store, session, choice, embedded,
                                                          catalog=lambda _: (choices, notes))
                    except ValueError as exc:
                        return ControlResult(False, str(exc))
        # Reuse this operation's verified catalog rather than starting probes twice.
        executor = ControlExecutor(self.store, catalog=lambda _: (choices, notes), context=self.context, route_stage=self.route_stage)
        result = await executor.execute(SetModelChoice(target=request.target, session_id=session.session_id, scope=request.scope, choice=choice))
        return replace(result, data={**data, **result.data, 'after': result.data.get('after', choice)})


async def interrupt_worker(core, session, turn):
    from ..resources import worker_operation
    owner = core.db.execute('SELECT pid FROM runtime_owners WHERE session_id=?', (session.session_id,)).fetchone()
    if owner is None:
        raise CortexError('interrupt_worker_unavailable', category='command', retryable=True)
    return await worker_operation(core, {'session_id': session.session_id, 'context': {'pid': owner['pid']}}, 'interrupt', {'turn_id': turn})


def _has_residual_cgroup_tools(cfg: dict, token: str) -> bool:
    from pathlib import Path
    import re
    if not cfg.get('enabled') or not token or not re.fullmatch(r'[0-9a-f]{32}', token):
        return False
    from ..runtime import budget_domain as bd
    tools_procs = Path(cfg['cgroup_path']) / bd._unit(token) / 'tools' / 'cgroup.procs'
    try:
        return bool(tools_procs.exists() and tools_procs.read_text().strip())
    except OSError:
        return False


def _collect_descendant_targets(root_pid: int) -> list[tuple[int, int, str]]:
    """Collect (pid, pgid, birth) for root_pid and all current /proc descendants before signalling."""
    from pathlib import Path
    from ..runtime.pool import birth

    children_by_ppid: dict[int, list[tuple[int, int]]] = {}
    pgid_map: dict[int, int] = {}
    for entry in Path('/proc').iterdir():
        if not entry.name.isdigit():
            continue
        p = int(entry.name)
        try:
            fields = (entry / 'stat').read_text().rsplit(')', 1)[1].split()
            if fields[0] == 'Z':
                continue
            ppid, pgid = int(fields[1]), int(fields[2])
            children_by_ppid.setdefault(ppid, []).append((p, pgid))
            pgid_map[p] = pgid
        except (OSError, IndexError, ValueError):
            continue

    targets: list[tuple[int, int, str]] = []
    seen = set()
    stack = [root_pid]
    while stack:
        cur = stack.pop()
        if cur in seen:
            continue
        seen.add(cur)
        b = birth(cur)
        if b:
            targets.append((cur, pgid_map.get(cur, cur), b))
        for child_pid, _ in children_by_ppid.get(cur, ()):
            if child_pid not in seen:
                stack.append(child_pid)
    return targets


async def _terminate_owner_execution(owner: dict, cfg: dict | None = None) -> bool:
    import asyncio
    import os
    import re
    import signal
    from ..runtime import budget_domain as bd
    from ..runtime.pool import alive

    if cfg is None:
        try:
            cfg = bd.policy()
        except Exception:
            cfg = {'enabled': False}

    terminated = False
    token = str(owner.get('token') or '')
    pid = int(owner.get('pid') or 0)
    expected_birth = str(owner.get('birth') or '')
    targets = _collect_descendant_targets(pid) if pid > 0 and alive(pid, expected_birth) else []

    if cfg.get('enabled') and token and re.fullmatch(r'[0-9a-f]{32}', token):
        try:
            await asyncio.to_thread(bd.stop_unit, cfg, token)
            terminated = True
        except Exception:
            pass

    if targets:
        terminated = True
        # Harnesses (codex app-server, agy acp) call setsid(); snapshot the whole
        # descendant tree + process groups before killing the parent worker PID.
        for sig in (signal.SIGTERM, signal.SIGKILL):
            live_targets = [(p, pg, b) for p, pg, b in targets if alive(p, b)]
            if not live_targets:
                break
            signalled_pgids: set[int] = set()
            for p, pg, _ in live_targets:
                if pg > 1 and pg not in signalled_pgids:
                    signalled_pgids.add(pg)
                    try:
                        os.killpg(pg, sig)
                    except OSError:
                        pass
                try:
                    os.kill(p, sig)
                except OSError:
                    pass
            for _ in range(10):
                if not any(alive(p, b) for p, _, b in targets):
                    break
                await asyncio.sleep(0.05)
    from pathlib import Path
    group = Path(cfg['cgroup_path']) / bd._unit(token) if cfg.get('enabled') and token else None
    populated = bool(group and group.exists() and 'populated 1' in (group / 'cgroup.events').read_text())
    if populated or any(alive(p, b) for p, _, b in targets) or (pid and alive(pid, expected_birth)):
        raise CortexError('force_stop_cleanup_unconfirmed', 'execution still populated after host termination',
                          category='command', retryable=True)
    return terminated


async def force_stop_session(core, session, *, expected_turn_id=None, cutoff_ts=None,
                             expected_owner=None, context=None, member_actor=None, member_starter=None) -> ControlResult:
    """Host-plane force stop (!stop): settle Core ledger and kill execution cgroup/process without Harness RPC."""
    import asyncio
    from ..components import load
    from ..contracts import InputItem
    from ..runtime import budget_domain as bd
    if expected_owner is None:
        with core.tx():
            snapshot = core.force_stop_snapshot(session.session_id,
                expected_turn_id=expected_turn_id, cutoff_ts=cutoff_ts)
        expected_turn_id, cutoff_ts, expected_owner = (
            snapshot['expected_turn_id'], snapshot['cutoff_ts'], snapshot['expected_owner'])

    goal_paused = False
    goal_policy = goal_key = None
    provider = (session.config or {}).get('goal_provider')
    if provider and member_actor is None:
        try:
            policy = load(provider)(session)
            probe = InputItem(
                (context.source_key if context else 'force-stop'),
                'user',
                'queue',
                (),
                actor=(context.actor if context else None),
                source_context=(context.source_context if context else {}),
                target=session.target,
            )
            key = policy.key(policy.task(probe))
            if key:
                row = policy.store.get(key)
                if (row and row.get('state') in ('active', 'ready')
                        and row.get('updated_at', 0) <= cutoff_ts):
                    goal_policy, goal_key = policy, key
        except Exception:
            pass

    try:
        cfg = bd.policy()
    except Exception:
        cfg = {'enabled': False}

    residual_tools = False
    if core.db.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name='runtime_owners'").fetchone():
        owner_probe = core.db.execute(
            "SELECT token FROM runtime_owners WHERE session_id=?",
            (session.session_id,),
        ).fetchone()
        if owner_probe and owner_probe['token']:
            residual_tools = _has_residual_cgroup_tools(cfg, owner_probe['token'])

    ledger = core.force_stop(
        session.session_id,
        expected_turn_id=expected_turn_id,
        cutoff_ts=cutoff_ts,
        force_close_owner=(goal_policy is not None or residual_tools),
        expected_owner=expected_owner,
        member_actor=member_actor, member_starter=member_starter,
    )
    if ledger.get('forbidden'):
        return ControlResult(False, 'interrupt_forbidden')

    if goal_policy is not None and not ledger.get('stale'):
        try:
            goal_policy.store.mutate(goal_key, lambda now: {
                **now, 'state': 'paused', 'wake_requested': False,
                'presentation_pending': True, 'reason': 'owner force-stopped task (!stop)',
            }, expected_version=row.get('version'))
            goal_paused = True
        except Exception:
            # Goal persistence/presentation failure cannot prevent host cleanup.
            pass
    owner = ledger.get('owner')
    worker_terminated = False
    if owner is not None:
        try:
            worker_terminated = await _terminate_owner_execution(owner, cfg=cfg)
        except Exception as exc:
            error = CortexError('force_stop_cleanup_unconfirmed', str(exc), category='command', retryable=True)
            core.incident('force-stop:' + session.session_id, error.to_dict())
            return ControlResult(False, error.code)
        core.resolved('force-stop:' + session.session_id, {'cleanup_confirmed': True})

    # Presentation must never delay the actual host-plane termination.
    if goal_paused:
        try:
            await asyncio.wait_for(asyncio.to_thread(
                goal_policy.surface(goal_policy.config, goal_policy.store, goal_key).sync), timeout=3.0)
        except Exception:
            pass

    stopped_turn_id = ledger.get('turn_id')
    cancelled_items = ledger.get('cancelled_items') or []
    cancelled_wakeups = ledger.get('cancelled_wakeups') or []
    if not (stopped_turn_id or cancelled_items or cancelled_wakeups or goal_paused or worker_terminated or residual_tools):
        return ControlResult(True, 'already_idle')

    return ControlResult(
        True,
        'force_stopped',
        {
            'turn_id': stopped_turn_id,
            'cancelled_items': len(cancelled_items),
            'cancelled_wakeups': len(cancelled_wakeups),
            'goal_paused': goal_paused,
            'worker_terminated': worker_terminated,
        },
    )
