"""Shared typed control operations; neither IM syntax nor presentation."""
from copy import deepcopy
from dataclasses import asdict, replace
import json
import re

from azimuthd.core.edge.ports.contracts import CortexError, Target, ControlResult, CatalogQuery, ModelCommand, SetModelChoice, SpawnSession, InterruptTurn, QueueBarrier, ControlNotice, GoalCommand, UpdateCommand, HelpCommand
from azimuthd.core.policy.models.model_selection import dialogue_choice, SUPPORTED_HARNESSES, baseline, catalog_control, direct_control_choice, explicit_alias_control, local_control_catalog, default_choice, default_harness_choice, apply_choice, read_catalog, resolve_spawn_choice, channel_base, model_matches, model_shorthands, restricted_model_scope, model_effort_matches, apply_spawn_effort
from azimuthd.core.runtime.sessions.sessions import derive_session
from azimuthd.core.edge.ports.wire import dumps, uid

from azimuthd.core.custody.inbox.binding import resolve_session
from azimuthd.core.authority.task_authority import admit_native, grant_for, live_grant_for
from azimuthd.core.authority.grant import session_grant


class ModelCliAuthority:
    """Bind one maintenance invocation; a lost task lease never becomes local."""

    def __init__(self, store, config):
        import os
        from azimuthd.core.host.composition.configuration import route_table
        self.store = store
        self.token = os.environ.get('AZIMUTH_TASK_TOKEN')
        markers = ('TASK_TOKEN', 'TASK_API_URL', 'SESSION_ID', 'TASK_ID', 'HOST_OPS',
                   'TASK_EXPOSURE', 'PUBLIC_SESSION', 'SEMI_PUBLIC_SESSION')
        if not self.token and any(prefix + name in os.environ for prefix in ('AZIMUTH_', 'CORTEX_')
                                  for name in markers):
            raise PermissionError('task_lease_required')
        self.source = None
        if self.token:
            sid = store.lease(self.token)['session_id']
            if any(os.environ.get(key, sid) != sid for key in ('AZIMUTH_SESSION_ID', 'CORTEX_SESSION_ID')):
                raise PermissionError('turn_session_mismatch')
            self.source = store.session(sid)
        store.plugin_config = config
        if config.get('routes_file') or config.get('state_dir'):
            route_table(config, store=store)

    def require(self, session, action, *, route=False, management_action=None, native=False):
        from azimuthd.core.authority.field_policy import field_key, runtime_grant, runtime_policy
        from azimuthd.core.authority.grant import Principal
        field = field_key(session.target)
        if self.source is not None:
            lease = self.store.lease(self.token)
            resolve = live_grant_for if route else grant_for
            grant = resolve(self.store, self.source, context=lease)
            if self.source.session_id != session.session_id and not grant.allows('cross_session', field):
                raise PermissionError('cross_session_forbidden')
        else:
            # A host route editor is not a participant in the destination group.
            origin = session
            if route:
                from azimuthd.core.edge.ports.contracts import Session
                origin = Session('local:automation', Target('cli', 'local'), session.workspace, session.harness)
            grant = runtime_grant(self.store, origin, Principal('local:automation', human=False),
                                  policy=runtime_policy(self.store, session=session))
        if not grant.allows(action, field):
            raise PermissionError('control_forbidden')
        if route and action == 'control.model' and not (
                management_action and grant.manages(field) and grant.allows(management_action, field)):
            raise PermissionError('route_management_forbidden')
        if native and (not grant.allows('host_ops', field) or grant.fs.mode != 'host_unrestricted'
                       or grant.network.egress_mode != 'direct'):
            raise PermissionError('host_execution_forbidden')
        return grant

    @staticmethod
    def _catalog_key(session, key, item, lease_id, presenter):
        from azimuthd.core.edge.ports.contracts import service_obligation_key
        return service_obligation_key(session.session_id, 'control.model.read', session.target,
                                      (key, item, lease_id, presenter))

    @staticmethod
    def _check_catalog(store, session, grant, item):
        from azimuthd.core.authority.field_policy import field_key, runtime_policy
        from azimuthd.core.cognition.projection.task_help import shared_help_view
        from azimuthd.core.exposure.delivery_text import address_kind
        from azimuthd.core.authority.grant import SendLimit
        field = field_key(session.target)
        address = address_kind(session.target, 'existing')
        if (shared_help_view(grant) or runtime_policy(store, session=session).field_access(field) != 'private'
                or not grant.allows('control.model.read', field)
                or not grant.allows_text_send(field, 'display', address, 'control:' + item)):
            raise PermissionError('catalog_delivery_forbidden')
        # SendLimit is a namespace (it requires a nonempty suffix). The signed
        # obligation key separately binds the exact inbox item and thread.
        return SendLimit(field, 'display', address, 'control:')

    def enqueue_catalog(self, session, request_key, presenter):
        """Capture one read + its ordinary control reply, never native authorship."""
        from azimuthd.core.authority.model import TaskAuthority
        from azimuthd.core.authority.task_authority import capture_obligation, context_task
        from azimuthd.core.storage import task_authority, turn_grants
        store, sid = self.store, session.session_id
        key = 'catalog-check:' + request_key
        command = ModelCommand(target=session.target, session_id=sid, argument='list')
        with store.tx():
            if store.session(sid).target != session.target:
                raise PermissionError('catalog_target_changed')
            session = store.session(sid)
            grant = self.require(session, 'control.model.read')
            lease_id = None
            if self.token:
                lease = store.lease(self.token)
                source = context_task(store, lease)
                if source is None:
                    raise PermissionError('task_binding_missing')
                # Keep the bearer secret out of the durable inbox. Bind the exact
                # turn as well, so row recycling cannot revive a dead lease.
                rowid = store.db.execute('SELECT rowid FROM leases WHERE token=?', (self.token,)).fetchone()[0]
                lease_id = [lease['task_id'], rowid]
            # A retry must not attach a new ceiling to an existing inbox item.
            prior = store.db.execute("SELECT item_id FROM inbox WHERE session_id=? AND kind='control' AND source_key=?",
                                     (sid, key)).fetchone()
            if prior:
                self._check_catalog(store, session, grant, prior[0])
                previous = task_authority.get(store.db, self._catalog_key(session, key, prior[0], lease_id, presenter))
                if not previous or turn_grants.ceiling(store, previous) is None:
                    raise PermissionError('catalog_binding_mismatch')
                return prior[0]
            item = store.ingest(sid, key, (), kind='control', mode='queue', target=session.target,
                control=asdict(command), source_context={'control_ordered': False, 'control_presenter': presenter,
                    'control_kind': 'automatic', 'catalog_lease': lease_id})
            limit = self._check_catalog(store, session, grant, item)
            field = limit.field
            binding = self._catalog_key(session, key, item, lease_id, presenter)
            task = TaskAuthority(binding, source.origin_actor if self.token else 'local:automation',
                                 source.origin_field if self.token else field,
                                 self.source.session_id if self.source else sid, allowed_target_fields=(field,))
            cap = replace(grant, allowed_actions={'control.model.read', 'display'},
                          target_fields={field}, management_fields=(), api_surfaces=(),
                          plugins=(), services=(), asset_scopes=(), service_routes=(), send_limits=(limit,)).intersect(grant)
            capture_obligation(store, store.db, task, cap)
            return item

    @classmethod
    def catalog_grant(cls, store, session, request, row):
        """Only an exact, host-bound list may reach the private presenter."""
        from azimuthd.core.authority.task_authority import grant_for_task
        from azimuthd.core.storage import task_authority, turn_grants
        source = json.loads(row['source_context'])
        lease_id = source['catalog_lease']
        item = row['item_id']
        expected = ModelCommand(target=session.target, session_id=session.session_id, argument='list')
        if (request != expected or row['actor'] or row['kind'] != 'control'
                or source.get('control_kind') != 'automatic' or row['session_id'] != session.session_id
                or json.loads(row['target'] or 'null') != asdict(session.target)):
            raise PermissionError('invalid_catalog_request')
        key = cls._catalog_key(session, row['source_key'], item, lease_id, source.get('control_presenter'))
        task = task_authority.get(store.db, key)
        if not task or turn_grants.ceiling(store, task) is None:
            raise PermissionError('catalog_binding_missing')
        if lease_id is not None:
            lease = store.db.execute('SELECT token FROM leases WHERE task_id=? AND rowid=?', lease_id).fetchone()
            if not lease or store.lease(lease[0])['session_id'] != task.writer_session_id:
                raise PermissionError('task_lease_inactive')
        grant = grant_for_task(store, session, task)
        cls._check_catalog(store, session, grant, item)
        return grant, key


class ControlExecutor:
    def __init__(self, store, *, bindings=None, catalog=None, interrupt=None, force_stop=None, context=None, cutoff_ts=None, route_stage=None, model_authority=None):
        self.store, self.bindings, self.catalog = store, bindings, catalog
        self.interrupt = interrupt
        self.force_stop = force_stop
        self.context = context
        self.cutoff_ts = cutoff_ts
        self.route_stage = route_stage
        self.model_authority = model_authority

    def session(self, target, session_id=None):
        return resolve_session(self.store, target, session_id, bindings=self.bindings)

    def bind_catalog(self, row, session, request):
        grant, key = ModelCliAuthority.catalog_grant(self.store, session, request, row)
        self.model_authority = lambda _: grant
        return grant, key

    @staticmethod
    def interrupt_grant(store, session, context, request):
        """Recheck the same stop at inbox admission and execution, including replay."""
        if not context or context.kind == 'user':
            return admit_native(store, session, context.actor if context else None,
                                source_ref=context.source_key if context else None)
        from azimuthd.core.edge.ports.contracts import service_obligation_key
        from azimuthd.core.storage import task_authority, turn_grants

        source = context.source_context
        name, key = source.get('caller_service'), source.get('request_key')
        sid = f'companion:{name}'
        if (context.kind != 'c2c' or not name or not key or context.actor != sid
                or source.get('source_session') != sid or context.source_key != f'companion-interrupt:{name}:{key}'
                or session.target != request.target or session.session_id != request.session_id):
            return None
        binding = service_obligation_key(sid, 'control.stop', session.target,
                                         (session.session_id, key, request.expected_turn_id, request.force))
        if source.get('task_authority_id') != binding:
            return None
        try:
            with store.tx():
                task = task_authority.get(store.db, binding)
                if not task or task.origin_actor != f'service:{name}':
                    return None
                ceiling = turn_grants.ceiling(store, task)
                if ceiling is None:
                    return None
                producer = store.session(sid)
                current = grant_for(store, producer, context={
                    'caller_service': name, 'session_id': sid, 'task_id': sid})
                grant = current.intersect(ceiling)
                field = f'{session.target.platform}:{session.target.channel}'
                if not grant.allows('control.stop', field):
                    return None
                if sid != session.session_id and not grant.allows('cross_session', field):
                    return None
                return grant
        except (KeyError, PermissionError):
            return None

    def allows_model(self, session, request, grant):
        """Use the original typed command both before discovery and at commit."""
        from azimuthd.core.authority.field_policy import field_key
        field = field_key(request.target)
        writing = (isinstance(request, SetModelChoice)
                   or isinstance(request, ModelCommand) and request.argument.strip() not in ('', 'list')
                   or isinstance(request, SpawnSession) and (request.model_override or request.model_name))
        if not writing:
            return grant.allows('control.model.read', field)
        if grant.allows('control.model', field):
            return True
        return (isinstance(request, ModelCommand) and request.scope == 'channel'
                and self.model_authority is None and self.context is not None
                and self.context.kind == 'user' and bool(self.context.actor)
                and field == field_key(session.target)
                and grant.allows('control.model.channel', field))

    async def execute(self, request):
        spawning = isinstance(request, SpawnSession)
        session = self.session((request.base_target or request.target) if spawning else request.target,
                               (request.base_session_id or request.session_id) if spawning else request.session_id)
        if request.workspace and request.workspace != session.workspace:
            raise CortexError('workspace_binding_mismatch', category='routing')
        if isinstance(request, ControlNotice):
            return ControlResult(True,'adapter_reply',{'text':request.text})
        actor = self.context.actor if self.context and self.context.kind == 'user' else None
        if isinstance(request, InterruptTurn):
            grant = self.interrupt_grant(self.store, session, self.context, request)
            if grant is None:
                return ControlResult(False, 'interrupt_forbidden')
        elif self.model_authority and isinstance(request, (ModelCommand, CatalogQuery, SetModelChoice)):
            grant = self.model_authority(session)
        else:
            grant = admit_native(self.store, session, actor, source_ref=self.context.source_key if self.context else None)
        field = f'{request.target.platform}:{request.target.channel}'
        base_session = session
        session = replace(session, config={**session.config, 'turn_grant': grant.to_dict()})
        if isinstance(request, (SetModelChoice, ModelCommand, CatalogQuery, SpawnSession)):
            if not self.allows_model(session, request, grant):
                return ControlResult(False, 'control_forbidden')
            if spawning and field != f'{session.target.platform}:{session.target.channel}' and not grant.allows(
                    'cross_session', field):
                return ControlResult(False, 'control_forbidden')
        if isinstance(request, UpdateCommand):
            from azimuthd.core.host.lifecycle.update.im_commands import control
            return await control(self.store, session, request, self.context, grant=grant)
        from azimuthd.core.capabilities.plugins.plugin_registry import control as plugin_control
        if handler := plugin_control(session.config, type(request)):
            return await handler(self.store, session, request, self.context)
        if isinstance(request, HelpCommand):
            from azimuthd.core.cognition.projection.task_help import render, snapshot
            data = await snapshot(self.store, session, actor=self.context.actor if self.context else None,
                                  topic=request.topic, catalog_reader=self.catalog, grant=grant)
            return ControlResult(True, 'adapter_reply', {'text': render(data)})
        if isinstance(request, GoalCommand):
            if not grant.allows('control.goal', field):
                return ControlResult(False, 'control_forbidden')
            from azimuthd.core.events.scheduling.goals import control
            return await control(self.store,session,request,self.context)
        if isinstance(request, ModelCommand):
            return await self.model(session, request)
        if isinstance(request, CatalogQuery):
            choices, notes = await read_catalog(session, self.catalog, store=self.store)
            return ControlResult(True, 'catalog', {'models': choices, 'aliases': model_shorthands(choices),
                'harnesses': sorted({c['backend'] for c in choices.values()}),
                'current_choice': dialogue_choice(self.store, session), 'notes': notes})
        if isinstance(request, SetModelChoice):
            return await self._commit_model(session, request, request.choice, self.catalog, reset=request.reset)
        if spawning:
            selected = request.model_override
            if selected or request.model_name:
                from azimuthd.core.policy.models.model_selection import resolve_spawn_model_request
                selected = await resolve_spawn_model_request(self.store, session, request, selected, self.catalog)
                if isinstance(selected, ControlResult):
                    return selected
            with self.store.tx():
                factory = getattr(self.bindings, 'spawn_session', None)
                if factory and request.reuse_target and not request.new_session_id:
                    fresh = factory(base_session, request.target, selected)
                else:
                    fresh = derive_session(self.store, base_session, request.target, selected,
                        session_id=request.new_session_id, request_key=request.request_key, reuse_target=request.reuse_target)
                mode = fresh.config.get('input_mode') or self.store.db.execute('SELECT default_mode FROM sessions WHERE session_id=?', (session.session_id,)).fetchone()[0]
                if not self.store.db.execute('SELECT 1 FROM sessions WHERE session_id=?', (fresh.session_id,)).fetchone():
                    self.store.put_session(fresh, default_mode=mode)
                item = None
                if request.initial_input or request.initial_references:
                    from azimuthd.core.custody.inbox.messages import input_parts
                    parts = input_parts(request.initial_input, request.initial_references)
                    item = self.store.ingest(fresh.session_id, request.input_source_key or request.request_key or 'spawn:' + fresh.session_id,
                        parts, target=request.target, mode=request.input_mode, preparing=bool(request.initial_references),
                        actor=self.context.actor if self.context else None,
                        kind=self.context.kind if self.context else 'user',
                        source_context=self.context.source_context if self.context else None)
            return ControlResult(True, 'session_ready', {'session_id': fresh.session_id, 'item_id': item, 'current_choice': baseline(fresh)})
        if isinstance(request, InterruptTurn):
            actor = self.context.actor if self.context else None
            from azimuthd.core.edge.ports.platform_registry import behavior
            member_stop = not grant.allows('control.stop', field)
            if member_stop and not grant.allows('control.stop_own', field):
                return ControlResult(False, 'interrupt_forbidden')
            expected_turn_id = request.expected_turn_id
            starter = behavior(session.target.platform, 'verified_starter', self.context) if member_stop else None
            if member_stop:
                from azimuthd.core.authority.identity.actors import may_interrupt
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
            if not grant.allows('control.queue', field):
                return ControlResult(False, 'control_forbidden')
            item = self.store.ingest(session.session_id, request.request_key or 'barrier:' + uid(), (),
                kind='control', mode='queue', target=request.target, control={'operation': 'barrier'})
            return ControlResult(True, 'barrier_queued', {'item_id': item})
        raise CortexError('unknown_control_operation', category='command')

    async def _commit_model(self, session, request, choice, catalog, *, reset=False):
        # Preserve the command that selected the choice. An external SetModelChoice
        # cannot stand in for the locally authorized channel command.
        if request.scope not in {'session', 'channel'}:
            raise CortexError('invalid_model_scope', category='command')
        if reset:
            choice = None
        else:
            from azimuthd.core.policy.models.model_selection import validate_requested_choice
            choice = await validate_requested_choice(self.store, session, choice, catalog)
            if isinstance(choice, ControlResult):
                return choice
        # Discovery may have yielded. Check the original ceiling and the current
        # binding before projecting the effective model or editing the route.
        fresh = self.session(request.target, session.session_id)
        actor = self.context.actor if self.context and self.context.kind == 'user' else None
        live = (self.model_authority(fresh) if self.model_authority else
                admit_native(self.store, fresh, actor, source_ref=self.context.source_key if self.context else None))
        grant = session_grant(session).intersect(live)
        if not self.allows_model(fresh, request, grant):
            return ControlResult(False, 'control_forbidden')
        session = replace(fresh, config={**fresh.config, 'turn_grant': grant.to_dict()})
        from azimuthd.core.policy.models.model_roles import as_choice, choice_spec
        from azimuthd.core.policy.models.model_selection import refresh_model
        from azimuthd.core.edge.ports.harness_registry import require_session_capabilities
        if choice:
            selected_spec = choice_spec(choice)
        elif request.scope == 'channel':
            from copy import deepcopy
            from azimuthd.core.policy.models.model_roles import resolve_effective_model
            from azimuthd.core.edge.ports.platform_registry import activate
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
            from azimuthd.core.edge.ports.platform_registry import behavior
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

    async def model(self, session, request):
        from azimuthd.core.cognition.projection.task_help import shared_catalog_entry, shared_help_view
        grant = session_grant(session)
        shared = shared_help_view(grant)
        argument = request.argument.strip()
        if argument == 'list' and shared:
            from azimuthd.core.cognition.projection.task_help import render, snapshot
            data = await snapshot(self.store, session, actor=self.context.actor if self.context else None,
                                  topic='models', catalog_reader=self.catalog, grant=grant)
            return ControlResult(True, 'adapter_reply', {'text': render(data, full_catalog=True)})
        base = channel_base(self.store, session, request.target)
        base = replace(base, config={**base.config, 'turn_grant': session.config['turn_grant']})
        before = default_choice(self.store, base, request.target) if request.scope == 'channel' else baseline(session)
        data = {'scope': request.scope, 'before': before, 'current_choice': dialogue_choice(self.store, session) or baseline(session), 'inherited': baseline(base)}
        if not argument:
            return ControlResult(True, 'model_status', data)
        if argument == 'reset':
            result = await self._commit_model(session, request, None, self.catalog, reset=True)
            return replace(result, data={**data, **result.data, 'after': result.data.get('after', baseline(base))})
        if argument == 'list':
            choices, notes = await read_catalog(session, self.catalog, store=self.store)
            choices = {**choices, **{k: v for k, v in local_control_catalog().items() if k not in choices}}
            data.update(models=choices, aliases=model_shorthands(choices), notes=notes)
            return ControlResult(True, 'catalog', data)
        credential_bound, catalog_route = catalog_control(argument)
        if credential_bound and restricted_model_scope(session):
            return ControlResult(False, 'model_unavailable')
        if catalog_route:
            choices, notes = await read_catalog(session, self.catalog, store=self.store)
            try:
                choice = await resolve_spawn_choice(self.store, session if credential_bound else base, target=request.target, model=argument,
                                                     catalog=lambda _: (choices, notes))
            except ValueError as exc:
                matches = model_matches(argument, choices)
                return ControlResult(False, str(exc), {**data, 'matches': matches,
                                                       'requested': argument, 'notes': notes})
            result = await self._commit_model(session, request, choice, lambda _: (choices, notes))
            return replace(result, data={**data, **result.data, 'after': result.data.get('after', choice)})
        req_harness, req_model = None, argument
        for sep in ('/', ':'):
            prefix, found, rest = req_model.partition(sep)
            if found and prefix.lower() in SUPPORTED_HARNESSES and rest.strip():
                req_harness, req_model = prefix.lower(), rest.strip()
                break
        if direct := direct_control_choice(argument, req_model):
            choice, choices = direct
            notes = []
            data.update(models=choices, aliases=model_shorthands(choices), notes=notes)
        elif explicit_alias_control(argument):
            try:
                choice = await resolve_spawn_choice(self.store, base, target=request.target, model=argument, catalog=self.catalog)
            except ValueError as exc:
                return ControlResult(False, str(exc))
            choices, notes = {choice['backend'] + '/' + choice['model']: choice}, []
            data.update(models=choices, aliases=model_shorthands(choices), notes=notes)
        else:
            choices, notes = await read_catalog(session, self.catalog, store=self.store, include_efforts=True)
            choices = {**choices, **{k: v for k, v in local_control_catalog().items() if k not in choices}}
            data.update(models=choices, aliases=model_shorthands(choices), notes=notes)
            if req_harness is None and req_model.lower() in SUPPORTED_HARNESSES:
                choice = default_harness_choice(self.store, base, request.target, req_model.lower())
                choices = {**choices, choice['model']: choice}
            else:
                pool = ({k: v for k, v in choices.items() if v.get('backend') == req_harness}
                        if req_harness else choices)
                exact_visible = False
                if req_harness and req_model in pool and shared:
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
        result = await self._commit_model(session, request, choice, lambda _: (choices, notes))
        return replace(result, data={**data, **result.data, 'after': result.data.get('after', choice)})


async def interrupt_worker(core, session, turn):
    from azimuthd.core.runtime.sessions.resources import worker_operation
    owner = core.db.execute('SELECT pid FROM runtime_owners WHERE session_id=?', (session.session_id,)).fetchone()
    if owner is None:
        raise CortexError('interrupt_worker_unavailable', category='command', retryable=True)
    return await worker_operation(core, {'session_id': session.session_id, 'context': {'pid': owner['pid']}}, 'interrupt', {'turn_id': turn})


def _has_residual_cgroup_tools(cfg: dict, token: str) -> bool:
    from pathlib import Path
    import re
    if not cfg.get('enabled') or not token or not re.fullmatch(r'[0-9a-f]{32}', token):
        return False
    from azimuthd.core.runtime.sessions import budget_domain as bd
    tools_procs = Path(cfg['cgroup_path']) / bd._unit(token) / 'tools' / 'cgroup.procs'
    try:
        return bool(tools_procs.exists() and tools_procs.read_text().strip())
    except OSError:
        return False


def _collect_descendant_targets(root_pid: int) -> list[tuple[int, int, str]]:
    """Collect (pid, pgid, birth) for root_pid and all current /proc descendants before signalling."""
    from pathlib import Path
    from azimuthd.core.runtime.sessions.pool import birth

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
    from azimuthd.core.runtime.sessions import budget_domain as bd
    from azimuthd.core.runtime.sessions.pool import alive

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
    from azimuthd.core.edge.ports.components import load
    from azimuthd.core.edge.ports.contracts import InputItem
    from azimuthd.core.runtime.sessions import budget_domain as bd
    if expected_owner is None:
        with core.tx():
            snapshot = core.force_stop_snapshot(session.session_id,
                expected_turn_id=expected_turn_id, cutoff_ts=cutoff_ts)
        expected_turn_id, cutoff_ts, expected_owner = (
            snapshot['expected_turn_id'], snapshot['cutoff_ts'], snapshot['expected_owner'])

    goal_paused = False
    goal_policy = goal_key = None
    provider = (session.config or {}).get('goal_provider')
    grant = session_grant(session)
    field = f'{session.target.platform}:{session.target.channel}'
    if provider and member_actor is None and grant.allows('control.goal', field):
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

    propagate = bool(context and grant.prompt_profile.human_authority
                     and grant.allows('control.stop', field) and grant.allows('cross_session', field))
    ledger = core.force_stop(
        session.session_id,
        expected_turn_id=expected_turn_id,
        cutoff_ts=cutoff_ts,
        force_close_owner=(goal_policy is not None or residual_tools),
        expected_owner=expected_owner,
        member_actor=member_actor, member_starter=member_starter, propagate=propagate,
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
    cancel_requests = ledger.get('cancel_requests', 0)
    if not (stopped_turn_id or cancelled_items or cancelled_wakeups or goal_paused or worker_terminated or residual_tools or cancel_requests):
        return ControlResult(True, 'already_idle')

    return ControlResult(
        True,
        'cooperative_cancel_requested' if cancel_requests and not (stopped_turn_id or cancelled_items or cancelled_wakeups or goal_paused or worker_terminated or residual_tools) else 'force_stopped',
        {
            'turn_id': stopped_turn_id,
            'cancelled_items': len(cancelled_items),
            'cancelled_wakeups': len(cancelled_wakeups),
            'goal_paused': goal_paused,
            'worker_terminated': worker_terminated,
            'cancel_requests': cancel_requests,
        },
    )


async def consume_cooperative_cancels(store):
    """Consume the committed control request without a model wake or a force kill."""
    import asyncio
    import json

    from azimuthd.core.events.bus.runs import _cancel_authorized
    cursor = None
    while True:
        page = store.db.execute("""SELECT e.* FROM event_matches m JOIN events e USING(source,event_id)
            WHERE m.subscription='@cancel' AND m.state='control_pending' AND e.waitpoint_id IS NULL
              AND (? IS NULL OR (e.accepted,e.event_id) > (?,?))
            ORDER BY e.accepted,e.event_id LIMIT 64""",
                                (None, None, None) if cursor is None else (cursor[0], *cursor)).fetchall()
        for event in page:
            cursor = (event['accepted'], event['event_id'])
            body = json.loads(event['payload'])
            sid, run = body['target'], body['target_run']
            claim = store.db.execute("SELECT finished FROM event_runs WHERE session_id=? AND run_id=?", (sid,run)).fetchone()
            accepted = False
            if not claim or claim['finished'] is not None or not _cancel_authorized(store, body['parent'], sid, parent_run=body['parent_run'], child_run=run):
                state = 'superseded'
            else:
                turn = store.db.execute("""SELECT turn_id FROM turns WHERE session_id=? AND run_id=?
                                            AND state='running'""", (sid,run)).fetchone()
                if not turn:
                    continue
                try:
                    result = await interrupt_worker(store, store.session(sid), turn['turn_id'])
                    accepted = isinstance(result, dict) and 'consumed_item_ids' in result
                except (OSError, CortexError, KeyError):
                    continue
                if not accepted:
                    continue
                state = 'consumed'
            with store.tx():
                store.db.execute("""UPDATE event_matches SET state=? WHERE source=? AND event_id=?
                    AND subscription='@cancel' AND state='control_pending'""", (state,event['source'],event['event_id']))
        if len(page) < 64:
            cursor = None
            await asyncio.sleep(.5)
        else:
            await asyncio.sleep(0)
