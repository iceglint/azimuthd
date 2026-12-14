"""One durable ingress for content and typed controls, with ordered recovery."""
from azimuthd.core.egress import Egress
from dataclasses import asdict, replace
import asyncio
import inspect
import json
import os
from pathlib import Path

from ..contracts import (CortexError, Part, Session, Target, ControlResult, ControlRequest,
    IngressContext, IngressResult, MessageRequest, ModelCommand, CatalogQuery,
    SetModelChoice, SpawnSession, InterruptTurn, QueueBarrier, ControlNotice,GoalCommand,CalibrationCommand,UpdateCommand,HelpCommand)
from ..store import dumps
from .commands import ControlExecutor, interrupt_worker
from .messages import MessageIntake
from ..model_selection import SUPPORTED_HARNESSES, read_catalog
from ..runtime.control import process_birth

_CONTROL_LOCKS={}


def request_from_dict(value):
    value = dict(value)
    value.pop('result', None)
    operation = value.pop('operation')
    types = {'catalog': CatalogQuery, 'model': ModelCommand, 'set_model': SetModelChoice,
             'spawn': SpawnSession, 'interrupt': InterruptTurn, 'barrier': QueueBarrier, 'notice':ControlNotice,'goal':GoalCommand,'calibrate':CalibrationCommand,'update':UpdateCommand,'help':HelpCommand}
    cls = types.get(operation)
    if cls is None:
        raise CortexError('unknown_control_operation', operation, category='command')
    value['target'] = Target(**value['target'])
    if value.get('base_target'):
        value['base_target'] = Target(**value['base_target'])
    if 'initial_input' in value:
        value['initial_input'] = tuple(Part.from_dict(p) for p in value['initial_input'])
    return cls(**value)


class Ingress:
    def __init__(self, store, resolve_session=None, *, bindings=None, prepare_media=None,
                 prepare_immediately=True, catalog=None, interrupt=None, force_stop=None, components=None):
        self.store, self.bindings = store, bindings
        self.resolve_session = resolve_session
        self.catalog, self.interrupt, self.force_stop = catalog, interrupt, force_stop
        self.components = components or {}
        self.messages = MessageIntake(store, resolve_session, prepare_media=prepare_media,
                                      prepare_immediately=prepare_immediately)

    async def resolve(self, target, session_id=None):
        if session_id:
            session = self.store.session(session_id)
        elif self.bindings:
            session = self.bindings.resolve(target)
        elif self.resolve_session:
            session = self.resolve_session(target.platform, target.channel, target.thread)
        else:
            session = ControlExecutor(self.store).session(target)
        if inspect.isawaitable(session):
            session = await session
        if not isinstance(session, Session):
            raise CortexError('session_binding_missing', str(target), category='routing')
        if (session.target.platform, session.target.channel) != (target.platform, target.channel):
            raise CortexError('session_target_mismatch', category='routing')
        return self.bind(session)

    def bind(self,session):
        """Accept a binding source's Session without changing an existing identity."""
        try:
            stored = self.store.session(session.session_id)
        except KeyError:
            self.store.put_session(session, default_mode=session.config.get('input_mode', 'steer'))
        else:
            if stored.workspace != session.workspace or stored.target != session.target:
                raise CortexError('session_binding_changed', session.session_id, category='routing')
        return session

    async def submit(self, request, *, context, ordered=None, session=None):
        if isinstance(request, MessageRequest):
            if session is None:
                session = await self.resolve(request.target, request.session_id)
            elif session.target != request.target or session.session_id != request.session_id:
                raise CortexError('session_target_mismatch', category='routing')
            item = await self.messages.accept(platform=request.target.platform, channel=request.target.channel,
                thread=request.target.thread, source_key=context.source_key, text='', parts=request.parts,
                references=request.references, mode=request.mode, kind=context.kind, actor=context.actor,
                session=session, source_context=context.source_context, author_input=context.author_input)
            actual = self.store.db.execute('SELECT session_id FROM inbox WHERE item_id=?', (item,)).fetchone() if item else None
            return IngressResult('accepted' if item else 'ignored', item, actual[0] if actual else session.session_id)
        if not isinstance(request, ControlRequest):
            raise TypeError('typed MessageRequest or ControlRequest required')
        spawning = isinstance(request, SpawnSession)
        target = (request.base_target or request.target) if spawning else request.target
        sid = (request.base_session_id or request.session_id) if spawning else request.session_id
        session = await self.resolve(target, sid)
        request = replace(request, session_id=session.session_id)
        if spawning and not request.request_key:
            request = replace(request, request_key=context.source_key)
        metadata = {**context.source_context, 'control_presenter': context.presenter}
        if ordered is None:
            ordered = isinstance(request, QueueBarrier) or (
                isinstance(request, (ModelCommand, SetModelChoice)) and request.scope == 'channel'
                and not (isinstance(request, ModelCommand) and request.argument in ('', 'list'))) or (
                isinstance(request,GoalCommand) and request.action not in ('pause','off','status','show'))
        metadata['control_ordered']=bool(ordered)
        with self.store.tx():
            if isinstance(request, InterruptTurn):
                if request.force and request.expected_owner is None:
                    request = replace(request, **self.store.force_stop_snapshot(
                        session.session_id, expected_turn_id=request.expected_turn_id, cutoff_ts=request.cutoff_ts))
                elif request.expected_turn_id is None:
                    active = self.store.active_turn(session.session_id)
                    request = replace(request, expected_turn_id=active['turn_id'] if active else '')
            wire = asdict(request)
            from azimuthd.core.source_events import admit_ingress
            item = admit_ingress(self.store, session.session_id, context.source_key, (), kind='control', mode='queue',
                actor=context.actor, target=request.target, control=wire, source_context=metadata)
        row = self.store.db.execute('SELECT * FROM inbox WHERE item_id=?', (item,)).fetchone()
        if row['state'] in ('completed', 'failed'):
            summary = (json.loads(row['control']) or {}).get('result', {})
            result = ControlResult(summary.get('ok', row['state'] == 'completed'), summary.get('code', row['state']), summary.get('data', {}))
            return await self._prepare_spawn(request,IngressResult(row['state'], item, summary.get('data', {}).get('session_id', session.session_id), result))
        if ordered:
            return IngressResult('accepted', item, session.session_id)
        return await self._prepare_spawn(request,await self.execute_item(row))

    async def _prepare_spawn(self,request,result):
        item=result.result.data.get('item_id') if result.result else None
        if (isinstance(request,SpawnSession) and request.initial_references and item
                and self.messages.prepare_immediately and self.messages.prepare_media is not None):
            await self.prepare_item(item)
        return result

    async def execute_item(self, row):
        key=(str(Path(self.store.path).resolve()),row['item_id'])
        lock=_CONTROL_LOCKS.setdefault(key,asyncio.Lock())
        owner={'pid':os.getpid(),'birth':process_birth(os.getpid())}
        try:
            async with lock:
                with self.store.tx():
                    row=self.store.db.execute('SELECT * FROM inbox WHERE item_id=?',(row['item_id'],)).fetchone()
                    terminal=self._terminal(row)
                    if terminal:return terminal
                    source=json.loads(row['source_context'] or '{}');current=source.get('control_owner')
                    if current and current!=owner and current.get('birth') and process_birth(current['pid'])==current['birth']:
                        return IngressResult('accepted',row['item_id'],row['session_id'])
                    self.store.db.execute('UPDATE inbox SET source_context=? WHERE item_id=?',
                        (dumps({**source,'control_owner':owner}),row['item_id']))
                try:return await self._execute_item(row)
                finally:
                    with self.store.tx():
                        live=self.store.db.execute('SELECT source_context FROM inbox WHERE item_id=?',(row['item_id'],)).fetchone()
                        source=json.loads(live[0] or '{}')
                        if source.get('control_owner')==owner:
                            source.pop('control_owner');self.store.db.execute('UPDATE inbox SET source_context=? WHERE item_id=?',(dumps(source),row['item_id']))
        finally:
            if not lock.locked() and not getattr(lock,'_waiters',None):_CONTROL_LOCKS.pop(key,None)

    @staticmethod
    def _terminal(row):
        if row['state'] not in ('completed','failed'):return None
        summary=json.loads(row['control']).get('result',{})
        return IngressResult(row['state'],row['item_id'],summary.get('data',{}).get('session_id',row['session_id']),
            ControlResult(summary.get('ok',False),summary.get('code',row['state']),summary.get('data',{})))

    async def _execute_item(self, row):
        session = self.store.session(row['session_id'])
        wire = json.loads(row['control'])
        source = json.loads(row['source_context'] or '{}')
        presenter = source.get('control_presenter') or session.config.get('control_presenter') or self.components.get(session.target.platform, {}).get('control_presenter')
        provenance={k:v for k,v in source.items() if k not in ('control_owner','control_ordered','control_presenter','admission_pending')}
        context = IngressContext(source_key=row['source_key'], actor=row['actor'], source_context=provenance, presenter=presenter)
        target = Target(**json.loads(row['target'])) if row['target'] else session.target
        legacy_thread = wire.get('name') == 'thread'
        legacy_reply = wire.get('name') == 'reply'
        if wire.get('name') == 'model':
            request = ModelCommand(target=target, session_id=session.session_id,
                                   scope='channel', argument=wire.get('body',wire.get('argument','')))
            if request.argument not in ('','list') and (not session.config.get('owner_user_id') or row['actor']!=session.config['owner_user_id']):
                return self._complete(row,wire,context,presenter,ControlResult(False,'control_forbidden'),session,False)
        elif legacy_thread:
            request = ModelCommand(target=target, session_id=session.session_id,
                                   argument=wire.get('model') or '')
        elif legacy_reply:
            request = None
        elif wire.get('name')=='barrier':request=QueueBarrier(target=target,session_id=session.session_id)
        else:
            pending={**wire,'target':wire.get('target') or asdict(target),'session_id':wire.get('session_id') or session.session_id}
            if pending.get('operation')=='reset':pending.update(operation='model',argument='reset')
            if pending.get('operation')=='queue':pending.update(operation='barrier');pending.pop('argument',None)
            if pending.get('operation')=='interrupt':
                pending.pop('argument',None)
                if pending.get('expected_turn_id') is None:
                    active = (
                        self.store.db.execute(
                            "SELECT turn_id, started FROM turns WHERE session_id=? AND state IN ('running','presenting') ORDER BY started DESC LIMIT 1",
                            (session.session_id,),
                        ).fetchone()
                        if pending.get('force')
                        else self.store.active_turn(session.session_id)
                    )
                    pending['expected_turn_id']=active['turn_id'] if active and active['started']<=row['created'] else ''
            request = request_from_dict(pending)
        executor = ControlExecutor(self.store, bindings=self.bindings, catalog=self.catalog,
            context=context, cutoff_ts=row['created'], force_stop=self.force_stop,
            interrupt=self.interrupt or (lambda s, t: interrupt_worker(self.store, s, t)))
        if isinstance(request, QueueBarrier):
            result = ControlResult(True, 'barrier_passed')
        elif legacy_reply:
            result = ControlResult(True, 'adapter_reply', {'text': wire.get('text', '')})
        else:
            result = None
        # Resolve catalogs without holding SQLite's write reservation. Reuse
        # that exact result for the subsequent atomic mutation + receipt.
        from ..model_selection import is_direct_claude_choice, is_direct_dsh_choice

        def direct(value):
            return is_direct_dsh_choice(value) or is_direct_claude_choice(value)

        filtered_list = (isinstance(request, ModelCommand) and request.argument == 'list'
                         and (session.config.get('public') or session.config.get('semi_public')))
        atomic=isinstance(request,(ModelCommand,SetModelChoice,SpawnSession)) and not filtered_list
        needs_catalog=((isinstance(request,ModelCommand) and request.argument not in ('','reset')
                and not direct(request.argument)) or
            (isinstance(request,SetModelChoice) and not request.reset
                and not direct(request.choice)) or
            (isinstance(request,SpawnSession) and (
                (request.model_override and not direct(request.model_override)) or (
                request.model_name and request.model_name.lower() not in SUPPORTED_HARNESSES
                and not direct(request.model_name)))))
        if needs_catalog and not filtered_list:
            catalog=await read_catalog(session,self.catalog,store=self.store)
            executor.catalog=lambda _:catalog
        if atomic:
            with self.store.tx():
                terminal=self._terminal(self.store.db.execute('SELECT * FROM inbox WHERE item_id=?',(row['item_id'],)).fetchone())
                if terminal:return terminal
                routes = getattr(self.store, 'event_route_table', None)
                channel_write = (getattr(request, 'scope', None) == 'channel'
                                 and (isinstance(request, SetModelChoice)
                                      or isinstance(request, ModelCommand) and request.argument.strip() not in ('','list')))
                if channel_write and routes is not None:
                    from ..routes import route_edit
                    with route_edit(routes.path, routes.root) as stage:
                        executor.route_stage = stage
                        result = await executor.execute(request)
                        receipt = self._complete(row,wire,context,presenter,result,session,legacy_thread)
                    return receipt
                result=await executor.execute(request)
                return self._complete(row,wire,context,presenter,result,session,legacy_thread)
        if result is None:result=await executor.execute(request)
        return self._complete(row,wire,context,presenter,result,session,legacy_thread)

    def _complete(self,row,wire,context,presenter,result,session,legacy_thread):
        target = Target(**json.loads(row['target'])) if row['target'] else session.target
        if legacy_thread:
            if result.ok:
                result = ControlResult(True, 'session_ready', {'session_id': session.session_id,'has_input':wire.get('has_input',False),
                    'item_id': self.store.db.execute('SELECT item_id FROM inbox WHERE session_id=? AND source_key=?',
                        (session.session_id, wire.get('business_key'))).fetchone()[0]
                        if self.store.db.execute('SELECT 1 FROM inbox WHERE session_id=? AND source_key=?',
                            (session.session_id, wire.get('business_key'))).fetchone() else None})
            else:
                self.store.db.execute("UPDATE inbox SET state='failed',error=? WHERE session_id=? AND source_key=? AND state IN ('queued','preparing')",
                    (dumps({'code': 'thread_model_selection_invalid'}), session.session_id, wire.get('business_key')))
        result_sid = result.data.get('session_id', session.session_id)
        result_session = self.store.session(result_sid)
        with self.store.tx():
            live = self.store.db.execute('SELECT state FROM inbox WHERE item_id=?', (row['item_id'],)).fetchone()
            if live[0] == 'completed':
                return IngressResult('completed', row['item_id'], result_sid, result)
            if presenter:
                if context.source_context.get('suppress_control_reply') and result.ok:
                    presenter = None
            if presenter:
                from ..components import load
                parts = load(presenter)(self.store, result_session, result, context)
                if parts:
                    request = None
                    if mid := context.source_context.get('control_reply_to_message_id'):
                        request = {'reply_to_message_id': mid}
                    Egress(self.store).send(result_sid, 'control:' + row['item_id'], target, tuple(parts),
                                            request=request)
            # The full presented result lives in Outbox, not a second audit copy.
            summary = {'ok': result.ok, 'code': result.code,
                       'data': {k: v for k, v in result.data.items() if k in ('session_id', 'item_id', 'turn_id', 'cancelled_items', 'cancelled_wakeups', 'goal_paused', 'worker_terminated')}}
            self.store.db.execute("UPDATE inbox SET state=?,disposition='control',control=?,source_context=json_remove(coalesce(source_context,'{}'),'$.admission_pending') WHERE item_id=?",
                ('completed' if result.ok else 'failed', dumps({**wire, 'result': summary}), row['item_id']))
        return IngressResult('completed' if result.ok else 'failed', row['item_id'], result_sid, result)

    async def drain(self, session_id):
        """Only head controls advance; content/media ordering stays Store-owned."""
        while not self.store.active_turn(session_id):
            row = self.store.db.execute("SELECT * FROM inbox WHERE session_id=? AND state IN ('queued','preparing') AND turn_id IS NULL ORDER BY created,rowid LIMIT 1", (session_id,)).fetchone()
            if row is None or not row['control']:
                return
            result=await self.execute_item(row)
            if result.state=='accepted':return

    async def resume(self,session_id):
        """Recover immediate controls even while an independent worker runs."""
        rows=self.store.db.execute("SELECT * FROM inbox WHERE session_id=? AND state='queued' AND turn_id IS NULL AND control IS NOT NULL AND json_extract(source_context,'$.control_ordered')=0 ORDER BY created,rowid",(session_id,)).fetchall()
        for row in rows:await self.execute_item(row)
        await self.drain(session_id)

    async def prepare_item(self, item_id, *, raw=None):
        return await self.messages.prepare_item(item_id, raw=raw)

    async def recover_preparing(self, **kwargs):
        return await self.messages.recover_preparing(**kwargs)


async def handle_pending(store, session, box, *, catalog=None):
    """Recover pre-upgrade InputBoxes without calling platform command code."""
    ingress = Ingress(store, catalog=catalog)
    for item in box.items:
        if item.control:
            row = store.db.execute('SELECT * FROM inbox WHERE item_id=?', (item.item_id,)).fetchone()
            if row and row['state'] not in ('completed', 'failed'):
                await ingress.execute_item(row)
    remaining = tuple(i for i in box.items if not i.control and store.db.execute('SELECT state FROM inbox WHERE item_id=?', (i.item_id,)).fetchone()[0] != 'failed')
    destination=remaining[-1].target if remaining and remaining[-1].target else session.target
    if any(i.control for i in box.items):
        persisted=store.session(session.session_id)
        session=replace(persisted,config={**session.config,**persisted.config})
    return replace(session,target=destination), replace(box, items=remaining)
async def run(config,platform):
    from ..configuration import open_store
    import signal
    from ..components import load
    store=open_store(config);stop=asyncio.Event();loop=asyncio.get_running_loop()
    for sig in (signal.SIGTERM,signal.SIGINT):loop.add_signal_handler(sig,stop.set)
    try:await load(config['ingress'][platform]['entrypoint'])(config,store,stop)
    finally:store.close()
