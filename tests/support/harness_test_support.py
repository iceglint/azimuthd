"""Synthetic harness inputs and deterministic fallback backends for portable tests."""
import asyncio
import json
from pathlib import Path
import time

from azimuthd.core.edge.ports.contracts import CortexError, HarnessEvent, InputBox, InputItem, Part, Session, Target, TurnResult


def item(key, text='hello', kind='user'):
    return InputItem(key, kind, 'steer', (Part('text', text=text),))


def session(path='.', backend='codex', native=None, **config):
    return Session('s', Target('slack', 'private'), path, backend, native, config)


def box(*items):
    return InputBox('box', 'turn', 's', tuple(items or [item('initial')]))


class Backend:
    def __init__(self, name, calls, *, error=None, effects=False, output=False):
        self.name, self.calls, self.error = name, calls, error
        self.side_effects, self.output_seen = effects, output
        self.native_session_id = name + '-native'
        self.closed = False
        self.inputs = []

    async def run(self, current, incoming, emit):
        self.calls.append((self.name, current))
        self.inputs.append(incoming)
        if self.error:
            raise self.error
        await emit(HarnessEvent('started', native_session_id=self.native_session_id, data={'harness': self.name}))
        await emit(HarnessEvent('consumed', item_ids=tuple(i.item_id for i in incoming.items)))
        return TurnResult((Part('text', text=self.name + ' answer'),), native_session_id=self.native_session_id)

    async def export_context(self):
        return self.name + ' prior tool results'

    async def close(self):
        self.closed = True


async def discard(event):
    pass


def legacy_state(path, *domains):
    state = {'version': 1, 'providers': {
        key: {'code': 'authentication_required' if ':auth' in key else 'quota_exhausted',
              'failed_at': time.time() - 60, 'until': time.time() + 900,
              'probe_until': time.time() + 180} for key in domains
    }}
    data = json.dumps(state).encode()
    path.write_bytes(data)
    return data


class FakeServer:
    def __init__(self,*args,**kwargs):
        self.notifications=asyncio.Queue();self.started=asyncio.Event();self.closed=False
        self.calls=[]; self.process=None
    async def start(self):pass
    async def initialize(self):pass
    async def request(self,method,params,**kwargs):
        self.calls.append((method,params))
        if method.startswith('thread/'):
            return {'thread':{'id':'native','turns':[]}}
        if method=='turn/start':
            self.started.set();return {'turn':{'id':'native-turn'}}
        if method=='turn/interrupt':
            self.push('turn/completed',turn={'id':'native-turn','status':'interrupted','items':[]})
        return {}
    async def next_notification(self):return await self.notifications.get()
    async def close(self):self.closed=True
    def push(self,method,**params):
        self.notifications.put_nowait({'method':method,'params':{'threadId':'native','turnId':'native-turn',**params}})


class FakeCore:
    """Manually driven ACP updates and prompt completions."""

    def __init__(self, *args, database=None, **kwargs):
        self.database = database
        self.transport='acp';self.queue=asyncio.Queue();self.turn_futures=[];self.started=asyncio.Event();self.closed=False
        self.is_turn_active=True
    def conversation_database(self):
        return self.database or Path('/not-present-cortex-native.db')
    async def start(self,**kwargs):return 'agy-native'
    async def start_turn(self,turn,prompt,**kwargs):
        future=asyncio.get_running_loop().create_future();self.turn_futures.append(future);self.started.set()
    async def steer_turn(self,turn,prompt,**kwargs):
        self.turn_futures.append(asyncio.get_running_loop().create_future());return {'turnId':turn}
    def raw_events_empty(self):return self.queue.empty()
    def all_turn_futures_done(self):return bool(self.turn_futures) and all(f.done() for f in self.turn_futures)
    async def poll_turn_event(self,**kwargs):
        try:return await asyncio.wait_for(self.queue.get(),.01)
        except TimeoutError:return None
    async def _write_json(self,value):
        for f in self.turn_futures:
            if not f.done():f.set_exception(CortexError('interrupted',category='harness'))
        self.queue.put_nowait(('rpc_done',1))
    def clear_turn(self):self.turn_futures=[]
    async def close(self):self.closed=True
    def update(self,kind,text,**kwargs):
        self.queue.put_nowait(('session_update',{'update':{'sessionUpdate':kind,'content':{'type':'text','text':text},**kwargs}}))


class ScriptedCore(FakeCore):
    """Deterministic ACP stream for recovery/accounting boundaries."""

    def __init__(self,scripts):
        super().__init__();self.scripts=list(scripts);self.prompts=[];self.tool_events=0

    async def start_turn(self,turn,prompt,**kwargs):
        if len(self.prompts) >= len(self.scripts):
            raise AssertionError('Unexpected ACP prompt: no scripted response remains')
        self.prompts.append(prompt);self.turn_futures=[]
        await super().start_turn(turn,prompt,**kwargs)
        script=self.scripts[len(self.prompts)-1]
        step=script.get('step',913)
        if script.get('user_echo') is not None:
            self.update('user_message_chunk',script['user_echo'],done=True,stepIndex=step)
        if script.get('tool'):
            self.tool_events+=1
            self.queue.put_nowait(('session_update',{'update':{
                'sessionUpdate':'tool_call','toolCallId':'tool-1','status':'completed',
                'tool_name':'run_command','title':'run_command'}}))
        if script.get('thinking'):
            self.update('agent_thought_chunk',script['thinking'],done=True,stepIndex=step)
        if script.get('visible') is not None:
            self.update('agent_message_chunk',script['visible'],done=True,stepIndex=step)
        if 'usage_tokens' in script:
            self.queue.put_nowait(('session_update',{'update':{
                'sessionUpdate':'usage_update','outputTokens':script['usage_tokens']}}))
        result=dict(script.get('result') or {})
        result.setdefault('status','SUCCESS')
        if 'visible' in script:
            result.setdefault('response',script['visible'])
        self.turn_futures[0].set_result(result)
        self.queue.put_nowait(('rpc_done',1))


class RoutingBackend:
    """Synthetic backend keyed by explicit model or account-home fallback policy."""
    def __init__(self, name, calls, failures, *, by_home=False, activity=False):
        self.name, self.calls, self.failures = name, calls, failures
        self.by_home, self.activity = by_home, activity
        self.side_effects = self.output_seen = False
        self.native_session_id = None
        self.seen = []

    async def run(self, current, incoming, emit):
        model = current.config.get('model')
        affinity = (current.config.get('environment') or {}).get('HOME') if self.by_home else model
        self.calls.append((self.name, model, affinity) if self.by_home else (self.name, model))
        self.seen.append(current if self.by_home else (current, incoming))
        suffix = '-fresh' if self.by_home else '-fresh-native'
        self.native_session_id = current.native_session_id or self.name + suffix
        error = self.failures.get((self.name, affinity)) or self.failures.get(self.name)
        if error:
            if self.activity:
                self.output_seen = True
            raise error
        await emit(HarnessEvent('started', native_session_id=self.native_session_id, data={'harness': self.name}))
        return TurnResult((Part('text', text=f'{self.name}:{affinity}'),), native_session_id=self.native_session_id)

    async def export_context(self):
        return self.name + ' prior work'

    async def close(self):
        pass


def routing_factories(calls, failures, instances, **options):
    def factory(name):
        def build():
            backend = RoutingBackend(name, calls, failures, **options)
            instances.append(backend)
            return backend
        return build
    return {name: factory(name) for name in ('codex', 'agy', 'dsh')}
