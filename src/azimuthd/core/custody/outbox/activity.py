"""Transient activity: live fan-out and bounded latest state, never an event DB."""
from __future__ import annotations

import asyncio
from collections import OrderedDict,deque
from contextlib import asynccontextmanager
from copy import deepcopy
from dataclasses import asdict, is_dataclass
import json
import logging
import time
from azimuthd.core.runtime.turns.tool_activity import normalize_tool_activity


def redact_credential(value,credential):
    """Task-client commands are tool metadata, not a reason to publish a lease."""
    if not credential:return value
    if isinstance(value,str):return value.replace(credential,'[task credential]')
    if isinstance(value,dict):return {key:redact_credential(item,credential) for key,item in value.items()}
    if isinstance(value,(tuple,list)):return [redact_credential(item,credential) for item in value]
    return value


def standard_event(value):
    event=asdict(value) if is_dataclass(value) else dict(value)
    data=event.get('data') or {};kind=event.get('kind');phase=data.get('phase')
    if kind=='tool_activity':return normalize_tool_activity(event)
    if kind in {'lifecycle','commentary','diff','custom'}:return event
    if kind in {'started','completed','failed','interrupted'}:
        return {**event,'kind':'lifecycle','phase':kind}
    if kind=='progress' and (phase=='tool' or data.get('item_type')):
        return normalize_tool_activity(event)
    if kind=='progress' and phase in {'commentary','assistant'}:
        return {**event,'kind':'commentary','final':False}
    if kind=='progress' and phase=='thinking':
        return {**event,'kind':'lifecycle','phase':'thinking'}
    return {**event,'kind':'custom','event_name':str(phase or kind),
            'summary':event.get('text') or str(phase or kind),'raw_meta':data}


class ActivityHub:
    def __init__(self, *, recent_tools=32, subscription_size=128,live_turns=None):
        self.turns={};self.subscribers=set();self.sequence=0;self.live_turns=live_turns;self.closed=False
        self.recent_tools=recent_tools;self.subscription_size=subscription_size
        self.source_sequences={}

    def reconcile(self):
        if self.live_turns is None:return False
        live=set(self.live_turns());stale=set(self.turns)-live
        for key in stale:
            self.turns.pop(key,None);self.source_sequences.pop(key,None)
        return bool(stale)

    async def run(self):
        while True:
            if self.reconcile():
                self.sequence+=1;self._fanout(self.snapshot())
            await asyncio.sleep(3)

    def snapshot(self):
        self.reconcile()
        return {'kind':'snapshot','sequence':self.sequence,'turns':deepcopy(list(self.turns.values()))}

    def publish(self, session_id, turn_id, value):
        event=standard_event(value);self.sequence+=1
        wire={**event,'session_id':session_id,'turn_id':turn_id,'sequence':self.sequence,'at':time.time()}
        key=(session_id,turn_id)
        current=self.turns.setdefault(key,{'session_id':session_id,'turn_id':turn_id,'phase':'started','tools':[],
            'commentary':None,'commentaries':[],'started_at':wire['at'],'sequence':self.sequence,'at':wire['at']})
        current.update(sequence=self.sequence,at=wire['at'])
        if wire['kind']=='lifecycle':current['phase']=wire['phase']
        elif wire['kind']=='tool_activity':
            tools=OrderedDict((tool['call_id'],tool) for tool in current['tools'])
            wire=normalize_tool_activity(wire,tools.get(wire['call_id']))
            tools[wire['call_id']]=wire;tools.move_to_end(wire['call_id'])
            finished=[key for key,tool in tools.items() if tool.get('phase') in {'completed','failed','interrupted'}]
            for call_id in finished[:-self.recent_tools]:tools.pop(call_id,None)
            current['tools']=list(tools.values())
        elif wire['kind']=='commentary':
            current['commentary']=wire
            text=str(wire.get('text') or '').strip()
            if text:
                history=list(current.get('commentaries') or [])
                history.append({'text':text,'at':wire['at'],'sequence':wire['sequence'],'final':bool(wire.get('final'))})
                current['commentaries']=history[-24:]
        elif wire['kind']=='custom' and wire.get('event_name')=='provider_retry':
            current['provider_retry']=wire.get('summary') or wire.get('text')
        if (wire['kind'] in {'tool_activity','commentary'} or
                (wire['kind']=='custom' and wire.get('event_name')=='delta')):
            current.pop('provider_retry',None)
        terminal=wire['kind']=='lifecycle' and wire['phase'] in {'completed','failed','interrupted'}
        if terminal:
            self.turns.pop(key,None);self.source_sequences.pop(key,None)
        self._fanout(wire)
        return wire

    def restore(self, snapshot, *, owner=None):
        """A reconnect replaces this worker's state; no replay of its old events."""
        if owner:
            sequence=snapshot.get('sequence')
            if sequence is not None and self.source_sequences.get(owner)==sequence:return
            self.source_sequences[owner]=sequence
        if owner:self.turns.pop(owner,None)
        for turn in snapshot.get('turns',[]):
            if owner and (turn['session_id'],turn['turn_id'])!=owner:continue
            restored=deepcopy(turn)
            restored['tools']=[normalize_tool_activity(tool) for tool in restored.get('tools',[])]
            self.turns[(turn['session_id'],turn['turn_id'])]=restored
        if owner and owner not in self.turns:self.source_sequences.pop(owner,None)
        self.sequence+=1;self._fanout(self.snapshot())

    def _fanout(self, wire):
        if self.closed:return
        for queue in tuple(self.subscribers):
            if queue.full():
                while not queue.empty():queue.get_nowait()
                queue.put_nowait(self.snapshot())
            else:queue.put_nowait(deepcopy(wire))

    @asynccontextmanager
    async def subscribe(self):
        queue=asyncio.Queue(self.subscription_size);queue.put_nowait(None if self.closed else self.snapshot());self.subscribers.add(queue)
        try:yield queue
        finally:self.subscribers.discard(queue)


    def close(self):
        """End long-lived subscriptions before HTTP graceful-drain waits."""
        self.closed=True
        for queue in tuple(self.subscribers):
            while not queue.empty():queue.get_nowait()
            queue.put_nowait(None)


class ActivityPublisher:
    """Worker retains latest state while message service is briefly unavailable."""
    def __init__(self,path,session_id,turn_id):
        self.path,self.session_id,self.turn_id=path,session_id,turn_id
        self.hub=ActivityHub();self.stop=asyncio.Event();self.connected=False
        self.pending=deque();self.changed=asyncio.Event()
        self.protocol_error=None

    async def _send(self,payload):
        from azimuthd.core.edge.ports.control import ControlProtocolError, request
        try:
            result=await request(self.path,{'operation':'activity','session_id':self.session_id,
                'task_id':self.turn_id,**payload},timeout=10)
            self.connected=not result.get('needs_snapshot',False)
            self.protocol_error=None
        except OSError:
            self.connected=False
        except ControlProtocolError as exc:
            self.connected=False
            if self.protocol_error!=str(exc):
                logging.getLogger(__name__).error('Invalid activity control response: %s',exc)
                self.protocol_error=str(exc)

    async def publish(self,event):
        wire=self.hub.publish(self.session_id,self.turn_id,event)
        # Native notification consumption never waits for the IM transport.
        # Backpressure converges to latest state, just like a slow SSE consumer.
        if len(self.pending)>=self.hub.subscription_size:
            self.pending.clear();self.connected=False
        self.pending.append(wire);self.changed.set()

    async def flush(self, timeout=0.15):
        """Best-effort delivery of buffered terminal lifecycle events when connected."""
        if not self.connected or not self.pending:
            return
        try:
            async with asyncio.timeout(timeout):
                while self.connected and self.pending:
                    await self._send({'event':self.pending.popleft()})
        except (TimeoutError, OSError, PermissionError, ConnectionError):
            pass

    async def run(self):
        while not self.stop.is_set():
            if not self.connected:
                self.pending.clear()
                await self._send({'snapshot':self.hub.snapshot()})
                if not self.connected:
                    try:await asyncio.wait_for(self.stop.wait(),3)
                    except TimeoutError:pass
            elif self.pending:
                await self._send({'event':self.pending.popleft()})
            else:
                self.changed.clear()
                try:await asyncio.wait_for(self.changed.wait(),3)
                except TimeoutError:await self._send({'heartbeat':True})
