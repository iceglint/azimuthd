"""Session worker handler: durable effects survive the ingress/dispatcher lifetime."""
from __future__ import annotations

from dataclasses import asdict,replace
import asyncio
import time

from .contracts import (CortexError, InputBox,InputItem,Part,Target,TurnResult, session_from_dict)
from .runtime.control import register
from .store import Store


def part_from_dict(p):
    if hasattr(Part, 'from_dict'):
        return Part.from_dict(p)
    from dataclasses import fields
    known = {f.name for f in fields(Part)}
    return Part(**{k: v for k, v in p.items() if k in known})


def box_from_dict(value):
    return InputBox(value['box_id'],value['turn_id'],value['session_id'],
                    tuple(InputItem(i['item_id'],i['kind'],i['mode'],tuple(part_from_dict(p) for p in i['parts']),Target(**i['target']) if i.get('target') else None,i.get('actor'),i.get('control'),i.get('source_id',''),i.get('source_context',{})) for i in value['items']))

def turn_start_error(stage, exc):
    # Only use before any turn input can reach a model or control handler.
    return CortexError('turn_start_failed', f'{stage}: {type(exc).__name__}: {exc}', category='worker')


class WorkerHandler:
    def __init__(self,*,context,config):
        from .harness_registry import create_session_runner
        self.context,self.config=context,config
        self.store=Store(config['db_path'])
        if config.get('routes_file'):
            from .routes import RouteTable
            self.store.event_route_table = RouteTable(config['routes_file'], root=config.get('route_root'))
        self.session=session_from_dict(context.session)
        from .audio import TurnTranscriber
        self.harness=create_session_runner(self.session,transcriber_factory=lambda backend:TurnTranscriber(self.session,backend))
        self.interrupting=set(); self.progress_at=0; self.execution=None
        self.generation=context.generation
        self.host_generation=context.generation
        self.pipeline_generation=context.generation
        from .resources import MemoryManager
        self.memory=MemoryManager(self.store,self.session.session_id)
        self.memory_task=asyncio.create_task(self.memory.run())

    async def handle(self,method,payload,emit):
        if method=='run': return await self.run(payload,emit)
        if method=='resources/status':return await self.memory.status()
        if method=='memory/request':return await self.memory.request(payload.get('target_bytes'),payload.get('reason',''),tier=payload.get('tier'),action=payload.get('action'),source=payload.get('source','explicit'))
        if method=='memory/release':return await self.memory.release()
        turn_id=payload['turn_id']
        if method=='steer':
            items=tuple(InputItem(i['item_id'],i['kind'],i['mode'],tuple(part_from_dict(p) for p in i['parts']),Target(**i['target']) if i.get('target') else None,i.get('actor'),i.get('control'),i.get('source_id',''),i.get('source_context',{})) for i in payload['items'])
            await (self.execution or self.harness).steer(turn_id,items)
            if any(i.kind=='user' for i in items):
                self.store.extend_lease(turn_id)
            return {'accepted':True,'consumed':False}
        if method=='interrupt':
            self.interrupting.add(turn_id)
            result=await (self.execution or self.harness).interrupt(turn_id)
            self.store.interrupt(turn_id,result.consumed_item_ids)
            return {'consumed_item_ids':sorted(result.consumed_item_ids) if result.consumed_item_ids is not None else None}
        raise CortexError('unknown_worker_method',method,category='protocol')

    async def refresh_pipeline(self, plan):
        # No plan (old dispatcher or incompatible host): keep the installed
        # image, including its deferred imports. Never infer compatibility here.
        if self.context.image is None or not plan or plan['host'] != self.host_generation:
            return
        from .runtime.generation import Checkout, GenerationImage
        import sys
        checkout = Checkout(self.context.image.source_root.parent, self.context.state_dir)
        async with checkout.async_locked():
            target = checkout.generation()
            if target == self.pipeline_generation or target != plan['target'] or checkout.journal_path.exists():
                return
            pinned = frozenset(plan['pins'])
            image = GenerationImage.capture(checkout, expected=target, role=self.context.image.role)
            old = self.context.image
            old.uninstall()
            for name, (path, _) in old.modules.items():
                if 'src/' + path not in pinned:
                    removed = sys.modules.pop(name, None)
                    parent, _, child = name.rpartition('.')
                    if removed is not None and parent in sys.modules and getattr(sys.modules[parent], child, None) is removed:
                        delattr(sys.modules[parent], child)
            image.install()
            self.context.image = image
            self.pipeline_generation = target
            self.generation = target
            for table in ('workers', 'runtime_owners'):
                self.store.db.execute('UPDATE ' + table + ' SET host_generation=?,pipeline_generation=? WHERE session_id=?',
                    (self.host_generation, target, self.session.session_id))

    async def run(self,payload,emit):
        import importlib
        try:
            await self.refresh_pipeline(payload.pop('_pipeline_refresh', None))
            pipeline = importlib.import_module('azimuthd.core.turn_pipeline')
        except Exception as exc:
            raise turn_start_error('refresh pipeline', exc) from exc
        return await pipeline.run(self,payload,emit)

    async def close(self):
        await self.harness.close()
        self.memory.stop.set();await self.memory_task
        self.store.close()
