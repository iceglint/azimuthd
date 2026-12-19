"""Common native IM host lifecycle, independent from durable harness owners."""
import asyncio
from contextlib import asynccontextmanager
from azimuthd.core.host.composition.configuration import route_table
from azimuthd.core.host.lifecycle.health import write_snapshot

class BaseNativeHost:
    def initialize_runtime(self,root,core):
        self.root,self.core=root,core
        self.routes=route_table(root,store=core)
        self.tasks=[];self.admitting=set()

    @asynccontextmanager
    async def admission_scope(self):
        task=asyncio.current_task();self.admitting.add(task)
        try:yield
        finally:self.admitting.discard(task)

    async def drain_admissions(self):
        if self.admitting:await asyncio.gather(*tuple(self.admitting),return_exceptions=True)

    @staticmethod
    async def cancel_tasks(tasks):
        for task in tasks:task.cancel()
        if tasks:await asyncio.gather(*tasks,return_exceptions=True)

    def recovery_task(self,ingress,stop,*,name,**options):
        from azimuthd.core.custody.inbox.messages import media_recovery
        spawn=getattr(self,'spawn',asyncio.create_task)
        return spawn(media_recovery(ingress,self.core,stop),name=name,**options)

    def write_health(self,name,**details):
        write_snapshot(self.root,name,**details)
