"""Commit staged model results without rerunning the model or presentation."""
import asyncio
import json
import time

from azimuthd.core.edge.ports.contracts import Part, TurnResult
from azimuthd.core.custody.outbox.service import Egress
from azimuthd.core.runtime.sessions.store import sqlite_busy, without_busy_wait


class OutputProcessor:
    def __init__(self,store):
        self.store=store;self.stop=asyncio.Event()

    def _commit_one(self):
        row=self.store.db.execute('SELECT o.*,t.session_id,t.target FROM outputs o JOIN turns t USING(turn_id) WHERE due<=? ORDER BY due LIMIT 1',(time.time(),)).fetchone()
        if row is None:return False
        raw=json.loads(row['result'])
        result=TurnResult(tuple(Part(**p) for p in raw['parts']),raw['disposition'],raw['native_session_id'])
        try:
            delivery_id=Egress(self.store).finish(row['turn_id'],result)
            self.store.resolved('output:'+row['turn_id'],{'functional_check':'output_committed','result':'passed',
                                'turn_id':row['turn_id'],'delivery_id':delivery_id})
        except Exception as exc:
            if sqlite_busy(exc):
                raise
            error=exc.to_dict() if hasattr(exc,'to_dict') else {'code':type(exc).__name__,'detail':str(exc),'category':'presentation'}
            self.store.db.execute('UPDATE outputs SET attempts=attempts+1,error=?,due=? WHERE turn_id=?',
                                  (json.dumps(error),time.time()+min(60,2**min(row['attempts']+1,6)),row['turn_id']))
            self.store.incident('output:'+row['turn_id'],error)
        return True

    async def once(self):
        with without_busy_wait(self.store.db):
            return self._commit_one()

    async def run(self):
        while not self.stop.is_set():
            try:
                if await self.once():
                    continue
            except Exception as exc:
                if not sqlite_busy(exc):
                    raise
            try:await asyncio.wait_for(self.stop.wait(),.2)
            except TimeoutError:pass
