"""Small resumable presentation intents, not a duplicate task/event ledger.

Existing imports metadata retains only pending reaction identity/last applied
platform state. Authoritative task/results remain Inbox/turns/Outbox; entries
are removed after terminal UI convergence, with no message bodies or tool log.
"""
import asyncio
import json
import sqlite3
import time
from azimuthd.core.edge.ports.contracts import CortexError
from azimuthd.core.custody.outbox.activity import ActivityHub
from azimuthd.core.edge.http.activity_client import RETRY_INITIAL_SECONDS, _retryable
from azimuthd.core.runtime.sessions.ledger_retry import LedgerRetryObserver
from azimuthd.core.edge.ports.retry_observer import DEFAULT_RETRY_GRACE_SECONDS
from azimuthd.core.custody.inbox.indicator_ledger import IndicatorLedger
from azimuthd.core.runtime.sessions.store import sqlite_busy, without_busy_wait

class Indicators:
    # Durable ledger namespace, independent of the module that loads this class.
    _presentation_source = "azimuthd.im.indicators:presentation"

    def __init__(self,store,platform,*,accepts=None,retry_grace_seconds=DEFAULT_RETRY_GRACE_SECONDS,settlement_grace_seconds=90):
        self.store,self.platform=store,platform
        self.accepts=accepts or (lambda session:session.target.platform==platform)
        cls = type(self)
        # A subclass must not accidentally share its parent’s ledger.
        self.source = cls.__dict__.get('_presentation_source', cls.__module__ + ':presentation')
        self.ledger=IndicatorLedger(store,self.source)
        self.hub=ActivityHub();self.stop=asyncio.Event();self.wake=asyncio.Event()
        self.retries={};self.retry_grace_seconds=retry_grace_seconds
        self.settlement_grace_seconds=settlement_grace_seconds

    def watch(self, item_id):
        if item_id:
            self.ledger.watch(item_id)
            self.wake.set()

    def _receipt(self, item_id, **values):
        self.ledger.receipt(item_id, **values)

    def recover(self):
        for row in self.ledger.recoverable():
            session=self.store.session(row['session_id'])
            if self.accepts(session):self.watch(row['item_id'])

    async def activity(self,event):
        if event['kind']=='snapshot':
            # Previous transient paragraphs are deliberately not resent.
            self.hub.turns.clear();self.hub.restore(event)
        else:self.hub.publish(event['session_id'],event['turn_id'],event)
        self.wake.set()

    @staticmethod
    def _spawn_data(row):
        if not row['control']:return {}
        ctrl=json.loads(row['control']) if isinstance(row['control'],str) else row['control']
        result=(ctrl.get('result') if isinstance(ctrl,dict) else None) or {}
        data=(result.get('data') if isinstance(result,dict) else None) or {}
        return data if isinstance(data,dict) else {}

    def outcome(self,row):
        state=row['state']
        if state in {'preparing','queued','staged'}:
            return ('running' if (row['session_id'],row['turn_id']) in self.hub.turns else 'queued'),False
        if state=='processing':return 'running',False
        if state=='completed':
            if row['disposition']=='no_reply':
                subturn=self.ledger.subturn_delivery(row)
                if subturn and subturn[0]!='delivered':
                    return ('failed',True) if subturn[0]=='delivery_failed' else ('running',False)
                return 'completed',True
            spawn_data=self._spawn_data(row)
            child_id=spawn_data.get('item_id')
            if child_id and child_id!=row['item_id']:
                child=self.ledger.input(child_id)
                if child:return self.outcome(child)
            spawn_sid=spawn_data.get('session_id')
            if spawn_sid and spawn_sid!=row['session_id']:
                delivery=self.ledger.spawn_delivery(row, spawn_sid)
                if not delivery or delivery[0]=='delivered':return 'completed',True
                if delivery[0]=='delivery_failed':return 'failed',True
                return 'running',False
            explicit_id=None
            if row['turn_id']:
                try:
                    cfg=self.store.session(row['session_id']).config
                    if cfg.get('explicit_final_turn_id')==row['turn_id']:
                        explicit_id=cfg.get('explicit_final_delivery_id')
                except KeyError:pass
            delivery=self.ledger.final_delivery(row, explicit_id)
            if not delivery or delivery[0]=='delivered':return 'completed',True
            if delivery[0]=='delivery_failed':return 'failed',True
            return 'running',False
        return state,True

    def show_local_failure(self, session, row):
        return False

    async def once(self):
        intents=self.ledger.pending()
        live={intent['source_id'] for intent in intents}
        for key in set(self.retries)-live:self.retries.pop(key)
        errors=[]
        for intent in intents:
            item_id=intent['source_id']
            current=self.ledger.load(item_id)
            if not current:continue
            row=self.ledger.input(item_id)
            if not row:
                self.ledger.discard(item_id);self.retries.pop(item_id,None);continue
            session=self.store.session(row['session_id'])
            if not self.accepts(session):continue
            retry=self.retries.get(intent['source_id'])
            if retry and time.monotonic()<retry['due']:
                errors.append(retry['error']);continue
            saved=json.loads(current['dest_id'])
            child_id=self._spawn_data(row).get('item_id')
            if child_id and child_id!=row['item_id']:
                self.ledger.absorb(item_id,child_id,saved)
            state,terminal=self.outcome(row)
            if terminal and state in {'failed', 'unknown'}:
                from azimuthd.core.custody.outbox.notices import fault_is_local_only
                if fault_is_local_only(self.store, session, dict(row)) and not self.show_local_failure(session, dict(row)):
                    state = 'quiet_terminal'
            if terminal and not saved.get('terminal_since'):
                saved['terminal_since']=time.time()
                self.ledger.save(item_id,saved)
            async def checkpoint(value):
                if terminal:value={**value,'terminal_since':saved['terminal_since']}
                self.ledger.save(item_id,value)
            try:
                await self.project(session,dict(row),state,saved,checkpoint)
                if terminal:
                    latest=self.ledger.load(item_id)
                    if not self.settled(session,dict(row),state,json.loads(latest[0])):
                        raise CortexError('turn_settlement_incomplete','Terminal reaction was not confirmed',retryable=True)
            except (asyncio.CancelledError, sqlite3.Error):raise
            except Exception as exc:
                # Activity wakes must not defeat the existing 1..30s backoff.
                # Retry identity is per input: one bad anchor cannot prevent
                # another message's reaction or current tool card from updating.
                delay=min(30,retry['delay']*2 if retry else 1)
                self.retries[intent['source_id']]={'error':exc,'due':time.monotonic()+delay,'delay':delay}
                exc.indicator_item_id=intent['source_id']
                if terminal and time.time()-saved['terminal_since']>=self.settlement_grace_seconds:
                    with without_busy_wait(self.store.db):
                        self.store.incident('indicator:'+intent['source_id'],{'code':'turn_settlement_incomplete','detail':str(exc),'turn_id':row['turn_id'],'item_id':row['item_id']})
                errors.append(exc);continue
            self.retries.pop(intent['source_id'],None)
            if terminal:
                self.ledger.settle(item_id)
        try:await self.present_current()
        except (asyncio.CancelledError, sqlite3.Error):raise
        except Exception as exc:errors.append(exc)
        # A pending error can cross many wake cycles; retaining it must not
        # accumulate a longer traceback every time the same error is raised.
        if errors:raise errors[0].with_traceback(None)

    async def present_current(self):pass
    def settled(self,session,row,state,saved):return True
    async def project(self,session,row,state,saved,checkpoint):raise NotImplementedError

    async def run(self):
        recover=True
        failures=LedgerRetryObserver(self.store,self.source,self.stop,
            label=self.platform+' presentation',grace=self.retry_grace_seconds,
            functional_check='platform_activity_converged')
        try:
            while not self.stop.is_set():
                self.wake.clear()
                busy=False
                try:
                    failures.before_retry()
                    if recover:
                        with without_busy_wait(self.store.db):
                            self.recover()
                        recover=False
                    await self.once()
                    failures.applied()
                except asyncio.CancelledError:raise
                except Exception as error:
                    if getattr(error,'indicator_item_id',None):
                        # This individual input is observed by its own 90s timer
                        # and the independent reconciler, not another global echo.
                        failures.applied()
                    else:
                        busy=sqlite_busy(error)
                        failures.failed(error,retryable=busy or _retryable(error) or isinstance(error,CortexError) and error.retryable)
                # Activity events may be frequent; do not turn a lock into a busy loop.
                signal=self.stop if busy else self.wake
                try:await asyncio.wait_for(signal.wait(),RETRY_INITIAL_SECONDS if busy else 1)
                except TimeoutError:pass
        finally:failures.close()
