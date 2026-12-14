"""Small resumable presentation intents, not a duplicate task/event ledger.

Existing imports metadata retains only pending reaction identity/last applied
platform state. Authoritative task/results remain Inbox/turns/Outbox; entries
are removed after terminal UI convergence, with no message bodies or tool log.
"""
import asyncio
import json
import sqlite3
import time
from azimuthd.core.contracts import CortexError
from azimuthd.core.egress.activity import ActivityHub
from azimuthd.core.egress.activity_client import RETRY_INITIAL_SECONDS, _retryable
from azimuthd.core.egress.ledger_retry import LedgerRetryObserver
from azimuthd.core.egress.retry_observer import DEFAULT_RETRY_GRACE_SECONDS
from azimuthd.core.store import LIVE_INBOX_STATES, dumps, sqlite_busy, without_busy_wait

class Indicators:
    def __init__(self,store,platform,*,accepts=None,retry_grace_seconds=DEFAULT_RETRY_GRACE_SECONDS,settlement_grace_seconds=90):
        self.store,self.platform=store,platform
        self.accepts=accepts or (lambda session:session.target.platform==platform)
        self.source=type(self).__module__+':presentation'
        self.hub=ActivityHub();self.stop=asyncio.Event();self.wake=asyncio.Event()
        self.retries={};self.retry_grace_seconds=retry_grace_seconds
        self.settlement_grace_seconds=settlement_grace_seconds

    def watch(self,item_id):
        if not item_id:return
        # Ingress may return the same durable item on source redelivery. A
        # duplicate notification is not a new UI lifecycle.
        if self._watch_candidate(item_id):
            with self.store.tx():
                row=self._watch_candidate(item_id)
                if row:
                    if row['settled_at'] is not None:
                        self.store.db.execute("DELETE FROM imports WHERE source=? AND kind='indicator' AND source_id=?",(self.source,item_id))
                    self.store.db.execute("INSERT OR IGNORE INTO imports VALUES(?,'indicator',?,'{}')",(self.source,item_id))
                    if row['watched_at'] is None or row['settled_at'] is not None:
                        self._receipt(item_id, watched_at=time.time())
        self.wake.set()

    def _watch_candidates(self, item_id=None):
        if item_id is None:
            restriction=f"i.state IN {LIVE_INBOX_STATES}"
            args=(self.source,)
        else:
            restriction='i.item_id=?'
            args=(self.source,item_id)
        # An active requeue or a newer turn may legitimately reuse an item ID.
        # Otherwise a durable settlement covers this input, not just this PID.
        return self.store.db.execute(f"""
            SELECT item_id,session_id,watched_at,settled_at
            FROM (
                SELECT i.item_id,i.session_id,i.state,t.started,m.source_id AS intent_id,
                       json_extract(i.source_context,'$.indicator.watched_at') AS watched_at,
                       json_extract(i.source_context,'$.indicator.settled_at') AS settled_at
                FROM inbox i LEFT JOIN imports m
                  ON m.source=? AND m.kind='indicator' AND m.source_id=i.item_id
                LEFT JOIN turns t ON t.turn_id=i.turn_id
                WHERE {restriction}
            )
            WHERE (settled_at IS NULL OR started>settled_at
                   OR state IN ('preparing','queued','staged','processing'))
              AND (intent_id IS NULL OR watched_at IS NULL OR settled_at IS NOT NULL)
            """,args)

    def _watch_candidate(self,item_id):
        return self._watch_candidates(item_id).fetchone()

    def _write(self,sql,params):
        with without_busy_wait(self.store.db):
            self.store.db.execute(sql,params)

    def _receipt(self,item_id,**values):
        row=self.store.db.execute('SELECT source_context FROM inbox WHERE item_id=?',(item_id,)).fetchone()
        if row is None:return
        context=json.loads(row[0] or '{}')
        receipt=dict(context.get('indicator',{}))
        # Source platform/expected outcome are already in the authoritative
        # input and delivery records; retain only watch/confirmation timestamps.
        receipt.pop('platform',None);receipt.pop('outcome',None)
        if 'watched_at' in values:receipt.pop('settled_at',None)
        context['indicator']={**receipt,**values}
        self.store.db.execute('UPDATE inbox SET source_context=? WHERE item_id=?',(dumps(context),item_id))

    def recover(self):
        spawned={r[0] for r in self.store.db.execute(
            "SELECT json_extract(control,'$.result.data.item_id') FROM imports m JOIN inbox i ON m.source_id=i.item_id WHERE m.source=? AND m.kind='indicator' AND i.control IS NOT NULL",
            (self.source,)).fetchall() if r[0]}
        for row in self._watch_candidates().fetchall():
            if row['item_id'] in spawned:continue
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
                subturn=self.store.db.execute(
                    "SELECT state FROM deliveries WHERE source_session=? AND request_key LIKE ? ORDER BY created DESC LIMIT 1",
                    (row['session_id'],f"subturn-final:{row['turn_id']}:%"),
                ).fetchone()
                if subturn and subturn[0]!='delivered':
                    return ('failed',True) if subturn[0]=='delivery_failed' else ('running',False)
                return 'completed',True
            spawn_data=self._spawn_data(row)
            child_id=spawn_data.get('item_id')
            if child_id and child_id!=row['item_id']:
                child=self.store.db.execute('SELECT * FROM inbox WHERE item_id=?',(child_id,)).fetchone()
                if child:return self.outcome(child)
            spawn_sid=spawn_data.get('session_id')
            if spawn_sid and spawn_sid!=row['session_id']:
                delivery=self.store.db.execute(
                    "SELECT state FROM deliveries WHERE (source_session=? AND request_key=?) OR (source_session=? AND request_key LIKE 'thread-runtime:%') ORDER BY created DESC LIMIT 1",
                    (row['session_id'],'control:'+row['item_id'],spawn_sid)).fetchone()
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
            delivery=self.store.db.execute(
                'SELECT state FROM deliveries WHERE (source_session=? AND request_key IN (?,?,?)) OR delivery_id=? ORDER BY created DESC LIMIT 1',
                (row['session_id'],'turn:'+str(row['turn_id']),'control:'+row['item_id'],'compat-final:'+row['item_id'],explicit_id or '')).fetchone()
            if not delivery or delivery[0]=='delivered':return 'completed',True
            if delivery[0]=='delivery_failed':return 'failed',True
            return 'running',False
        return state,True

    def show_local_failure(self, session, row):
        return False

    async def once(self):
        intents=self.store.db.execute("SELECT source_id,dest_id FROM imports WHERE source=? AND kind='indicator'",(self.source,)).fetchall()
        live={intent['source_id'] for intent in intents}
        for key in set(self.retries)-live:self.retries.pop(key)
        errors=[]
        for intent in intents:
            current=self.store.db.execute("SELECT dest_id FROM imports WHERE source=? AND kind='indicator' AND source_id=?",(self.source,intent['source_id'])).fetchone()
            if not current:continue
            row=self.store.db.execute('SELECT * FROM inbox WHERE item_id=?',(intent['source_id'],)).fetchone()
            if not row:
                self._write("DELETE FROM imports WHERE source=? AND kind='indicator' AND source_id=?",(self.source,intent['source_id']));self.retries.pop(intent['source_id'],None);continue
            session=self.store.session(row['session_id'])
            if not self.accepts(session):continue
            retry=self.retries.get(intent['source_id'])
            if retry and time.monotonic()<retry['due']:
                errors.append(retry['error']);continue
            saved=json.loads(current['dest_id'])
            child_id=self._spawn_data(row).get('item_id')
            if child_id and child_id!=row['item_id']:
                dup=self.store.db.execute("SELECT dest_id FROM imports WHERE source=? AND kind='indicator' AND source_id=?",(self.source,child_id)).fetchone()
                if dup:
                    dup_saved=json.loads(dup['dest_id'])
                    if isinstance(dup_saved.get('active'),list):
                        saved['active']=list(dict.fromkeys([*saved.get('active',[]),*dup_saved['active']]))
                    if not saved.get('confirmed') and dup_saved.get('confirmed'):
                        saved['confirmed']=dup_saved['confirmed']
                    with without_busy_wait(self.store.db), self.store.tx():
                        self.store.db.execute("UPDATE imports SET dest_id=? WHERE source=? AND kind='indicator' AND source_id=?",(dumps(saved),self.source,intent['source_id']))
                        self.store.db.execute("DELETE FROM imports WHERE source=? AND kind='indicator' AND source_id=?",(self.source,child_id))
            state,terminal=self.outcome(row)
            if terminal and state in {'failed', 'unknown'}:
                from azimuthd.core.notices import fault_is_local_only
                if fault_is_local_only(self.store, session, dict(row)) and not self.show_local_failure(session, dict(row)):
                    state = 'quiet_terminal'
            if terminal and not saved.get('terminal_since'):
                saved['terminal_since']=time.time()
                self._write("UPDATE imports SET dest_id=? WHERE source=? AND kind='indicator' AND source_id=?",(dumps(saved),self.source,intent['source_id']))
            async def checkpoint(value):
                if terminal:value={**value,'terminal_since':saved['terminal_since']}
                self._write("UPDATE imports SET dest_id=? WHERE source=? AND kind='indicator' AND source_id=?",(dumps(value),self.source,intent['source_id']))
            try:
                await self.project(session,dict(row),state,saved,checkpoint)
                if terminal:
                    latest=self.store.db.execute("SELECT dest_id FROM imports WHERE source=? AND kind='indicator' AND source_id=?",(self.source,intent['source_id'])).fetchone()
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
                with without_busy_wait(self.store.db), self.store.tx():
                    self._receipt(intent['source_id'],settled_at=time.time())
                    self.store.resolved('indicator:'+intent['source_id'],{'functional_check':'terminal_reaction_confirmed','result':'passed'})
                    self.store.db.execute("DELETE FROM imports WHERE source=? AND kind='indicator' AND source_id=?",(self.source,intent['source_id']))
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
