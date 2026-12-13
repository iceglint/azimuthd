"""Source-scoped QQ state in Core, with original read-only historical fallback.

Connection-local views are READ surfaces only. Every mutation targets the
source-qualified Core entity table directly, preserving SQLite rowcount and
conflict semantics. No AuditStore, task copy, or old-source writes are used.
"""
from contextlib import closing,contextmanager
from importlib.resources import files
import json
from pathlib import Path
import re
import sqlite3
from threading import RLock
import time
from .business_migration import ensure_schedule_model_choice_column
from .schedule_store import ScheduleStore
from .task_view import install as install_tasks

SCHEMA=files('cortex_qq').joinpath('business_schema.sql').read_text()
TABLES=tuple(re.findall(r'CREATE TABLE IF NOT EXISTS qq_(\w+)',SCHEMA))
SCHEDULE_VIEWS=('scheduled_tasks','scheduled_taskbooks','scheduled_runs')

def quote(name):return '"'+name.replace('"','""')+'"'

class SharedUnscopedReader:
    """One read handle per host, lent only for synchronous scheduler queries."""
    def __init__(self, path):
        self.path, self.db = Path(path), None
        self.lock = RLock()

    def connection(self):
        if self.db is None:
            self.db = sqlite3.connect(self.path.resolve().as_uri() + '?mode=ro',
                                      uri=True, timeout=15, isolation_level=None, check_same_thread=False)
            self.db.row_factory = sqlite3.Row
        return self.db

    def close(self):
        with self.lock:
            if self.db is not None:
                self.db.close()
                self.db = None

    @contextmanager
    def borrow(self, store, tables):
        # Scheduler calls run in executor threads. Serialize a borrow through
        # its last SELECT, not just connect(), so no caller sees another scope.
        with self.lock:
            db = self.connection()
            if not tables:
                yield db
                return
            try:
                original_tables = store._attach_original(db)
                db.execute('SAVEPOINT schedule_read')
                try:
                    # Persistent view SQL cannot contain bound parameters.
                    origin = "CAST(X'" + store.origin.encode().hex() + "' AS TEXT)"
                    store._install_views(db, tables, original_tables, origin=origin)
                    yield db
                finally:
                    db.execute('ROLLBACK TO schedule_read')
                    db.execute('RELEASE schedule_read')
                    if any(row[1] == 'original' for row in db.execute('PRAGMA database_list')):
                        db.execute('DETACH DATABASE original')
            except BaseException:
                # Also cover failed setup/cleanup: do not reuse a handle with
                # unknown attached databases or TEMP schema.
                self.close()
                raise


class BusinessStore(ScheduleStore):
    extra_tables = ()
    current_only = frozenset()

    def __init__(self,core_path,origin_source,*,original=None,admission_open=None,readonly=False,unscoped_reader=None):
        self.path=Path(core_path);self.origin=str(origin_source)
        self.original=Path(original or origin_source)
        self.admission_open=admission_open or (lambda:True)
        self.readonly=readonly
        self.unscoped_reader=unscoped_reader

    def connect(self):
        return self._connect_views()

    def _connect_views(self, tables=None, *, readonly=False):
        readonly=readonly or self.readonly
        db=sqlite3.connect(self.path.resolve().as_uri()+('?mode=ro' if readonly else ''),uri=True,timeout=15,isolation_level=None);db.row_factory=sqlite3.Row
        db.create_function('qq_origin',0,lambda:self.origin,deterministic=True)
        if tables == ():
            return db
        try:
            if not readonly:
                ensure_schedule_model_choice_column(db)
            original_tables = self._attach_original(db)
            self._install_views(db, tables, original_tables)
            if tables is None:
                install_tasks(db,original_tables)
                from .voice import install_view
                install_view(db,original_tables)
        except BaseException:
            db.close()
            raise
        return db

    def _attach_original(self, db):
        original_tables=set()
        if self.original.is_file() and self.original.resolve()!=self.path.resolve():
            db.execute('ATTACH DATABASE ? AS original',(self.original.resolve().as_uri()+'?mode=ro',))
            original_tables={r[0] for r in db.execute("SELECT name FROM original.sqlite_master WHERE type='table'")}
        return original_tables

    def _install_views(self, db, tables, original_tables, *, origin='qq_origin()'):
        for table in (*TABLES, *self.extra_tables) if tables is None else tables:
            info=list(db.execute('PRAGMA main.table_info('+quote('qq_'+table)+')'))
            columns=[r[1] for r in info if r[1]!='origin_source'];keys=[r[1] for r in info if r[5] and r[1]!='origin_source']
            projection=','.join('current.'+quote(col) for col in columns)
            query='SELECT '+projection+' FROM main.'+quote('qq_'+table)+' AS current WHERE current.origin_source='+origin
            # A historical heartbeat never proves current execution liveness.
            if table in original_tables and table not in self.current_only:
                old_columns={r[1] for r in db.execute('PRAGMA original.table_info('+quote(table)+')')}
                old_projection=','.join('archived.'+quote(col) if col in old_columns else 'NULL AS '+quote(col) for col in columns)
                match=' AND '.join('current.'+quote(key)+'=archived.'+quote(key) for key in keys)
                query+=' UNION ALL SELECT '+old_projection+' FROM original.'+quote(table)+' AS archived WHERE NOT EXISTS (SELECT 1 FROM main.'+quote('qq_'+table)+' AS current WHERE current.origin_source='+origin+' AND '+match+')'
            db.execute('CREATE TEMP VIEW '+quote(table)+' AS '+query)

    @contextmanager
    def _schedule_connect(self, tables=SCHEDULE_VIEWS, *, readonly=False):
        # Regular scheduler polling doesn't need the task/voice/PR projections.
        # Keep exactly the same schedule overlay as the full business reader.
        if readonly and self.unscoped_reader is not None:
            with self.unscoped_reader.borrow(self, tables) as db:
                yield db
            return
        with closing(self._connect_views(tables, readonly=readonly)) as db, db:
            yield db

    @contextmanager
    def transaction(self):
        with closing(self.connect()) as db:
            db.execute('BEGIN IMMEDIATE')
            try:yield db;db.commit()
            except BaseException:db.rollback();raise

    @contextmanager
    def _connect(self):
        # Retained domain methods use the standard SQLite connection context:
        # explicit BEGIN IMMEDIATE for CAS, implicit transaction otherwise.
        with closing(self.connect()) as db:
            db.isolation_level=''
            with db:yield db

    @staticmethod
    def lookup(db,table,key):
        row=db.execute('SELECT * FROM '+quote(table)+' WHERE '+' AND '.join(quote(k)+'=?' for k in key),tuple(key.values())).fetchone()
        return dict(row) if row else None

    def get(self,table,**key):
        with closing(self.connect()) as db:return self.lookup(db,table,key)

    def rows(self,table,*,where='',parameters=(),order=''):
        with closing(self.connect()) as db:
            return [dict(r) for r in db.execute('SELECT * FROM '+quote(table)+(' WHERE '+where if where else '')+(' ORDER BY '+order if order else ''),parameters)]

    def insert(self,db,table,row,*,ignore=False):
        fields=['origin_source',*row]
        cursor=db.execute('INSERT '+('OR IGNORE ' if ignore else '')+'INTO main.'+quote('qq_'+table)+'('+','.join(quote(k) for k in fields)+') VALUES('+','.join('?' for _ in fields)+')',[self.origin,*row.values()])
        return cursor.rowcount

    def seed(self,db,table,key):
        """Copy a historical row only when a current mutation consumes it."""
        present=db.execute('SELECT 1 FROM main.'+quote('qq_'+table)+' WHERE origin_source=? AND '+' AND '.join(quote(k)+'=?' for k in key),[self.origin,*key.values()]).fetchone()
        if present:return
        old=self.lookup(db,table,key)
        if old:self.insert(db,table,old,ignore=True)

    def link_scheduled_run_task(self,run_id,task_id,*,db=None):
        if db is None:
            with self.transaction() as writer:
                self.seed(writer,'scheduled_runs',{'run_id':run_id})
                return self.link_scheduled_run_task(run_id,task_id,db=writer)
        # Native-host startup already imports unresolved runs into main.
        return db.execute("UPDATE main.qq_scheduled_runs SET execution_task_id=?,queued_at=? WHERE origin_source=? AND run_id=? AND state='queued' AND (execution_task_id IS NULL OR execution_task_id=?)",(task_id,time.time(),self.origin,run_id,task_id)).rowcount==1

    def get_task(self,task_id):return self.get('tasks',task_id=task_id)
    def get_trigger_task(self,provider,event_id):return self.get('tasks',trigger_provider=provider,trigger_event_id=event_id)
    def unfinished_tasks(self,group_id):
        return self.rows('tasks',where="group_id=? AND state IN ('queued','running')",parameters=(str(group_id),),order='received_at,task_id')

    def event(self,event,raw,**identity):
        # Runtime diagnostics use the service journal, not a second task/event DB.
        import logging
        logging.getLogger('cortex.qq.business').info('%s %s',event,json.dumps({**identity,'detail':raw},ensure_ascii=False))

    def pause_schedule_for_run(self,run_id,*,error,now=None):
        timestamp=time.time() if now is None else float(now)
        with self.transaction() as db:
            run=self.lookup(db,'scheduled_runs',{'run_id':run_id})
            if not run or run['state'] not in {'queued','running'}:return False
            self.seed(db,'scheduled_runs',{'run_id':run_id})
            self.seed(db,'scheduled_tasks',{'plan_id':run['plan_id']})
            db.execute("UPDATE main.qq_scheduled_runs SET state='failed',outcome='failed',error_json=?,completed_at=? WHERE origin_source=? AND run_id=?",
                       (json.dumps(error,ensure_ascii=False),timestamp,self.origin,run_id))
            db.execute("UPDATE main.qq_scheduled_tasks SET state='paused',updated_at=? WHERE origin_source=? AND plan_id=?",(timestamp,self.origin,run['plan_id']))
            # Preparation/admission failure may retire an unstarted input. A
            # running native task still follows the Core cancellation protocol.
            db.execute("UPDATE main.inbox SET state='failed',error=? WHERE state IN ('preparing','queued','staged') AND (item_id=? OR item_id IN (SELECT dest_id FROM main.imports WHERE source=? AND kind='input' AND source_id=?))",
                       (json.dumps(error,ensure_ascii=False),run['execution_task_id'],self.origin,run['execution_task_id']))
            from cortex.scheduling import NoticeTarget, ScheduleNotice
            plan=self.lookup(db,'scheduled_tasks',{'plan_id':run['plan_id']})
            book=self.lookup(db,'scheduled_taskbooks',{'plan_id':run['plan_id'],'version':run['taskbook_version']})
            self.persist_schedule_notice(db,ScheduleNotice(
                kind='permission_paused',run_id=run_id,title=book['title'],
                target=NoticeTarget(str(plan['group_id']),str(plan['creator_id']),str(book['confirmed_message_id'])),
            ))
            return True
