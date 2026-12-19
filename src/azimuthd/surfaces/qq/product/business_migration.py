"""Migrate the referenced QQ business-state closure; keep original history in place.

Caller completes the old-writer/in-flight handoff before production use. Reads
use explicit read-only source connections; this module never activates a plan,
submits a task, calls GitHub, or changes any native/session binding.
"""
from contextlib import closing
from importlib.resources import files
import json
from pathlib import Path
import sqlite3
from azimuthd.core.edge.ports.wire import dumps
from azimuthd.core.runtime.sessions.ledger_retry import retry_sqlite_write


def row_bytes(row):
    return sum(len(value.encode('utf-8')) if isinstance(value,str) else len(value) if isinstance(value,bytes) else len(str(value).encode()) if value is not None else 0 for value in row.values())


def ensure_schedule_model_choice_column(db):
    """Upgrade an old shared business table, including concurrent host startup."""
    columns={r[1] for r in db.execute("PRAGMA main.table_info('qq_scheduled_taskbooks')")}
    if columns:
        for name in ('model_choice_json',):
            if name in columns:
                continue
            try:
                db.execute(f'ALTER TABLE main.qq_scheduled_taskbooks ADD COLUMN {name} TEXT')
            except sqlite3.OperationalError:
                if name not in {r[1] for r in db.execute("PRAGMA main.table_info('qq_scheduled_taskbooks')")}:
                    raise


class BusinessMigration:
    def __init__(self,core):
        self.core=core
        core.db.executescript(files(__package__).joinpath('business_schema.sql').read_text())
        ensure_schedule_model_choice_column(core.db)

    def source_if_present(self, path, group_id, *, migrate_extension=None):
        # A new route has no legacy state to migrate. The shared destination
        # schema is already installed by __init__. Keep explicit migration
        # commands strict so a misspelled legacy source does not look successful.
        path = Path(path)
        if not path.exists() and not path.is_symlink():
            return {'source': str(path.resolve()), 'group_id': str(group_id), 'tables': {}}
        return self.source(path, group_id, migrate_extension=migrate_extension)

    async def source_on_host(self, path, group_id, *, migrate_extension=None):
        return await retry_sqlite_write(self.core, self.source_if_present, path, group_id,
                                      migrate_extension=migrate_extension)

    def insert(self,source,table,row,result):
        target='qq_'+table
        columns=list(self.core.db.execute('PRAGMA table_info('+target+')'))
        if table == 'scheduled_taskbooks':
            names = {r[1] for r in columns}
            row = {k: v for k, v in row.items() if k in names}
        fields=['origin_source',*row]
        key_fields=[r[1] for r in columns if r[5]]
        original_key={field:row[field] for field in key_fields if field!='origin_source'}
        key=dumps(original_key)
        before=self.core.db.total_changes
        self.core.db.execute('INSERT INTO '+target+'('+','.join(fields)+') VALUES('+','.join('?' for _ in fields)+') ON CONFLICT('+','.join(key_fields)+') DO NOTHING',[source,*[row[field] for field in row]])
        inserted=self.core.db.total_changes-before
        result.setdefault(table,{'referenced':0,'inserted':0,'column_bytes':0})
        result[table]['referenced']+=1;result[table]['inserted']+=inserted
        if inserted:result[table]['column_bytes']+=row_bytes({'origin_source':source,**row})
        from azimuthd.core.custody.inbox.surface_ledger import record_source_projection
        record_source_projection(self.core, source, 'qq-business:'+table, key,
                                 dumps({'origin_source':source,**original_key}))

    def source(self,path,group_id,*,migrate_extension=None):
        path=Path(path).resolve(strict=True)
        if path==Path(self.core.path).resolve():raise ValueError('business history source must differ from destination')
        source=str(path);result={}
        with closing(sqlite3.connect(path.as_uri()+'?mode=ro',uri=True)) as db:
            db.row_factory=sqlite3.Row;db.execute('BEGIN')
            tables={r[0] for r in db.execute("SELECT name FROM sqlite_master WHERE type='table'")}
            plans=[dict(r) for r in db.execute('SELECT * FROM scheduled_tasks')] if 'scheduled_tasks' in tables else []
            if not plans and not migrate_extension:
                return {'source':source,'group_id':str(group_id),'tables':result}
            with self.core.tx():
                for plan in plans:
                    self.insert(source,'scheduled_tasks',plan,result)
                    # Current active/draft versions plus all versions referenced
                    # by unresolved runs or the existing per-plan watermark.
                    versions={plan[k] for k in ('active_version','draft_version') if plan.get(k) is not None}
                    runs={r['run_id']:dict(r) for r in db.execute("SELECT * FROM scheduled_runs WHERE plan_id=? AND state IN ('queued','running','unknown','claimed')",(plan['plan_id'],))}
                    latest=db.execute('SELECT * FROM scheduled_runs WHERE plan_id=? ORDER BY scheduled_for DESC LIMIT 1',(plan['plan_id'],)).fetchone()
                    if latest:runs[latest['run_id']]=dict(latest)
                    for run in runs.values():
                        versions.add(run['taskbook_version'])
                        self.insert(source,'scheduled_runs',run,result)
                        if run.get('execution_task_id'):
                            task=run['execution_task_id']
                            from azimuthd.core.custody.inbox.surface_ledger import record_source_projection
                            record_source_projection(self.core, source, 'qq-business-task', task, task)
                    for version in sorted(versions):
                        row=db.execute('SELECT * FROM scheduled_taskbooks WHERE plan_id=? AND version=?',(plan['plan_id'],version)).fetchone()
                        if row is None:raise ValueError('referenced schedule version missing: '+plan['plan_id']+'/'+str(version))
                        self.insert(source,'scheduled_taskbooks',dict(row),result)
                if migrate_extension:
                    migrate_extension(self, db, source, tables, result)
            db.rollback()
        return {'source':source,'group_id':str(group_id),'tables':result}

    def routes(self, routes, *, migrate_extension=None):
        results=[];sources={}
        for gid,route in routes['qq']['groups'].items():
            if not route.get('enabled',True):continue
            config=route.get('configuration') or {}
            if not config and route.get('legacy_config_path'):
                # One-time conversion, never the native receiver's runtime path.
                config=json.loads(Path(route['legacy_config_path']).read_text())
            path=route.get('archive_source') or route.get('db_path') or config.get('db_path')
            if not path:continue
            source=str(Path(path).resolve())
            entry=sources.setdefault(source,{'groups':[],'pr_workflow':False})
            entry['groups'].append(str(gid))
            workflow=config.get('pr_workflow') or {}
            entry['pr_workflow']|=bool(workflow) and str(workflow.get('group_id',gid))==str(gid)
        for source,entry in sources.items():
            if entry['pr_workflow'] and not migrate_extension:
                from azimuthd.core.capabilities.plugins.extensions import ExtensionError
                raise ExtensionError('qq.source: PR workflow migration requires the bound source extension')
            result = self.source(source, entry['groups'][0],
                                 migrate_extension=migrate_extension if entry['pr_workflow'] else None)
            result['route_group_ids']=entry['groups']
            if result['tables']:results.append(result)
        return results
