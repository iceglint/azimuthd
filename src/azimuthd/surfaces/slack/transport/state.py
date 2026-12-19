"""Nonmaterialized Slack source vocabulary over Core and original readonly data.

No receiver Ledger, recovering initializer, old-source writer or task mirror.
Business consumers keep their own existing stores; this connection is readonly.
"""
from contextlib import contextmanager
import json
from pathlib import Path
import sqlite3


PERIPHERAL_SOURCE_PREFIX = 'slack-peripheral:'
SCHEDULE_EVENT_PREFIX = 'slack-schedule:'


def tables(db):
    return {r[0] for r in db.execute("SELECT name FROM sqlite_master WHERE type IN ('table','view') UNION SELECT name FROM sqlite_temp_master WHERE type IN ('table','view')")}


def _view(db,name,columns,native,keys=(),originals=(), *, partition=False,view_name=None):
    cols=','.join('"'+c+'"' for c in columns)
    if native:native='WITH projected('+cols+') AS ('+native+') SELECT * FROM projected'
    query=native
    if name in originals:
        match=' AND '.join('new."'+k+'"=old."'+k+'"' for k in keys)
        old_cols=','.join('old."'+c+'"' for c in columns)
        fallback='SELECT '+old_cols+' FROM original."'+name+'" old'
        if native and partition:
            # Key predicates can pass through a window whose partition is
            # exactly that key. Only compare native and old rows for the
            # requested identities; don't materialize an unrelated key set.
            # Keep every winning native row (including multiple deliveries).
            partition_by=','.join('"'+key+'"' for key in keys)
            query=('WITH candidates('+cols+',priority) AS (SELECT *,0 FROM ('+native+')'
                   ' UNION ALL SELECT '+old_cols+',1 FROM original."'+name+'" old)'
                   ' SELECT '+cols+' FROM (SELECT *,min(priority) OVER (PARTITION BY '+partition_by+
                   ') AS winner FROM candidates) WHERE priority=winner')
        elif native and match:
            selected=','.join('CAST("'+key+'" AS TEXT) AS "'+key+'"' for key in keys)
            # Build only the identity set for the view actually queried, in
            # that statement's snapshot. Do not read historical payloads just
            # to open a connection for a different lookup.
            fallback+=' LEFT JOIN (SELECT DISTINCT '+selected+' FROM ('+native+')) new ON '+match
            fallback+=' WHERE new."'+keys[0]+'" IS NULL'
        if not (native and partition):
            query=(native+' UNION ALL ' if native else '')+fallback
    if not query:query='SELECT '+','.join('NULL' for c in columns)+' WHERE 0'
    db.execute('CREATE TEMP VIEW "'+(view_name or name)+'"('+cols+') AS '+query)


def install(db,source):
    from azimuthd.core.custody.inbox.archive_custody import install_archive_projections
    install_archive_projections(db)
    originals=set()
    if Path(source).is_file():
        db.execute('ATTACH DATABASE ? AS original',(Path(source).resolve().as_uri()+'?mode=ro',))
        originals={r[0] for r in db.execute("SELECT name FROM original.sqlite_master WHERE type='table'")}
    db.create_function('slack_origin',0,lambda:str(Path(source).resolve()),deterministic=True)
    db.create_function('slack_ts',1,lambda key:key.split(':',3)[2] if key.startswith('slack:') and len(key.split(':',3))>=3 else '',deterministic=True)
    old_columns={r[1] for r in db.execute('PRAGMA original.table_info(tasks)')} if 'tasks' in originals else set()
    archived=','.join(('a."'+name+'"' if name in old_columns else 'NULL')+' AS archived_'+name for name in ('body','sender','created','result','message_ts','reply_thread'))
    query='''CREATE TEMP VIEW slack_inputs AS SELECT i.*,s.data AS session_data,ARCHIVED_FIELDS,
        coalesce(json_extract(i.source_context,'$.event_id'),m.source_id,i.source_key) AS event_id,
        coalesce(json_extract(i.source_context,'$.conversation'),json_extract(s.data,'$.config.channel_session_key'),json_extract(s.data,'$.config.legacy_session'),i.session_id) AS conversation,
        json_extract(coalesce(i.target,json_extract(s.data,'$.target')),'$.channel') AS channel,
        coalesce(json_extract(i.target,'$.thread'),ARCHIVED_THREAD,json_extract(s.data,'$.target.thread'),'') AS reply_thread,
        coalesce(json_extract(i.source_context,'$.message_ts'),ARCHIVED_TS,nullif(slack_ts(i.source_key),''),'') AS message_ts,
        t.state AS turn_state,t.result AS turn_result,t.started,t.finished,t.native_session_id,
        d.delivery_id,d.state AS delivery_state,d.parts AS final_parts
        FROM core_archive_inbox i JOIN core_archive_sessions s USING(session_id)
        LEFT JOIN (SELECT dest_id,min(source_id) AS source_id FROM core_archive_imports
            WHERE source=slack_origin() AND kind IN ('input','live-input') GROUP BY dest_id) m ON m.dest_id=i.item_id
        ARCHIVED_JOIN
        LEFT JOIN core_archive_turns t USING(turn_id)
        LEFT JOIN core_archive_deliveries d ON d.delivery_id IN (
            (SELECT td.delivery_id FROM core_archive_deliveries td
             WHERE td.source_session=i.session_id AND td.request_key='turn:'||i.turn_id),
            CASE WHEN json_extract(s.data,'$.config.explicit_final_turn_id')=i.turn_id
                 THEN json_extract(s.data,'$.config.explicit_final_delivery_id') END)
            AND d.source_session=i.session_id
        WHERE json_extract(coalesce(i.target,json_extract(s.data,'$.target')),'$.platform')='slack' '''
    query=query.replace('ARCHIVED_FIELDS',archived).replace('ARCHIVED_JOIN',"LEFT JOIN original.tasks a ON a.event_id=coalesce(m.source_id,json_extract(i.source_context,'$.event_id'),i.source_key)" if 'tasks' in originals else '')
    query=query.replace('ARCHIVED_THREAD','a.reply_thread' if 'reply_thread' in old_columns else 'NULL').replace('ARCHIVED_TS','a.message_ts' if 'message_ts' in old_columns else 'NULL')
    db.execute(query)
    # Scheduled events have two producers: SourceLedger's keyed admission and
    # the import mapping for original tasks. Restrict before joining delivery
    # and result payloads. Legacy-only tasks are still included by _view.
    db.execute(f"""CREATE TEMP VIEW slack_scheduled_inputs AS SELECT * FROM slack_inputs
        WHERE source_key GLOB '{PERIPHERAL_SOURCE_PREFIX}{SCHEDULE_EVENT_PREFIX}*'
           OR item_id IN (SELECT dest_id FROM core_archive_imports
                WHERE source=slack_origin() AND kind IN ('input','live-input')
                  AND source_id GLOB '{SCHEDULE_EVENT_PREFIX}*')""")
    columns=('event_id','conversation','channel','reply_thread','sender','body','status','created','result','error','message_ts')
    oldbody="(SELECT body FROM original.tasks a WHERE a.event_id=slack_inputs.event_id)" if 'tasks' in originals else 'NULL'
    task_status="""CASE WHEN turn_state IN ('running','presenting') OR state='processing' THEN 'running'
             WHEN state='completed' AND delivery_state IS NOT NULL AND delivery_state!='delivered' THEN 'running'
             WHEN state IN ('preparing','staged') THEN 'queued' ELSE state END"""
    task_created="coalesce(json_extract(source_context,'$.created'),archived_created,created)"
    native='''SELECT event_id,conversation,channel,reply_thread,coalesce(actor,archived_sender,''),
        coalesce(OLD_BODY,(SELECT group_concat(json_extract(p.value,'$.text'),char(10)) FROM json_each(parts) p
            WHERE json_extract(p.value,'$.kind') IN ('text','markdown')
              AND coalesce(json_extract(p.value,'$.source'),'') NOT LIKE 'audio:%'
              AND json_extract(p.value,'$.text') NOT LIKE '[待准备媒体引用] %'),''),
        TASK_STATUS,TASK_CREATED,coalesce((SELECT group_concat(json_extract(p.value,'$.text'),char(10)) FROM core_archive_deliveries gd JOIN json_each(gd.parts) p WHERE gd.source_session=slack_inputs.session_id AND (gd.request_key='turn:'||slack_inputs.turn_id OR substr(gd.request_key,1,length('goal:'||slack_inputs.turn_id||':'))='goal:'||slack_inputs.turn_id||':') AND json_extract(p.value,'$.kind') IN ('text','markdown')), (SELECT group_concat(json_extract(p.value,'$.text'),char(10)) FROM json_each(final_parts) p WHERE json_extract(p.value,'$.kind') IN ('text','markdown')),CASE WHEN state='completed' AND (delivery_state IS NULL OR delivery_state='delivered') THEN archived_result END),error,message_ts FROM slack_inputs'''.replace('OLD_BODY',oldbody).replace('TASK_STATUS',task_status).replace('TASK_CREATED',task_created)
    # Keep broad collectors on the payload-pruning task view. Reserve the
    # key-partitioned variant for the scheduler's selective reads.
    projected='WITH projected('+','.join(columns)+') AS ('+native+') SELECT * FROM projected'
    if 'tasks' in originals:
        projected+=' UNION ALL SELECT '+','.join('a.'+c for c in columns)+''' FROM original.tasks a
            LEFT JOIN (SELECT DISTINCT CAST(event_id AS TEXT) AS event_id FROM slack_inputs) n ON n.event_id=a.event_id
            WHERE n.event_id IS NULL'''
    db.execute('CREATE TEMP VIEW tasks('+','.join(columns)+') AS '+projected)
    _view(db,'tasks',columns,native.replace('FROM slack_inputs','FROM slack_scheduled_inputs AS slack_inputs'),
          ('event_id',),originals,partition=True, view_name='scheduled_task_projection')
    _view(db,'tasks',('event_id','status','created'),
          f"SELECT event_id,{task_status},{task_created} FROM slack_scheduled_inputs",
          ('event_id',),originals,partition=True, view_name='scheduled_task_metadata')
    _view(db,'tasks',('event_id','channel','message_ts','sender'),
          "SELECT event_id,channel,message_ts,coalesce(actor,archived_sender,'') FROM slack_inputs",
          ('event_id',),originals,partition=True, view_name='task_sources')
    _view(db,'audio_inputs',('event_id','team','channel','message_ts','settings','message','files'),
        '''SELECT event_id,json_extract(session_data,'$.config.team_id'),channel,message_ts,'{}','{}',
            json_extract(source_context,'$.audio_files') FROM slack_inputs
            WHERE json_array_length(json_extract(source_context,'$.audio_files'))>0''',('event_id',),originals)
    _view(db,'audio_results',('event_id','file_id','result','completed'),
        '''SELECT event_id,json_extract(a.value,'$.file_id'),json_object('status',json_extract(a.value,'$.status'),
            'text',substr(json_extract(parts,'$['||json_extract(a.value,'$.part_index')||'].text'),length('[成功语音转写]')+2),
            'source',json_extract(a.value,'$.engine'),'audio_path',json_extract(a.value,'$.path')),created
            FROM slack_inputs JOIN json_each(json_extract(source_context,'$.prepared_audio')) a''',('event_id','file_id'),originals)
    _view(db,'sessions',('conversation','thread_id'),
        "SELECT coalesce(json_extract(data,'$.config.channel_session_key'),json_extract(data,'$.config.legacy_session'),session_id),json_extract(data,'$.native_session_id') FROM core_archive_sessions WHERE coalesce(json_extract(data,'$.config.channel_session_key'),json_extract(data,'$.config.legacy_session')) IS NOT NULL AND json_extract(data,'$.target.platform')='slack' AND json_extract(data,'$.harness')='codex'",('conversation',),originals)
    _view(db,'session_runtimes',('conversation','workspace','codex_home'),
        "SELECT coalesce(json_extract(data,'$.config.channel_session_key'),json_extract(data,'$.config.legacy_session'),session_id),json_extract(data,'$.workspace'),json_extract(data,'$.config.codex_home') FROM core_archive_sessions WHERE coalesce(json_extract(data,'$.config.channel_session_key'),json_extract(data,'$.config.legacy_session')) IS NOT NULL AND json_extract(data,'$.target.platform')='slack'",('conversation',),originals)
    _view(db,'harness_sessions',('conversation','harness','native_id','workspace'),
        "SELECT coalesce(json_extract(data,'$.config.channel_session_key'),json_extract(data,'$.config.legacy_session'),session_id),json_extract(data,'$.harness'),json_extract(data,'$.native_session_id'),json_extract(data,'$.workspace') FROM core_archive_sessions WHERE coalesce(json_extract(data,'$.config.channel_session_key'),json_extract(data,'$.config.legacy_session')) IS NOT NULL AND json_extract(data,'$.target.platform')='slack' AND json_extract(data,'$.harness')!='codex'",('conversation','harness'),originals)
    _view(db,'deliveries',('event_id','part','status','slack_ts'),
        "SELECT i.event_id,p.ordinal,CASE WHEN p.state='delivered' THEN 'confirmed' ELSE p.state END,coalesce(json_extract(p.receipt,'$.ts'),json_extract(p.receipt,'$.messages[0].ts')) FROM slack_inputs i CROSS JOIN core_archive_delivery_parts p USING(delivery_id)",('event_id','part'),originals,partition=True)
    history_native="coalesce(json_extract(source_context,'$.history_native_id'),(CASE WHEN json_extract(session_data,'$.harness')='agy' THEN 'agy:' ELSE '' END)||coalesce(native_session_id,json_extract(session_data,'$.native_session_id'),session_id))"
    receipt_ts="coalesce(json_extract(p.receipt,'$.ts'),json_extract(p.receipt,'$.messages[0].ts'),json_extract(p.receipt,'$.share_ts'))"
    anchor_columns=('event_id','channel','scope','scope_thread','session_id','turn_id','reply_ts','confirmed_at')
    # Keep the outer delivery join a LEFT JOIN; using delivery_state in WHERE
    # lets SQLite reverse the join and walk the site's delivered queue.
    # Find the last part with a usable receipt once, then fetch it by rowid.
    anchor_native=(
        "SELECT event_id,channel,coalesce(json_extract(source_context,'$.scope'),json_extract(session_data,'$.config.session_scope'),'thread'),"
        "coalesce(json_extract(source_context,'$.scope_thread'),reply_thread),"+history_native+",turn_id,"+receipt_ts+",finished"
        " FROM slack_inputs CROSS JOIN core_archive_delivery_parts p ON p.rowid=CASE WHEN delivery_state='delivered' THEN"
        " (SELECT p.rowid FROM core_archive_delivery_parts p WHERE p.delivery_id=slack_inputs.delivery_id AND "+receipt_ts+
        " IS NOT NULL ORDER BY ordinal DESC LIMIT 1) END")
    _view(db,'history_anchors',anchor_columns,anchor_native,('event_id',),originals,partition=True)
    _view(db,'history_anchors',anchor_columns,
          anchor_native.replace('FROM slack_inputs','FROM slack_scheduled_inputs AS slack_inputs'),
          ('event_id',),originals,partition=True,view_name='scheduled_anchor_projection')
    _view(db,'history_seen',('session_id','message_id','version','event_id'),
        "SELECT "+history_native+",json_extract(m.value,'$.id'),json_extract(m.value,'$.version'),event_id FROM slack_inputs JOIN json_each(json_extract(source_context,'$.history_seen')) m",('session_id','message_id','version'),originals)
    _view(db,'history_ingress',('event_id','text_hash','scope','scope_thread'),
        "SELECT event_id,NULL,coalesce(json_extract(source_context,'$.scope'),'thread'),coalesce(json_extract(source_context,'$.scope_thread'),reply_thread) FROM slack_inputs",('event_id',),originals)
    _view(db,'audit',('id','at','kind','payload'),
        "SELECT 1000000000+rowid,json_extract(dest_id,'$.at'),json_extract(dest_id,'$.kind'),json_extract(dest_id,'$.payload') FROM core_archive_imports WHERE source='cortex_slack.receiver' AND kind='runtime_audit'",('id',),originals)
    custom={'tasks','audio_inputs','audio_results','sessions','session_runtimes','harness_sessions','deliveries','history_anchors','history_seen','history_ingress','audit'}
    temporary={r[0] for r in db.execute('SELECT name FROM sqlite_temp_master')}
    for name in originals-custom:
        if name in temporary:continue
        db.execute('CREATE TEMP VIEW "'+name+'" AS SELECT * FROM original."'+name+'"')
    return db


def connect(path, *, core_db=None):
    """Use a source's accepted Cortex config; old isolated fixtures stay old."""
    path=Path(path).resolve();cfg_path=path.parent/'config.json'
    cfg=json.loads(cfg_path.read_text()) if cfg_path.exists() else {}
    core=cfg.get('cortex_db') or (core_db if not path.is_file() else None)
    if not core:
        db=sqlite3.connect(path.as_uri()+'?mode=ro',uri=True);db.row_factory=sqlite3.Row;return db
    db=sqlite3.connect(Path(core).resolve().as_uri()+'?mode=ro',uri=True,timeout=10,isolation_level=None);db.row_factory=sqlite3.Row
    db.execute('PRAGMA temp_store=MEMORY')
    try:return install(db,path)
    except BaseException:db.close();raise


from azimuthd.core.custody.inbox.surface_ledger import can_reset_idle_input, default_input_mode, record_source_projection


class SourceLedger:
    """Minimal peripheral read/dispatch interface; never owns old task writes."""
    def __init__(self,core,source,bindings,*,watch=None):
        self.core,self.source,self.bindings=core,Path(source),bindings
        self.db=connect(self.source);self.watch=watch or (lambda item:record_source_projection(self.core,'cortex_slack.activity:presentation','indicator',item,'{}'))
        self.policy_path=self.source.parent/'session-policies.json';self.owned=False
    def close(self):
        self.db.close()
        if self.owned:self.core.close()
    def clone(self):
        from azimuthd.core.host.composition.configuration import open_store
        from azimuthd.core.policy.routes.routes import RouteTable
        from azimuthd.surfaces.slack.product.bindings import SlackBindings
        core=open_store({'db_path': self.core.path})
        routes=RouteTable(self.bindings.routes.path,store=core,root=self.bindings.root) if self.bindings.routes else None
        bindings=SlackBindings(core,self.bindings.path,routes=routes,root=self.bindings.root)
        ledger=SourceLedger(core,self.source,bindings,watch=self.watch);ledger.owned=True
        return ledger
    def audit(self,kind,payload):
        import time
        key=kind+':'+str(payload.get('channel') or payload.get('channel_id') or '')
        saved=json.dumps({'at':time.time(),'kind':kind,'payload':payload},ensure_ascii=False)
        record_source_projection(self.core,'cortex_slack.receiver','runtime_audit',key,saved,replace=True)
        if any(word in kind for word in ('failed','unavailable')):
            self.core.incident('slack:'+key,{'code':kind,'detail':str(payload)[:1000]})
    def admit_task(self,task,*,kind='user',execution_key=None,reset_idle_context=False):
        from azimuthd.core.edge.ports.contracts import Target, Part
        target=Target('slack',task['channel'],task.get('reply_thread') or None)
        from azimuthd.core.storage.task_authority import get
        task_id = task.get('task_authority_id')
        obligation = get(self.core.db, task_id) if task_id else None
        if task.get('origin') == 'range' and (
                task_id != task['event_id'] + ':obligation' or not obligation
                or obligation.allowed_target_fields != (f'slack:{target.channel}',)):
            raise PermissionError('range_nomination_authority_missing')
        session=self.bindings.resolve(target)
        desired=task.get('conversation')
        if target.thread and desired and desired!=session.config.get('channel_session_key',session.config.get('legacy_session')):
            from dataclasses import replace
            from azimuthd.surfaces.slack.product.bindings import spawn_session
            session=spawn_session(self.core,session,target)
            session=replace(session,config={**session.config,'channel_session_key':desired,'legacy_session':desired,'session_scope':'thread','session_rotation':'persistent'})
            self.core.put_session(session)
        if execution_key is not None:
            from azimuthd.core.runtime.sessions.execution_scope import execution_session
            session=execution_session(self.core,session,execution_key)
            if reset_idle_context:
                import time
                from dataclasses import replace
                ident_key=PERIPHERAL_SOURCE_PREFIX+task['event_id']
                if can_reset_idle_input(self.core, session.session_id, ident_key):
                    clean_cfg={
                        **session.config,
                        'native_sessions':{},
                        'scheduled_isolated':True,
                        'context_epoch_at':float(task.get('created') or time.time()),
                    }
                    clean_cfg.pop('context_snapshot',None)
                    clean_cfg.pop('context_rebuild_request',None)
                    session=replace(session,native_session_id=None,config=clean_cfg)
                    self.core.put_session(session,default_mode=default_input_mode(self.core, session.session_id))
        context={key:task[key] for key in ('event_id','message_ts','created','conversation') if key in task}
        if execution_key is not None:context['execution_scope']=execution_key
        context.update(scope='thread' if target.thread else session.config.get('session_scope','channel'),scope_thread=target.thread or '',origin=task.get('origin','peripheral'))
        key=PERIPHERAL_SOURCE_PREFIX+task['event_id']
        parts=(Part('text',text=task['body']),)
        options=dict(mode='queue',kind=kind,actor=task['sender'],target=target,source_context=context)
        if task.get('origin') in ('scheduled','range'):
            from azimuthd.core.custody.inbox.source_events import admit
            scheduled=task['origin']=='scheduled'
            if obligation:
                context['task_authority_id'] = task_id
            item=admit(self.core,session.session_id,key,parts,source='slack.schedule' if scheduled else 'slack.range',
                event_type='time.schedule.due' if scheduled else 'im.nomination.ready',
                scope=target,subject=execution_key or target.channel,
                payload={'native_id':task['event_id']},
                occurred_at=task.get('scheduled_for') if scheduled else task.get('created'),
                legacy_kind=kind, **{**options,'kind':'automatic'})
        else:
            item=self.core.ingest(session.session_id,key,parts,**options)
        self.watch(item);return item


def writer(runtime):
    """Existing trusted peripheral admission; no original DB is opened writable."""
    runtime=Path(runtime);cfg=json.loads((runtime/'config.json').read_text())
    if not cfg.get('cortex_db'):return None
    from azimuthd.core.host.composition.configuration import open_store
    from azimuthd.core.policy.routes.routes import RouteTable
    from azimuthd.surfaces.slack.product.bindings import SlackBindings
    root_path=Path(cfg['cortex_db']).parent/'config.json'
    root=json.loads(root_path.read_text()) if root_path.exists() else {'db_path':cfg['cortex_db'],'state_dir':str(Path(cfg['cortex_db']).parent)}
    core=open_store({'db_path': cfg['cortex_db']});routes=RouteTable(root.get('routes_file') or Path(root['state_dir'])/'routes.json',store=core,root=root)
    ledger=SourceLedger(core,runtime/'state.sqlite3',SlackBindings(core,runtime/'config.json',routes=routes,root=root));ledger.owned=True
    return ledger
