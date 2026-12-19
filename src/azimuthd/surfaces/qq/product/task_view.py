"""Read-through business task vocabulary over Core; never materialize tasks.

Old IDs are aliases of imported Inbox IDs, not a second task lifecycle. Final
completion remains pending until its semantic Outbox delivery is confirmed.
"""
def install(db, original_tables):
    from azimuthd.core.custody.inbox.archive_custody import install_archive_projections
    install_archive_projections(db)
    columns = ('task_id','source_message_id','group_id','sender_id','agent','state',
               'parent_task_id','text','inbound_json','image_paths_json',
               'physical_id','final_text','final_message_id','error_json',
               'received_at','started_at','completed_at','origin',
               'scheduled_run_id','trigger_provider','trigger_event_id',
               'taskbook_ref','section_id','assignment_id')
    # Imports from the original adapters use kind='input'. A source-scoped join
    # keeps historical task IDs stable while Core owns execution from cutover.
    archived={'inbound_json':'{}','origin':'qq','source_message_id':'','sender_id':'','agent':'',
              'trigger_provider':None,'trigger_event_id':None,'scheduled_run_id':None,'taskbook_ref':None}
    old_columns={r[1] for r in db.execute('PRAGMA original.table_info(tasks)')} if 'tasks' in original_tables else set()
    # CREATE VIEW has no parameter binding; default literals are generated only
    # from these fixed schema values, never from message/user input.
    def literal(value):return 'NULL' if value is None else "'"+value.replace("'","''")+"'"
    archive_projection=','.join(('a."'+name+'"' if name in old_columns else literal(value))+' AS archive_'+name for name,value in archived.items())
    current = '''SELECT
      coalesce(m.source_id,i.item_id) AS task_id,
      coalesce(json_extract(i.source_context,'$.source_message_id'),a_source_message_id,i.source_key) AS source_message_id,
      i.*,s.data AS session_data,t.state AS turn_state,t.started,t.finished,
      t.native_session_id,t.result,d.state AS delivery_state,d.delivery_id,
      d.parts AS final_parts,ARCHIVE_PROJECTION
      FROM core_archive_inbox i JOIN core_archive_sessions s USING(session_id)
      LEFT JOIN core_archive_turns t USING(turn_id)
      LEFT JOIN (SELECT dest_id,min(source_id) AS source_id FROM core_archive_imports
        WHERE source=qq_origin() AND kind IN ('input','live-input') GROUP BY dest_id) m ON m.dest_id=i.item_id
      ARCHIVE_JOIN
      LEFT JOIN core_archive_deliveries d ON d.source_session=i.session_id AND
        (d.request_key='turn:'||i.turn_id OR d.delivery_id=json_extract(s.data,'$.config.explicit_final_delivery_id')
         AND json_extract(s.data,'$.config.explicit_final_turn_id')=i.turn_id)
      WHERE json_extract(coalesce(i.target,json_extract(s.data,'$.target')),'$.platform')='qq'
      AND (json_extract(s.data,'$.config.legacy_source')=qq_origin()
           OR json_extract(s.data,'$.config.archive_source')=qq_origin()
           OR json_extract(i.source_context,'$.origin_source')=qq_origin())'''
    archive_join='LEFT JOIN original.tasks a ON a.task_id=coalesce(m.source_id,i.item_id)' if old_columns else ''
    current=current.replace('ARCHIVE_PROJECTION',archive_projection).replace('ARCHIVE_JOIN',archive_join)
    current=current.replace('a_source_message_id','a.source_message_id' if 'source_message_id' in old_columns else 'NULL')
    db.execute('CREATE TEMP VIEW qq_current_inputs AS '+current)
    projection = '''SELECT task_id,source_message_id,
      json_extract(coalesce(target,json_extract(session_data,'$.target')),'$.channel') AS group_id,
      coalesce(actor,archive_sender_id,'') AS sender_id,
      coalesce(json_extract(source_context,'$.executor'),nullif(archive_agent,''),json_extract(session_data,'$.config.preferred_harness'),json_extract(session_data,'$.harness')) AS agent,
      CASE WHEN turn_state IN ('running','presenting') THEN 'running'
           WHEN state='completed' AND delivery_state='delivery_failed' THEN 'failed'
           WHEN state='completed' AND delivery_state IS NOT NULL AND delivery_state!='delivered' THEN 'running'
           WHEN state='completed' THEN 'completed'
           WHEN state IN ('preparing','queued','staged') THEN 'queued'
           WHEN state='processing' THEN 'running' ELSE state END AS state,
      NULL AS parent_task_id,
      (SELECT group_concat(json_extract(value,'$.text'),'\n') FROM json_each(parts) WHERE json_extract(value,'$.kind') IN ('text','markdown') AND coalesce(json_extract(value,'$.source'),'') NOT LIKE 'history-audio:%') AS text,
      json_object('metadata',json(coalesce(json_extract(source_context,'$.metadata'),json_extract(archive_inbound_json,'$.metadata'),'{}'))) AS inbound_json,
      '[]' AS image_paths_json,native_session_id AS physical_id,
      (SELECT group_concat(json_extract(value,'$.text'),'\n') FROM json_each(final_parts) WHERE json_extract(value,'$.kind') IN ('text','markdown')) AS final_text,
      CASE WHEN delivery_state='delivered' THEN (SELECT coalesce(json_extract(receipt,'$.message_id'),json_extract(receipt,'$.messages[0].message_id'))
          FROM core_archive_delivery_parts p WHERE p.delivery_id=qq_current_inputs.delivery_id ORDER BY ordinal LIMIT 1) ELSE NULL END AS final_message_id,
      error AS error_json,created AS received_at,started AS started_at,
      CASE WHEN state='completed' AND (delivery_state IS NULL OR delivery_state='delivered') THEN finished ELSE NULL END AS completed_at,
      coalesce(json_extract(source_context,'$.origin'),CASE WHEN kind='observation' THEN 'trigger:observation' END,nullif(archive_origin,''),'qq') AS origin,
      coalesce(json_extract(source_context,'$.scheduled_run_id'),archive_scheduled_run_id) AS scheduled_run_id,
      coalesce(json_extract(source_context,'$.provider'),archive_trigger_provider) AS trigger_provider,
      coalesce(json_extract(source_context,'$.event_id'),archive_trigger_event_id) AS trigger_event_id,
      coalesce(json_extract(source_context,'$.taskbook_ref'),archive_taskbook_ref) AS taskbook_ref,
      '' AS section_id,'' AS assignment_id
      FROM qq_current_inputs'''
    if 'tasks' in original_tables:
        old_columns={r[1] for r in db.execute('PRAGMA original.table_info(tasks)')}
        old=','.join('old."'+col+'"' if col in old_columns else 'NULL AS "'+col+'"' for col in columns)
        # Build the current identity set once. A correlated NOT EXISTS expands
        # all current task/delivery joins again for every historical row; each
        # background reader then blocks the shared QQ event loop. NULL guards
        # retain the exact old anti-join semantics for nullable legacy IDs.
        projection+=' UNION ALL SELECT '+old+''' FROM original.tasks old
            WHERE old.task_id IS NULL OR old.task_id NOT IN
              (SELECT task_id FROM qq_current_inputs WHERE task_id IS NOT NULL)'''
    db.execute('CREATE TEMP VIEW tasks AS '+projection)
    # Old ordinary-task competition logic uses dispatch presence, not its
    # content. Current provider/scheduled Inbox entries are dispatched by Core.
    db.execute('''CREATE TEMP VIEW task_dispatches AS SELECT task_id FROM tasks
        WHERE origin='scheduled' ''')


def get_task(store, task_id, *, db=None):
    if db is not None:
        row=db.execute('SELECT * FROM tasks WHERE task_id=?',(task_id,)).fetchone()
        return dict(row) if row else None
    return store.get('tasks',task_id=task_id)
