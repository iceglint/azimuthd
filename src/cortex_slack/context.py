"""Per-turn Slack identity/history, with IDs marked seen on real consumption."""
import asyncio
from contextlib import closing
import json
from pathlib import Path
import sqlite3
from cortex.contracts import ContextSection
from cortex.prompt_receipts import record_receipt
from .state import connect
from cortex.actor_trust import identity


def history_key(harness,native,session_id):
    return ('agy:' if harness=='agy' else '')+(native or session_id)


def consumed(session,turn_id,item_ids):
    if session.session_id.startswith('companion:') and not session.config.get('core_db'):
        return
    with closing(sqlite3.connect(session.config['core_db'],timeout=15)) as db:
        with db:
            current=json.loads(db.execute('SELECT data FROM sessions WHERE session_id=?',(session.session_id,)).fetchone()[0])
            native=history_key(current['harness'],current.get('native_session_id'),session.session_id)
            for item in item_ids:
                row=db.execute('SELECT source_context FROM inbox WHERE item_id=? AND turn_id=?',(item,turn_id)).fetchone()
                if not row:continue
                data=json.loads(row[0] or '{}')
                record_receipt(data, session)
                data['history_native_id']=native
                pending=data.pop('history_pending',None)
                if pending is not None:
                    data['history_seen']=pending
                db.execute('UPDATE inbox SET source_context=? WHERE item_id=?',(json.dumps(data,ensure_ascii=False),item))


def _external_display_timestamps(core_db, session_id, channel, root, *, before_ts, after_ts=None):
    if not core_db or not Path(core_db).is_file():
        return set()
    from cortex_slack.history.core import timestamp
    import time
    now = time.time()
    upper = timestamp(before_ts)
    if root:
        root_epoch = float(timestamp(root))
        min_updated = (root_epoch - 60.0) if root_epoch <= now + 60.0 else 0.0
    elif after_ts is not None:
        after_epoch = float(timestamp(after_ts))
        min_updated = (after_epoch - 86400.0) if after_epoch <= now + 60.0 else 0.0
    else:
        min_updated = max(0.0, now - 7 * 86400.0)
    found = set()
    with closing(sqlite3.connect(Path(core_db).resolve().as_uri() + '?mode=ro', uri=True, timeout=10)) as db:
        if root:
            rows = db.execute(
                """SELECT dp.receipt FROM deliveries d JOIN delivery_parts dp USING(delivery_id)
                   WHERE d.mode='display' AND d.updated>=?
                     AND d.source_session!=?
                     AND d.request_key NOT LIKE 'turn:%'
                     AND d.request_key NOT LIKE 'goal:%'
                     AND d.request_key NOT LIKE 'progress:%'
                     AND d.request_key NOT LIKE 'thread-runtime:%'
                     AND d.request_key NOT LIKE 'announce:%'
                     AND d.request_key NOT LIKE 'control:%'
                     AND json_extract(d.target,'$.platform')='slack'
                     AND json_extract(d.target,'$.channel')=?
                     AND (json_extract(d.target,'$.thread')=?
                          OR (json_extract(d.target,'$.thread') IS NULL AND instr(dp.receipt,?)>0))
                     AND dp.state='delivered'""",
                (min_updated, session_id, channel, root, root),
            ).fetchall()
        else:
            rows = db.execute(
                """SELECT dp.receipt FROM deliveries d JOIN delivery_parts dp USING(delivery_id)
                   WHERE d.mode='display' AND d.updated>=?
                     AND d.source_session!=?
                     AND d.request_key NOT LIKE 'turn:%'
                     AND d.request_key NOT LIKE 'goal:%'
                     AND d.request_key NOT LIKE 'progress:%'
                     AND d.request_key NOT LIKE 'thread-runtime:%'
                     AND d.request_key NOT LIKE 'announce:%'
                     AND d.request_key NOT LIKE 'control:%'
                     AND json_extract(d.target,'$.platform')='slack'
                     AND json_extract(d.target,'$.channel')=?
                     AND dp.state='delivered'""",
                (min_updated, session_id, channel),
            ).fetchall()
    for (raw_receipt,) in rows:
        try:
            receipt = json.loads(raw_receipt or '{}')
        except ValueError:
            continue
        if not isinstance(receipt, dict):
            continue
        candidates = []
        if receipt.get('ts'):
            candidates.append(str(receipt['ts']))
        if receipt.get('share_ts'):
            candidates.append(str(receipt['share_ts']))
        for msg in receipt.get('messages') or ():
            if isinstance(msg, dict) and msg.get('ts'):
                candidates.append(str(msg['ts']))
        for ts in candidates:
            try:
                if timestamp(ts) < upper:
                    found.add(ts)
            except ValueError:
                continue
    return found


async def history(session,item,cfg,*,web=None):
    from cortex_slack.history.integration import policy
    from cortex_slack.history.core import Budget,Reader,build_context,render_context
    from cortex_slack.history import store
    from cortex_slack.audio.integration import enrich
    from cortex_slack.image_inputs import visual_seen
    from cortex_slack.interactions.context import read_context
    settings=policy(cfg,item.target.channel if item.target else session.target.channel)
    target=item.target or session.target;context=item.source_context
    stamp=context.get('message_ts')
    if not stamp and item.source_id.startswith('slack:'):stamp=item.source_id.split(':',3)[2]
    if not stamp:return None
    scope=context.get('scope') or session.config.get('session_scope','thread')
    root=context.get('scope_thread',target.thread or '') if scope=='thread' else ''
    source=session.config['legacy_source'];core_db=session.config.get('core_db');native=history_key(session.harness,session.native_session_id,session.session_id)
    with closing(connect(source,core_db=core_db)) as db:
        anchor=store.find_anchor(db,target.channel,stamp,scope,root)
        seen=store.seen_records(db,native)
        if session.native_session_id:
            seen|=store.seen_records(db,history_key(session.harness,None,session.session_id))
    after_bound=anchor['reply_ts'] if anchor else settings['bootstrap_after']
    generation=session.config.get('workspace_generation')
    if generation:
        after_bound=str(generation) if float(stamp) > generation else None
        anchor=None
    external_ts=_external_display_timestamps(
        core_db,session.session_id,target.channel,root,before_ts=stamp,after_ts=after_bound
    )
    seen_ids={mid for mid,_ in seen}
    unseen_ext={ts for ts in external_ts if f"{cfg['team_id']}:{target.channel}:{ts}" not in seen_ids}
    if generation:
        unseen_ext=set()  # External posts do not carry a user-admission receipt.
    only_external=not settings['enabled']
    if only_external and not unseen_ext:
        return None
    if web is None:
        from slack_sdk import WebClient
        from cortex.configuration import credentials
        web=WebClient(token=credentials(cfg['credential_file'])['SLACK_BOT_TOKEN'],timeout=10,retry_handlers=[])
    reader=Reader(web,cfg['team_id'],Budget(settings['max_pages'],settings['max_messages'],settings['seconds']))
    result=await asyncio.to_thread(reader.fetch,target.channel,before=stamp,after=after_bound,
        thread_ts=root or None,include_threads=scope=='channel',include_ts=unseen_ext)
    if generation:
        from cortex.workspace_history import admitted_message_ids
        fields=('messages','structural_context')
        allowed=admitted_message_ids(core_db,'slack',target.channel,generation,
                                     (row.get('ts') for field in fields for row in result.get(field, ())))
        result={**result, **{field:[row for row in result.get(field, ()) if row.get('ts') in allowed]
                             for field in fields}}
    with closing(connect(source,core_db=core_db)) as db:result=enrich(db,result)
    seen=visual_seen(result,seen)
    questionnaires,gaps=((),()) if only_external or generation else await asyncio.to_thread(read_context,cfg,target.channel,stamp,scope,root,item.actor)
    pack=build_context(result,request_ts=stamp,anchor=anchor,n=settings['n'],max_chars=settings['max_chars'],seen=seen,
        own_user=cfg['bot_user_id'],questionnaires=None if only_external else questionnaires,questionnaire_gaps=gaps,
        external_ts=unseen_ext,only_external=only_external,owner_user_id=cfg.get('owner_user_id'))
    if only_external and not pack['messages'] and not pack.get('structural_context'):
        return None
    # Historical visual context reuses the same original-media cache as intake.
    from .media import MediaAdapter
    media=MediaAdapter.from_config(cfg,artifact_dir=str(Path(session.config['core_db']).parent/'inbound-media'))
    try:
        for message in [*pack.get('structural_context',[]),*pack['messages']]:
            for file in message.get('files',[]):
                if not str(file.get('mimetype','')).startswith('image/'):continue
                try:
                    part=await media.materialize(session,{'file_id':file['id'],'name':file.get('name'),'mimetype':file['mimetype'],'team_id':cfg['team_id']})
                    file['image']={'status':'ok','native_path':part.path,'local_path':part.path,'file_id':file['id'],'source_message':message['id']}
                except Exception as exc:
                    file['image']={'status':'failed','file_id':file['id'],'error':type(exc).__name__}
                    pack['coverage']['complete']=False;pack['coverage']['gaps'].append({'reason':'image_unavailable','message_id':message['id'],'file_id':file['id']})
    finally:await media.close()
    selected=[{'id':m['id'],'version':m['version']} for m in [*pack['messages'],*pack.get('structural_context',[]),*pack.get('questionnaires',[])] if (m['id'],m['version']) not in seen]
    with closing(sqlite3.connect(session.config['core_db'],timeout=15)) as db:
        with db:
            row=db.execute('SELECT source_context FROM inbox WHERE item_id=?',(item.item_id,)).fetchone()
            data=json.loads(row[0] or '{}');data['history_pending']=selected
            db.execute('UPDATE inbox SET source_context=? WHERE item_id=?',(json.dumps(data,ensure_ascii=False),item.item_id))
    return render_context(pack)


async def sections(session,*,box=None,generation=None):
    if not box:return []
    # Service producer identities have a delivery target, not a Slack source binding.
    if session.session_id.startswith('companion:') and not session.config.get('legacy_source'):
        return []
    cfg=json.loads((Path(session.config['legacy_source']).parent/'config.json').read_text())
    cfg.setdefault('image_inputs_dir',str(Path(session.config['legacy_source']).parent/'image-inputs'))
    result=[]
    for item in box.items:
        target=item.target or session.target
        admitted={'team_id':cfg['team_id'],'channel_id':target.channel,'thread_ts':target.thread,
            'actor':item.actor,'kind':item.kind,'message_ts':item.source_context.get('message_ts'),
            **identity(item.actor, cfg.get('owner_user_id'), human=item.kind == 'user')}
        if item.kind == 'c2c':
            from cortex.actor_trust import C2C_PROVENANCES
            provenance = item.source_context.get('c2c_provenance')
            admitted['c2c_provenance'] = provenance if provenance in C2C_PROVENANCES else 'unverified'
            for field, key in (('c2c_source_session', 'source_session'), ('caller_service', 'caller_service')):
                if item.source_context.get(key):
                    admitted[field] = item.source_context[key]
        result.append(ContextSection('request','Admitted Slack input context: '+json.dumps(admitted,ensure_ascii=False),'durable platform identity'))
        if item.kind in {'user','c2c'} and item.source_context.get('event_id','').startswith('center-incident:'):
            from cortex.extensions import ExtensionError
            from cortex_slack.incident_hooks import callback
            bind_center = callback(cfg, 'bind_verified')
            if not bind_center:
                raise ExtensionError('slack.incidents: explicit extension required for incident input')
            with closing(connect(session.config['legacy_source'])) as db:
                task=db.execute('SELECT * FROM tasks WHERE event_id=?',(item.source_context['event_id'],)).fetchone()
                if task is None:raise ValueError('Center input source is missing')
                bound=bind_center(dict(task),cfg)
            result.append(ContextSection('request',
                'Verified deployment infrastructure task; not a new owner message.\n'+bound['_incident_current_context'],
                'Center journal and current owner authorization'))
        if item.kind in ('user','automatic') and item.source_context.get('event_id','').startswith('range:'):
            from cortex_slack.automation.range_context import bind_task,prompt
            from .state import SourceLedger
            ledger=SourceLedger.__new__(SourceLedger);ledger.db=connect(session.config['legacy_source'])
            try:
                task=dict(ledger.db.execute('SELECT * FROM tasks WHERE event_id=?',(item.source_context['event_id'],)).fetchone())
                task=bind_task(task,cfg,ledger)
                result.append(ContextSection('request',prompt(task,json.dumps(admitted)),'verified owner nomination'))
            finally:ledger.db.close()
        prepared=await history(session,item,cfg)
        if prepared:result.append(ContextSection('history',prepared,'Slack source messages and confirmed Outbox anchors'))
    return result
