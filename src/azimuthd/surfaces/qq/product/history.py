"""Original QQ records stay in their source; no AuditStore initialization/writes."""
from contextlib import closing
import json
from pathlib import Path
import sqlite3


def original_tasks(paths,group_id,*,limit=500,section_id=None,since=None,until=None):
    rows=[]
    for raw in dict.fromkeys(paths):
        path=Path(raw)
        if not path.is_file():continue
        with closing(sqlite3.connect(path.resolve().as_uri()+'?mode=ro',uri=True)) as db:
            db.row_factory=sqlite3.Row
            if not db.execute("SELECT 1 FROM sqlite_master WHERE name='tasks'").fetchone():continue
            columns={r[1] for r in db.execute('PRAGMA table_info(tasks)')}
            fields=['task_id','source_message_id','group_id','sender_id','agent','state','text','inbound_json','image_paths_json','physical_id','final_text','final_message_id','received_at','started_at','completed_at','section_id','assignment_id']
            query='SELECT '+','.join(field if field in columns else 'NULL AS '+field for field in fields)+' FROM tasks WHERE group_id=?'
            args=[str(group_id)]
            if 'origin' in columns:query+=" AND origin='qq'"
            if section_id is not None:query+=' AND section_id=?';args.append(section_id)
            if since is not None:query+=' AND COALESCE(completed_at,received_at)>=?';args.append(since)
            if until is not None:query+=' AND received_at<?';args.append(until)
            query+=' ORDER BY received_at DESC,task_id DESC'
            if limit is not None:query+=' LIMIT ?';args.append(limit)
            for row in db.execute(query,args):
                value=dict(row);value['image_paths']=json.loads(value.pop('image_paths_json') or '[]');rows.append(value)
    return rows


async def read(qq,paths,group_id,*,bot_qq_id='',limit=500,section_id=None,query='',since=None,until=None):
    from azimuthd.surfaces.qq.gateway.protocol.history import merge_history
    real=[];cursor=None
    if not section_id:
        while limit is None or len(real)<limit:
            page=await qq.history_page(str(group_id),cursor=cursor,limit=min(500,limit-len(real)) if limit else 500)
            real.extend(page['messages']);cursor=page.get('next_cursor')
            if not cursor:break
    tasks=original_tasks(paths,group_id,limit=limit,section_id=section_id,since=since,until=until)
    return merge_history(real,tasks,bot_qq_id=bot_qq_id,query=query,limit=limit,since=since,until=until)


def archive_paths(cfg):
    return list(dict.fromkeys([*(cfg.get('legacy_db_paths') or []),*([cfg['legacy_source']] if cfg.get('legacy_source') else []),*([cfg['archive_source']] if cfg.get('archive_source') else [])]))
