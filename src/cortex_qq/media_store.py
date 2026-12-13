"""Cache metadata facade: Core imports pointers, original cache tables read-only.

The referenced existing files remain authoritative. No attachment bytes, message
bodies, old task tables, or second delivery ledger are copied.
"""
from contextlib import closing, nullcontext
import json
from pathlib import Path


class MediaStore:
    def __init__(self,business):
        self.business=business;self.source='cortex_qq.media:'+business.origin
    def get_task(self,task):return self.business.get_task(task)
    def event(self,*args,**kwargs):return self.business.event(*args,**kwargs)
    def query_history(self,group_id,*,section_id=None,limit=None,since=None,until=None):
        where="group_id=? AND origin='qq'";args=[str(group_id)]
        if section_id is not None:where+=' AND section_id=?';args.append(section_id)
        if since is not None:where+=' AND coalesce(completed_at,received_at)>=?';args.append(since)
        if until is not None:where+=' AND received_at<?';args.append(until)
        query='SELECT * FROM tasks WHERE '+where+' ORDER BY received_at DESC,task_id DESC'
        if limit is not None:query+=' LIMIT ?';args.append(limit)
        with closing(self.business.connect()) as db:
            return [{**dict(row),'image_paths':json.loads(row['image_paths_json'] or '[]')} for row in db.execute(query,args)]

    def rows(self,kind,task=None,*,db=None):
        with (closing(self.business.connect()) if db is None else nullcontext(db)) as db:
            query='SELECT dest_id FROM imports WHERE source=? AND kind=?';args=[self.source,kind]
            if task is not None:
                prefix=json.dumps([task],ensure_ascii=False,separators=(',',':'))[:-1]+','
                query+=' AND source_id>=? AND source_id<?';args.extend([prefix,prefix+'\uffff'])
            current=[json.loads(row[0]) for row in db.execute(query,args)]
            old=[]
            exists=db.execute("SELECT 1 FROM original.sqlite_master WHERE name=?",(kind,)).fetchone() if db.execute("SELECT 1 FROM pragma_database_list WHERE name='original'").fetchone() else None
            if exists:
                old=[dict(row) for row in db.execute('SELECT * FROM original.'+kind+(' WHERE task_id=?' if task is not None else ''),(task,) if task is not None else ())]
            keys=('task_id','part_index') if kind=='downloaded_attachments' else ('task_id','source_group_id','source_message_id','media_index')
            merged={tuple(row[k] for k in keys):row for row in old}
            for row in current:
                key=tuple(row[k] for k in keys);merged[key]={**merged.get(key,{}),**row}
            return list(merged.values())

    def get_downloaded_attachment(self,task_id,part_index):
        return next((r for r in self.rows('downloaded_attachments',task_id) if r['part_index']==part_index),None)
    def get_downloaded_history_media(self,task_id,source_group_id,source_message_id,media_index):
        return next((r for r in self.rows('downloaded_history_media',task_id)
            if (r['source_group_id'],r['source_message_id'],r['media_index'])==(source_group_id,source_message_id,media_index)),None)
    def find_downloaded_input(self,task_id,*,kind,original_name):
        return next((r for r in sorted(self.rows('downloaded_attachments',task_id),key=lambda r:r['part_index']) if r['kind']==kind and r['original_name']==original_name),None)
    def next_public_input_index(self,task_id):
        return min([0,*[r['part_index'] for r in self.rows('downloaded_attachments',task_id)]])-1

    def record(self,kind,row):
        keys=('task_id','part_index') if kind=='downloaded_attachments' else ('task_id','source_group_id','source_message_id','media_index')
        identity=json.dumps([row[k] for k in keys],ensure_ascii=False,separators=(',',':'))
        with closing(self.business.connect()) as db:
            db.execute('INSERT INTO imports VALUES(?,?,?,?) ON CONFLICT(source,kind,source_id) DO UPDATE SET dest_id=excluded.dest_id',
                (self.source,kind,identity,json.dumps(row,ensure_ascii=False)))
    def _record(self,kind,values):
        values['bytes']=values.pop('bytes_written');values['cleaned_at']=None;self.record(kind,values)
    def record_downloaded_attachment(self,**values):self._record('downloaded_attachments',values)
    def record_downloaded_history_media(self,**values):self._record('downloaded_history_media',values)
    def _expiry_batch(self,kinds,now):
        # One read-through task projection and one live-reference scan per
        # sweep, not two complete business connections/joins per cached file.
        # The result is local to this sweep; no task/body cache is persisted.
        with closing(self.business.connect()) as db:
            candidates=[(kind,row) for kind in kinds for row in self.rows(kind,db=db)
                if row.get('cleaned_at') is None and row['expires_at']<=now
                and row['kind'] not in {'audio','voice','record'}]
            if not candidates:return []
            tasks={};active=set()
            for row in db.execute(
                'SELECT task_id,group_id,agent,state FROM tasks WHERE task_id IN (SELECT value FROM json_each(?))',
                (json.dumps(list({r['task_id'] for _,r in candidates})),)):
                tasks.setdefault(row['task_id'],dict(row))
                if row['state'] in {'queued','running','unknown'}:active.add(row['task_id'])
            paths={r[0] for r in db.execute("""SELECT json_extract(p.value,'$.path') FROM deliveries d,json_each(d.parts) p
                WHERE d.state!='delivered' AND json_extract(p.value,'$.path') IS NOT NULL
                UNION SELECT json_extract(p.value,'$.path') FROM inbox i,json_each(i.parts) p
                WHERE i.state IN ('preparing','queued','staged','processing','unknown')
                AND json_extract(p.value,'$.path') IS NOT NULL""")}
            return [(kind,row,tasks.get(row['task_id'])) for kind,row in candidates
                if row['task_id'] not in active
                and row['path'] not in paths]

    def expired_downloads(self,*,now):
        return self._expiry_batch(('downloaded_attachments','downloaded_history_media'),now)

    def _expired(self,kind,now):
        return [row for _,row,_ in self._expiry_batch((kind,),now)]
    def expired_downloaded_attachments(self,*,now):return self._expired('downloaded_attachments',now)
    def expired_downloaded_history_media(self,*,now):return self._expired('downloaded_history_media',now)
    def mark_downloaded_attachment_cleaned(self,task_id,part_index,*,now):
        row=self.get_downloaded_attachment(task_id,part_index)
        if row:self.cleaned('downloaded_attachments',row,now)
    def mark_downloaded_history_media_cleaned(self,task_id,source_group_id,source_message_id,media_index,*,now):
        row=self.get_downloaded_history_media(task_id,source_group_id,source_message_id,media_index)
        if row:self.cleaned('downloaded_history_media',row,now)

    def cache_reusable(self,row,now):
        return row and row.get('cleaned_at') is None and (row['kind'] in {'audio','voice','record'} or float(row['expires_at'])>now)

    def in_use(self,row):
        task=self.get_task(row['task_id'])
        if task and task['state'] in {'queued','running','unknown'}:return True
        with closing(self.business.connect()) as db:
            return bool(db.execute("""SELECT 1 FROM deliveries d,json_each(d.parts) p
                WHERE d.state!='delivered' AND json_extract(p.value,'$.path')=?
                UNION ALL SELECT 1 FROM inbox i,json_each(i.parts) p
                WHERE i.state IN ('preparing','queued','staged','processing','unknown') AND json_extract(p.value,'$.path')=? LIMIT 1""",
                (row['path'],row['path'])).fetchone())

    def cleaned(self,kind,row,now,*,db=None):
        keys=('task_id','part_index') if kind=='downloaded_attachments' else ('task_id','source_group_id','source_message_id','media_index')
        identity=json.dumps([row[k] for k in keys],ensure_ascii=False,separators=(',',':'))
        with (closing(self.business.connect()) if db is None else nullcontext(db)) as db:
            old=False
            if db.execute("SELECT 1 FROM pragma_database_list WHERE name='original'").fetchone() and db.execute("SELECT 1 FROM original.sqlite_master WHERE name=?",(kind,)).fetchone():
                old=bool(db.execute('SELECT 1 FROM original.'+kind+' WHERE '+' AND '.join(k+'=?' for k in keys),[row[k] for k in keys]).fetchone())
            if not old:
                db.execute('DELETE FROM imports WHERE source=? AND kind=? AND source_id=?',(self.source,kind,identity))
                return
            # Original readonly rows need a minimal cleanup override so old rows
            # cannot revive after a Core metadata record is retired.
            db.execute('INSERT INTO imports VALUES(?,?,?,?) ON CONFLICT(source,kind,source_id) DO UPDATE SET dest_id=excluded.dest_id',
                (self.source,kind,identity,json.dumps({**{k:row[k] for k in keys},'cleaned_at':now,'bytes':row['bytes']})))

    def mark_downloads_cleaned(self,rows,*,now):
        if not rows:return
        with self.business.transaction() as db:
            for kind,row in rows:self.cleaned(kind,row,now,db=db)

    def task_transfer_usage(self,task_id):
        files={r['path']:int(r['bytes']) for kind in ('downloaded_attachments','downloaded_history_media') for r in self.rows(kind,task_id)}
        outputs={}
        with closing(self.business.connect()) as db:
            # Imported old IDs and new Inbox IDs point at the same accepted turn.
            item=db.execute("SELECT i.* FROM inbox i LEFT JOIN imports m ON m.dest_id=i.item_id AND m.source=? AND m.kind IN ('input','live-input') WHERE i.item_id=? OR m.source_id=? LIMIT 1",(self.business.origin,task_id,task_id)).fetchone()
            if item:
                for part in json.loads(item['parts']):
                    path=part.get('path')
                    if path and Path(path).is_file():files.setdefault(path,Path(path).stat().st_size)
                for row in db.execute("SELECT parts FROM deliveries WHERE source_session=? AND (json_extract(request,'$.source_turn_id')=? OR request_key=?)",(item['session_id'],item['turn_id'],'turn:'+str(item['turn_id']))):
                    for part in json.loads(row[0]):
                        path=part.get('path')
                        if path and Path(path).is_file():outputs[path]=Path(path).stat().st_size
            elif db.execute("SELECT 1 FROM pragma_database_list WHERE name='original'").fetchone():
                for row in db.execute("SELECT request_json FROM original.deliveries WHERE task_id=? AND kind='artifact' AND status='delivered'",(task_id,)):
                    request=json.loads(row[0]);outputs[str(request.get('path') or len(outputs))]=int(request.get('bytes') or 0)
        downloaded=sum(files.values());uploaded=sum(outputs.values())
        return {'downloaded_bytes':downloaded,'artifact_bytes':uploaded,'total_bytes':downloaded+uploaded}
