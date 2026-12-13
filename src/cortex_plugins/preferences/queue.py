"""Shared durable extraction/review queue; consumers choose body storage/retention."""
import json,os,sqlite3,time
from pathlib import Path

class ReviewQueue:
    def __init__(self,root,*,connect=None,install=None):
        self.root=Path(root);self.root.mkdir(parents=True,exist_ok=True,mode=0o700)
        path=self.root/'state.sqlite3'
        if not path.exists():
            fd=os.open(path,os.O_CREAT|os.O_EXCL|os.O_WRONLY,0o600);os.close(fd)
        self.db=connect(path) if connect else sqlite3.connect(path,timeout=20)
        if connect is None:self.db.row_factory=sqlite3.Row
        self.db.executescript("""
        create table if not exists jobs(id text primary key,payload text not null,
          status text not null,attempts integer not null default 0,due real not null,
          result text,revision integer,error text,updated real not null);
        create table if not exists receipts(id integer primary key,at real,job text,state text,payload text);
        """)
        if install:install(self.db,{'jobs':('payload',),'receipts':('payload',)})
        self.db.commit()
    def receipt(self,job,state,payload):
        # Retries replace diagnostic stage metadata; committed revisions keep full decision lineage.
        if state!='committed':
            prior=self.db.execute(
                'select id,at,payload from receipts where job=? and state=? order by id',
                (job,state),
            ).fetchall()
            if prior:
                try:
                    raw=prior[0][2]
                    parsed=json.loads(raw) if isinstance(raw,(str,bytes)) else raw
                    first_at=parsed.get('first_at',prior[0][1]) if isinstance(parsed,dict) else prior[0][1]
                except (ValueError,TypeError):
                    first_at=prior[0][1]
                payload={**payload,'first_at':payload.get('first_at',first_at)}
                self.db.execute('delete from receipts where job=? and state=?',(job,state))
        self.db.execute('insert into receipts(at,job,state,payload) values(?,?,?,?)',
            (time.time(),job,state,json.dumps(payload,ensure_ascii=False)));self.db.commit()
    def enqueue(self,key,payload):
        cur=self.db.execute('insert or ignore into jobs(id,payload,status,due,updated) values(?,?,?,?,?)',
            (key,json.dumps(payload,ensure_ascii=False),'queued',time.time(),time.time()))
        self.db.commit();return bool(cur.rowcount)
    def close(self):self.db.close()
