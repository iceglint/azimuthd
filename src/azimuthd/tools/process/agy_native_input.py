"""Recover AGY USER_INPUT from its existing authoritative SQLite step.

The CLI's transcript_full export can truncate text. Read only step_type=14,
Step.user_input (19), UserInput.user_response (2), verified on AGY 1.5.x.
No transcript copy, mutation, model call or arbitrary text cap.
"""
from contextlib import closing
from pathlib import Path
import sqlite3


def fields(data):
    data=bytes(data);pos=0
    def varint():
        nonlocal pos
        value=0
        for shift in range(0,70,7):
            if pos>=len(data):raise ValueError('truncated native field')
            b=data[pos];pos+=1;value|=(b&127)<<shift
            if b<128:return value
        raise ValueError('invalid native varint')
    while pos<len(data):
        key=varint();number,wire=key>>3,key&7
        if not number:raise ValueError('invalid native field number')
        if wire==0:value=varint()
        elif wire in (1,2,5):
            size=varint() if wire==2 else (8 if wire==1 else 4)
            if pos+size>len(data):raise ValueError('truncated native field')
            value=data[pos:pos+size];pos+=size
        else:raise ValueError('unsupported native wire type')
        yield number,wire,value


def blob(data,number):
    return next((v for n,w,v in fields(data) if n==number and w==2),None)


def database_for(path):
    path=Path(path)
    # Preserve the actual HOME; do not guess a global database for another user.
    if len(path.parents)<5 or path.parent.name!='logs' or path.parents[1].name!='.system_generated' or path.parents[3].name!='brain':
        return None
    return path.parents[4]/'conversations'/(path.parents[2].name+'.db')


def restore(events,path,connection=None):
    if not any(e.get('kind')=='user' for e in events):return events
    database=database_for(path)
    if database is None or not database.is_file():return events
    if connection is None:
        with closing(sqlite3.connect(database.resolve().as_uri()+'?mode=ro',uri=True)) as db:
            return restore(events,path,db)
    # Import here to keep this module independent of projection policy.
    from azimuthd.tools.inspection.cli_projector import parse_input_envelope
    for e in events:
        if e.get('kind')!='user' or not str(e.get('step_index','')).isdigit():continue
        row=connection.execute('SELECT step_payload FROM steps WHERE idx=? AND step_type=14',
                               (int(e['step_index']),)).fetchone()
        if row is None:continue
        payload=blob(row[0],19)
        value=blob(payload,2) if payload is not None else None
        if value is None or not value and e.get('raw_text'):continue
        text=value.decode('utf-8')
        clean,meta=parse_input_envelope(text)
        e.update(raw_text=text,clean_text=clean,**meta,
                 native_input_source=f'{database}#steps/{e["step_index"]}/user_response')
    return events


def user_payload(payload):
    inner = blob(payload, 19)
    return (blob(inner, 2) or b'').decode('utf-8') if inner is not None else ''


def planner_payload(payload):
    """Return the raw planner text and whether this step invokes a tool."""
    inner = blob(payload, 20)
    if inner is None:
        return '', False
    return (blob(inner, 1) or b'').decode('utf-8'), any(n == 7 for n, _, _ in fields(inner))
