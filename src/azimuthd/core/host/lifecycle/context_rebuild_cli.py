"""Preview/rebuild a logical session and inspect cache-continuation records."""
from azimuthd.tools.process.environment import env_value
import argparse
import asyncio
from contextlib import closing
import json
import os
from pathlib import Path
import sqlite3
import urllib.error
import urllib.request
import urllib.parse
import uuid

from azimuthd.core.cognition.projection.context_rebuild import projection, policy, request_rebuild
from azimuthd.core.cognition.projection.context_rebuild.report import rows, with_usage
from azimuthd.core.authority.identity.task_identity import resolve_task_token, CORE_DB_DEFAULT
from azimuthd.core.runtime.sessions.store import decode_session


def main(argv=None):
    parser=argparse.ArgumentParser(
        description=__doc__,
        epilog=('Read without changing the session: azimuthctl context status [--session SID]. '
                'After task delivery: azimuthctl context reset --mode task_close --completed TEXT '
                'or azimuthctl context reset --mode phase_cut --deliverables PATH --next-step TEXT '
                'to start a clean phase and keep armed watches (takes effect on the next turn).'))
    parser.add_argument('operation',choices=('status','reset','preview','rebuild','history','recover-incident'))
    parser.add_argument('--session',default=env_value('AZIMUTH_SESSION_ID'))
    parser.add_argument('--db',type=Path,default=CORE_DB_DEFAULT)
    parser.add_argument('--api-url',default=os.environ.get('AZIMUTH_TASK_API_URL') or 'http://127.0.0.1:18184')
    parser.add_argument('--token',default=os.environ.get('AZIMUTH_TASK_TOKEN', ''))
    parser.add_argument('--request-key')
    parser.add_argument('--mode', choices=('task_close','epoch','phase_cut'))
    parser.add_argument('--goal')
    parser.add_argument('--deliverables', action='append')
    parser.add_argument('--constraints', action='append')
    parser.add_argument('--next-step')
    parser.add_argument('--reason')
    parser.add_argument('--completed', action='append')
    parser.add_argument('--active', action='append')
    parser.add_argument('--keep-recent-turns', type=int)
    parser.add_argument('--since',help='ISO time, for history')
    parser.add_argument('--usage',action='store_true',help='join original native usage, without persisting a second copy')
    parser.add_argument('--all-sessions',action='store_true',help='history of every recorded session')
    parser.add_argument('--force',action='store_true',help='force an explicit context reset')
    parser.add_argument('--json',action='store_true')
    parser.add_argument('--assume-native-unavailable', action='store_true',
                        help='preview retained IO as if the native cache were unavailable; read-only')
    parser.add_argument('--summary-only', action='store_true', help='preview metadata without emitting IO text')
    args=parser.parse_args(argv)
    if (args.assume_native_unavailable or args.summary_only) and args.operation != 'preview':
        parser.error('--assume-native-unavailable and --summary-only are preview options')
    if not args.session and args.operation not in ('status','reset','rebuild') and not (args.operation=='history' and args.all_sessions):
        parser.error('--session or AZIMUTH_SESSION_ID required')
    if args.operation in ('status','reset','rebuild'):
        token=resolve_task_token(args.token,db=args.db)
        if not token:parser.error('active task token required (--token or current session lease)')
        endpoint=args.api_url.rstrip('/')+'/v1/context/'
        target={'session_id':args.session} if args.session else {}
        headers={'X-Azimuth-Task':token}
        if args.operation=='status':
            query='?'+urllib.parse.urlencode(target) if target else ''
            req=urllib.request.Request(endpoint+'status'+query,headers=headers)
        else:
            payload={**target,'request_key':args.request_key or 'context-'+uuid.uuid4().hex}
            for key in ('mode','reason','completed','active','keep_recent_turns','goal','deliverables','constraints','next_step'):
                value=getattr(args,key)
                if value is not None:payload[key]=value
            if args.operation=='reset' or args.force or args.reason is not None:
                payload.setdefault('mode','task_close')
            if args.force:payload['force']=True
            req=urllib.request.Request(endpoint+'rebuild', data=json.dumps(payload).encode(),
                headers={**headers,'Content-Type':'application/json'},method='POST')
        opener=urllib.request.build_opener(urllib.request.ProxyHandler({}))
        if env_value('AZIMUTH_TASK_HTTP_PROXY')=='managed':
            parsed=urllib.parse.urlsplit(os.environ.get('http_proxy') or os.environ.get('HTTP_PROXY') or '')
            if not parsed.netloc:parser.error('managed sandbox proxy unavailable')
            req.set_proxy(parsed.netloc,parsed.scheme)
        try:
            with opener.open(req, timeout=15) as response:result=json.load(response)
        except urllib.error.HTTPError as exc:
            with exc:
                print(exc.read().decode(errors='replace'))
            raise SystemExit(2) from None
    elif args.operation=='history':
        from datetime import datetime
        since=datetime.fromisoformat(args.since.replace('Z','+00:00')).timestamp() if args.since else None
        result=rows(args.db,None if args.all_sessions else args.session,since)
        if args.usage:result=with_usage(result,args.db)
    else:
        with closing(sqlite3.connect(args.db.resolve().as_uri()+'?mode=ro',uri=True)) as con:
            con.execute('BEGIN')
            row=con.execute('SELECT data FROM sessions WHERE session_id=?',(args.session,)).fetchone()
            if not row:parser.error('unknown session')
            session=decode_session(con,row[0])
            incident=con.execute(
                "SELECT first_seen,last_seen FROM incidents WHERE incident_key=? "
                "AND code='context_projection_failed' AND resolved IS NULL",
                ('context-rebuild:'+args.session,),
            ).fetchone() if args.operation=='recover-incident' else None
        family,threshold,enabled=policy(session)
        if args.operation=='recover-incident' and not incident:
            parser.error('no open context projection incident for this session')
        if args.assume_native_unavailable:
            text,sizes=asyncio.run(projection(session,args.db,native_unavailable=True))
        else:
            text,sizes=asyncio.run(projection(session,args.db))
        if args.operation=='recover-incident':
            from azimuthd.core.host.composition.ledger import Store
            key='context-rebuild:'+args.session
            if sizes.get('cold_read_failures') or sizes.get('history_read_errors') or not sizes.get('turn_count'):
                parser.error('projection is partial; leaving the incident open')
            db=Store(args.db)
            try:
                with db.tx():
                    active=db.db.execute(
                        'SELECT first_seen,last_seen FROM incidents WHERE incident_key=? AND resolved IS NULL',(key,),
                    ).fetchone()
                    if not active or tuple(active)!=incident or db.session(args.session)!=session:
                        parser.error('session or incident changed during the preview; retry with the new state')
                    pending=session.config.get('context_rebuild_request') or {}
                    request_key=pending.get('request_key') or f'projection-recovery:{incident[0]}'
                    result=request_rebuild(db,args.session,request_key)
                    db.resolved(key,{'functional_check':'context_projection','result':'passed',
                                     'request_key':request_key,'request_state':result['state'], **sizes})
            finally:
                db.close()
            print(json.dumps({'incident':key, **result, **sizes},ensure_ascii=False,indent=2))
            return
        result={'session_id':session.session_id,'family':family,'threshold_seconds':threshold,
                'automatic_enabled':enabled,**sizes,'context':text}
        if args.summary_only:
            result.pop('context')
        elif not args.json:
            print(json.dumps({k:v for k,v in result.items() if k!='context'},ensure_ascii=False))
            print(text);return
    print(json.dumps(result,ensure_ascii=False,indent=2))


if __name__=='__main__':main()
