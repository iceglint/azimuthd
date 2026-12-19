#!/usr/bin/python3
"""Replay native traces with a read-time, serializable projection policy."""
from azimuthd.tools.process.environment import env_value
import argparse
from contextlib import ExitStack
from datetime import datetime, timezone
import glob
import heapq
import json
import os
import re
from pathlib import Path
import shlex
import sys
import sqlite3
import time

from azimuthd.tools.inspection import cli_projector as projector
from azimuthd.tools.history import trace_search as store
from azimuthd.tools.history import trace_sources as sources
from azimuthd.tools.history import opencode_source


def native_ids(core,sid):
    with store.ro(core) as c:
        r=c.execute("SELECT json_extract(data,'$.native_session_id'),json_extract(data,'$.config.native_sessions') FROM sessions WHERE session_id=?",(sid,)).fetchone()
        if not r:
            legacy_ids={nid for nid,meta in store.origin_maps(core).items() if meta.get('session_id')==sid}
            if legacy_ids:return legacy_ids
            raise ValueError('unknown Cortex/legacy session: '+sid)
        ids={r[0]} if r[0] else set()
        ids.update(v for v in json.loads(r[1] or '{}').values() if isinstance(v,str))
        ids.update(r[0] for r in c.execute('SELECT DISTINCT native_session_id FROM turns WHERE session_id=? AND native_session_id IS NOT NULL',(sid,)))
    return ids


def infer_channel(core,env_sid=None,cwd=None):
    sid=(env_sid if env_sid is not None else env_value('AZIMUTH_SESSION_ID','')).strip()
    with store.ro(core) as c:
        if sid:
            r=c.execute("SELECT json_extract(data,'$.target.channel') FROM sessions WHERE session_id=?",(sid,)).fetchone()
            if r and r[0]:return str(r[0])
        ws=str((Path(cwd) if cwd else Path.cwd()).resolve())
        rows=c.execute("SELECT DISTINCT json_extract(data,'$.target.channel') ch FROM sessions WHERE json_extract(data,'$.workspace')=? AND ch IS NOT NULL ORDER BY ch",(ws,)).fetchall()
    chs=[str(r['ch']) for r in rows if r['ch']]
    if len(chs)==1:return chs[0]
    if chs:raise ValueError(f"multiple channels share workspace {ws}; pass --channel ({', '.join(chs)})")
    raise ValueError('cannot infer channel; pass --channel CHANNEL_ID')


def _live_paths_for_ids(a,ids,maps,indexed_by_cid):
    paths={}
    for cid in sorted(ids):
        brains,homes,dshs=_native_roots(a,cid,maps)
        found={}
        for brain in brains:
            agy=brain/cid/sources.AGY_TRACE
            if agy.is_file():
                found['agy']=store.identify(agy,'agy',maps)
                break
        for home in homes:
            for p in glob.iglob(str(home/f'sessions/**/*{glob.escape(cid)}*.jsonl'),recursive=True):
                paths[str(Path(p).resolve())]=store.identify(p,'codex',maps)
        identities = [maps[cid]] if cid in maps else ()
        for path in sources.claude_paths(sources.claude_roots(a.claude_root, identities), cid):
            paths[str(path.resolve())] = store.identify(path, 'claude', maps)
        for path in sources.dsh_paths(dshs,cid):
            found['dsh']=store.identify(path,'dsh',maps)
        for r in indexed_by_cid.get(cid,()):
            if r['engine'] not in found and store.source_exists(dict(r)):
                meta={k:r[k] for k in ('path','engine','profile','workspace','channel_id','platform','conversation_id','session_id','thread_ts','source_locator','origin','trust_scope') if k in r.keys()}
                if 'origin' not in meta:
                    meta.update(store.trace_schema.classify(meta))
                paths[r['path']]=meta
        if cid.startswith('ses_'):
            for database in sources.opencode_databases(getattr(a,'opencode_db',None) or (),identities,a.core):
                for session in opencode_source.sessions(database,cid):
                    meta=store.opencode_meta(database,session,maps)
                    paths[meta['path']]=meta
        paths.update((m['path'],m) for m in found.values())
    return paths


def _native_roots(a,cid,maps):
    """Replay may also use a session's configured home outside the index scope."""
    identities=[maps[cid]] if cid in maps else ()
    homes = sources.codex_roots(a.source_root or (), identities)
    return sources.agy_roots(a.agy_root,identities),homes,sources.dsh_roots(a.dsh_root,identities)


def _missing_sources(a,ids,maps):
    roots=set()
    for cid in ids:
        brains,homes,dshs=_native_roots(a,cid,maps)
        roots.update(str(brain/cid/'.system_generated/logs/transcript.jsonl') for brain in brains)
        roots.update(str(home/'sessions') for home in homes)
        roots.update(str(root) for root in dshs)
    target=a.session or a.conversation or a.native or a.channel or '(inferred channel)'
    locations='; '.join(sorted(roots)) or 'no native session IDs recorded'
    return ValueError(f'no live source files for {target}; checked: {locations}. '
                      'Use --path FILE for an existing trace, --agy-root BRAIN for AGY, '
                      'or --dsh-root SESSIONS for DSH.')


def _indexed_map(db):
    by_cid={}
    if db and Path(db).exists():
        with store.ro(db) as c:
            for r in c.execute('SELECT * FROM indexed_files'):
                by_cid.setdefault(r['conversation_id'],[]).append(r)
    return by_cid


def _channel_rows(core,channel,conn=None,*,activity=False):
    if conn is None:
        with store.ro(core) as c:
            return _channel_rows(core,channel,c,activity=activity)
    recent="max(coalesce(t.finished,t.started))" if activity else "max(t.started)"
    return conn.execute(
            f"SELECT s.session_id,{recent} recent,count(t.started) turn_count,"
            "json_extract(s.data,'$.target.thread') thread,"
            "json_extract(s.data,'$.target.platform') platform,"
            "json_extract(s.data,'$.config.ephemeral') ephemeral,"
            "json_extract(s.data,'$.config.observation') observation,"
            "json_extract(s.data,'$.harness') harness,"
            "json_extract(s.data,'$.native_session_id') native_id "
            "FROM sessions s LEFT JOIN turns t USING(session_id) "
            "WHERE json_extract(s.data,'$.target.channel')=? "
            "GROUP BY s.session_id "
            "ORDER BY (recent IS NULL) ASC, recent DESC, s.rowid DESC",(channel,)
        ).fetchall()


def _session_type(row):
    if row['observation']:return 'observation'
    if row['platform']=='qq':return 'request' if row['ephemeral'] else 'persistent'
    return 'thread' if row['thread'] else 'main'


def _first_prompt_snippet(core,sid,live=(),max_chars=96,conn=None):
    """Read through retained source when QQ intentionally stores parts=[] in Core."""
    if conn is None:
        with store.ro(core) as c:
            return _first_prompt_snippet(core,sid,live,max_chars,c)
    row=None
    try:
        row=conn.execute("SELECT item_id, parts, kind, source_key FROM inbox WHERE session_id=? AND control IS NULL AND kind IN ('user','c2c','provider') "
            "ORDER BY created,rowid LIMIT 1",(sid,)).fetchone()
    except sqlite3.Error:
        try:
            row=conn.execute("SELECT item_id,parts,kind,NULL source_key FROM inbox "
                "WHERE session_id=? ORDER BY created,rowid LIMIT 1",(sid,)).fetchone()
        except sqlite3.Error:
            pass
    txt=''
    if row:
        if row['kind']=='c2c' and str(row['source_key'] or '').startswith('delivery:'):
            try:
                title=conn.execute("SELECT json_extract(request,'$.title') FROM deliveries "
                    "WHERE delivery_id=? AND target_item=?",(row['source_key'][9:],row['item_id'])).fetchone()
                if title and title[0]:
                    txt=str(title[0]).strip()
            except sqlite3.Error:
                pass
        if not txt:
            try:parts=json.loads(row['parts'] or '[]')
            except (TypeError,ValueError):parts=[]
            if isinstance(parts,list):
                txt='\n'.join(str(p.get('text') or ('['+p['kind']+']' if p.get('kind') else ''))
                             for p in parts if isinstance(p,dict))
                txt=projector.parse_input_envelope(txt)[0]
                if row['kind']=='c2c':
                    txt=next((line.strip().lstrip('#').strip() for line in txt.splitlines()
                              if line.strip().lstrip('#').strip()),'')
    if not txt:
        policy=projector.ProjectionPolicy.build('io')
        candidates=[]
        for meta in live:
            for event in projector.scan_events(meta['path'],meta['engine'],policy):
                if event.get('kind')=='user' and event.get('clean_text'):
                    candidates.append((event.get('ts',''),event['clean_text']))
                    break
        if candidates:txt=min(candidates)[1]
    txt=' '.join(txt.split())
    return (txt[:max_chars-1]+'…') if len(txt)>max_chars else txt


def list_channel_sessions(a):
    channel=a.channel or infer_channel(a.core,a.exclude_session)
    self_sid=(a.exclude_session or env_value('AZIMUTH_SESSION_ID','')).strip()
    rows=_channel_rows(a.core,channel)
    if not rows:raise ValueError('no sessions found for channel: '+channel)
    maps=store.origin_maps(a.core);idx=_indexed_map(a.db)
    limit=a.list_limit if a.list_limit>0 else len(rows)
    items=[]
    for r in rows[:limit]:
        sid=r['session_id'];nids=native_ids(a.core,sid)
        live=_live_paths_for_ids(a,nids,maps,idx)
        recent_ts=datetime.fromtimestamp(float(r['recent']),timezone.utc).strftime('%Y-%m-%dT%H:%M:%SZ') if isinstance(r['recent'],(int,float)) else None
        items.append(dict(
            session_id=sid,channel=channel,thread=r['thread'],harness=r['harness'],
            native_session_id=r['native_id'] or (sorted(nids)[0] if len(nids)==1 else None),
            turn_count=int(r['turn_count'] or 0),recent_ts=recent_ts,
            has_trace=bool(live),is_self=(sid==self_sid),
            session_type=_session_type(r),
            prompt=_first_prompt_snippet(a.core,sid,live.values()),
            view_command=shlex.join(['trace-view','--session',sid,'--preset','io','--tail','20']),
        ))
    if a.json:
        for item in items:print(json.dumps(item,ensure_ascii=False))
    else:
        print(f"channel={channel} | showing {len(items)}/{len(rows)} sessions (newest turn first)")
        for i,it in enumerate(items):
            ts=it['recent_ts'] or 'no-turns            '
            tag=' [self]' if it['is_self'] else ('' if it['has_trace'] else ' [no-trace]')
            nid=it['native_session_id'] or '-'
            snippet=f" | {it['prompt']}" if it['prompt'] else ''
            print(f"[{i}] {ts} | type={it['session_type']} | turns={it['turn_count']:<3d} | {it['harness'] or '-':<5s} {nid} | {it['session_id']}{tag}{snippet}")
            print('  '+it['view_command'])
    return 0


def slack_thread_session(core,ts):
    with store.ro(core) as c:
        matches=[r[0] for r in c.execute(
            "SELECT session_id FROM sessions WHERE session_id LIKE 'slack:%' "
            "AND (substr(session_id, -?)=? OR json_extract(data,'$.target.thread')=?) ORDER BY session_id",
            (len(ts)+1, ':'+ts, ts),
        )]
    if len(matches)!=1:
        raise ValueError(f'no Cortex session for Slack thread {ts}' if not matches else
                         f'ambiguous Slack thread {ts}; use --session: '+', '.join(matches))
    return matches[0]


def resolve(a, cleanup=None, *, catalog=None):
    maps,idx=catalog if catalog is not None else (store.origin_maps(a.core),_indexed_map(a.db))
    paths={};ids=set()
    if a.path:
        p=Path(a.path).expanduser().resolve()
        engine=a.engine or sources.infer_engine(p)
        meta=store.identify(p,engine,maps)
        if meta.get('origin')=='local_external' and not store.external_visible(a):
            raise ValueError('source not found')
        return [meta]
    if a.native and any(meta.get('session_id')==a.native for meta in maps.values()):
        ids.update(native_ids(a.core,a.native))
    elif a.conversation or a.native:ids.add(a.conversation or a.native)
    if a.session:ids.update(native_ids(a.core,a.session))
    channel=a.channel
    if not channel and (a.prev or a.latest or a.main):
        channel=infer_channel(a.core,a.exclude_session)
    if channel:
        rows=_channel_rows(a.core,channel)
        if not rows:raise ValueError('no sessions found for channel: '+channel)
        self_sid=(a.exclude_session or env_value('AZIMUTH_SESSION_ID','')).strip()
        if a.prev or a.latest or a.offset>0:
            in_channel=bool(self_sid and any(r['session_id']==self_sid for r in rows))
            wanted=a.offset+(1 if a.prev and not in_channel else 0)
            live_count=0;checked_ids=set()
            for r in rows:
                if a.prev and in_channel and r['session_id']==self_sid:continue
                nids=native_ids(a.core,r['session_id'])
                checked_ids.update(nids)
                lpaths=_live_paths_for_ids(a,nids,maps,idx)
                if not lpaths:continue
                if live_count==wanted:return list(lpaths.values())
                live_count+=1
            if not live_count:raise _missing_sources(a,checked_ids,maps)
            available=max(0,live_count-(1 if a.prev and not in_channel else 0))
            raise ValueError(f'offset {a.offset} out of range for channel {channel} ({available} available); use --list')
        selected=[r for r in rows if _session_type(r) in ('main','persistent')]
        if not selected:raise ValueError('no main session for channel '+channel+'; use --list or --latest')
        for r in selected:ids.update(native_ids(a.core,r['session_id']))
    paths.update(_live_paths_for_ids(a,ids,maps,idx))
    extension=getattr(a,'source_extension',None)
    if extension is not None and store.external_visible(a):
        paths.update(extension.restore(a,ids,maps,paths,cleanup))
    if not store.external_visible(a):
        paths={key:meta for key,meta in paths.items() if meta.get('origin')!='local_external'}
    if not paths and a.json and getattr(a,'replay_report',None):
        return []
    if not paths:raise _missing_sources(a,ids,maps)
    return list(paths.values())


def pointer_ids(db,metas):
    ids={}
    if not db or not Path(db).exists():return ids
    with store.ro(db) as c:
        v=store.version(c)
        for meta in metas:
            f=c.execute('SELECT file_id FROM indexed_files WHERE path=?',(meta['path'],)).fetchone()
            if not f:continue
            query='SELECT entry_id,byte_offset,'+('item_index' if v>=2 else '0')+' item_index FROM trace_entries WHERE file_id=?'
            for r in c.execute(query,(f[0],)):ids[(meta['path'],r['byte_offset'],r['item_index'])]=(r['entry_id'],f[0])
    return ids


def number_turns(cards):
    """A turn starts at each user-role input (owner, c2c or provider) in merged time order."""
    turn=0
    for card in cards:
        if card['kind']=='user':turn+=1
        card['turn']=turn
    return turn


def parse_turn_spec(spec,last):
    """N, N:M, N:, :M and negative indexes counted from the last turn (-1 = last)."""
    def one(x,default):
        if x=='':return default
        n=int(x)
        return last+1+n if n<0 else n
    lo,sep,hi=spec.partition(':')
    try:
        a=one(lo,1 if sep else None);b=one(hi,last) if sep else a
    except ValueError:
        raise ValueError(f'invalid --turn {spec!r}; use N, N:M, N:, :M or -1')
    if a is None or a<0 or b<a:raise ValueError(f'invalid --turn {spec!r} for {last} turns')
    return a,b


def turn_ranges(spec,last):
    return [parse_turn_spec(part.strip(),last) for part in spec.split(',')]


def normalize_turn_argv(argv):
    """Use argparse's --option=value form for negative-leading turn ranges/lists."""
    normalized=[]
    i=0
    while i<len(argv):
        arg=argv[i]
        if arg=='--':
            normalized.extend(argv[i:])
            break
        # Recognize turn-selector characters here; parse_turn_spec owns validation.
        if arg=='--turn' and i+1<len(argv) and re.fullmatch(r'-\d[\d:+,\s-]*',argv[i+1]):
            normalized.append(arg+'='+argv[i+1])
            i+=2
        else:
            normalized.append(arg)
            i+=1
    return normalized


def outline_cards(cards):
    grouped={}
    for card in cards:grouped.setdefault(card['turn'],[]).append(card)
    for turn,items in grouped.items():
        user=next((c for c in items if c['kind']=='user'),None)
        answers=[c['text'] for c in items if c['kind']=='final' or c.get('role')=='assistant' and c['kind']!='commentary']
        titles=[];sentences=[]
        for answer in answers:
            fenced=False
            for line in answer.splitlines():
                if re.match(r'^\s*(?:```|~~~)',line):fenced=not fenced;continue
                if fenced or not line.strip():continue
                title=re.match(r'^\s{0,3}#{1,6}\s+(.+?)\s*#*$',line)
                if title:
                    if title[1] not in titles:titles.append(title[1])
                else:sentences.extend(s for s in re.split(r'(?<=[。！？])|(?<=[.!?])\s+',line.strip()) if s)
        fragments=[]
        if user:fragments.append('问: '+store.short_text(user['text'],116))
        if titles:fragments.append('标题: '+store.short_text(' / '.join(titles),115))
        if sentences:
            ends=[store.short_text(s,63) for s in (sentences[0],sentences[-1])]
            fragments.append('答: '+' … '.join(dict.fromkeys(ends)))
        yield (f"T{turn} {items[0]['ts'][:16]} | "+' | '.join(fragments or ['[无可见问答]']),user or items[0])


def turn_table(cards):
    rows={}
    for card in cards:
        t=card.get('turn',0);size=len(card['text'].encode('utf-8'))
        r=rows.setdefault(t,dict(turn=t,ts=card['ts'],speaker='',input='',items=0,bytes=0,final_items=0,final_bytes=0,entry_id=None))
        r['items']+=1;r['bytes']+=size
        if card['kind']=='user' and not r['input']:
            r['speaker']=card.get('speaker') or 'user';r['input']=' '.join(card['text'].split())[:100]
            r['entry_id']=card.get('entry_id');r['ts']=card['ts']
        if card['kind']=='final':r['final_items']+=1;r['final_bytes']+=size
    return [rows[k] for k in sorted(rows)]


def select_cards(cards,a):
    if a.turn:
        ranges=turn_ranges(a.turn,getattr(a,'turn_count',max((c.get('turn',0) for c in cards),default=0)))
        cards=[c for c in cards if any(lo<=c.get('turn',0)<=hi for lo,hi in ranges)]
    if a.grep:
        matching={c['turn'] for c in cards if a.grep.search(c['text'])}
        cards=[c for c in cards if c['turn'] in matching]
    if a.around:
        try:want=int(a.around.lstrip('#'))
        except ValueError:raise ValueError('--around expects an entry_id such as 171083 (from trace-search)')
        at=next((i for i,c in enumerate(cards) if c.get('entry_id')==want),None)
        if at is None:
            raise ValueError(f'entry {want} is not in this view; it may belong to another session, be a tool/commentary item '
                             'hidden by --preset io (try --preset cli), or the index is stale (trace-search sync)')
        cards=cards[max(0,at-a.context):at+a.context+1]
    if a.tail:cards=cards[-a.tail:]
    if a.skip and not a.outline and not a.turns:cards=cards[a.skip:]
    if a.head is not None and not a.outline and not a.turns:cards=cards[:a.head]
    return cards


def continuation(argv,skip,tail=0,*,one_unbounded=False):
    out=[];it=iter(argv)
    for x in it:
        replace=('--skip','--head','--max-bytes') if one_unbounded else ('--skip',)
        if x in replace:next(it,None);continue
        if any(x.startswith(key+'=') for key in replace):continue
        out.append(x)
    if tail and not any(x=='--tail' or x.startswith('--tail=') for x in out):out+=['--tail',str(tail)]
    if one_unbounded:out+=['--head','1','--max-bytes','0']
    return shlex.join(['trace-view',*out,'--skip',str(skip)])


def emit_bounded(lines,a,argv,base_skip,*,header='',footer=''):
    """Count UTF-8 bytes for headers, items and the exact continuation command."""
    if a.json:
        # JSONL keeps structural records complete; budget is opt-in and does
        # not count the existing metadata header.
        used=0
        for i,(line,card) in enumerate(lines):
            size=len(line.encode())+1
            if a.max_bytes and used+size>a.max_bytes:
                note=dict(kind='continuation',printed_items=i,remaining_items=len(lines)-i,
                    next_turn=(card or {}).get('turn'),command=continuation(argv,base_skip+i,a.tail,one_unbounded=(i==0)))
                if i==0:
                    note['oversized_item_bytes']=size
                    note['next_command']=continuation(argv,base_skip+1,a.tail) if len(lines)>1 else None
                print(json.dumps(note,ensure_ascii=False))
                return
            print(line);used+=size
        return

    def length(text):return len(text.encode())+1 if text else 0
    def print_clipped(text,budget):
        if budget>0:
            print(text.encode()[:budget-1].decode('utf-8','ignore'))

    if not a.max_bytes:
        if header:print(header)
        for line,_ in lines:print(line)
        if footer:print(footer)
        return
    budget=a.max_bytes
    if header:
        # Verbose paths must not crowd out content and the continuation.
        header=store.short_text(header,min(budget//4,1200)) if length(header)>min(budget//4,1200) else header
        print_clipped(header,budget)
        budget-=min(length(header),budget)
    remaining=sum(length(line) for line,_ in lines)
    for i,(line,card) in enumerate(lines):
        size=length(line)
        if remaining+length(footer)<=budget:
            note=''
        else:
            command=continuation(argv,base_skip+i+1,a.tail)
            note=f'… {len(lines)-i-1} more; continue: {command}' if i+1<len(lines) else ''
        if size+length(note)<=budget or (i+1==len(lines) and size<=budget):
            print(line);budget-=size;remaining-=size
            continue
        if i:
            command=continuation(argv,base_skip+i,a.tail)
            print_clipped(f'… {len(lines)-i} more; continue: {command}',budget)
            return
        ref=f"trace-search show {card['entry_id']} --full" if card and card.get('entry_id') else 'rerun with --max-bytes 0'
        notice=f' …[item truncated at --max-bytes {a.max_bytes}; full item: {ref}]'
        room=budget-length(note)-length(notice)
        if room>=0:
            print(line.encode()[:room].decode('utf-8','ignore')+notice)
            if note:print(note)
        else:
            print_clipped(note or notice,budget)
        return
    if length(footer)<=budget and footer:print(footer)


def time_bound(value, *, end=False):
    if not value:
        return ''
    if re.fullmatch(r'-?\d+(?:\.\d+)?',value):
        return datetime.fromtimestamp(float(value),timezone.utc).isoformat(timespec='milliseconds').replace('+00:00','Z')
    if re.fullmatch(r'\d{4}-\d{2}-\d{2}',value):
        value+='T23:59:59.999Z' if end else 'T00:00:00Z'
    return store.normalize_ts(value)


def scan_cards(a,metas,policy,navigating,index_ids):
    heap=[];counter=0;all_items=[];metrics={}
    since=time_bound(a.since)
    until=time_bound(a.until,end=True)
    for meta in metas:
        perf={}
        for event in projector.scan_events(meta.get('scan_path',meta['path']),meta['engine'],policy,metrics=perf):
            hidden=False
            if a.owner_only and not (event.get('kind')=='user' and event.get('is_owner')):hidden=True
            if a.input_source and not (event.get('kind')=='user' and event.get('input_source')==a.input_source):hidden=True
            ts=event.get('ts','')
            if since and ts<since or until and ts>until:hidden=True
            if a.step:
                lo,_,hi=a.step.partition(':');step=event.get('step_index','')
                if not step.isdigit() or int(step)<int(lo) or int(step)>int(hi or lo):hidden=True
            # Navigation numbers turns over every user input, so filtered user cards are kept (hidden) for counting.
            if hidden and not (navigating and event.get('kind')=='user'):continue
            card=projector.project(event,policy)
            if not card:continue
            key=(meta['path'],event['byte_offset'],event.get('item_index',0));ids=index_ids.get(key)
            card.update(ts=ts,step=event.get('step_index',''),engine=meta['engine'],conversation=meta['conversation_id'],
               path=meta['path'],byte_offset=event['byte_offset'],byte_len=event['byte_len'],item_index=event.get('item_index',0),
               output_offset=event.get('output_offset'),output_len=event.get('output_len'),
               full_offset=event.get('full_offset'),full_len=event.get('full_len'),
               status=event.get('status'),operation=event.get('operation'),tool_name=event.get('tool_name'),
               pairing=event.get('pairing'),entry_id=ids[0] if ids else None,file_id=ids[1] if ids else None)
            if meta.get('cold'):card['cold']=True
            if event.get('native_input_source'):
                card['native_input_source']=event['native_input_source']
            if card['kind']=='tool_activity':
                card.update(changes=event.get('changes',[]),targets=event.get('targets',{}),cwd=event.get('cwd',''))
            if hidden:card['_hidden']=True
            counter+=1;item=((ts,event['byte_offset'],event.get('item_index',0)),counter,card)
            if a.tail and not navigating:
                heapq.heappush(heap,item)
                if len(heap)>a.tail:heapq.heappop(heap)
            else:all_items.append(item)
        for k,v in perf.items():
            if isinstance(v,(int,float)):metrics[k]=metrics.get(k,0)+v
    cards=[r[2] for r in sorted(heap if a.tail and not navigating else all_items)]
    return cards,metrics


def view_header(a,metas,cards,policy):
    if not cards:return ''
    matched={c['path'] for c in cards}
    # One replay normally resolves a single session; --main may span persistent sessions.
    found={}
    for meta in metas:
        found.setdefault(meta.get('session_id') or meta['conversation_id'],[]).append(meta)
    lines=[]
    for sid,group in found.items():
        hit=[m for m in group if m['path'] in matched]
        if not hit:continue
        meta=hit[0]
        lines.append(f"{meta['profile']}/{meta['channel_id']} | session={sid} | "
                     f"{len(group)} files ({len(hit)} matched) | preset={policy.preset}")
        if a.verbose:
            lines.extend(f"  source: {m['path']}" for m in hit)
    return '\n'.join(lines)


def render_card(a,card):
    kind=card['kind'];symbol={'ok':'✓','error':'✗','running':'◷'}.get(card.get('status'),'')
    label={'execute':'exec','edit':'patch'}.get(card.get('operation'),card.get('operation') or kind) if kind=='tool_activity' else (card.get('speaker') or kind)
    ptr=f" #{card['entry_id']}" if card.get('entry_id') else ''
    if a.pointers:
        ptr+=f" @{card['byte_offset']}:{card['byte_len']}"
    if card.get('output_offset') is not None and (a.pointers or not card.get('entry_id')):
        ptr+=f" out@{card['output_offset']}:{card['output_len']}"
    tno=f"T{card['turn']} " if 'turn' in card else ''
    return f"{card['ts']} {tno}{symbol}[{label}] {card['text']}"+ptr


def render_brief(a, metas, cards, argv):
    """Show indexed Z0 and Z1 followed by every uncovered user turn."""
    if not Path(a.db).is_file():
        raise ValueError('--brief requires an existing trace index')
    with store.ro(a.db) as conn:
        if store.version(conn)<5:
            raise ValueError('--brief requires a v5 trace index')
        file_rows=[]
        for meta in metas:
            row=conn.execute('SELECT * FROM indexed_files WHERE path=?',(meta['path'],)).fetchone()
            if row:file_rows.append(row)
        if not file_rows:
            raise ValueError('session is not indexed; sync before using --brief')
        first=file_rows[0]
        refs=[]
        for row in file_rows:
            refs.extend(conn.execute('SELECT relpath,op,hits FROM session_files WHERE file_id=? ORDER BY last_ts DESC',(row['file_id'],)))
        number_turns(cards)
        tail=[card for card in cards if not card.get('_hidden')]
        lines=[]
        header=f"{first['title'] or first['conversation_id']} | {first['engine']} | {first['turn_count']} turns"
        if first['repo_key']:header+=f" | repo={first['repo_key']}"
        if refs:
            lines.append(('Files: '+', '.join(f"{r['relpath']} ({r['op']} ×{r['hits']})" for r in refs),None))
        lines.extend(outline_cards(tail))
        emit_bounded(lines,a,argv,a.skip,header=header)
    return 0


def retained_native(metas, *, keep_external=False):
    _, config = store.read_config()
    days = (config.get('retention') or {}).get('tool_trace_days', 3)
    cutoff = time.time() - float(days)*86400
    retained = []
    for meta in metas:
        if meta.get('origin') == 'local_external':
            if keep_external:
                retained.append(meta)
            continue
        try:
            updated = Path(str(meta['path']).split('#opencode:', 1)[0]).stat().st_mtime
        except FileNotFoundError:
            # The sweeper may retire a source after resolution.
            continue
        if updated >= cutoff:
            retained.append(meta)
    if not retained:
        raise ValueError(f'no local managed tool trace within {days} days; use --preset io for history')
    return retained


def batch_view(a,ids,argv,*,_legacy_reader=False):
    policy=projector.policy_from_args(a)
    catalog=(store.origin_maps(a.core),_indexed_map(a.db))
    lines=[];remaining_skip=a.skip;failed=False
    for sid in ids:
        a.session=sid
        try:
            metas=resolve(a,catalog=catalog)
            if not _legacy_reader:
                metas=retained_native(metas,keep_external=True)
        except ValueError as exc:
            print(f'trace-view: {sid}: {exc}',file=sys.stderr)
            failed=True
            continue
        cards,_=scan_cards(a,metas,policy,False,pointer_ids(a.db,metas))
        skip=min(len(cards),remaining_skip)
        remaining_skip-=skip
        cards=cards[skip:]
        if not cards:continue
        header=view_header(a,metas,cards,policy)
        lines.extend(((header+'\n' if i==0 else '')+render_card(a,card),card)
                     for i,card in enumerate(cards))
    emit_bounded(lines,a,argv,a.skip)
    return int(failed)


def main(argv=None, *, source_extension=None, _legacy_reader=False):
    with ExitStack() as cleanup:
        return _main(argv,cleanup,source_extension,_legacy_reader=_legacy_reader)


def _terminate(signum, _frame):
    # SystemExit bypasses cold-package Exception handling and unwinds the
    # staging and extraction contexts without treating cancellation as a read failure.
    raise SystemExit(128 + signum)


def _main(argv,cleanup,source_extension=None,*,_legacy_reader=False):
    p=argparse.ArgumentParser(description=__doc__,epilog=(
        'A bare --channel lists recent sessions; replay with --latest, --prev, --main, '
        'or a UUID/session ID. Replay options (and --status) with --channel imply --latest. '
        'Example: trace-view --session SESSION_ID --status'))
    p.add_argument('native',nargs='?',help='native UUID, Cortex/legacy session ID, or bare Slack thread_ts')
    for k in ('conversation','session','channel','path','since','until','step','exclude-session'):p.add_argument('--'+k)
    batch=p.add_mutually_exclusive_group()
    batch.add_argument('--sessions',help='comma-separated Cortex session IDs (text, one shared output budget)')
    batch.add_argument('--sessions-file',type=Path,help='Cortex session IDs, one per line')
    p.add_argument('--verbose',action='store_true',help='include source paths for matching native files')
    p.add_argument('--pointers',action='store_true',help='include native byte offsets in text replay')
    modes=p.add_mutually_exclusive_group()
    modes.add_argument('--latest',action='store_true',help='replay the most recent live session in channel')
    modes.add_argument('--prev',action='store_true',help='select previous active session in channel (excludes AZIMUTH_SESSION_ID)')
    modes.add_argument('--main',action='store_true',help='explicitly replay channel main session, not its recent threads')
    p.add_argument('--offset',type=int,default=0,help='0-based session offset for --latest/--prev')
    modes.add_argument('--list',dest='list_sessions',action='store_true',help='list recent sessions (default for a bare --channel)')
    modes.add_argument('--digest',action='store_true',help='recent channel titles, states, wakeups and replies from Core (no LLM)')
    p.add_argument('--limit',dest='list_limit',type=int,help='max sessions in --list/--digest (default 10; 0 = all); use --tail for replay')
    p.add_argument('--tail',type=int,help='replayed logical items (default 100; 0 = all)')
    nav=p.add_argument_group('navigation (read long sessions by turn instead of time windows)')
    nav.add_argument('--status',action='store_true',help='show 0-LLM effective tail status: latest turn state, armed wakeups, and last non-silent reply or C2C fallback (respects --max-bytes)')
    nav.add_argument('--turns',action='store_true',help='list turns: one row per user input, paged by --max-bytes (text); read with --turn')
    nav.add_argument('--turn',help='replay N, inclusive N:M / N: / :M, or lists like 1,4,-2:-1')
    nav.add_argument('--grep',help='case-insensitive regex: keep turns whose projected text matches')
    nav.add_argument('--outline',action='store_true',help='show question, answer headings and first/last sentences per turn')
    nav.add_argument('--brief',action='store_true',help='Z0, Z1 status card and uncovered Z2 turn outline')
    nav.add_argument('--around',metavar='ENTRY_ID',help='center on an entry_id from trace-search, with --context items each side')
    nav.add_argument('--context',type=int,default=3,help='items before/after --around (default 3)')
    nav.add_argument('--head',type=int,help='first N items after filters')
    nav.add_argument('--skip',type=int,default=0,help='skip the first N selected items (used by --max-bytes continuations)')
    nav.add_argument('--max-bytes',type=int,help='print whole items up to this many UTF-8 bytes, then a continuation command (or truncate --status primary text; text replay default: 8500, 0: unlimited)')
    p.add_argument('--owner-only',action='store_true',help='show only verified owner user inputs ([user:owner])')
    p.add_argument('--input-source',choices=('user','c2c','provider'),help='filter user-role inputs by envelope source')
    p.add_argument('--json',action='store_true',help='JSONL header plus projected events (or single JSON object with --status)')
    p.add_argument('--db',help='QA database for IO replay; native CLI replay uses Core bindings and local files')
    p.add_argument('--core')
    p.add_argument('--source-root',action='append');p.add_argument('--agy-root',help='override default AGY brain roots')
    p.add_argument('--dsh-root',help='override default DSH sessions roots')
    p.add_argument('--claude-root',help='override Claude Code projects directory')
    p.add_argument('--opencode-db',action='append',help='additional OpenCode opencode.db (repeatable)')
    p.add_argument('--engine', choices=('codex','agy','dsh','claude','opencode'), help='override detection for --path')
    argv_list=normalize_turn_argv(list(sys.argv[1:] if argv is None else argv))
    # Accept archive compatibility flags without consulting or preparing a
    # host extension. Tool replay is bounded to local, retained sources.
    p.add_argument('--include-archived', action='store_true', help=argparse.SUPPRESS)
    for old in ('archive-index', 'archive-scratch'):
        p.add_argument('--'+old, help=argparse.SUPPRESS)
    projector.policy_arguments(p);a=p.parse_args(argv_list)
    if a.offset<0:p.error('--offset must be >=0')
    if a.list_limit is not None and a.list_limit<0:p.error('--limit must be >=0')
    if a.tail is not None and a.tail<0:p.error('--tail must be >=0')
    for k in ('head','skip','context','max_bytes'):
        v=getattr(a,k)
        if v is not None and v<0:p.error(f'--{k.replace("_","-")} must be >=0')
    navigating=bool(a.brief or a.turns or a.turn or a.grep or a.outline or a.around or a.head is not None or a.skip)
    if a.brief and any((a.json,a.turns,a.turn,a.grep,a.outline,a.around,a.owner_only,a.input_source)):
        p.error('--brief is a text view and cannot be combined with navigation or input filters')
    projection_options=any(getattr(a,k) is not None for k in ('tail','since','until','step','preset','projection_config',
        'cmd_chars','max_patch_files','inline_output_chars','error_chars','entry_cap','patch_mode',
        'success_output','include_roles','raw_wrappers','include_thinking')) or a.owner_only or a.input_source or a.verbose or a.pointers
    replay_options=projection_options or a.max_bytes is not None or navigating or a.status
    if a.outline and (a.json or a.turns):p.error('--outline is a text replay view; choose it or --turns/--json')
    if a.grep is not None:
        try:a.grep=re.compile(a.grep,re.I)
        except re.error as exc:p.error(f'invalid --grep regex: {exc}')
    if not _legacy_reader and (not (a.preset in ('cli','cli-expanded') or a.include_thinking) or a.turns or a.outline or a.brief):
        from azimuthd.tools.history.compat import view
        return view(a, argv_list, bounded=emit_bounded, turn_spec=turn_ranges)
    if not _legacy_reader:
        # QA event IDs are not native file offsets. The local replay reads
        # Core bindings and source files, never the retired native index.
        a.db = None
    elif not a.db:
        p.error('legacy index access requires an explicit --db')
    a.core = a.core or str(store.CORE)
    if a.sessions is not None or a.sessions_file:
        if any((a.native,a.session,a.conversation,a.channel,a.path,a.offset,a.latest,a.prev,a.main,
                a.status,a.list_sessions,a.digest,a.turns,a.turn,a.grep,a.outline,a.around,a.head is not None,
                a.list_limit is not None,a.json)):
            p.error('batch replay supports text and time/item filters, not single-session selectors or navigation')
        a.tail=0 if a.tail is None else a.tail
        if a.max_bytes is None:a.max_bytes=8500
        try:
            raw=a.sessions.split(',') if a.sessions is not None else a.sessions_file.read_text(encoding='utf-8').splitlines()
            ids=list(dict.fromkeys(s.strip() for s in raw if s.strip()))
            return batch_view(a,ids,argv_list,_legacy_reader=_legacy_reader)
        except (OSError,ValueError,KeyError,sqlite3.Error,OverflowError) as e:
            print(f'trace-view: {e}',file=sys.stderr);return 1
    if a.digest:
        if projection_options or any((a.native,a.conversation,a.session,a.path,a.offset,a.status,a.turns,a.turn,a.grep,a.outline,a.around,a.head is not None)):
            p.error('--digest accepts a channel, --limit, --skip, --max-bytes and --json, not replay selectors')
        try:
            from azimuthd.tools.history.trace_digest import run_digest
            return run_digest(a)
        except (OSError,ValueError,KeyError,sqlite3.Error) as e:
            print(f'trace-view: {e}',file=sys.stderr);return 1
    if a.channel and not any((a.list_sessions,a.latest,a.prev,a.main,a.offset,a.native,a.conversation,a.session,a.path)):
        if replay_options:a.latest=True
        else:a.list_sessions=True
    explicit_targets=sum(bool(x) for x in (a.native,a.conversation,a.session,a.channel,a.path))
    if a.list_sessions:
        if any((a.native,a.conversation,a.session,a.path)):p.error('--list only accepts optional --channel')
        if a.offset:p.error('--offset selects a replay session; use --latest or --prev')
        if replay_options:
            p.error('replay options require --latest, --prev, --main, or a UUID/session ID; --channel alone lists sessions')
        if a.list_limit is None:a.list_limit=10
        try:
            if a.channel:a.channel=store.resolve_channel_arg(a.channel,a.db)
            return list_channel_sessions(a)
        except (OSError,ValueError,KeyError,sqlite3.Error) as e:
            print(f'trace-view: {e}',file=sys.stderr);return 1
    if a.list_limit is not None:p.error('--limit controls session lists; use --list, or use --tail for replay')
    if a.status and (navigating or a.tail is not None):
        p.error('--status cannot be combined with --turns/--turn/--around/--tail/--head/--skip')
    if a.tail is None:a.tail=0 if navigating else 100
    if explicit_targets==0 and (a.prev or a.latest or a.main):
        pass
    elif explicit_targets!=1:
        p.error('select exactly one conversation/session/channel/path (or use --list / --prev / --latest)')
    if (a.prev or a.latest or a.main or a.offset>0) and any((a.native,a.conversation,a.session,a.path)):
        p.error('--latest/--prev/--main/--offset apply to channel selection')
    if a.main and a.offset:p.error('--offset applies to --latest/--prev, not --main')
    try:
        if a.channel:a.channel=store.resolve_channel_arg(a.channel,a.db)
        if a.native and re.fullmatch(r'[0-9]{10}\.[0-9]{6}',a.native):
            a.session=slack_thread_session(a.core,a.native)
            a.native=None
        if not a.json and not a.status and a.max_bytes is None:a.max_bytes=8500
        if a.status:
            from azimuthd.tools.history import trace_status
            return trace_status.run_status(a)
        resolve_start=time.monotonic();policy=projector.policy_from_args(a);metas=resolve(a,cleanup)
        if not _legacy_reader:
            metas=retained_native(metas)
        index_ids=pointer_ids(a.db,metas)
        resolve_seconds=time.monotonic()-resolve_start;projection_start=time.monotonic()
        cards,metrics=scan_cards(a,metas,policy,navigating,index_ids)
        if a.brief:
            return render_brief(a,metas,cards,argv_list)
        if navigating:
            a.turn_count=turn_count=number_turns(cards)
            cards=[c for c in cards if not c.pop('_hidden',False)]
            cards=select_cards(cards,a)
            if a.turns:
                rows=turn_table(cards)
                if a.json:
                    for r in rows:print(json.dumps(dict(kind='turn',**r),ensure_ascii=False))
                    return 0
                labels=f"{turn_count} turns | text bytes at preset={policy.preset} | read with --turn N"
                lines=[(f"{r['turn']:>4} {r['ts'][:19]:20} {r['items']:>5} {r['bytes']:>8} {r['final_bytes']:>8}  "
                        f"[{r['speaker'] or '-'}] {r['input']}",r) for r in rows]
                end=a.skip+a.head if a.head is not None else None
                emit_bounded(lines[a.skip:end],a,argv_list,a.skip,header=labels)
                return 0
            if a.outline:
                end=a.skip+a.head if a.head is not None else None
                outline=list(outline_cards(cards))[a.skip:end]
                emit_bounded(outline,a,argv_list,a.skip,header=f"{turn_count} turns | outline | read with --preset io --turn N")
                return 0
        header=dict(kind='view_header',sources=[{k:v for k,v in m.items() if k!='scan_path'} for m in metas],policy=json.loads(policy.json()),items=len(cards),
            time_span=[cards[0]['ts'],cards[-1]['ts']] if cards else [],metrics=metrics,
            resolve_seconds=resolve_seconds,projection_seconds=time.monotonic()-projection_start)
        header.update(getattr(a,'replay_report',{}))
        if a.json:
            print(json.dumps(header,ensure_ascii=False))
            emit_bounded([(json.dumps(card,ensure_ascii=False),card) for card in cards],a,argv_list,a.skip)
        else:
            if not cards:return 0
            lines=[(render_card(a,card),card) for card in cards]
            footer=('Full return: trace-search show ENTRY_ID --output --full (or --field payload.output)'
                    if _legacy_reader and any(c.get('output_offset') is not None for c in cards) else '')
            emit_bounded(lines,a,argv_list,a.skip,header=view_header(a,metas,cards,policy),footer=footer)
    except (OSError,ValueError,KeyError,sqlite3.Error,OverflowError) as e:
        print(f'trace-view: {e}',file=sys.stderr);return 1
    return 0


if __name__=='__main__':sys.exit(main())
