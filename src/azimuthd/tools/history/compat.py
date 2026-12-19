"""IO-compatible trace commands; archived and native paths never enter this reader."""
from contextlib import closing
import json
import os
import sqlite3
from pathlib import Path
import sys

from . import history_path, ro
from .read import card, channel_id, events, rebuild_cards, resolve, search
from .terms import snippet
from .trace_schema import canonical_repo_root


def qa_path(db, core=None):
    if db and Path(db).name == 'qa.sqlite3':
        return Path(db)
    return history_path(Path(core).parent if core else None)


def core_conversation(core_path, key, channel=None):
    with closing(ro(core_path)) as core:
        rows = core.execute("""SELECT session_id,json_extract(data,'$.target.channel') FROM sessions
            WHERE (session_id=? OR json_extract(data,'$.target.thread')=?
                   OR json_extract(data,'$.native_session_id')=?)
              AND (? IS NULL OR json_extract(data,'$.target.channel') IS ?)""",
            (key,key,key,channel,channel)).fetchall()
        exact = [row for row in rows if row[0]==key]
        matches = exact or rows
        if len(matches)!=1:
            raise ValueError('conversation not found or ambiguous')
        sid,channel = matches[0]
        count = core.execute('SELECT count(*) FROM turns WHERE session_id=?',(sid,)).fetchone()[0]
        return dict(conv_id=sid, channel_id=channel, turn_count=count)


def view(a, argv, *, bounded, turn_spec):
    try:
        from azimuthd.tools.process.local_config import core_db
        core = Path(a.core) if a.core else core_db()
        path = qa_path(a.db, a.core)
        with closing(ro(path)) as db:
            sid = a.session or a.conversation or a.native
            channel = channel_id(db, a.channel) if a.channel else None
            here = os.environ.get('CORTEX_SESSION_ID') or os.environ.get('AZIMUTH_SESSION_ID')
            if not sid and not channel and here:
                try:
                    context = resolve(db, here)
                except ValueError:
                    context = core_conversation(core, here)
                channel = context['channel_id']
            if a.path:
                raise ValueError('IO view uses a conversation ID; import external conversation history first')
            if not sid and not (a.sessions or a.sessions_file):
                listing = a.list_sessions or a.digest or (a.channel and not any((
                    a.latest,a.prev,a.main,a.tail is not None,a.preset,a.turn,a.turns,a.outline,a.grep,a.status,a.brief,a.json
                )))
                conditions, args = [], []
                if channel:
                    conditions.append('channel_id=?')
                    args.append(channel)
                if a.prev or a.exclude_session:
                    conditions.append('conv_id!=?')
                    args.append(a.exclude_session or here or '')
                if a.main:
                    conditions.append("thread_id IN ('','main')")
                where = ' WHERE ' + ' AND '.join(conditions) if conditions else ''
                rows = [dict(r) for r in db.execute('SELECT * FROM conversations' + where +
                        ' ORDER BY last_event_ts DESC,conv_id LIMIT ? OFFSET ?',
                        (*args, (a.list_limit if a.list_limit is not None else 10) or -1 if listing else 1,
                         (a.offset or 0) + int(bool(a.prev and not here))))]
                if listing:
                    for r in rows[:a.list_limit if a.list_limit else None]:
                        print(json.dumps(r, ensure_ascii=False) if a.json else
                              f"{r['conv_id']} | {r['turn_count']} turns | {r['title']}")
                    return 0
                if not rows:
                    raise ValueError('conversation not found')
                sid = rows[0]['conv_id']
            ids = [sid]
            if a.sessions:
                ids = a.sessions.split(',')
            if a.sessions_file:
                ids = a.sessions_file.read_text().splitlines()
            lines = []
            for key in filter(None, ids):
                try:
                    conv = resolve(db, key, channel)
                except ValueError:
                    conv = core_conversation(core,key,channel)
                    cards = rebuild_cards(path,core,conv['conv_id'],a.since,a.until)
                    rows = [dict(r,kind=r['input_source']) for r in cards[1:]]
                else:
                    rows = events(db, conv['conv_id'], a.since, a.until)
                if a.owner_only:
                    rows = [r for r in rows if r['is_owner'] and r['kind'] == 'user']
                if a.input_source:
                    rows = [r for r in rows if r['kind'] == a.input_source]
                if a.step is not None:
                    rows = [r for r in rows if str(r['turn_no']) == a.step]
                groups = {}
                for row in rows:
                    groups.setdefault(row['turn_no'], []).append(row)
                if a.grep:
                    groups = {n:g for n,g in groups.items() if any(a.grep.search(r['text']) for r in g)}
                if a.turn:
                    wanted = turn_spec(a.turn, conv['turn_count'])
                    groups = {n:g for n,g in groups.items() if any(lo <= n <= hi for lo,hi in wanted)}
                rows = [r for r in rows if r['turn_no'] in groups]
                if a.around:
                    spot = next((i for i,r in enumerate(rows) if str(r['event_id']) == a.around),None)
                    if spot is None:
                        raise ValueError('entry not found')
                    rows = rows[max(0,spot-a.context):spot+a.context+1]
                if a.turns or a.outline or a.brief:
                    for n, group in sorted(groups.items()):
                        if not n:
                            continue
                        q = next((r['text'] for r in group if r['kind'] in ('user','c2c')), '')
                        f = next((r['text'] for r in reversed(group) if r['kind']=='final'), '')
                        label = f"T{n} | {group[0]['event_ts_iso']} | {q[:160].replace(chr(10),' ')}"
                        if a.outline or a.brief:
                            label += f" | {f[:240].replace(chr(10),' ')}"
                        lines.append((label, card(group[0])))
                    continue
                if a.status:
                    row = next((r for r in reversed(rows) if r['kind'] in ('final','display','c2c')), None)
                    if a.json:
                        print(json.dumps(dict(session_id=conv['conv_id'],last_output=row),ensure_ascii=False))
                    elif row:
                        print(row['text'])
                    return 0
                tail = a.tail if a.tail is not None else (0 if a.turn or a.around or a.grep else 100)
                if tail:
                    rows = rows[-tail:]
                if a.head is not None:
                    rows = rows[:a.head]
                if a.json:
                    print(json.dumps(dict(kind='view_header',session_id=conv['conv_id']),ensure_ascii=False))
                    for row in rows[a.skip:]:
                        print(json.dumps(card(row),ensure_ascii=False))
                    continue
                for r in rows:
                    label = r['kind'] + (':owner' if r['is_owner'] else '')
                    lines.append((f"{r['event_ts_iso']} [T{r['turn_no']}] [{label}]\n{r['text']}", card(r)))
            if lines:
                if a.max_bytes is None:
                    a.max_bytes = 8500
                bounded(lines[a.skip:],a,argv,a.skip)
            return 0
    except (OSError, ValueError, KeyError, sqlite3.Error) as exc:
        print(f'trace-view: {exc}',file=sys.stderr)
        return 1


def trace_search(a):
    if a.command == 'by-file' or getattr(a,'file',None) or getattr(a,'tool',None) or getattr(a,'source_scan',False):
        raise ValueError('tool footprint lookup is retired; use a local tool-process trace view')
    path = qa_path(a.db, getattr(a,'core',None))
    if getattr(a, 'sync', False):
        from azimuthd.tools.process.environment import host_tools_available
        from azimuthd.tools.process.local_config import core_db
        from .project import project
        if not host_tools_available():
            raise ValueError('history projection is unavailable in this session')
        project(Path(a.core) if a.core else core_db(), path, drain=True)
    if getattr(a, 'include_classifiers', False):
        raise ValueError('--include-classifiers applies only to the retired native trace index')
    with closing(ro(path)) as db:
        if a.command == 'stats':
            print(json.dumps(dict(events=db.execute('SELECT count(*) FROM qa_events').fetchone()[0],
                                  conversations=db.execute('SELECT count(*) FROM conversations').fetchone()[0])))
            return 0
        if a.command == 'show':
            if not a.entry.isdecimal() or a.raw or a.output:
                raise ValueError('IO show accepts an event ID, not native coordinates')
            row = db.execute('SELECT * FROM qa_events WHERE event_id=?', (int(a.entry),)).fetchone()
            if not row:
                raise ValueError('entry not found')
            print(json.dumps(dict(row),ensure_ascii=False) if a.full else row[a.field or 'text'])
            return 0
        kind = {'assistant':'final'}.get(a.role,a.role)
        if a.private_only and a.scope and a.scope!='owner_private':
            raise ValueError('--private-only conflicts with --scope restricted')
        kind = a.input_source or kind
        origin = {'attached_surface':'core_surface','local_external':'imported_harness'}.get(a.origin,a.origin)
        rows = search(db,a.query,scope='owner_private' if a.private_only else a.scope,
                      channel=a.channel,workspace=a.workspace,origin=origin,harness=a.engine,
                      repo=canonical_repo_root(a.repo) if a.repo else None,
                      since=a.since,until=a.until,human=a.human_only,owner=a.owner_only,
                      kind=kind,limit=a.limit,threads=a.command=='threads',
                      profile=a.profile,conv=a.conversation,recent=a.sort=='recent',
                      half_life_days=a.half_life_days, expand=getattr(a,'expand',0))
        chosen = []
        for row in rows:
            cid = row['conv_id']
            row.update(entry_id=row['event_id'], session_id=cid, preview=snippet(row['text'],a.query), ts=row['event_ts_iso'])
            chosen.append(row)
        if a.json:
            def serialize(rows):
                return json.dumps(dict(total=len(rows),hits=rows,
                                       **({'threads':rows} if a.command=='threads' else {})),ensure_ascii=False)
            rendered = serialize(chosen)
            while chosen and a.max_tokens and len(rendered.encode())+1>a.max_tokens:
                chosen.pop()
                rendered = serialize(chosen)
            if a.max_tokens and len(rendered.encode())+1>a.max_tokens:
                raise ValueError('budget is too small for a JSON response')
            print(rendered)
        else:
            remaining = a.max_tokens
            for row in chosen:
                label = f" | {row['hits']} 条命中" if 'hits' in row and a.command=='threads' else ''
                if row['match_tier']:
                    label += (' | 前缀匹配' if row['match_tier']==1 else ' | 部分词匹配')
                head = (f"{row['event_id']} | {row['ts']} | {row['profile_name'] or row['source_kind']} | "
                        f"{row['conv_id']} T{row['turn_no']}{label} | {row['preview']}")
                text = '\n'.join([head,*(f"  {r['kind']}: {r['text']}" for r in row.get('turn',[]))])
                if remaining is not None:
                    remaining -= len(text.encode())+1
                    if remaining<0:
                        break
                print(text)
        return 0
