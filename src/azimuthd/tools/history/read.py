"""Read the materialized IO ledger without loading native trace machinery."""
from contextlib import closing, nullcontext
import json

from .. import local_config
from ..text_tokens import query_groups
from . import iso, ms, ro

META = ('origin', 'source_kind', 'trust_scope', 'channel_id', 'thread_id', 'profile_name',
        'workspace', 'repo_key', 'title', 'native_session_id')


def channel_id(db, value):
    name = value.lstrip('#')
    matches = {r[0] for r in db.execute("""SELECT DISTINCT channel_id FROM conversations
        WHERE channel_id!='' AND (lower(profile_name)=lower(?) OR lower(channel_id)=lower(?))""", (name, name))}
    prefs = local_config.preference_file()
    if prefs.is_file():
        for key, profile in json.loads(prefs.read_text()).get('profiles', {}).items():
            names = [profile.get('name',''), *(profile.get('aliases') or [])]
            if any(str(item).casefold() == name.casefold() for item in names):
                matches.add(str(profile.get('channel_id') or key))
    if len(matches) == 1:
        return matches.pop()
    if not matches and (name.isdecimal() or name.startswith('C') and name.isalnum()):
        return name
    raise ValueError('unknown or ambiguous channel')


def search(db, query='', *, scope=None, channel=None, workspace=None, origin=None, source=None,
           since=None, until=None, human=False, owner=False, kind=None, limit=10,
           profile=None, conv=None, recent=False, harness=None, repo=None):
    groups = query_groups(query)
    conditions, args = [], []
    fts = 'JOIN qa_fts ON qa_fts.rowid=e.event_id' if groups else ''
    rank = 'bm25(qa_fts,6.0,4.0,2.5,0.8)' if groups else '0.0'
    if groups:
        conditions.append('qa_fts MATCH ?')
        args.append(' AND '.join(groups))
    elif query.strip():
        conditions.append('instr(e.text,?)>0')
        args.append(query)
    for column, value in (('c.trust_scope', scope), ('c.channel_id', channel_id(db, channel) if channel else None),
                          ('c.workspace', workspace), ('c.origin', origin), ('c.source_kind', source),
                          ('e.harness',harness),('c.repo_key',repo),
                          ('e.is_owner', 1 if owner else None), ('e.kind', kind), ('c.profile_name', profile),
                          ('c.conv_id', conv)):
        if value is not None:
            conditions.append(column + '=?')
            args.append(value)
    for operator, stamp in (('>=', since), ('<=', until)):
        if stamp is not None:
            conditions.append('e.event_ts' + operator + '?')
            args.append(ms(stamp))
    if human:
        conditions.append("e.kind IN ('user','final')")
    where = ' WHERE ' + ' AND '.join(conditions) if conditions else ''
    order = 'e.event_ts DESC,e.event_id DESC' if recent or not groups else 'score,e.event_ts DESC,e.event_id DESC'
    return [dict(r) for r in db.execute(f"""SELECT e.*, {','.join('c.'+k for k in META)},
        ({rank})/(1.0+max(0,unixepoch()*1000-e.event_ts)/2592000000.0) score
        FROM qa_events e JOIN conversations c USING(conv_id) {fts}{where}
        ORDER BY {order} LIMIT ?""", (*args, limit))]


def resolve(db, key, channel=None):
    clause = ' AND channel_id=?' if channel else ''
    rows = db.execute("SELECT * FROM conversations WHERE (conv_id=? OR native_session_id=? OR thread_id=?)" +
                      clause, (key, key, key, *([channel] if channel else []))).fetchall()
    exact = next((r for r in rows if r['conv_id'] == key), None)
    if exact:
        return exact
    if len(rows) != 1:
        raise ValueError('conversation not found or ambiguous')
    return rows[0]


def events(db, sid, since=None, until=None):
    return [dict(r) for r in db.execute('SELECT * FROM qa_events WHERE conv_id=? AND event_ts>=? AND event_ts<=? '
                                        "ORDER BY event_ts, CASE WHEN kind IN ('user','c2c') THEN 0 ELSE 1 END,event_id",
                                        (sid, 0 if since is None else ms(since), 2**63-1 if until is None else ms(until)))]


def card(row):
    kind = row['kind']
    return dict(row, kind='user' if kind == 'c2c' else 'final' if kind == 'display' else kind,
                input_source=kind, ts=row['event_ts_iso'], clean_text=row['text'], raw_text=row['text'],
                actor_role=row.get('actor_role', ''), step_index=str(row.get('turn_no', 0)))


def rebuild_cards(path, core_path, sid, since=None, until=None):
    from .project import empty_result, read_inbox, read_turn, turn_preserved

    def gap():
        raise RuntimeError('history projection has not caught up; keep the current conversation binding')

    with (closing(ro(path)) if path.is_file() else nullcontext()) as qa:
        if qa is not None:
            qa.execute('BEGIN')
        rows = events(qa,sid,since,until) if qa is not None else []
        seen = {row['source_event_key'] for row in rows}
        verified_natives = {row['native_ref'] for row in rows if row['native_ref']}

        def result():
            header = dict(kind='view_header', session_id=sid,
                          sources=[dict(conversation_id=nid) for nid in sorted(verified_natives)])
            ordered = sorted(rows, key=lambda r: (r['event_ts'], r['kind'] not in ('user', 'c2c')))
            return [header, *(card(row) for row in ordered)]

        if not core_path.is_file():
            return result()
        lower = 0 if since is None else ms(since)
        upper = 2**63-1 if until is None else ms(until)

        def append_tail(key,item,tail,native_ref):
            if item is None:
                return
            kind,text,stamp,fields = item
            if not lower <= stamp <= upper:
                return
            if not tail:
                gap()
            rows.append(dict(source_event_key=key,kind=kind,text=text,event_ts=stamp,
                             event_ts_iso=iso(stamp),native_ref=native_ref,**fields))
            if native_ref:
                verified_natives.add(native_ref)

        with closing(ro(core_path)) as core:
            core.execute('BEGIN')
            turns = core.execute("""SELECT * FROM turns WHERE session_id=? AND state='completed'
                AND started<=? AND coalesce(finished,started)>=?
                ORDER BY started DESC,turn_id DESC""",(sid,upper/1000,lower/1000))
            for i,turn in enumerate(turns):
                turn_id = turn['turn_id']
                key = 'turn:'+turn_id
                native_ref = turn['native_session_id'] or ''
                if key not in seen and lower <= round((turn['finished'] or turn['started'])*1000) <= upper:
                    item = read_turn(core,turn)
                    if item is not None:
                        append_tail(key,item,i<2,native_ref)
                    else:
                        # Empty Core parts on their own may be a released body.
                        # An intact explicit empty termination is safe in the tail.
                        if not turn_preserved(qa,turn) and (i>=2 or not empty_result(turn)):
                            gap()
                        if native_ref and empty_result(turn):
                            verified_natives.add(native_ref)
                for row in core.execute("""SELECT * FROM inbox WHERE session_id=? AND turn_id=?
                    AND state IN ('completed','interrupted') AND kind IN ('user','c2c')
                    AND created>=? AND created<=? ORDER BY created""",(sid,turn_id,(lower-.5)/1000,(upper+.5)/1000)):
                    key = 'inbox:'+row['item_id']
                    if key in seen:
                        continue
                    item = read_inbox(row)
                    if item is not None:
                        append_tail(key,item,i<2,native_ref)
                    elif row['parts'] == '[]' and (qa is None or not qa.execute(
                            """SELECT 1 FROM projection_confirmed WHERE stream_name='core_inbox'
                               AND source_id=? AND source_ts=?""",(row['item_id'],row['created'])).fetchone()):
                        gap()
        return result()
