"""Read the materialized IO ledger without loading native trace machinery."""
from contextlib import ExitStack, closing
import json
import sqlite3

from . import iso, ms, ro
from .profiles import profiles
from .terms import groups, terms

META = ('origin', 'source_kind', 'trust_scope', 'channel_id', 'thread_id', 'profile_name',
        'workspace', 'repo_key', 'title', 'native_session_id')


def channel_id(db, value):
    name = value.lstrip('#')
    matches = {r[0] for r in db.execute("""SELECT DISTINCT channel_id FROM conversations
        WHERE channel_id!='' AND profile_name=? COLLATE NOCASE""", (name,))}
    for key, (label, aliases) in profiles().items():
        if name.casefold() in {item.lstrip('#').casefold() for item in (key, label, *aliases)}:
            matches.add(key)
    if len(matches) == 1:
        return matches.pop()
    if not matches and (name.isdecimal() or name.upper().startswith('C') and name.isalnum()):
        return name.upper()
    raise ValueError('unknown or ambiguous channel')


def search(db, query='', *, scope=None, channel=None, workspace=None, origin=None, source=None,
           since=None, until=None, human=False, owner=False, kind=None, limit=10,
           profile=None, conv=None, recent=False, harness=None, repo=None, threads=False,
           half_life_days=30, expand=0):
    if not 0 < half_life_days < float('inf'):
        raise ValueError('--half-life-days must be finite and positive')
    if limit < 1:
        raise ValueError('limit must be positive')
    words = terms(query)
    conditions, args = [], []
    if not words and query.strip():
        conditions.append('instr(e.text,?)>0')
        args.append(query)
    for column, value in (('c.trust_scope', scope), ('c.channel_id', channel_id(db, channel) if channel else None),
                          ('c.workspace', workspace), ('c.origin', origin), ('c.source_kind', source),
                          ('e.harness',harness),('c.repo_key',repo),
                          ('e.is_owner', 1 if owner else None), ('e.kind', kind),
                          ('c.channel_id', channel_id(db, profile) if profile else None),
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
    meta = ','.join('c.'+k for k in META)
    base = 'qa_events e JOIN conversations c USING(conv_id)'
    order = 'event_ts DESC,event_id DESC'
    where = ' AND '.join(conditions) or '1'
    if not words:
        # The outer LIMIT is driven by events_ts; for each row look for a
        # newer matching row through events_conv_time. No body materialization.
        unique = f""" AND NOT EXISTS (SELECT 1 FROM {base.replace('qa_events e','qa_events n').replace('conversations c','conversations d')}
            WHERE n.conv_id=e.conv_id AND (n.event_ts,n.event_id)>(e.event_ts,e.event_id)
              AND {where.replace('e.', 'n.').replace('c.', 'd.')})""" if threads else ''
        result = db.execute(f"""SELECT e.*, {meta}, 0.0 score, 0 match_tier
            FROM {base} WHERE {where}{unique}
            ORDER BY e.event_ts DESC,e.event_id DESC LIMIT ?""", (*args, *(args if threads else ()), limit))
        rows = [dict(row) for row in result]
        if expand:
            for row in rows:
                picked = db.execute(f"""SELECT turn_no,case WHEN turn_no=0 THEN event_id ELSE 0 END unbound
                     FROM {base} WHERE e.conv_id=? AND {where} GROUP BY turn_no,unbound
                     ORDER BY max(event_ts) DESC,max(event_id) DESC LIMIT ?""",
                     (row['conv_id'],*args,expand))
                row['turn'] = turn_rows(db,row['conv_id'],picked)
        return rows

    search_order = order if recent else 'score, '+order
    result = []
    seen = set()
    # Exact terms first; only go wider if there aren't enough matching rows.
    exact, prefix = groups(words), groups(words, prefix=True)
    tiers = [(0, ' AND '.join(exact))]
    if prefix != exact:
        tiers.append((1, ' AND '.join(prefix)))
    if len(words) > 1:
        tiers.append((2, ' OR '.join(prefix)))
    for tier, expression in tiers:
        key = 'conv_id' if threads else 'event_id'
        excluded = f" AND e.{key} NOT IN ({','.join('?' for _ in seen)})" if seen else ''
        matching = f"""SELECT e.event_id,e.conv_id,e.event_ts,e.turn_no,
            bm25(qa_fts,6.0,4.0,2.5,0.8) /
            (1.0+max(0,unixepoch()*1000-e.event_ts)/?) score
            FROM qa_fts JOIN qa_events e ON e.event_id=qa_fts.rowid
            JOIN conversations c ON c.conv_id=e.conv_id
            WHERE qa_fts MATCH ? AND {where}{excluded}"""
        if threads:
            ranked = f"""SELECT *, count(*) OVER (PARTITION BY conv_id) hits,
                row_number() OVER (PARTITION BY conv_id ORDER BY {search_order}) representative
                FROM matching"""
            choose = ('SELECT *, score*(1.0+0.7*(hits-1.0)/(hits+2.0)) thread_score FROM ranked '
                      'WHERE representative=1')
            final_order = order if recent else 'thread_score, '+order
        else:
            ranked = 'SELECT *, 1 hits FROM matching'
            choose, final_order = 'SELECT * FROM ranked', search_order
        sql = f"""WITH matching AS MATERIALIZED ({matching}), ranked AS ({ranked}),
            selected AS ({choose} ORDER BY {final_order} LIMIT ?)
            SELECT e.*, {meta}, s.score, s.hits, ? match_tier
            FROM selected s JOIN qa_events e ON s.event_id=e.event_id
            JOIN conversations c ON c.conv_id=e.conv_id
            ORDER BY {', '.join('s.'+k for k in final_order.split(', '))}"""
        rows = [dict(r) for r in db.execute(sql, (half_life_days*86400000, expression, *args, *seen,
                                                   limit-len(result), tier))]
        if expand:
            for row in rows:
                # Count unbound matches individually rather than treating the
                # whole run of turn_no=0 as one turn.
                row['turn'] = expanded(db, row, expand, matching, args,
                                       half_life_days, expression, excluded)
        result.extend(rows)
        seen.update(row[key] for row in rows)
        if len(result) >= limit:
            break
    return result


def expanded(db, row, limit, matching, args, half_life_days, expression, excluded):
    sql = matching.removesuffix(excluded) if excluded else matching
    picked = db.execute(f"""WITH matching AS MATERIALIZED ({sql} AND e.conv_id=?),
        turns AS (SELECT turn_no,CASE WHEN turn_no=0 THEN event_id ELSE 0 END unbound,
                         min(score) score,max(event_ts) event_ts
                  FROM matching GROUP BY turn_no,unbound)
        SELECT turn_no,unbound FROM turns
        ORDER BY (turn_no=? AND (turn_no!=0 OR unbound=?)) DESC,score,event_ts DESC LIMIT ?""",
        (half_life_days*86400000,expression,*args,row['conv_id'],row['turn_no'],row['event_id'],limit))
    return turn_rows(db,row['conv_id'],picked)


def turn_rows(db, sid, picked):
    result = []
    for turn_no, unbound in picked:
        if unbound:
            result += [dict(r) for r in db.execute('SELECT * FROM qa_events WHERE event_id=?', (unbound,))]
        else:
            result += [dict(r) for r in db.execute("""SELECT * FROM qa_events
                 WHERE conv_id=? AND turn_no=? ORDER BY event_ts,event_id""", (sid,turn_no))]
    return result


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
    from .project import read_delivery, read_inbox, turn_projection

    lower = 0 if since is None else ms(since)
    upper = 2**63-1 if until is None else ms(until)
    gaps = dict(turns=0, inputs=0, pending_turns=0, uncertain_turns=0)
    errors = []
    with ExitStack() as stack:
        def snapshot(file):
            db = stack.enter_context(closing(ro(file)))
            db.execute('BEGIN')
            # SQLite BEGIN is deferred. Pin Core's snapshot before QA's:
            # Core may release a body only after QA commits its copy.
            db.execute('SELECT rowid FROM sqlite_master LIMIT 1').fetchone()
            return db

        core = qa = None
        try:
            if core_path.is_file():
                core = snapshot(core_path)
        except (sqlite3.Error, OSError):
            errors.append('core')
        rows = []
        try:
            if path.is_file():
                qa = snapshot(path)
                rows = events(qa, sid, since, until)
        except (sqlite3.Error, OSError):
            errors.append('qa')
            qa = None
        seen = {row['source_event_key'] for row in rows}
        verified_natives = {row['native_ref'] for row in rows if row['native_ref']}
        core_events = 0

        turn_nos = {}

        def append_tail(key, item, native_ref, turn_id=None):
            nonlocal core_events
            if key in seen or item is None:
                return
            kind, text, stamp, fields = item
            if not lower <= stamp <= upper:
                return
            rows.append(dict(source_event_key=key, kind=kind, text=text, event_ts=stamp,
                             event_ts_iso=iso(stamp), native_ref=native_ref, event_id=key,
                             is_owner=0, turn_no=turn_nos.get(turn_id,0)) | fields)
            seen.add(key)
            core_events += 1
            if native_ref:
                verified_natives.add(native_ref)

        if core is not None:
            try:
                bounds = (sid, (lower-.5)/1000, (upper+.5)/1000)
                turn_nos = {row[0]: number for number,row in enumerate(core.execute(
                    'SELECT turn_id FROM turns WHERE session_id=? ORDER BY started,turn_id',(sid,)),1)}
                for row in core.execute("""SELECT i.*,t.native_session_id AS native_ref FROM inbox i
                        LEFT JOIN turns t ON t.turn_id=i.turn_id AND t.session_id=i.session_id
                        WHERE i.session_id=? AND i.created BETWEEN ? AND ?
                        AND i.state IN ('completed','interrupted') AND i.kind IN ('user','c2c')
                        ORDER BY i.created,i.item_id""", bounds):
                    key = 'inbox:' + row['item_id']
                    if key in seen:
                        continue
                    try:
                        item = read_inbox(row)
                        if item is not None:
                            append_tail(key, item, row['native_ref'] or '', row['turn_id'])
                        elif not row['parts'] or row['parts'] == '[]':
                            confirmed = qa is not None and qa.execute(
                                "SELECT 1 FROM projection_confirmed WHERE stream_name='core_inbox' "
                                'AND source_id=? AND source_ts=?', (row['item_id'], row['created'])).fetchone()
                            gaps['inputs'] += not confirmed
                    except (json.JSONDecodeError, sqlite3.Error):
                        gaps['inputs'] += 1
                for turn in core.execute("""SELECT * FROM turns WHERE session_id=?
                        AND state IN ('completed','unknown') AND started<=?
                        AND coalesce(finished,started)>=? ORDER BY started,turn_id""",
                        (sid, bounds[2], bounds[1])):
                    key = 'turn:' + turn['turn_id']
                    stamp = round((turn['finished'] or turn['started'])*1000)
                    if key in seen or not lower <= stamp <= upper:
                        continue
                    native_ref = turn['native_session_id'] or ''
                    try:
                        outcome, item = turn_projection(core, turn)
                    except json.JSONDecodeError:
                        outcome, item = 'gap', None
                    append_tail(key, item, native_ref, turn['turn_id'])
                    if outcome == 'quiet' and native_ref:
                        verified_natives.add(native_ref)
                    if bucket := {'gap': 'turns', 'pending': 'pending_turns',
                                  'uncertain': 'uncertain_turns'}.get(outcome):
                        gaps[bucket] += 1
                for row in core.execute("""SELECT * FROM deliveries WHERE source_session=? AND updated BETWEEN ? AND ?
                        AND state='delivered' AND mode='display' AND request_key NOT GLOB 'turn:*'
                        ORDER BY updated,delivery_id""", bounds):
                    key = 'delivery:' + row['delivery_id']
                    if key not in seen:
                        try:
                            item, turn_id = read_delivery(core, row)
                        except json.JSONDecodeError:
                            errors.append('display')
                        else:
                            append_tail(key, item, '', turn_id)
            except sqlite3.Error:
                errors.append('core')
        header = dict(kind='view_header', session_id=sid, omitted_gaps=gaps,
                      history_read_errors=sorted(set(errors)), core_tail_events=core_events,
                      sources=[dict(conversation_id=nid) for nid in sorted(verified_natives)])
        ordered = sorted(rows, key=lambda r: (r['event_ts'], r['kind'] not in ('user', 'c2c')))
        return [header, *(card(row) for row in ordered)]
