"""Materialized v5 retrieval, preserving every query term and source pointer."""
from datetime import datetime, timezone
import math
import time

from azimuthd.tools.inspection.text_tokens import query_groups


def _key(row):
    return row['session_id'] or f"{row['engine']}:{row['conversation_id']}"


def _decay(stamp, now, half_life):
    try:
        elapsed = max(0, now - datetime.fromisoformat(stamp.replace('Z', '+00:00')).timestamp())
    except (ValueError, TypeError):
        elapsed = 0
    return math.exp2(-elapsed / (half_life * 86400))


def _candidates(conn, clauses, params, expression):
    if expression:
        sql = '''SELECT e.entry_id,e.file_id,e.ts,e.role,e.entry_type,
            f.session_id,f.conversation_id,f.engine,
            bm25(trace_tokens_fts,4.0,2.0,0.5) relevance
          FROM trace_tokens_fts JOIN trace_entries e ON e.entry_id=trace_tokens_fts.rowid
          JOIN indexed_files f ON f.file_id=e.file_id
          WHERE trace_tokens_fts MATCH ?'''
        values = [expression, *params]
        if clauses:
            sql += ' AND ' + ' AND '.join(clauses)
    else:
        sql = '''SELECT e.entry_id,e.file_id,e.ts,e.role,e.entry_type,
            f.session_id,f.conversation_id,f.engine,0.0 relevance
          FROM trace_entries e JOIN indexed_files f USING(file_id)'''
        values = params
        if clauses:
            sql += ' WHERE ' + ' AND '.join(clauses)
    return [dict(r) for r in conn.execute(sql, values)]


def _title_candidates(conn, clauses, params, words):
    """Use stored source titles without an inferred summary or a second index."""
    if not words:
        return []
    sql = """SELECT e.entry_id,e.file_id,e.ts,e.role,e.entry_type,
        f.session_id,f.conversation_id,f.engine,0.0 relevance
      FROM indexed_files f JOIN trace_entries e ON e.entry_id=(
        SELECT entry_id FROM trace_entries latest WHERE latest.file_id=f.file_id
          AND latest.role IN ('user','assistant','final') AND latest.entry_type!='commentary'
        ORDER BY latest.ts DESC,latest.entry_id DESC LIMIT 1)
      WHERE """
    matches = ["f.title LIKE ? ESCAPE '\\'" for word in words]
    values = ['%' + word.replace('\\', '\\\\').replace('%', '\\%').replace('_', '\\_') + '%' for word in words]
    sql += ' AND '.join([*matches, *clauses])
    return [dict(row, title_hit=True) for row in conn.execute(sql, [*values, *params])]


def _substring_candidates(conn, clauses, params, words, groups):
    """Add substring matches from the existing trigram rail."""
    eligible=[word for word in words if len(word)>=3]
    if not eligible:
        return []
    quote=lambda value:'"'+value.replace('"','""')+'"'
    match=' OR '.join(quote(word) for word in eligible)
    sql='''SELECT e.entry_id,e.file_id,e.ts,e.role,e.entry_type,
        f.session_id,f.conversation_id,f.engine,
        bm25(trace_fts) * CASE WHEN e.role='user' THEN 4.0
          WHEN e.role IN ('assistant','final') AND e.entry_type!='commentary' THEN 2.0 ELSE 0.5 END relevance
      FROM trace_fts JOIN trace_entries e ON e.entry_id=trace_fts.rowid
      JOIN indexed_files f ON f.file_id=e.file_id WHERE trace_fts MATCH ?'''
    values=[match,*params]
    if clauses:
        sql+=' AND '+' AND '.join(clauses)
    for word,group in zip(words,groups):
        if word in eligible:
            sql+=' AND e.entry_id IN (SELECT rowid FROM trace_tokens_fts WHERE trace_tokens_fts MATCH ? UNION SELECT rowid FROM trace_fts WHERE trace_fts MATCH ?)'
            values.extend((group,quote(word)))
        else:
            sql+=' AND e.entry_id IN (SELECT rowid FROM trace_tokens_fts WHERE trace_tokens_fts MATCH ?)'
            values.append(group)
    return [dict(r) for r in conn.execute(sql,values)]


def search(conn, args, store, *, thread_mode):
    started = time.monotonic()
    half_life = getattr(args, 'half_life_days', 30)
    if not math.isfinite(half_life) or half_life <= 0:
        raise ValueError('--half-life-days must be finite and positive')
    clauses, params = store.where(args)
    if not store.classifiers_visible(args):
        clauses.append("f.session_kind!='offline_classifier'")
    if thread_mode:
        clauses.append("e.role IN ('user','assistant','final') AND e.entry_type!='commentary'")
    groups = query_groups(args.query)
    expression = ' AND '.join(groups)
    rows = _candidates(conn, clauses, params, expression)
    words=[word for word in args.query.split() if query_groups(word)]
    substring=_substring_candidates(conn,clauses,params,words,groups)
    rows=list({r['entry_id']:r for r in [*substring,*rows]}.values())
    titles = _title_candidates(conn, clauses, params, words) if thread_mode else []
    match_mode = 'same_entry'
    if not rows and not titles and len(groups) > 1:
        sets = []
        for word,group in zip(words,groups):
            candidates=_candidates(conn,clauses,params,group)
            candidates+=_substring_candidates(conn,clauses,params,[word],[group])
            sets.append(list({r['entry_id']:r for r in candidates}.values()))
        common = set.intersection(*({ _key(r) for r in group } for group in sets))
        if common:
            rows = list({r['entry_id']: r for group in sets for r in group if _key(r) in common}.values())
            match_mode = 'same_thread'
        else:
            rows = list({r['entry_id']: r for group in sets for r in group}.values())
            match_mode = 'any_term'
    if args.query and not groups:
        # Punctuation-only/code substrings still use the preserved trigram rail.
        if len(args.query) < 3:
            rows = []
        else:
            extra = 'e.entry_id IN (SELECT rowid FROM trace_fts WHERE trace_fts MATCH ?)'
            rows = _candidates(conn, [*clauses, extra], [*params, store.fts_match(args.query)], '')
    now = time.time()
    for row in [*rows, *titles]:
        row['score'] = -row['relevance'] * _decay(row['ts'], now, half_life)
    common_result = dict(query=args.query, scope=store.scope(args), match_mode=match_mode,
                         short_query_scan=False, source_scan=False, source_bytes_read=0, stale=0,
                         coverage='v5 CJK/word FTS + BM25 × recency; materialized I/O previews')
    if match_mode != 'same_entry':
        common_result['fallback'] = dict(reason='same-entry AND matched 0', mode=match_mode,
                                         terms=args.query.split(), skipped_short_terms=[])
    if thread_mode:
        result = _threads(conn, args, store, rows, titles)
    else:
        result = _entries(conn, args, store, rows)
    return dict(common_result, **result, search_seconds=round(time.monotonic() - started, 6))


def _order(row, args):
    if getattr(args, 'sort', 'relevance') == 'recent' or not args.query:
        return row['ts'], row['entry_id']
    return row['score'], row['ts'], row['entry_id']


def _entries(conn, args, store, rows):
    hits = []
    for candidate in sorted(rows, key=lambda r: _order(r, args), reverse=True)[:args.limit]:
        row = conn.execute(store.THREAD_SELECT + ' WHERE e.entry_id=?', (candidate['entry_id'],)).fetchone()
        hits.append(dict(entry_id=row['entry_id'], ts=row['ts'], profile=row['profile'],
                         channel=row['channel_id'], conversation=row['conversation_id'], engine=row['engine'],
                         step=row['step_index'], role=row['role'], tool=row['tool_name'], sampled=bool(row['sampled']),
                         snippet=store.snippet(row['preview'] or '[tool/body match; use trace-search show ' + str(row['entry_id']) + ']', args.query),
                         score=candidate['score']))
        if row['role'] == 'user':
            hits[-1].update(input_source=row['input_source'] or 'user', actor=row['actor'] or '',
                            is_owner=bool(row['is_owner']), source_ref=row['source_ref'] or '',
                            speaker=store.projector.speaker_label(dict(kind='user',
                                input_source=row['input_source'], actor=row['actor'], is_owner=row['is_owner'])))
    return dict(total=len(rows), hits=hits, facets={}, excluded_classifier_files=0)


def _threads(conn, args, store, rows, titles):
    grouped = {}
    entry_hits = {}
    for row in rows:
        entry_hits.setdefault(_key(row), set()).add(row['entry_id'])
    for row in [*rows, *titles]:
        group = grouped.setdefault(_key(row), {})
        prior = group.get(row['entry_id'])
        if prior is None or row['score'] > prior['score']:
            group[row['entry_id']] = row
    ranked = sorted(grouped.items(), key=lambda item: max(_order(r, args) for r in item[1].values()), reverse=True)
    cards = []
    expanded = []
    expand_left = getattr(args, 'expand', 0)
    for key, candidates in ranked[:args.limit]:
        best = max(candidates.values(), key=lambda r: _order(r, args))
        meta = conn.execute('SELECT * FROM indexed_files WHERE file_id=?', (best['file_id'],)).fetchone()
        if meta['session_id']:
            condition, values = 'f.session_id=?', (meta['session_id'],)
        else:
            condition, values = "f.engine=? AND f.conversation_id=? AND coalesce(f.session_id,'')=''", (meta['engine'], meta['conversation_id'])
        # All projection data is resident in SQLite. No native source is opened.
        # Force the selective session/conversation lookup before the role
        # index, which otherwise scans every user entry for each result card.
        select = store.THREAD_SELECT.replace('FROM trace_entries e JOIN indexed_files f USING(file_id)',
                                             'FROM indexed_files f CROSS JOIN trace_entries e ON e.file_id=f.file_id')
        io_rows = list(conn.execute(select + ' WHERE ' + condition +
            " AND e.role IN ('user','assistant','final') AND e.entry_type!='commentary'"
            ' ORDER BY e.ts,e.byte_offset,e.item_index,f.conversation_id,e.entry_id', values))
        turns = {}
        turn = 0
        for row in io_rows:
            if row['role'] == 'user':
                turn += 1
            turns[row['entry_id']] = turn
        by_id = {r['entry_id']: r for r in io_rows}
        representatives = {}
        for candidate in sorted(candidates.values(), key=lambda r: _order(r, args), reverse=True):
            row = by_id.get(candidate['entry_id'])
            if row:
                representatives.setdefault('user' if row['role'] == 'user' else 'final', row)
        excerpts = [dict(entry_id=r['entry_id'], role='user' if r['role'] == 'user' else 'final',
                         ts=r['ts'], turn=turns[r['entry_id']], text=store.snippet(r['preview'], args.query))
                    for r in representatives.values()]
        first = next((r for r in io_rows if r['role'] == 'user' and r['preview']), None)
        final = next((r for r in reversed(io_rows) if r['role'] != 'user' and r['preview']
                      and r['preview'] != '[[cortex:no-reply]]'), None)
        selected_turns = set()
        for hit in excerpts:
            t = hit['turn']
            if not expand_left or t in selected_turns:
                continue
            selected_turns.add(t)
            expand_left -= 1
            matched = [r for r in io_rows if turns[r['entry_id']] == t]
            question = next((r['preview'] for r in matched if r['role'] == 'user'), '')
            answer = next((r['preview'] for r in reversed(matched) if r['role'] != 'user' and r['preview']
                           and r['preview'] != '[[cortex:no-reply]]'), '')
            expanded.append(dict(thread_key=key, turn=t, entry_id=hit['entry_id'], question=question, answer=answer))
        file_refs = [dict(r) for r in conn.execute('SELECT repo_key,relpath,op,hits,last_ts FROM session_files WHERE file_id=? ORDER BY last_ts DESC', (meta['file_id'],))]
        cards.append(dict(thread_key=key, session_id=meta['session_id'], thread_ts=meta['thread_ts'],
            conversation_id=meta['conversation_id'], profile=meta['profile'], channel_id=meta['channel_id'],
            origin=meta['origin'], trust_scope=meta['trust_scope'], title=meta['title'], repo_key=meta['repo_key'],
            min_ts=io_rows[0]['ts'] if io_rows else '', max_ts=io_rows[-1]['ts'] if io_rows else '',
            max_hit_ts=max(r['ts'] for r in candidates.values()), hit_count=len(entry_hits.get(key, ())),
            score=best['score'], title_hit=any(r.get('title_hit') for r in candidates.values()),
            first_user=first['preview'][:140] if first else '', first_user_entry_id=first['entry_id'] if first else None,
            matched_excerpts=excerpts, latest_final=dict(entry_id=final['entry_id'],text=final['preview'][:160],ts=final['ts']) if final else None,
            files=file_refs, view_command=store.thread_view_command(meta['session_id'],meta['conversation_id'],excerpts),
            turns_command='trace-view ' + (meta['session_id'] or meta['conversation_id']) + ' --preset io --turns'))
    return dict(total=len(grouped), threads=cards, expanded=expanded)
