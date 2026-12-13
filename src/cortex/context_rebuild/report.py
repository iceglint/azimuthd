"""Read continuation decisions and join retained native usage on demand."""
from cortex import paths
import json
from pathlib import Path
import sqlite3
import sys


def rows(db, session_id=None, since=None):
    with sqlite3.connect(Path(db).resolve().as_uri()+'?mode=ro', uri=True) as con:
        con.row_factory = sqlite3.Row
        if 'context_decision' not in {r[1] for r in con.execute('PRAGMA table_info(turns)')}:
            return []
        query = 'SELECT turn_id,session_id,native_session_id,started,finished,state,context_decision FROM turns WHERE context_decision IS NOT NULL'
        values = []
        if session_id:
            query += ' AND session_id=?'; values.append(session_id)
        if since is not None:
            query += ' AND started>=?'; values.append(since)
        return [{**{k:r[k] for k in r.keys() if k!='context_decision'},
                 'context':json.loads(r['context_decision'])}
                for r in con.execute(query+' ORDER BY started,turn_id', values)]


def native_usage(db, session_id, native_id, *, session=None,
                 retrieval_root=str(paths.service_tools() / 'local-retrieval')):
    """Join retained receipts through the original attempt's isolated harness home."""
    from cortex.contracts import session_from_dict
    from .native import native_home

    if retrieval_root not in sys.path:
        sys.path.insert(0, retrieval_root)
    import cache_reuse
    from native_compaction import find_native

    recorded = None
    if str(db) != ':memory:' and Path(db).is_file():
        with sqlite3.connect(Path(db).resolve().as_uri()+'?mode=ro', uri=True) as con:
            if session is None:
                row = con.execute('SELECT data FROM sessions WHERE session_id=?', (session_id,)).fetchone()
                if row:
                    session = session_from_dict(json.loads(row[0]))
            if 'context_decision' in {r[1] for r in con.execute('PRAGMA table_info(turns)')}:
                rows = con.execute(
                    "SELECT context_decision FROM turns WHERE session_id=? AND native_session_id=? "
                    "AND context_decision IS NOT NULL ORDER BY started DESC", (session_id, native_id))
                for row in rows:
                    try:
                        source = json.loads(row[0]).get('native_telemetry_source') or {}
                    except (AttributeError, ValueError):
                        continue
                    if source.get('native_id') == native_id and source.get('engine') and source.get('home'):
                        recorded = source['engine'], Path(source['home'])
                        break
    if session is None:
        return []
    engine, root = recorded or (session.harness, native_home(session))
    path, agy_db = find_native(engine, root, native_id)
    if engine == 'codex':
        calls = cache_reuse.codex_metadata(path, native_id)
    elif engine == 'dsh':
        calls = cache_reuse.dsh_metadata(path)
    else:
        from agy_cache_check import load_probe, PROBE
        calls = cache_reuse.agy_metadata(agy_db, native_id, load_probe(PROBE))
    return [{k: call.get(k) for k in
             ('sid','rid','turn','step','model','provider','start','finished','at','inp','cached','out','ttft','source')}
            for call in sorted(calls, key=lambda x: x['at'])]


def with_usage(records, db, *, reader=native_usage):
    # Check against every retained Core turn, not only the report's date filter.
    intervals = records
    if Path(db).is_file():
        with sqlite3.connect(Path(db).resolve().as_uri()+'?mode=ro', uri=True) as con:
            con.row_factory = sqlite3.Row
            has_context = 'context_decision' in {r[1] for r in con.execute('PRAGMA table_info(turns)')}
            field = 'context_decision' if has_context else 'NULL AS context_decision'
            intervals = [{**dict(r), 'context':json.loads(r['context_decision'] or '{}')}
                for r in con.execute('SELECT native_session_id,started,finished,'+field+' FROM turns')]
    def identities(row):
        return {n for n in [row.get('native_session_id'),
            *(a.get('native_id') for a in row.get('context',{}).get('attempts',[]))] if n}
    cache = {}
    def read(sid, native):
        if not native:
            return [], 'no native identity'
        if (sid, native) not in cache:
            try:cache[(sid, native)] = (reader(db, sid, native), None)
            except Exception as exc:cache[(sid, native)] = ([], str(exc))
        return cache[(sid, native)]
    out = []
    for row in records:
        row = dict(row); c = row['context']; end = row['finished']
        current = {}; errors = []
        for native in identities(row):
            calls, error = read(row['session_id'], native)
            if error:errors.append(error)
            for call in calls:
                current[(native,call['rid'])] = {**call,'native_id':native}
        error = '; '.join(errors) or None
        # Completed response receipts falling inside this Core turn. Failed or
        # running turns remain distinguishable; missing counters are never zero.
        selected = sorted((r for r in current.values() if r['at'] >= row['started'] and (end is None or r['at'] <= end)),key=lambda r:r['at'])
        ambiguous = any(sum(1 for other in intervals if r['native_id'] in identities(other)
            and other['started']<=r['at'] and (other['finished'] is None or r['at']<=other['finished']))!=1
            for r in selected)
        if ambiguous:
            selected=[];error='ambiguous native response / Core turn interval association'
        old, old_error = read(row['session_id'], c.get('old_native'))
        prior = [r for r in old if (r.get('finished') or r['at']) < row['started']]
        first = selected[0] if selected else None
        prev = prior[-1] if prior else None
        inp = sum(r['inp'] for r in selected) if selected and all(r.get('inp') is not None for r in selected) else None
        cached = sum(r['cached'] for r in selected) if selected and all(r.get('cached') is not None for r in selected) else None
        row['measurement'] = dict(calls=len(selected) if selected else None, first=first, previous=prev,
            responses=selected,
            association='native_identity_and_unique_core_interval' if selected else 'unknown',
            input_tokens=inp, cached_tokens=cached,
            weighted_cache_ratio=cached/inp if inp and cached is not None else None,
            input_change=(first['inp']-prev['inp']) if first and prev and first.get('inp') is not None and prev.get('inp') is not None else None,
            native_idle_seconds=(first['start']-prev['finished']) if first and prev and first.get('start') and prev.get('finished') else None,
            turn_seconds=(end-row['started']) if end else None,
            first_response_seconds=(first['finished']-row['started']) if first and first.get('finished') else None,
            source_error=error, previous_source_error=old_error)
        out.append(row)
    return out
