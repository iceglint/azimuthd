"""0-LLM effective tail status and armed wakeups inspector for trace-view."""
from azimuthd.tools.process.environment import env_value
from contextlib import nullcontext
from datetime import datetime, timezone
import json
import os
from pathlib import Path
import shlex
import sqlite3
import time

from azimuthd.tools.inspection import cli_projector as projector
from azimuthd.tools.history import trace_search as store
from azimuthd.tools.history import trace_view as tv

NO_REPLY_TOKEN = '[[cortex:no-reply]]'
_SYSTEM_DISPLAY_PREFIXES = ('thread-runtime:', 'mem-pressure:', 'tool-oom:', 'worker-lost:', 'control:', 'fallback-notice:')
_SYSTEM_C2C_PREFIXES = ('parent-memory_deferred:', 'parent-tool_oom:')


def _iso_utc(ts):
    if not isinstance(ts, (int, float)):
        return None
    return datetime.fromtimestamp(float(ts), timezone.utc).strftime('%Y-%m-%dT%H:%M:%SZ')


def _iso_to_epoch(text):
    if not text:
        return 0.0
    try:
        return datetime.fromisoformat(str(text).replace('Z', '+00:00')).timestamp()
    except ValueError:
        return 0.0


def _fmt_duration(seconds):
    if seconds is None:
        return '-'
    s = float(seconds)
    if abs(s) < 120.0:
        return f'{s:.1f}s'
    if abs(s) < 7200.0:
        return f'{s / 60.0:.1f}m'
    return f'{s / 3600.0:.1f}h'


def truncate_utf8(text, max_bytes):
    raw = text.encode('utf-8')
    total = len(raw)
    if not max_bytes or max_bytes <= 0 or total <= max_bytes:
        return text, total, False
    suffix = '\n...[truncated]'
    suffix_bytes = len(suffix.encode('utf-8'))
    if max_bytes <= suffix_bytes:
        return raw[:max_bytes].decode('utf-8', errors='ignore'), total, True
    cut = raw[:max_bytes - suffix_bytes].decode('utf-8', errors='ignore').rstrip()
    return cut + suffix, total, True


def _table_exists(conn, table_name):
    return conn.execute(
        "SELECT 1 FROM sqlite_master WHERE type='table' AND name=?", (table_name,)
    ).fetchone() is not None


def _table_columns(conn, table_name):
    if not _table_exists(conn, table_name):
        return set()
    return {str(r['name']) for r in conn.execute(f'PRAGMA table_info({table_name})').fetchall()}


def _is_silent_text(text):
    s = str(text or '').strip()
    return not s or s == NO_REPLY_TOKEN


def extract_parts_text(parts, *, strip_c2c_banner=False):
    if not isinstance(parts, list):
        return ''
    chunks = []
    for p in parts:
        if not isinstance(p, dict):
            continue
        txt = str(p.get('text') or '').strip()
        if not txt:
            continue
        if strip_c2c_banner:
            txt = projector.strip_c2c_banner(txt)
            if not txt:
                continue
        chunks.append(txt)
    return '\n\n'.join(chunks).strip()


def _parse_json_obj(raw, default=None):
    if not raw:
        return {} if default is None else default
    try:
        v = json.loads(raw)
        return v if isinstance(v, dict) else ({} if default is None else default)
    except (TypeError, ValueError):
        return {} if default is None else default


def _parse_json_any(raw, default=None):
    if not raw:
        return default
    try:
        return json.loads(raw)
    except (TypeError, ValueError):
        return default


def _channel_profile_name(channel_id, platform=None, workspace=None):
    if channel_id:
        try:
            profiles = json.loads(store.preference_file().read_text()).get('profiles', {})
            meta = profiles.get(channel_id)
            if isinstance(meta, dict) and meta.get('name'):
                return str(meta['name'])
        except (OSError, ValueError, AttributeError):
            pass
    if platform == 'qq' and workspace:
        return Path(workspace).name
    return channel_id or 'unmapped'


def _format_delivery_target(target):
    if isinstance(target, dict):
        parts = [str(target.get(k)) for k in ('platform', 'channel', 'thread') if target.get(k)]
        if parts:
            return ':'.join(parts)
    return str(target or '')


def _session_exists_in_core(conn, sid):
    for table, col in (
        ('sessions', 'session_id'),
        ('turns', 'session_id'),
        ('wakeups', 'session_id'),
        ('deliveries', 'source_session'),
    ):
        if col in _table_columns(conn, table):
            if conn.execute(f'SELECT 1 FROM {table} WHERE {col}=? LIMIT 1', (sid,)).fetchone():
                return True
    return False


def resolve_status_target(a):
    """Resolve (session_id, conversation_id, metas_or_None) for --status without full scans."""
    core_path = Path(a.core)
    if a.path:
        maps = store.origin_maps(a.core)
        p = Path(a.path).expanduser().resolve()
        engine = a.engine or tv.sources.infer_engine(p)
        meta = store.identify(p, engine, maps)
        return meta.get('session_id') or None, meta.get('conversation_id'), [meta]

    if a.session:
        if core_path.exists():
            with store.ro(a.core) as c:
                if _session_exists_in_core(c, a.session):
                    return a.session, None, None
        maps = store.origin_maps(a.core)
        if any(meta.get('session_id') == a.session for meta in maps.values()):
            return a.session, None, None
        raise ValueError('unknown Cortex/legacy session: ' + a.session)

    if a.native:
        if core_path.exists():
            with store.ro(a.core) as c:
                if _session_exists_in_core(c, a.native):
                    return a.native, None, None
                if 'native_session_id' in _table_columns(c, 'turns'):
                    r = c.execute(
                        'SELECT session_id FROM turns WHERE native_session_id=? ORDER BY started DESC LIMIT 1',
                        (a.native,),
                    ).fetchone()
                    if r and r['session_id']:
                        return r['session_id'], a.native, None
        maps = store.origin_maps(a.core)
        if any(meta.get('session_id') == a.native for meta in maps.values()):
            return a.native, None, None
        meta = maps.get(a.native)
        if meta and meta.get('session_id'):
            return meta['session_id'], a.native, None
        idx = tv._indexed_map(a.db)
        lpaths = tv._live_paths_for_ids(a, {a.native}, maps, idx)
        if not lpaths:
            raise tv._missing_sources(a, {a.native}, maps)
        return None, a.native, list(lpaths.values())

    if a.conversation:
        if core_path.exists():
            with store.ro(a.core) as c:
                if 'native_session_id' in _table_columns(c, 'turns'):
                    r = c.execute(
                        'SELECT session_id FROM turns WHERE native_session_id=? ORDER BY started DESC LIMIT 1',
                        (a.conversation,),
                    ).fetchone()
                    if r and r['session_id']:
                        return r['session_id'], a.conversation, None
        maps = store.origin_maps(a.core)
        meta = maps.get(a.conversation)
        if meta and meta.get('session_id'):
            return meta['session_id'], a.conversation, None
        idx = tv._indexed_map(a.db)
        lpaths = tv._live_paths_for_ids(a, {a.conversation}, maps, idx)
        if not lpaths:
            raise tv._missing_sources(a, {a.conversation}, maps)
        return None, a.conversation, list(lpaths.values())

    channel = a.channel
    if not channel and (a.prev or a.latest or a.main):
        channel = tv.infer_channel(a.core, a.exclude_session)
    if channel:
        rows = tv._channel_rows(a.core, channel)
        if not rows:
            raise ValueError('no sessions found for channel: ' + channel)
        if a.main:
            selected = [r for r in rows if tv._session_type(r) in ('main', 'persistent')]
            if not selected:
                raise ValueError('no main session for channel ' + channel + '; use --list or --latest')
            return selected[0]['session_id'], None, None
        self_sid = (a.exclude_session or env_value('AZIMUTH_SESSION_ID', '')).strip()
        in_channel = bool(self_sid and any(r['session_id'] == self_sid for r in rows))
        wanted = a.offset + (1 if a.prev and not in_channel else 0)
        armed_sids = set()
        with store.ro(a.core) as c:
            if _table_exists(c, 'wakeups'):
                armed_sids = {r['session_id'] for r in c.execute("SELECT DISTINCT session_id FROM wakeups WHERE state='armed'")}
        maps = None
        idx = None
        matched = 0
        for r in rows:
            sid = r['session_id']
            if a.prev and in_channel and sid == self_sid:
                continue
            active = int(r['turn_count'] or 0) > 0 or sid in armed_sids
            if not active:
                if maps is None:
                    maps = store.origin_maps(a.core)
                    idx = tv._indexed_map(a.db)
                if tv._live_paths_for_ids(a, tv.native_ids(a.core, sid), maps, idx):
                    active = True
            if not active:
                continue
            if matched == wanted:
                return sid, None, None
            matched += 1
        available = max(0, matched - (1 if a.prev and not in_channel else 0))
        raise ValueError(f'offset {a.offset} out of range for channel {channel} ({available} available); use --list')
    raise ValueError('unable to resolve target session for --status')


def _native_effective_reply(a, session_id, conversation_id, metas):
    """Fallback: scan live native traces (preset=io) for the latest non-silent final reply."""
    if metas is None:
        maps = store.origin_maps(a.core)
        idx = tv._indexed_map(a.db)
        ids = set()
        if conversation_id:
            ids.add(conversation_id)
        if session_id:
            try:
                ids.update(tv.native_ids(a.core, session_id))
            except (ValueError, sqlite3.Error, OSError):
                pass
        if not ids:
            return None, 0, []
        lpaths = tv._live_paths_for_ids(a, ids, maps, idx)
        metas = list(lpaths.values())
    if not metas:
        return None, 0, []
    policy = projector.ProjectionPolicy.build('io')
    finals = []
    counter = 0
    for meta in metas:
        try:
            for event in projector.scan_events(meta['path'], meta['engine'], policy):
                if event.get('kind') != 'final':
                    continue
                card = projector.project(event, policy)
                if not card:
                    continue
                counter += 1
                finals.append(((event.get('ts', ''), event['byte_offset'], event.get('item_index', 0)), counter, card, meta, event))
        except (OSError, ValueError):
            continue
    finals.sort(key=lambda x: (x[0], x[1]))
    skipped = 0
    for _, _, card, meta, event in reversed(finals):
        txt = str(card.get('text') or '').strip()
        if _is_silent_text(txt):
            skipped += 1
            continue
        ts = event.get('ts', '')
        return {
            'source': 'native_trace',
            'turn_id': None,
            'delivery_id': None,
            'target': None,
            'ts': ts or None,
            'timestamp': _iso_to_epoch(ts),
            'engine': meta.get('engine'),
            'conversation_id': meta.get('conversation_id'),
            'path': meta.get('path'),
            'byte_offset': event.get('byte_offset'),
            'byte_len': event.get('byte_len'),
            'text': txt,
        }, skipped, metas
    return None, skipped, metas


def _load_armed_wakeups(conn, session_id, now_ts):
    if not _table_exists(conn, 'wakeups'):
        return []
    wcols = _table_columns(conn, 'wakeups')
    sel_cols = ['wakeup_id', 'request_key', 'kind', 'state', 'spec', 'runtime_state', 'due_at']
    for opt in ('created_at', 'updated_at'):
        if opt in wcols:
            sel_cols.append(opt)
    order = 'ORDER BY due_at ASC' + (', created_at ASC' if 'created_at' in wcols else '')
    rows = conn.execute(
        f"SELECT {', '.join(sel_cols)} FROM wakeups WHERE session_id=? AND state='armed' {order}",
        (session_id,),
    ).fetchall()
    out = []
    for r in rows:
        spec = _parse_json_obj(r['spec'])
        rt = _parse_json_obj(r['runtime_state'])
        kind = str(r['kind'] or '')
        if kind == 'systemd_unit':
            target = str(spec.get('unit') or spec.get('job_name') or '')
        elif kind == 'child_session':
            ws = str(spec.get('watch_session') or '')
            lbl = str(spec.get('label') or '')
            target = f'{lbl} ({ws})' if lbl and ws and lbl != ws else (ws or lbl)
        elif kind == 'timer':
            msg = ' '.join(str(spec.get('message') or '').split())
            target = msg[:180] + ('...' if len(msg) > 180 else '')
        else:
            target = str(spec.get('target') or spec.get('unit') or spec.get('watch_session') or '')
        due_at = float(r['due_at']) if r['due_at'] is not None else None
        last_prog = float(rt['last_progress_at']) if isinstance(rt.get('last_progress_at'), (int, float)) else None
        eta_epoch = float(rt['eta_epoch']) if isinstance(rt.get('eta_epoch'), (int, float)) else None
        out.append({
            'wakeup_id': r['wakeup_id'],
            'request_key': r['request_key'],
            'kind': kind,
            'target': target,
            'note': str(spec.get('note') or ''),
            'eta_seconds': spec.get('eta_seconds'),
            'eta_in_seconds': round(eta_epoch - now_ts, 1) if eta_epoch is not None else None,
            'due_at': _iso_utc(due_at),
            'due_in_seconds': round(due_at - now_ts, 1) if due_at is not None else None,
            'last_progress_at': _iso_utc(last_prog),
            'last_progress_age_seconds': round(max(0.0, now_ts - last_prog), 1) if last_prog is not None else None,
            'seen_active': rt.get('seen_active'),
            'stall_alerted': rt.get('stall_alerted_for_fingerprint'),
            'progress_fingerprint': rt.get('progress_fingerprint'),
        })
    return out


def _delivery_candidate(row, *, source, has_state, has_target, strip_c2c_banner=False):
    txt = extract_parts_text(_parse_json_any(row['parts'], []), strip_c2c_banner=strip_c2c_banner)
    if _is_silent_text(txt) or (source=='display_delivery' and txt.startswith('⚠️ 自动降级：')
                                and '本任务已改用 ' in txt.splitlines()[0]):
        return None
    ts_val = float(row['created'] or 0.0)
    return {
        'source': source,
        'turn_id': None,
        'delivery_id': row['delivery_id'],
        'state': row['state'] if has_state else None,
        'target': _parse_json_any(row['target'], row['target']) if has_target else None,
        'ts': _iso_utc(ts_val),
        'timestamp': ts_val,
        'text': txt,
    }


def inspect_session_status(a, session_id, conversation_id=None, metas=None, now=None, *, conn=None, core_only=False):
    """Build 0-LLM effective tail & armed wakeups status snapshot for a session."""
    now_ts = time.time() if now is None else float(now)
    max_bytes = 0 if core_only else a.max_bytes or 0
    meta_info = {
        'session_id': session_id,
        'channel': None,
        'platform': None,
        'profile': None,
        'harness': None,
        'workspace': None,
        'session_type': None,
        'native_session_id': conversation_id,
    }
    latest_turn = None
    turn_count = 0
    armed_wakeups = []
    last_effective_reply = None
    last_c2c_delivery = None
    last_display_delivery = None
    skipped_silent_turns = 0

    core_path = Path(a.core)
    if session_id and core_path.exists():
        with (nullcontext(conn) if conn is not None else store.ro(a.core)) as c:
            if _table_exists(c, 'sessions'):
                srow = c.execute('SELECT data FROM sessions WHERE session_id=?', (session_id,)).fetchone()
                if srow and srow['data']:
                    sdata = _parse_json_obj(srow['data'])
                    target = sdata.get('target') if isinstance(sdata.get('target'), dict) else {}
                    cfg = sdata.get('config') if isinstance(sdata.get('config'), dict) else {}
                    meta_info['platform'] = target.get('platform')
                    meta_info['channel'] = target.get('channel')
                    meta_info['workspace'] = sdata.get('workspace')
                    meta_info['harness'] = sdata.get('harness')
                    meta_info['native_session_id'] = sdata.get('native_session_id') or conversation_id
                    if not core_only:
                        meta_info['profile'] = _channel_profile_name(
                            meta_info['channel'], meta_info['platform'], meta_info['workspace']
                        )
                    meta_info['session_type'] = tv._session_type({
                        'observation': cfg.get('observation'),
                        'platform': target.get('platform'),
                        'ephemeral': cfg.get('ephemeral'),
                        'thread': target.get('thread'),
                    })

            armed_wakeups = _load_armed_wakeups(c, session_id, now_ts)

            tcols = _table_columns(c, 'turns')
            trows = []
            if tcols:
                turn_count = int(c.execute('SELECT COUNT(*) FROM turns WHERE session_id=?', (session_id,)).fetchone()[0] or 0)
                has_result = 'result' in tcols
                has_native = 'native_session_id' in tcols
                qcols = ['turn_id', 'state', 'started', 'finished']
                if has_native:
                    qcols.append('native_session_id')
                if has_result:
                    qcols.append('result')
                trows = c.execute(
                    f"SELECT {', '.join(qcols)} FROM turns WHERE session_id=? ORDER BY started DESC, rowid DESC LIMIT 40",
                    (session_id,),
                ).fetchall()
                if trows:
                    lt = trows[0]
                    lt_state = str(lt['state'] or 'unknown')
                    lt_started = float(lt['started']) if isinstance(lt['started'], (int, float)) else None
                    lt_finished = float(lt['finished']) if isinstance(lt['finished'], (int, float)) else None
                    if has_native and lt['native_session_id'] and not meta_info['native_session_id']:
                        meta_info['native_session_id'] = lt['native_session_id']
                    latest_turn = {
                        'turn_id': lt['turn_id'],
                        'state': lt_state,
                        'started': _iso_utc(lt_started),
                        'finished': _iso_utc(lt_finished),
                        'idle_seconds': round(max(0.0, now_ts - lt_finished), 1) if lt_state != 'running' and lt_finished is not None else None,
                        'running_seconds': round(max(0.0, now_ts - lt_started), 1) if lt_state == 'running' and lt_started is not None else None,
                    }

            dcols = _table_columns(c, 'deliveries')
            has_deliveries = {'delivery_id', 'source_session', 'mode', 'parts', 'created'}.issubset(dcols)
            has_d_rk = 'request_key' in dcols
            has_d_state = 'state' in dcols
            has_d_target = 'target' in dcols

            turn_deliveries = {}
            if has_deliveries and has_d_rk and trows:
                rks = [f"turn:{r['turn_id']}" for r in trows if r['turn_id']]
                if rks:
                    ph = ','.join('?' for _ in rks)
                    sel = ['delivery_id', 'request_key', 'parts', 'created']
                    if has_d_state:
                        sel.append('state')
                    if has_d_target:
                        sel.append('target')
                    for dr in c.execute(
                        f"SELECT {', '.join(sel)} FROM deliveries WHERE source_session=? AND mode='display' AND request_key IN ({ph}) ORDER BY created DESC",
                        [session_id, *rks],
                    ).fetchall():
                        turn_deliveries.setdefault(dr['request_key'], dr)

            inbox_disps = {}
            icols = _table_columns(c, 'inbox')
            if {'turn_id', 'disposition'}.issubset(icols) and trows:
                tids = [r['turn_id'] for r in trows if r['turn_id']]
                if tids:
                    ph = ','.join('?' for _ in tids)
                    for ir in c.execute(
                        f"SELECT turn_id,disposition FROM inbox WHERE turn_id IN ({ph}) AND disposition IS NOT NULL",
                        tids,
                    ).fetchall():
                        inbox_disps.setdefault(ir['turn_id'], set()).add(str(ir['disposition']))

            for r in trows:
                if str(r['state'] or '') == 'running':
                    continue
                raw_res = r['result'] if 'result' in r.keys() else None
                if raw_res:
                    res_obj = _parse_json_any(raw_res, {'text': str(raw_res)})
                    if isinstance(res_obj, dict) and res_obj.get('disposition') == 'no_reply':
                        skipped_silent_turns += 1
                        continue
                    if isinstance(res_obj, dict) and 'parts' in res_obj:
                        txt = extract_parts_text(res_obj.get('parts'))
                    elif isinstance(res_obj, dict):
                        txt = str(res_obj.get('text') or '').strip()
                    else:
                        txt = str(res_obj or '').strip()
                    if not _is_silent_text(txt):
                        ts_val = float(r['finished'] or r['started'] or 0.0)
                        last_effective_reply = {
                            'source': 'turn_result',
                            'turn_id': r['turn_id'],
                            'delivery_id': None,
                            'target': None,
                            'ts': _iso_utc(ts_val),
                            'timestamp': ts_val,
                            'text': txt,
                        }
                        break
                    td = turn_deliveries.get(f"turn:{r['turn_id']}")
                    if td:
                        cand = _delivery_candidate(td, source='turn_delivery', has_state=has_d_state, has_target=has_d_target)
                        if cand is not None:
                            cand['turn_id'] = r['turn_id']
                            last_effective_reply = cand
                            break
                    if not (isinstance(res_obj, dict) and res_obj.get('disposition') == 'reply'):
                        skipped_silent_turns += 1
                    continue

                # turns.result pruned/NULL: inspect retained turn:<turn_id> delivery and inbox.disposition.
                td = turn_deliveries.get(f"turn:{r['turn_id']}")
                if td:
                    cand = _delivery_candidate(td, source='turn_delivery', has_state=has_d_state, has_target=has_d_target)
                    if cand is not None:
                        cand['turn_id'] = r['turn_id']
                        last_effective_reply = cand
                        break
                disps = inbox_disps.get(r['turn_id'], set())
                if 'no_reply' in disps and 'reply' not in disps:
                    skipped_silent_turns += 1
                    continue

            if has_deliveries:
                sel = ['delivery_id', 'parts', 'created']
                if has_d_rk:
                    sel.append('request_key')
                if has_d_state:
                    sel.append('state')
                if has_d_target:
                    sel.append('target')
                for dr in c.execute(
                    f"SELECT {', '.join(sel)} FROM deliveries WHERE source_session=? AND mode='c2c' ORDER BY created DESC LIMIT 15",
                    (session_id,),
                ).fetchall():
                    rk = str(dr['request_key'] or '') if has_d_rk else ''
                    if rk.startswith(_SYSTEM_C2C_PREFIXES):
                        continue
                    cand = _delivery_candidate(
                        dr, source='c2c_delivery', has_state=has_d_state, has_target=has_d_target, strip_c2c_banner=True
                    )
                    if cand is not None:
                        last_c2c_delivery = cand
                        break

                for dr in c.execute(
                    f"SELECT {', '.join(sel)} FROM deliveries WHERE source_session=? AND mode='display' ORDER BY created DESC LIMIT 20",
                    (session_id,),
                ).fetchall():
                    rk = str(dr['request_key'] or '') if has_d_rk else ''
                    if rk.startswith('turn:') or rk.startswith(_SYSTEM_DISPLAY_PREFIXES):
                        continue
                    cand = _delivery_candidate(dr, source='display_delivery', has_state=has_d_state, has_target=has_d_target)
                    if cand is not None:
                        last_display_delivery = cand
                        break

    used_metas = list(metas) if metas else []
    if not core_only and last_effective_reply is None and last_c2c_delivery is None and last_display_delivery is None:
        native_reply, native_skipped, resolved_metas = _native_effective_reply(a, session_id, conversation_id, metas)
        if resolved_metas:
            used_metas = resolved_metas
        if native_reply is not None:
            last_effective_reply = native_reply
        if skipped_silent_turns == 0 and native_skipped > 0:
            skipped_silent_turns = native_skipped
    if used_metas:
        m0 = used_metas[0]
        meta_info['channel'] = meta_info['channel'] or m0.get('channel_id') or None
        meta_info['profile'] = meta_info['profile'] or m0.get('profile') or None
        meta_info['harness'] = meta_info['harness'] or m0.get('engine') or None
        meta_info['workspace'] = meta_info['workspace'] or m0.get('workspace') or None
        meta_info['native_session_id'] = meta_info['native_session_id'] or m0.get('conversation_id') or None

    explicit_best = None
    for cand in (last_c2c_delivery, last_display_delivery):
        if cand is None:
            continue
        if explicit_best is None or cand['timestamp'] > explicit_best['timestamp']:
            explicit_best = cand

    primary = last_effective_reply
    if primary is None:
        primary = explicit_best
    elif explicit_best is not None and explicit_best['timestamp'] > primary['timestamp'] and (
        skipped_silent_turns > 0 or explicit_best['timestamp'] > primary['timestamp'] + 120.0
    ):
        primary = explicit_best

    latest_state = latest_turn['state'] if latest_turn else None
    if latest_state == 'running':
        tail_status = 'RUNNING'
    elif armed_wakeups:
        tail_status = 'WAITING_WAKEUPS'
    elif latest_state in ('failed', 'error', 'cancelled', 'interrupted'):
        tail_status = 'FAILED'
    elif latest_state == 'completed':
        tail_status = 'COMPLETED'
    else:
        tail_status = 'UNKNOWN'

    primary_text = ''
    primary_total_bytes = 0
    primary_truncated = False
    if primary is not None:
        primary_text, primary_total_bytes, primary_truncated = truncate_utf8(primary['text'], max_bytes)

    c2c_summary = None
    if last_c2c_delivery is not None:
        c2c_summary = {
            'delivery_id': last_c2c_delivery['delivery_id'],
            'state': last_c2c_delivery.get('state'),
            'target': last_c2c_delivery.get('target'),
            'ts': last_c2c_delivery.get('ts'),
            'timestamp': last_c2c_delivery.get('timestamp'),
            'total_bytes': len(last_c2c_delivery['text'].encode('utf-8')),
        }

    return {
        'kind': 'status_view',
        **meta_info,
        'tail_status': tail_status,
        'latest_turn': latest_turn,
        'turn_count': turn_count,
        'armed_wakeups': armed_wakeups,
        'skipped_silent_turns': skipped_silent_turns,
        'primary_source': primary['source'] if primary else None,
        'primary_ts': primary.get('ts') if primary else None,
        'primary_timestamp': primary.get('timestamp') if primary else None,
        'primary_turn_id': primary.get('turn_id') if primary else None,
        'primary_delivery_id': primary.get('delivery_id') if primary else None,
        'primary_target': primary.get('target') if primary else None,
        'primary_total_bytes': primary_total_bytes,
        'primary_truncated': primary_truncated,
        'primary_text': primary_text,
        'last_c2c_delivery': c2c_summary,
        'sources': used_metas,
    }


def render_status_view(rec, a):
    if a.json:
        print(json.dumps(rec, ensure_ascii=False))
        return
    hdr_prof = f"{rec['profile'] or 'unmapped'}/{rec['channel'] or '-'}"
    hdr_eng = f"{rec['harness'] or '-'} {rec['native_session_id'] or '-'}"
    hdr_ws = rec['workspace'] or '-'
    hdr_sid = rec['session_id'] or '-'
    print(f'{hdr_prof} | {hdr_eng} | {hdr_ws} | session={hdr_sid}')

    lt = rec.get('latest_turn')
    if lt:
        if lt['state'] == 'running':
            age = f"running={_fmt_duration(lt['running_seconds'])}"
        elif lt['idle_seconds'] is not None:
            age = f"idle={_fmt_duration(lt['idle_seconds'])}"
        else:
            age = 'idle=-'
        span = f"{lt['started'] or '-'} → {lt['finished'] or 'running'}"
        lt_desc = f"{lt['state']} ({span}, {age}, turns={rec['turn_count']})"
    else:
        lt_desc = f"none (turns={rec['turn_count']})"

    wakes = rec.get('armed_wakeups') or []
    print(
        f"status={rec['tail_status']} | latest_turn={lt_desc} | "
        f"armed_wakeups={len(wakes)} | skipped_silent={rec['skipped_silent_turns']} | "
        f"source={rec['primary_source'] or '-'}"
    )

    if wakes:
        print(f'armed wakeups ({len(wakes)}):')
        for w in wakes:
            details = []
            if w.get('eta_in_seconds') is not None:
                details.append(f"eta_in={_fmt_duration(w['eta_in_seconds'])}")
            elif w.get('eta_seconds') is not None:
                details.append(f"eta={_fmt_duration(w['eta_seconds'])}")
            if w.get('due_in_seconds') is not None:
                details.append(f"due_in={_fmt_duration(w['due_in_seconds'])}")
            if w.get('last_progress_at'):
                prog_age = f" / {_fmt_duration(w['last_progress_age_seconds'])} ago" if w.get('last_progress_age_seconds') is not None else ''
                details.append(f"last_progress={w['last_progress_at']}{prog_age}")
            if w.get('seen_active') is not None:
                details.append(f"active={str(bool(w['seen_active'])).lower()}")
            if w.get('stall_alerted'):
                details.append('stall_alerted=true')
            meta_s = f" ({', '.join(details)})" if details else ''
            note_s = f" | note={w['note']}" if w.get('note') else ''
            print(f"  [{w['kind']}] {w['request_key']}: {w['target']}{meta_s}{note_s}")

    c2c = rec.get('last_c2c_delivery')
    if c2c and rec.get('primary_source') != 'c2c_delivery':
        tgt = _format_delivery_target(c2c.get('target'))
        tgt_s = f', target={tgt}' if tgt else ''
        print(f"last_c2c: {c2c['delivery_id']} ({c2c.get('state') or '-'}, {c2c.get('ts') or '-'}{tgt_s}, {c2c['total_bytes']}B)")

    if rec.get('primary_text'):
        bits = [rec['primary_source'] or '-']
        if rec.get('primary_ts'):
            bits.append(rec['primary_ts'])
        if rec.get('primary_target') and rec.get('primary_source') in ('c2c_delivery', 'display_delivery'):
            tgt = _format_delivery_target(rec['primary_target'])
            if tgt:
                bits.append('to=' + tgt)
        bits.append(f"{rec['primary_total_bytes']}B")
        if rec.get('primary_truncated'):
            bits.append(f'truncated at --max-bytes {a.max_bytes}')
        print(f"--- last effective reply ({', '.join(bits)}) ---")
        print(rec['primary_text'])
        if rec.get('primary_truncated') and rec.get('session_id'):
            print(f"Full reply: {shlex.join(['trace-view', '--session', rec['session_id'], '--status'])}")
    else:
        print('--- last effective reply: <none> ---')


def run_status(a):
    sid, cid, metas = resolve_status_target(a)
    render_status_view(inspect_session_status(a, sid, cid, metas), a)
    return 0
