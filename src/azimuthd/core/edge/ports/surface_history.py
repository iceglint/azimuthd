"""History from Core's durable Surface input, turn and delivery records."""
from __future__ import annotations
from contextlib import closing
from contextlib import contextmanager
from pathlib import Path
import sqlite3

import json

from azimuthd.core.edge.ports.contracts import CortexError
from azimuthd.core.edge.ports.history_query import fit_page, preview, regex_hits


async def history(store, session, *, view='meta', cursor=None, before=None, around=None, limit=100, **options):
    if view not in {'meta', 'compact', 'pure', 'raw', 'meta-full'}:
        raise CortexError('history_invalid_filter', 'Unknown history view', category='history')
    messages = []
    for row in store.db.execute('SELECT * FROM inbox WHERE session_id=? ORDER BY created,rowid', (session.session_id,)):
        parts = json.loads(row['parts'])
        messages.append({'message_id': 'inbox:' + row['item_id'], 'ts': row['created'], 'sender': row['actor'] or row['kind'],
            'human': row['kind'] == 'user', 'parts': parts, 'text': '\n'.join(p.get('text') or p.get('name') or p.get('path', '') for p in parts)})
    for row in store.db.execute('SELECT turn_id,finished,result FROM turns WHERE session_id=? AND result IS NOT NULL', (session.session_id,)):
        result = json.loads(row['result'])
        parts = result.get('parts', [])
        if parts:
            messages.append({'message_id': 'turn:' + row['turn_id'], 'ts': row['finished'], 'sender': 'assistant', 'human': False,
                'parts': parts, 'text': '\n'.join(p.get('text', '') for p in parts)})
    for row in store.db.execute("SELECT delivery_id,created,parts FROM deliveries WHERE json_extract(target,'$.platform')='surface' "
                               "AND json_extract(target,'$.channel')=? AND json_extract(target,'$.thread')=? AND mode='display' AND state='delivered'",
                               (session.target.channel, session.target.thread)):
        parts = json.loads(row['parts'])
        messages.append({'message_id': 'delivery:' + row['delivery_id'], 'ts': row['created'], 'sender': 'display', 'human': False,
            'parts': parts, 'text': '\n'.join(p.get('text') or p.get('name') or p.get('path', '') for p in parts)})
    messages.sort(key=lambda row: (row['ts'], row['message_id']))
    positions = {row['message_id']: i for i, row in enumerate(messages)}

    def bound(value):
        if value is None:
            return None
        if value in positions:
            return positions[value]
        try:
            stamp = float(value)
            return next((i for i, row in enumerate(messages) if row['ts'] >= stamp), len(messages))
        except ValueError:
            raise CortexError('history_invalid_filter', 'Unknown history anchor', category='history') from None

    start = bound(options.get('after'))
    stop = bound(cursor or before)
    anchor = options.get('message_id') or around
    if anchor:
        index = bound(anchor)
        radius = options.get('context', 0) if options.get('message_id') else limit // 2
        candidates = messages[max(0, index - radius):index + radius + 1]
    else:
        candidates = messages[0 if start is None else start + 1:stop]
    if options.get('human_only'):
        candidates = [row for row in candidates if row['human']]
    if options.get('sender'):
        candidates = [row for row in candidates if row['sender'] == options['sender']]
    if query := options.get('query'):
        candidates = [row for row in candidates if query.casefold() in row['text'].casefold()]
    if regex := options.get('regex'):
        hits = await regex_hits(regex, [row['text'] for row in candidates])
        candidates = [row for row, hit in zip(candidates, hits) if hit]
    has_more = len(candidates) > limit
    page_rows = candidates[-limit:]

    def project(rows):
        projected = []
        for row in rows:
            value = dict(row)
            if view not in {'raw', 'meta-full'} and not options.get('full') and not options.get('message_id'):
                value['text'] = preview(value['text'], value['message_id'])
            if view != 'raw':
                value.pop('parts')
            projected.append(value)
        return {'messages': projected, 'has_more': has_more,
            'next_cursor': rows[0]['message_id'] if rows and has_more else None,
            'coverage': {'source': 'core_surface_records', 'session_id': session.session_id,
                         'scope': 'Core-admitted inputs, settled replies and confirmed displays'}}

    return fit_page(project, page_rows, options.get('max_bytes', 0),
                    lambda remaining, omitted: remaining[0]['message_id'] if remaining else omitted['message_id'])


def input_sessions_for_source(store, source_key):
    return [row[0] for row in store.db.execute(
        """SELECT session_id FROM inbox WHERE source_key=?
        AND coalesce(disposition,'') <> 'transferred' ORDER BY created DESC""", (source_key,))]


def input_session(store, item_id):
    row = store.db.execute('SELECT session_id FROM inbox WHERE item_id=?', (item_id,)).fetchone()
    return row[0] if row else None


def delivery_receipt_candidates(store, platform, channel, text):
    return [dict(row) for row in store.db.execute("""
        SELECT d.mode,d.source_session,d.request,d.target_item,dp.receipt
        FROM delivery_parts dp JOIN deliveries d USING(delivery_id)
        WHERE json_extract(d.target,'$.platform')=?
          AND json_extract(d.target,'$.channel')=?
          AND dp.receipt IS NOT NULL AND instr(dp.receipt,?)>0
        ORDER BY d.created DESC
        """, (platform, channel, text))]


def sessions_overlapping_turns(store, platform, channel, start, end):
    return [row[0] for row in store.db.execute("""
        SELECT DISTINCT t.session_id FROM turns t JOIN sessions s USING(session_id)
        WHERE json_extract(s.data,'$.target.platform')=?
          AND json_extract(s.data,'$.target.channel')=?
          AND coalesce(json_extract(s.data,'$.config.observation'),0)=0
          AND t.started<=? AND (t.finished IS NULL OR t.finished>=?)
        """, (platform, channel, end, start))]


def last_turn_native_session(store, session_id):
    row = store.db.execute(
        'SELECT native_session_id FROM turns WHERE session_id=? AND native_session_id IS NOT NULL '
        'ORDER BY started DESC,rowid DESC LIMIT 1', (session_id,)).fetchone()
    return row[0] if row else None


def native_turn_id(store, session_id, native_id):
    """Latest turn for this native attempt in this exact Core session."""
    row = store.db.execute(
        'SELECT turn_id FROM turns WHERE session_id=? AND native_session_id=? '
        'ORDER BY started DESC,rowid DESC LIMIT 1', (session_id, native_id)).fetchone()
    return row[0] if row else None


def latest_context_decision(store, session_id):
    row = store.db.execute(
        "SELECT context_decision FROM turns WHERE session_id=? AND state='completed' "
        "AND context_decision IS NOT NULL ORDER BY finished DESC LIMIT 1", (session_id,)).fetchone()
    return row[0] if row else None


def completed_turn_count(store, session_id):
    return store.db.execute("SELECT count(*) FROM turns WHERE session_id=? AND state='completed'",
                            (session_id,)).fetchone()[0]


def actor_session_activity(store, prefix, actor, *, inflight_only=False):
    restriction = """
        AND (i.state IN ('preparing','queued','staged') OR EXISTS (
            SELECT 1 FROM turns t WHERE t.session_id=i.session_id AND t.state IN ('running','presenting')))
        """ if inflight_only else """
        AND NOT EXISTS (SELECT 1 FROM inbox p WHERE p.session_id=i.session_id
            AND p.kind IN ('provider','automatic') AND json_extract(p.source_context,'$.origin')='scheduled')
        """
    order = 'ORDER BY max(i.created) DESC LIMIT 1' if inflight_only else (
        'ORDER BY max(i.created) DESC,max(i.rowid) DESC LIMIT 24')
    rows = store.db.execute("""
        SELECT i.session_id,max(i.created) AS last_created
        FROM inbox i JOIN sessions s USING(session_id)
        WHERE i.session_id LIKE ? AND i.actor=? AND i.kind='user'
          AND coalesce(json_extract(s.data,'$.config.observation'),0)=0
          AND coalesce(json_extract(s.data,'$.config.compacted'),0)=0
        """ + restriction + ' GROUP BY i.session_id ' + order, (prefix+'%', actor))
    return [dict(row) for row in rows]


def running_turn_start(store, session_id):
    return store.db.execute(
        "SELECT started FROM turns WHERE session_id=? AND state IN ('running','presenting') "
        "ORDER BY started DESC,rowid DESC LIMIT 1", (session_id,)).fetchone()


def active_or_recent_actor_sessions(store, prefix, actor, since):
    return [row[0] for row in store.db.execute("""
        SELECT i.session_id FROM inbox i JOIN sessions s USING(session_id)
        WHERE i.session_id LIKE ? AND i.actor=? AND i.kind='user'
          AND coalesce(json_extract(s.data,'$.config.compacted'),0)=0
          AND (i.state IN ('queued','staged','preparing') OR EXISTS (
              SELECT 1 FROM turns t WHERE t.session_id=i.session_id
              AND (t.state IN ('running','presenting') OR (t.state='completed' AND t.finished>?))))
        GROUP BY i.session_id ORDER BY max(i.created) DESC
        """, (prefix+'%', actor, since))]


def has_other_turn(store, session_id, turn_id):
    return store.db.execute('SELECT 1 FROM turns WHERE session_id=? AND turn_id<>? LIMIT 1',
                            (session_id, turn_id)).fetchone() is not None


def has_queued_input(store, session_id):
    return store.db.execute(
        "SELECT 1 FROM inbox WHERE session_id=? AND state IN ('preparing','queued','staged') LIMIT 1",
        (session_id,)).fetchone() is not None


def latest_turn_outcome(store, session_id):
    return store.db.execute(
        'SELECT state,coalesce(finished,started) AS ts FROM turns WHERE session_id=? '
        'ORDER BY started DESC,rowid DESC LIMIT 1', (session_id,)).fetchone()


def latest_completed_turn_time(store, session_id):
    return store.db.execute(
        "SELECT max(coalesce(finished,started)) FROM turns WHERE session_id=? AND state='completed'",
        (session_id,)).fetchone()[0]


def chronological_user_parts(store, session_id):
    return [row[0] for row in store.db.execute(
        "SELECT parts FROM inbox WHERE session_id=? AND kind='user' ORDER BY created,rowid", (session_id,))]


def latest_user_input_time(store, session_id):
    return store.db.execute("SELECT max(created) FROM inbox WHERE session_id=? AND kind='user'",
                            (session_id,)).fetchone()[0]


def session_activity_counts(store, session_id):
    turns = store.db.execute("""
        SELECT count(*) AS turn_count,
               max(CASE WHEN state IN ('running','presenting') THEN 1 ELSE 0 END) AS is_running,
               max(coalesce(finished,started)) AS last_turn_ts
        FROM turns WHERE session_id=?
        """, (session_id,)).fetchone()
    inbox = store.db.execute("""
        SELECT count(*) AS item_count,
               max(CASE WHEN state IN ('preparing','queued','staged') THEN 1 ELSE 0 END) AS is_queued,
               max(created) AS last_inbox_ts
        FROM inbox WHERE session_id=? AND kind IN ('user','c2c','provider')
        """, (session_id,)).fetchone()
    try:
        wakeups = store.db.execute("""
            SELECT count(*) AS armed_count,max(updated_at) AS last_wakeup_ts
            FROM wakeups WHERE session_id=? AND state='armed'
            """, (session_id,)).fetchone()
    except sqlite3.OperationalError:
        wakeups = None
    return turns, inbox, wakeups


@contextmanager
def _history_reader(ledger):
    connection = getattr(ledger, 'db', ledger)
    if isinstance(connection, sqlite3.Connection):
        with closing(connection.cursor()) as cursor:
            cursor.row_factory = sqlite3.Row
            yield cursor
        return
    if connection is None or str(connection) in ('', ':memory:') or not Path(connection).is_file():
        yield None
        return
    uri = Path(connection).resolve().as_uri() + '?mode=ro'
    with closing(sqlite3.connect(uri, uri=True, timeout=15)) as db:
        with closing(db.cursor()) as cursor:
            cursor.row_factory = sqlite3.Row
            yield cursor


def display_receipt_rows(ledger, platform, channel, *, since_updated=None, receipt_candidates=()):
    """Read confirmed display parts only; callers interpret their native receipt."""
    try:
        with _history_reader(ledger) as cursor:
            if cursor is None:
                return []
            scope = "d.mode='display' AND json_extract(d.target,'$.platform')=? AND json_extract(d.target,'$.channel')=?"
            confirmed = "dp.state='delivered' AND dp.receipt IS NOT NULL"
            joint = 'FROM deliveries d JOIN delivery_parts dp USING(delivery_id)'
            fields = ('d.delivery_id,d.source_session,d.request_key,d.parts,d.request,'
                      'd.created,d.updated,dp.ordinal,dp.receipt')
            if receipt_candidates:
                ids = {}
                for needle in receipt_candidates:
                    matches = cursor.execute(f"""SELECT DISTINCT d.delivery_id {joint}
                        WHERE {scope} AND {confirmed} AND instr(dp.receipt,?)>0
                        ORDER BY d.created DESC""", (platform, channel, needle))
                    ids.update((row[0], None) for row in matches if row[0])
                if not ids:
                    return []
                placeholders = ','.join('?' for _ in ids)
                return cursor.execute(f"""SELECT {fields} {joint}
                    WHERE d.delivery_id IN ({placeholders}) AND {confirmed}
                    ORDER BY d.created DESC,dp.ordinal ASC""", tuple(ids)).fetchall()
            query = f'SELECT {fields} {joint} WHERE {scope} AND {confirmed}'
            args = (platform, channel)
            if since_updated is not None and since_updated > 0:
                query += ' AND d.updated>=?'
                args += (float(since_updated),)
            return cursor.execute(query+' ORDER BY d.created ASC,dp.ordinal ASC', args).fetchall()
    except sqlite3.Error:
        return []


def input_material(ledger, item_id):
    with _history_reader(ledger) as cursor:
        if cursor is None:
            return None
        row = cursor.execute('''SELECT i.parts,i.source_context,i.target,s.data AS session_data
            FROM inbox i JOIN sessions s USING(session_id) WHERE item_id=?''', (item_id,)).fetchone()
        return dict(row) if row else None
