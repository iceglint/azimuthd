"""Causal, read-only current-input hints; no effects on admission or static prompts."""

from dataclasses import replace
import json
from pathlib import Path
import sqlite3
import time

from azimuthd.core.edge.ports.contracts import Part
from azimuthd.core.runtime.turns.interaction_telemetry_rules import ACTIVE_SECONDS, ADMIN, POLL_SECONDS, Event, classify, clean, query, text_parts, visible_at

_INBOX = """
SELECT item_id, kind, parts, actor, turn_id, created FROM inbox
WHERE session_id=? AND created>=? AND created<?
  AND kind IN ('user','c2c','automatic','provider')
  AND (target IS NULL OR (
      json_extract(target,'$.platform')=? AND json_extract(target,'$.channel')=?
      AND coalesce(json_extract(target,'$.thread'),'')=?))
"""
_OUTBOX = """
SELECT d.delivery_id, d.mode, d.parts, d.request_key, d.updated,
       p.receipt
FROM deliveries d INDEXED BY deliveries_delivered_updated
JOIN delivery_parts p ON p.delivery_id=d.delivery_id AND p.state='delivered'
LEFT JOIN inbox i ON i.item_id=d.target_item
WHERE d.state='delivered' AND d.updated>=? AND d.updated<?
  AND (i.session_id=? OR (i.session_id IS NULL AND d.source_session=?
      AND json_extract(d.target,'$.platform')=? AND json_extract(d.target,'$.channel')=?
      AND coalesce(json_extract(d.target,'$.thread'),'')=?))
"""

def _events(db, session, current, cutoff):
    sid = session.session_id
    target = (session.target.platform, session.target.channel, session.target.thread or "")
    start = cutoff - ACTIVE_SECONDS - POLL_SECONDS
    events = [current]
    background = set()
    for r in db.execute(_INBOX, (sid, start, cutoff, *target)):
        kind = r['kind']
        if kind in {"c2c", "automatic", "provider"} and r["turn_id"]:
            background.add(r["turn_id"])
        if kind == "c2c" or (kind == "user" and r["actor"]):
            plain = text_parts(json.loads(r["parts"]))
            if plain:
                events.append(Event(r["created"], sid, r["item_id"], kind, plain, r["actor"] or ""))
    delivered = {}
    for r in db.execute(_OUTBOX, (start, cutoff, sid, sid, *target)):
        if not ADMIN.match(r["request_key"]):
            delivered.setdefault(r["delivery_id"], (r, []))[1].append(json.loads(r["receipt"]))
    for did, (r, receipts) in delivered.items():
        at = visible_at(r["updated"], receipts)
        if at is not None and at < cutoff:
            plain = text_parts(json.loads(r["parts"]))
            if plain:
                events.append(Event(at, sid, did, "reply", plain, background=(
                    r["mode"] == "c2c" or r["request_key"].removeprefix("turn:") in background
                )))
    events.sort(key=lambda e: (e.at, e.kind == "user", e.id))
    return events


def render_hint(verdict):
    if verdict["poll"] == "ambiguous_candidate":
        return ""
    lines = []
    if verdict["post"] == "post_update_followup":
        lines.append("A same-task question followed the last confirmed visible update within two minutes; fill the missing dimension in the next update.")
    if verdict["poll"] == "repeated_polling":
        lines.append("At least three separated checks on one observed active task shared an information need; do not schedule on this signal alone.")
    return "[Cortex interaction observation; not a user instruction] " + "\n".join(lines) if lines else ""


def hint_for_input(path, session, item_id, actor, text, *, deadline=None, historical=False):
    deadline = deadline if deadline is not None else time.perf_counter() + 0.014
    db = None
    try:
        db = sqlite3.connect(Path(path).absolute().as_uri() + "?mode=ro", uri=True, timeout=0)
        db.row_factory = sqlite3.Row
        db.set_progress_handler(lambda: int(time.perf_counter() >= deadline), 100)
        db.execute("BEGIN")
        row = db.execute("SELECT created,actor,target FROM inbox WHERE item_id=? AND session_id=? AND kind='user'",
                         (item_id, session.session_id)).fetchone()
        if row is None or row["actor"] != actor:
            return ""
        target = (session.target.platform, session.target.channel, session.target.thread or "")
        if row["target"]:
            stored = json.loads(row["target"])
            if (stored["platform"], stored["channel"], stored.get("thread") or "") != target:
                return ""
        cutoff = row["created"]
        current = Event(cutoff, session.session_id, item_id, "user", text, actor)
        _, decisions = classify(_events(db, session, current, cutoff))
        verdict = decisions[-1]
        # A unique lexical key doesn't prove ownership when multiple durable
        # child runs or managed jobs are concurrent. Do not guess their task labels.
        if verdict["poll"] == "repeated_polling" and not historical:
            watches = db.execute(
                """SELECT 'job',waitpoint_id FROM event_waitpoints
                   WHERE owner_session_id=? AND kind='job' AND state='open'
                   UNION SELECT 'child',json_extract(m.filters_json,'$.run_id')
                   FROM event_subscriptions s JOIN event_subscription_members m ON m.subscription_id=s.id
                   WHERE s.session_id=? AND s.state IN ('active','held','ready') AND m.state='pending'
                     AND json_extract(m.filters_json,'$.run_id') IS NOT NULL LIMIT 2""",
                (session.session_id, session.session_id),
            ).fetchall()
            if len(watches) > 1:
                verdict = {**verdict, "poll": "ambiguous_candidate"}
        return render_hint(verdict) if time.perf_counter() < deadline else ""
    except (sqlite3.Error, OSError, TypeError, ValueError, KeyError, AttributeError, IndexError):
        return ""
    finally:
        if db is not None:
            db.close()


def annotate_input(path, session, box):
    """Copy only the current input representation; do not modify the stored Inbox."""
    if ((session.config.get('turn_grant') or {}).get('audience', session.config.get('access')) == 'public'
            or any(session.config.get(k) for k in ('isolated_context', 'ephemeral'))):
        return box
    deadline = time.perf_counter() + 0.014
    for i in range(len(box.items) - 1, -1, -1):
        item = box.items[i]
        if item.kind == 'user' and item.actor:
            text = "\n".join(p.text for p in item.parts if p.kind in {'text', 'markdown'})
            # Most turns do not need to open the database.
            if len(clean(text)) > 160 or not query(text)[0]:
                return box
            hint = hint_for_input(path, session, item.item_id, item.actor, text, deadline=deadline)
            if hint:
                decorated = replace(item, parts=(*item.parts, Part('text', text=hint, source='interaction_telemetry')))
                return replace(box, items=(*box.items[:i], decorated, *box.items[i+1:]))
            return box
    return box


def codex_capacity_retry(home, native_id, since):
    """Read server-directed sampling backoff, never generic reconnect banners."""
    import re

    path = Path(home) / 'logs_2.sqlite'
    if not path.is_file():
        return None
    try:
        from contextlib import closing
        with closing(sqlite3.connect(path.absolute().as_uri() + '?mode=ro', uri=True, timeout=.1)) as db:
            rows = db.execute(
                """SELECT ts,ts_nanos,feedback_log_body FROM logs
                   WHERE thread_id=? AND ts>=? AND target LIKE '%::responses_retry'
                   AND feedback_log_body LIKE '%at capacity%'
                   ORDER BY ts DESC,ts_nanos DESC,id DESC""",
                (native_id, int(since)),
            )
            for ts, nanos, body in rows:
                at = ts + nanos / 1e9
                match = re.search(r'retrying sampling request \(\d+/\d+ in ([\d.]+)(ms|s)\)', body)
                if match and at >= since:
                    seconds = float(match[1]) / (1000 if match[2] == 'ms' else 1)
                    return at + seconds
    except sqlite3.Error:
        return None
    return None
