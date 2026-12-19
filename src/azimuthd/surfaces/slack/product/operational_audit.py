"""Bounded adapter diagnostics. Native transcripts remain owned by Codex.

This journal is not the authoritative task/outbox store. Losing a diagnostic
record must never interrupt the native protocol reader or replay an action.
"""
from collections import OrderedDict
import hashlib
import json
import logging
from pathlib import Path
import sqlite3
import time
from azimuthd.tools.inspection.operational_audit import Journal as SharedJournal, MAX_ROWS, MAX_BYTES, MAX_AGE

from azimuthd.surfaces.slack.product.runtime_paths import RUNTIME_ROOT

VERSION = '2026-10-11-adapter-audit-v1'
DEFAULT_PATH = RUNTIME_ROOT / 'operational-audit.sqlite3'
log = logging.getLogger('cortex')


class Journal(SharedJournal):
    """Slack owns its default diagnostic location, not the journal mechanism."""
    def __init__(self, path=DEFAULT_PATH, **kwargs):
        super().__init__(path, **kwargs)


class ProtocolAudit:
    """An allowlist of lifecycle facts, never a raw model-protocol recorder."""
    REQUESTS = {'initialize', 'thread/start', 'thread/resume', 'turn/start',
                'turn/steer', 'turn/interrupt', 'thread/goal/set'}

    def __init__(self, journal=None):
        self.journal = journal or Journal()
        self.pending = OrderedDict()
        self.context = {}
        self.warning_at = 0
        self.stderr_at = 0
        self.stderr_count = 0

    @classmethod
    def for_ledger(cls, ledger):
        # Follow the owning ledger, including isolated test/runtime roots. Never
        # let a temporary-model test write into the production diagnostic file.
        try:
            database = ledger.db.execute('pragma database_list').fetchone()[2]
        except (AttributeError, IndexError, TypeError):
            database = None
        path = Path(database).with_name(DEFAULT_PATH.name) if isinstance(database, str) and database else ':memory:'
        return cls(Journal(path))

    def bind(self, task, session_id=None, turn_id=None):
        self.context = {key: task[key] for key in ('event_id', 'conversation', 'channel', 'message_ts') if key in task}
        if session_id: self.context['session_id'] = session_id
        if turn_id: self.context['turn_id'] = turn_id

    def record(self, kind, packet):
        projected = self.project(kind, packet)
        if projected is None:
            return
        event, payload = projected
        try:
            self.journal.append(event, {'version': VERSION, **payload})
        except Exception as exc:
            now = time.time()
            if now >= self.warning_at:
                # Keep failure observable without leaking a protocol payload or
                # changing the native task's execution/notification ownership.
                log.error('Bounded adapter audit write failed: %s; task state remains in the runtime ledger',
                          type(exc).__name__)
                self.warning_at = now + 60

    def project(self, kind, packet):
        if not isinstance(packet, dict):
            return None
        params = packet.get('params') or {}
        if not isinstance(params, dict): params = {}
        method = packet.get('method')
        if kind == 'client' and method in self.REQUESTS:
            context = dict(self.context)
            for source, target in (('threadId', 'session_id'), ('turnId', 'turn_id'), ('expectedTurnId', 'turn_id')):
                if _identifier(params.get(source)): context[target] = _identifier(params[source])
            if 'id' in packet:
                self.pending[packet['id']] = (method, context)
                while len(self.pending) > 256: self.pending.popitem(last=False)
            return 'request.sent', {**context, 'method': method, 'request_id': packet.get('id')}
        if kind == 'server' and method is None and 'id' in packet:
            pending = self.pending.pop(packet['id'], None)
            if pending is None: return None
            request, context = pending
            result = packet.get('result') or {}
            if not isinstance(result, dict): result = {}
            for key, target in (('thread', 'session_id'), ('turn', 'turn_id')):
                item = result.get(key) or {}
                if isinstance(item, dict) and _identifier(item.get('id')):
                    context[target] = _identifier(item['id'])
                if key == 'thread' and isinstance(item, dict) and _identifier(item.get('path')):
                    context['native_log'] = _identifier(item['path'])
            if _identifier(result.get('turnId')): context['turn_id'] = _identifier(result['turnId'])
            error = packet.get('error')
            code = error.get('code') if isinstance(error, dict) else None
            return 'request.response', {**context, 'method': request, 'request_id': packet['id'],
                                        'status': 'error' if error is not None else 'acknowledged',
                                        'error_code': code if isinstance(code, (int, str)) else None}
        if kind == 'server' and method in {'turn/started', 'turn/completed', 'error'}:
            turn = params.get('turn') or {}
            if not isinstance(turn, dict): turn = {}
            context = dict(self.context)
            if _identifier(params.get('threadId')): context['session_id'] = _identifier(params['threadId'])
            tid = params.get('turnId') or turn.get('id')
            if _identifier(tid): context['turn_id'] = _identifier(tid)
            error = params.get('error') or turn.get('error') or {}
            from azimuthd.surfaces.slack.product.models.model_capacity import error_details
            error_type, http_status = error_details(error)
            return method.replace('/', '.'), {**context, 'status': _identifier(turn.get('status')),
                                              'error_type': _identifier(error_type), 'http_status': http_status}
        if kind == 'stderr':
            self.stderr_count += 1
            now = time.time()
            if now - self.stderr_at < 60: return None
            count = self.stderr_count
            self.stderr_at, self.stderr_count = now, 0
            value = packet.get('line', '')
            return 'native.stderr', {**self.context, 'lines_since_record': count,
                                      'line_sha256': hashlib.sha256(str(value).encode()).hexdigest()}
        return None

    def close(self):
        self.journal.close()


class EvidenceBuffer:
    """Short-lived Goal-review evidence from the existing notification reader."""
    def __init__(self, session_id, turn_id, *, max_items=40, max_chars=18000):
        self.session_id, self.turn_id = session_id, turn_id
        self.max_items, self.max_chars = max_items, max_chars
        self.items = OrderedDict()
        self.dropped = 0

    def add(self, item):
        if not isinstance(item, dict) or item.get('type') in ('agentMessage', 'reasoning', 'userMessage'):
            return
        key = item.get('id')
        if not isinstance(key, str): return
        if key in self.items: return
        raw = json.dumps(item, ensure_ascii=False)
        if len(raw) > self.max_chars:
            # Describe lost coverage without retaining a large command output.
            value = {'id': key, 'type': item.get('type'), 'truncated': True,
                     'original_chars': len(raw), 'reason': 'completed item exceeds evidence budget'}
        else:
            value = item
        self.items[key] = value
        while len(self.items) > self.max_items or len(json.dumps(list(self.items.values()), ensure_ascii=False)) > self.max_chars:
            self.items.popitem(last=False); self.dropped += 1

    def snapshot(self):
        values = list(self.items.values())
        return {'source': 'current_native_completed_items', 'session_id': self.session_id,
                'turn_id': self.turn_id, 'items': values, 'dropped_items': self.dropped,
                'truncated_items': sum(bool(item.get('truncated')) for item in values),
                'complete': self.dropped == 0 and not any(item.get('truncated') for item in values)}


def status(path=DEFAULT_PATH):
    path = Path(path)
    result = {'version': VERSION, 'path': str(path), 'exists': path.exists(),
              'policy': {'max_rows': MAX_ROWS, 'max_bytes': MAX_BYTES, 'max_age_days': MAX_AGE//86400},
              'raw_protocol_recording': False}
    if path.exists():
        db = sqlite3.connect(path.resolve().as_uri()+'?mode=ro', uri=True)
        try:
            result.update(rows=db.execute('select count(*) from events').fetchone()[0],
                          budget=db.execute('select rows,bytes,trimmed_at from budget where id=1').fetchone(),
                          kinds=db.execute('select kind,count(*) from events group by kind').fetchall(),
                          database_bytes=path.stat().st_size,
                          wal_bytes=path.with_name(path.name+'-wal').stat().st_size if path.with_name(path.name+'-wal').exists() else 0)
        finally:
            db.close()
    return result
