"""Host-owned cognitive state. This database is never opened by a worker."""
from contextlib import contextmanager, closing
import hashlib
import json
import os
import re
from pathlib import Path
import sqlite3
import stat
import time

SCHEMA = """
CREATE TABLE IF NOT EXISTS rules_hot(
 rule_id TEXT PRIMARY KEY, scope_type TEXT, scope_id TEXT, audience TEXT, kind TEXT,
 priority INTEGER, status TEXT, title TEXT, summary TEXT, body TEXT, tags_json TEXT,
 version INTEGER, updated_at REAL
);
CREATE TABLE IF NOT EXISTS rules_cold(
 rule_id TEXT PRIMARY KEY REFERENCES rules_hot(rule_id), invariant_text TEXT, boundary_text TEXT,
 default_action_text TEXT, exceptions_json TEXT, falsifiers_json TEXT, internal_notes TEXT,
 source_coords_json TEXT, updated_at REAL
);
CREATE TABLE IF NOT EXISTS rule_evidence(
 evidence_id TEXT PRIMARY KEY, rule_id TEXT REFERENCES rules_hot(rule_id), source_db TEXT,
 event_id INTEGER, scope_key TEXT, speaker_id TEXT, excerpt_hash TEXT, verified_at REAL
);
CREATE TABLE IF NOT EXISTS memory_events(
 mem_event_id TEXT PRIMARY KEY, domain_key TEXT, subject_key TEXT, claim_type TEXT, entity_ref TEXT,
 entity_edition TEXT, summary_public TEXT, internal_disambiguation TEXT, ingested_seq INTEGER,
 mentioned_at REAL, occurred_at REAL, source_event_id INTEGER, speaker_id TEXT, confidence REAL,
 created_at REAL
);
CREATE TABLE IF NOT EXISTS memory_states(
 state_id TEXT PRIMARY KEY, domain_key TEXT NOT NULL, subject_key TEXT NOT NULL, slot_key TEXT NOT NULL,
 claim_type TEXT, entity_ref TEXT, entity_edition TEXT, value_public TEXT, status TEXT,
 superseded_by TEXT, evidence_ids_json TEXT, confidence REAL, updated_at REAL,
 layer TEXT NOT NULL, situation TEXT NOT NULL, validity TEXT NOT NULL, visibility TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS memory_slot ON memory_states(domain_key,subject_key,slot_key,status);
CREATE TABLE IF NOT EXISTS ledger_revisions(
 revision INTEGER PRIMARY KEY, parent_revision INTEGER REFERENCES ledger_revisions(revision),
 actor TEXT NOT NULL, mode TEXT NOT NULL, summary TEXT NOT NULL, diff_json TEXT NOT NULL,
 rollback_payload_json TEXT NOT NULL, created_at REAL NOT NULL
);
CREATE TABLE IF NOT EXISTS negative_guards(
 guard_id TEXT PRIMARY KEY, scope_key TEXT NOT NULL, guard_kind TEXT NOT NULL,
 target_signature TEXT NOT NULL, reason_internal TEXT, created_revision INTEGER, active INTEGER NOT NULL
);
CREATE TABLE IF NOT EXISTS member_versions(
 domain TEXT, member TEXT, layer TEXT, version INTEGER NOT NULL,
 PRIMARY KEY(domain, member, layer)
);
CREATE TABLE IF NOT EXISTS member_self(
 domain TEXT, member TEXT, field TEXT, situation TEXT, record TEXT NOT NULL,
 PRIMARY KEY(domain,member,field,situation)
);
CREATE TABLE IF NOT EXISTS member_overrides(
 domain TEXT, member TEXT, layer TEXT, record TEXT NOT NULL,
 PRIMARY KEY(domain,member,layer)
);
CREATE TABLE IF NOT EXISTS member_evidence(
 item TEXT, domain TEXT, member TEXT, session TEXT, turn TEXT, field TEXT, situation TEXT,
 author_hash TEXT NOT NULL, status TEXT NOT NULL, qa_event INTEGER,
 PRIMARY KEY(item,field,situation)
);
CREATE TABLE IF NOT EXISTS preference_imports(
 generation INTEGER PRIMARY KEY, source TEXT NOT NULL, revision INTEGER NOT NULL,
 hot TEXT NOT NULL, cold TEXT NOT NULL, audit TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS preference_head(
 source TEXT PRIMARY KEY, generation INTEGER NOT NULL REFERENCES preference_imports(generation)
);
"""
RESERVED = ('dream_cursors', 'patterns', 'prepared_briefs', 'hypotheses',
            'feedback_events', 'procedural_checks', 'open_hypotheses')


def encode(value):
    return json.dumps(value, ensure_ascii=False, separators=(',', ':'), sort_keys=True, allow_nan=False)


def digest(text):
    return hashlib.sha256(text.encode('utf-8')).hexdigest()


def readonly(path):
    db = sqlite3.connect(Path(path).absolute().as_uri() + '?mode=ro', uri=True)
    db.row_factory = sqlite3.Row
    return closing(db)


class CognitiveStore:
    def __init__(self, state_dir, namespace='memory'):
        location = Path(state_dir)
        if location.name == 'cognitive.sqlite3' and location.parent.parent.name == 'private':
            self.path = location
        elif isinstance(namespace, str) and re.fullmatch(r'[a-zA-Z0-9_-]+', namespace):
            self.path = location / 'private' / namespace / 'cognitive.sqlite3'
        else:
            raise ValueError('invalid cognitive namespace')

    @staticmethod
    def _check(path, mode, predicate):
        info = path.lstat()
        if not predicate(info.st_mode) or info.st_uid != os.geteuid() or stat.S_IMODE(info.st_mode) != mode:
            raise PermissionError('cognitive_store_unavailable')

    def initialize(self):
        for directory in (self.path.parent.parent, self.path.parent):
            directory.mkdir(mode=0o700, exist_ok=True)
            self._check(directory, 0o700, stat.S_ISDIR)
        try:
            os.close(os.open(self.path, os.O_CREAT | os.O_EXCL | os.O_WRONLY, 0o600))
        except FileExistsError:
            pass
        with self.connect(transaction=False) as db:
            db.execute('PRAGMA journal_mode=WAL')
            db.executescript(SCHEMA + ''.join(
                f'CREATE TABLE IF NOT EXISTS {table}(id TEXT PRIMARY KEY);' for table in RESERVED))

    @contextmanager
    def connect(self, *, write=False, transaction=True):
        self._check(self.path.parent.parent, 0o700, stat.S_ISDIR)
        self._check(self.path.parent, 0o700, stat.S_ISDIR)
        self._check(self.path, 0o600, stat.S_ISREG)
        with closing(sqlite3.connect(self.path.absolute().as_uri() + '?mode=rw', uri=True)) as db:
            db.row_factory = sqlite3.Row
            db.execute('PRAGMA foreign_keys=ON')
            if transaction:
                db.execute('BEGIN IMMEDIATE' if write else 'BEGIN')
            with db:
                yield db


def record_revision(db, actor, mode, summary, *, diff=None, inverse=None):
    parent = db.execute('SELECT max(revision) FROM ledger_revisions').fetchone()[0]
    revision = (parent or 0) + 1
    db.execute('INSERT INTO ledger_revisions VALUES (?,?,?,?,?,?,?,?)',
               (revision, parent, actor, mode, summary, encode(diff), encode(inverse), time.time()))
    return revision
