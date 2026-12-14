"""Durable v2 state, with short transactions and no platform calls in a lock."""
from __future__ import annotations

import asyncio
from contextlib import asynccontextmanager, closing, contextmanager
from dataclasses import asdict, replace
import json
from pathlib import Path
import secrets

from .wire import dumps, uid
import sqlite3
import time

from .contracts import (InputBox, InputItem, Part, Session, Target, session_from_dict)
from .native_actor_affinity import input_actor
from .model_roles import pack_session, unpack_session
from .native_mcp_config import normalize_session_mcp
from .session_instructions import SessionInstructions
from .provider_refusal import CONTENT_REFUSAL_CODES, content_safety_refusal_kind

_ROUTE = "json_extract(data,'$.config.execution_base_session') IS NULL"
_PLATFORM = "json_extract(data,'$.target.platform')"
_CHANNEL = "json_extract(data,'$.target.channel')"
_THREAD = "json_extract(data,'$.target.thread')"
_PARENT_SESSION = "json_extract(data,'$.config.parent_session_id')"
_SPAWN_KEY = "json_extract(data,'$.config.spawn_request_key')"

# Match Python truthiness for historical JSON as well as current boolean flags.
def _false_flag(name):
    key = "'$.config." + name + "'"
    return (f"(CASE json_type(data,{key}) WHEN 'text' THEN length(json_extract(data,{key})) "
            f"WHEN 'array' THEN json_array_length(data,{key}) WHEN 'object' THEN "
            f"json_extract(data,{key}) <> '{{}}' ELSE coalesce(json_extract(data,{key}),0) END)=0")

_DURABLE = _false_flag('ephemeral')
_PRIVATE = _false_flag('public')

_NON_INCIDENT_TURN_CODES = ('interrupted', 'canceled', 'inactive_turn', *CONTENT_REFUSAL_CODES)
_LEGACY_PROVIDER_ERROR_CODES = ('turn_failed', 'rpc_error')
TURN_LEASE_GRACE_SECONDS = 120.0


def turn_lease_ttl(config):
    # A deadline-free execution still gets an expiring, renewable task credential.
    timeout = config.get('turn_timeout', 1800)
    return TURN_LEASE_GRACE_SECONDS + (0.0 if timeout is None else float(timeout))


def _non_incident_turn_error(code, error):
    code = str(code or '').lower()
    if code in _NON_INCIDENT_TURN_CODES:
        return True
    if code not in _LEGACY_PROVIDER_ERROR_CODES or error.get('category') != 'harness':
        return False
    # Older adapters stored the provider's refusal under a generic code. Match
    # a complete known banner, not arbitrary diagnostic text mentioning safety.
    detail = str(error.get('detail') or '').strip()
    if detail.startswith('{'):
        try:
            payload = json.loads(detail)
        except ValueError:
            return False
        if not isinstance(payload, dict) or not isinstance(payload.get('message'), str):
            return False
        detail = payload['message'].removeprefix('Internal error: turn failed: ').strip()
    return content_safety_refusal_kind(detail) is not None


def sqlite_busy(error):
    """Only cross-connection contention, including extended SQLITE_BUSY codes."""
    code = getattr(error, 'sqlite_errorcode', None)
    return isinstance(error, sqlite3.OperationalError) and code is not None and code & 0xff == sqlite3.SQLITE_BUSY


@contextmanager
def without_busy_wait(db):
    """For synchronous operations with an outer async retry, never across await."""
    previous = db.execute('PRAGMA busy_timeout').fetchone()[0]
    if previous:
        db.execute('PRAGMA busy_timeout=0')
    try:
        yield
    finally:
        if previous:
            db.execute(f'PRAGMA busy_timeout={previous}')


def _input_kind(kind, key, actor, context):
    """Re-read recognized automated legacy inputs without altering their DB key."""
    origin = context.get('origin')
    notice = str(context.get('system_notice') or '')
    from .legacy_wire import legacy_input_kind
    historical = legacy_input_kind(kind, key, context)
    if historical:
        return historical
    if kind == 'provider' and origin == 'scheduled' and context.get('provider') == 'calendar':
        return 'automatic'
    if kind == 'c2c' and ((actor == 'cortex:wakeup' and notice.startswith('wakeup_'))
                           or actor == 'cortex:progress_monitor'):
        return 'automatic'
    return kind


DDL = '''
CREATE TABLE IF NOT EXISTS cortex_schema(version INTEGER PRIMARY KEY);
CREATE TABLE IF NOT EXISTS sessions(
 session_id TEXT PRIMARY KEY, data TEXT NOT NULL, default_mode TEXT NOT NULL DEFAULT 'steer');
CREATE TABLE IF NOT EXISTS inbox(
 item_id TEXT PRIMARY KEY,session_id TEXT NOT NULL REFERENCES sessions(session_id),source_key TEXT NOT NULL,
 kind TEXT NOT NULL, mode TEXT NOT NULL, parts TEXT NOT NULL,state TEXT NOT NULL,
 box_id TEXT,turn_id TEXT, disposition TEXT,error TEXT,created REAL NOT NULL,target TEXT,actor TEXT,control TEXT,
 deferred_turn_id TEXT,
 UNIQUE(session_id,kind,source_key));
CREATE INDEX IF NOT EXISTS inbox_ready ON inbox(session_id,state,created);
CREATE INDEX IF NOT EXISTS inbox_buffered ON inbox(session_id,created) WHERE state='buffered';
CREATE INDEX IF NOT EXISTS inbox_source_key ON inbox(source_key,created);
CREATE TABLE IF NOT EXISTS turns(
 turn_id TEXT PRIMARY KEY,session_id TEXT NOT NULL REFERENCES sessions(session_id),box_id TEXT NOT NULL,
 state TEXT NOT NULL,native_session_id TEXT,started REAL NOT NULL,finished REAL,target TEXT);
CREATE UNIQUE INDEX IF NOT EXISTS one_active_turn ON turns(session_id) WHERE state='running';
CREATE INDEX IF NOT EXISTS turns_session_started ON turns(session_id,started);
CREATE TABLE IF NOT EXISTS qq_route_previews(
 session_id TEXT NOT NULL REFERENCES sessions(session_id), actor TEXT NOT NULL,
 preview_id TEXT NOT NULL, turn_id TEXT NOT NULL, created REAL NOT NULL, data TEXT NOT NULL,
 PRIMARY KEY(session_id, actor));
CREATE TABLE IF NOT EXISTS deliveries(
 delivery_id TEXT PRIMARY KEY,source_session TEXT NOT NULL REFERENCES sessions(session_id),
 request_key TEXT NOT NULL,target TEXT NOT NULL,parts TEXT NOT NULL,mode TEXT NOT NULL,
 state TEXT NOT NULL,attempts INTEGER NOT NULL DEFAULT 0,due REAL NOT NULL,
 error TEXT,created REAL NOT NULL,updated REAL NOT NULL, target_item TEXT,
 version INTEGER NOT NULL DEFAULT 1, request TEXT,source_target TEXT,prepared INTEGER NOT NULL DEFAULT 1,released INTEGER NOT NULL DEFAULT 0, UNIQUE(source_session,request_key));
CREATE INDEX IF NOT EXISTS delivery_due ON deliveries(state,due);
CREATE INDEX IF NOT EXISTS deliveries_source_created ON deliveries(source_session,created);
CREATE INDEX IF NOT EXISTS deliveries_mode_updated ON deliveries(mode,updated);
CREATE TABLE IF NOT EXISTS delivery_parts(
 delivery_id TEXT NOT NULL REFERENCES deliveries(delivery_id),ordinal INTEGER NOT NULL,
 state TEXT NOT NULL,receipt TEXT NOT NULL DEFAULT '{}',PRIMARY KEY(delivery_id,ordinal));
CREATE TABLE IF NOT EXISTS generated_assets(path TEXT PRIMARY KEY,delivery_id TEXT NOT NULL REFERENCES deliveries(delivery_id),created REAL NOT NULL);
CREATE TABLE IF NOT EXISTS leases(
 token TEXT PRIMARY KEY, session_id TEXT NOT NULL REFERENCES sessions(session_id),task_id TEXT NOT NULL,
 expires REAL NOT NULL,active INTEGER NOT NULL DEFAULT 1,context TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS outputs(
 turn_id TEXT PRIMARY KEY REFERENCES turns(turn_id),result TEXT NOT NULL,due REAL NOT NULL,
 attempts INTEGER NOT NULL DEFAULT 0,error TEXT);
CREATE TABLE IF NOT EXISTS imports(
 source TEXT NOT NULL,kind TEXT NOT NULL,source_id TEXT NOT NULL,dest_id TEXT NOT NULL,
 PRIMARY KEY(source,kind,source_id));
CREATE TABLE IF NOT EXISTS incidents(
 incident_key TEXT PRIMARY KEY,code TEXT NOT NULL,detail TEXT NOT NULL,
 first_seen REAL NOT NULL,last_seen REAL NOT NULL,count INTEGER NOT NULL DEFAULT 1,
 resolved REAL,recovery TEXT,published_recovery REAL,public_refs TEXT,reported_details TEXT);
CREATE TABLE IF NOT EXISTS incident_samples(
 sample_id TEXT PRIMARY KEY,incident_key TEXT NOT NULL,detail TEXT NOT NULL,count INTEGER NOT NULL,
 first_seen REAL NOT NULL,last_seen REAL NOT NULL,UNIQUE(incident_key,detail));
CREATE TABLE IF NOT EXISTS workers(
 session_id TEXT PRIMARY KEY,generation TEXT NOT NULL,pid INTEGER NOT NULL,birth TEXT NOT NULL,
 state TEXT NOT NULL,updated REAL NOT NULL);
CREATE TABLE IF NOT EXISTS wakeups(
 wakeup_id TEXT PRIMARY KEY,session_id TEXT NOT NULL REFERENCES sessions(session_id),
 request_key TEXT NOT NULL,kind TEXT NOT NULL,state TEXT NOT NULL,
 spec TEXT NOT NULL,runtime_state TEXT NOT NULL DEFAULT '{}',
 due_at REAL NOT NULL,created_at REAL NOT NULL,updated_at REAL NOT NULL,fired_at REAL,
 UNIQUE(session_id,request_key));
CREATE INDEX IF NOT EXISTS wakeups_active ON wakeups(state,due_at);
CREATE INDEX IF NOT EXISTS wakeups_session ON wakeups(session_id,state);
'''


# Keep the literal state sets in sync with the partial indexes. SQLite does
# not in general infer that an IN-list or equality implies an IN-list subset.
_SESSION_METADATA = ('session_role', 'mission_id', 'execution_phase')
_SESSION_SELECT = 'data,' + ','.join(_SESSION_METADATA)

ACTIVE_TURN_STATES = "('running','presenting')"
LIVE_INBOX_STATES = "('preparing','queued','staged','processing','unknown')"


def decode_session(db, raw, blobs=None):
    """Materialize a persisted session using an existing (possibly read-only) connection."""
    data = unpack_session(SessionInstructions(db).decode(json.loads(raw), blobs))
    return session_from_dict(normalize_session_mcp(data))


class Store:
    schema_version = 18

    def __init__(self, path, *, timeout=15):
        self.path = str(path)
        Path(path).parent.mkdir(parents=True, exist_ok=True)
        self.db = sqlite3.connect(self.path, timeout=timeout, isolation_level=None)
        self.db.row_factory = sqlite3.Row
        try:
            self.db.execute('PRAGMA foreign_keys=ON')
            if not self._schema_current():
                self.db.execute('PRAGMA auto_vacuum=INCREMENTAL')
                self.db.execute('PRAGMA journal_mode=WAL')
                with self.tx():
                    # A second opener may have upgraded while we waited for the writer.
                    if not self._schema_current():
                        self._migrate_schema()
            # Keep one normal checkpoint window of reusable allocation.
            # SQLite applies this only at reset, never to still-live frames.
            pages = self.db.execute('PRAGMA wal_autocheckpoint').fetchone()[0]
            if pages:
                size = self.db.execute('PRAGMA page_size').fetchone()[0]
                self.db.execute(f'PRAGMA journal_size_limit={32 + pages * (size + 24)}')
        except BaseException:
            self.db.close()
            raise

    def _schema_current(self):
        return self._has_schema_version(self.schema_version)

    def _has_schema_version(self, version):
        return self.db.execute("SELECT 1 FROM sqlite_schema WHERE type='table' AND name='cortex_schema'").fetchone() is not None and self.db.execute(
            'SELECT 1 FROM cortex_schema WHERE version=?', (version,)).fetchone() is not None

    def _migrate_schema(self):
        if self._has_schema_version(13):
            if not self._has_schema_version(14):
                self._install_maintenance_candidate_indexes()
                self.db.execute('INSERT INTO cortex_schema VALUES(14)')
            self._install_session_storage()
            self._install_authority()
            return
        if not self._has_schema_version(3):
            self._migrate_wire_plans()
        turn_columns = {r[1] for r in self.db.execute('PRAGMA table_info(turns)')}
        for name, kind in (
            ('owner_mode', "TEXT NOT NULL DEFAULT 'core_driven'"),
            ('owner_surface', 'TEXT'), ('origin_marker', 'TEXT'),
            ('lease_expires', 'REAL'), ('native_turn_key', 'TEXT'),
            ('surface_instance_id', 'TEXT'),
        ):
            if name not in turn_columns:
                self.db.execute(f'ALTER TABLE turns ADD COLUMN {name} {kind}')
        self.db.execute("CREATE INDEX IF NOT EXISTS turns_attached_reconcile ON turns(session_id,native_turn_key) WHERE owner_mode='attached'")
        self.db.execute('''CREATE TABLE IF NOT EXISTS native_leases(
            harness TEXT NOT NULL, native_session_id TEXT NOT NULL, owner_kind TEXT NOT NULL,
            session_id TEXT NOT NULL, surface TEXT, surface_instance_id TEXT, lease_token TEXT,
            offline_policy TEXT NOT NULL DEFAULT 'queue', acquired REAL NOT NULL,
            heartbeat REAL NOT NULL, expires REAL NOT NULL, metadata TEXT,
            PRIMARY KEY(harness,native_session_id))''')
        self.db.execute('CREATE INDEX IF NOT EXISTS native_leases_session ON native_leases(session_id)')
        self.db.execute('CREATE INDEX IF NOT EXISTS native_leases_surface_expires ON native_leases(surface,expires)')
        # A queued input that a running turn provably did not consume stays visible
        # and re-stageable, and records which turn declined it so reconciliation can
        # start its unblocked clock at that turn's finish instead of its creation.
        if 'deferred_turn_id' not in {r[1] for r in self.db.execute('PRAGMA table_info(inbox)')}:
            self.db.execute('ALTER TABLE inbox ADD COLUMN deferred_turn_id TEXT')
        columns = {r[1] for r in self.db.execute('PRAGMA table_info(inbox)')}
        for column, kind in (('author_input', 'TEXT'), ('consumption_order', 'INTEGER')):
            if column not in columns:
                self.db.execute(f'ALTER TABLE inbox ADD COLUMN {column} {kind}')
        self.db.execute('CREATE INDEX IF NOT EXISTS inbox_consumption_order ON inbox(turn_id,consumption_order) '
                        'WHERE consumption_order IS NOT NULL')
        self.db.execute("""CREATE TABLE IF NOT EXISTS notices(
            session_id TEXT NOT NULL, notice_id TEXT NOT NULL, data TEXT NOT NULL,
            projection TEXT NOT NULL, delivery_id TEXT, created REAL NOT NULL,
            PRIMARY KEY(session_id,notice_id))""")
        self.db.execute("CREATE INDEX IF NOT EXISTS deliveries_delivered_updated ON deliveries(updated DESC) WHERE state='delivered'")
        self.db.execute("CREATE INDEX IF NOT EXISTS deliveries_unreleased_updated ON deliveries(state,updated) "
                        "WHERE state='delivered' AND released=0")
        self.db.execute("CREATE INDEX IF NOT EXISTS sessions_compactable_input ON sessions(session_id) "
                        "WHERE json_extract(data,'$.config.input_parts_retention') IS NOT 'source'")
        self.db.execute("CREATE INDEX IF NOT EXISTS inbox_pending_projection ON inbox(turn_id) "
                        "WHERE state IN ('completed','interrupted','failed') "
                        "AND json_type(source_context,'$.history_pending') IS NOT NULL")
        self.db.execute("CREATE INDEX IF NOT EXISTS inbox_waiting_created ON inbox(created) WHERE state IN ('preparing','queued','staged')")
        self.db.execute("CREATE INDEX IF NOT EXISTS incidents_unresolved ON incidents(resolved,code) WHERE resolved IS NULL")
        self.db.execute("CREATE INDEX IF NOT EXISTS incidents_turn_code ON incidents(lower(code)) WHERE incident_key LIKE 'turn:%'")
        self.db.execute("CREATE INDEX IF NOT EXISTS turns_recoverable_result ON turns(turn_id) "
                        "WHERE state='completed' AND result IS NOT NULL")
        self.db.execute("CREATE INDEX IF NOT EXISTS turns_active_lookup ON turns(state,session_id,started DESC) "
                        f"WHERE state IN {ACTIVE_TURN_STATES}")
        self.db.execute("CREATE INDEX IF NOT EXISTS inbox_live_lookup ON inbox(state,session_id,created) "
                        f"WHERE state IN {LIVE_INBOX_STATES}")
        self.db.execute("CREATE INDEX IF NOT EXISTS turns_completed_session_finished ON turns(session_id,finished DESC) "
                        "WHERE state='completed'")
        self.db.execute("CREATE INDEX IF NOT EXISTS sessions_qq_channel ON sessions(json_extract(data,'$.target.channel'),session_id) "
                        "WHERE json_extract(data,'$.target.platform')='qq'")
        self.db.execute('''CREATE TABLE IF NOT EXISTS calibration_drafts(
            channel TEXT NOT NULL, thread TEXT NOT NULL, actor TEXT NOT NULL,
            state TEXT, source_key TEXT NOT NULL, response TEXT NOT NULL, PRIMARY KEY(channel,thread,actor))''')
        self.db.execute('''CREATE TABLE IF NOT EXISTS calibration_native_actors(
            harness TEXT NOT NULL, native_id TEXT NOT NULL, actor TEXT NOT NULL, PRIMARY KEY(harness,native_id))''')
        self.db.execute('''CREATE TABLE IF NOT EXISTS wakeup_origins(
            delivery_id TEXT PRIMARY KEY REFERENCES deliveries(delivery_id) ON DELETE CASCADE,
            recipient_session TEXT UNIQUE REFERENCES sessions(session_id) ON DELETE CASCADE,
            brief TEXT)''')
        from .events.schema import install
        install(self.db)
        self._install_maintenance_candidate_indexes()
        self.db.executemany('INSERT OR IGNORE INTO cortex_schema VALUES(?)', ((13,), (14,)))
        self._install_session_storage()
        self._install_authority()

    def _install_session_storage(self):
        self.db.execute("CREATE INDEX IF NOT EXISTS inbox_buffered ON inbox(session_id,created) WHERE state='buffered'")
        self.db.execute(f'CREATE INDEX IF NOT EXISTS sessions_route ON sessions'
                        f'({_PLATFORM},{_CHANNEL},{_THREAD})')
        self.db.execute(f'CREATE INDEX IF NOT EXISTS sessions_discoverable ON sessions'
                        f'(session_id,{_PLATFORM},{_CHANNEL},{_THREAD}) WHERE {_ROUTE} AND {_DURABLE} AND {_PRIVATE}')
        self.db.execute(f'CREATE INDEX IF NOT EXISTS sessions_spawn_request ON sessions'
                        f'({_PARENT_SESSION},{_SPAWN_KEY}) WHERE {_SPAWN_KEY} IS NOT NULL')
        SessionInstructions(self.db).install()
        columns = {r[1] for r in self.db.execute('PRAGMA table_info(sessions)')}
        for field in _SESSION_METADATA:
            if field not in columns:
                self.db.execute(f'ALTER TABLE sessions ADD COLUMN {field} TEXT')
        self.db.execute('CREATE INDEX IF NOT EXISTS sessions_mission_id ON sessions(mission_id) WHERE mission_id IS NOT NULL')
        self.db.executemany('INSERT OR IGNORE INTO cortex_schema VALUES(?)', ((16,), (17,)))

    def _install_authority(self):
        from .grants import install
        install(self)
        from .approvals import install as install_approvals
        install_approvals(self)
        self.db.execute('INSERT INTO cortex_schema VALUES(18)')


    def _install_maintenance_candidate_indexes(self):
        self.db.execute("CREATE INDEX IF NOT EXISTS sessions_uncompacted_ephemeral ON sessions(session_id) "
                        "WHERE json_extract(data,'$.config.ephemeral')=1 "
                        "AND IFNULL(json_extract(data,'$.config.compacted'),0)=0")
        self.db.execute("CREATE INDEX IF NOT EXISTS leases_session_active_expiry ON leases(session_id,active,expires)")
        self.db.execute("CREATE INDEX IF NOT EXISTS turns_compactable_result ON turns(finished) "
                        "WHERE result IS NOT NULL AND json_extract(result,'$.summary.kind') IS NOT 'turn_audit'")

    def _migrate_wire_plans(self):
        # executescript would implicitly commit and publish a partial migration.
        for statement in DDL.split(';'):
            if statement.strip():
                self.db.execute(statement)
        for column in ('host_generation', 'pipeline_generation'):
            if column not in {r[1] for r in self.db.execute('PRAGMA table_info(workers)')}:
                self.db.execute('ALTER TABLE workers ADD COLUMN ' + column + ' TEXT')
        for table,column in (('inbox','target'),('turns','target'),('turns','result'),('deliveries','request'),('incidents','recovery'),('incidents','published_recovery'),('incidents','public_refs'),('incidents','reported_details'),('deliveries','source_target'),('inbox','actor'),('inbox','control'),('inbox','source_context'),('delivery_parts','transport_payload'),('delivery_parts','derived_paths')):
            if column not in {r[1] for r in self.db.execute('PRAGMA table_info('+table+')')}:
                self.db.execute('ALTER TABLE '+table+' ADD COLUMN '+column+' TEXT')

        if 'prepared' not in {r[1] for r in self.db.execute('PRAGMA table_info(deliveries)')}:
            self.db.execute('ALTER TABLE deliveries ADD COLUMN prepared INTEGER NOT NULL DEFAULT 1')

        if 'released' not in {r[1] for r in self.db.execute('PRAGMA table_info(deliveries)')}:
            self.db.execute('ALTER TABLE deliveries ADD COLUMN released INTEGER NOT NULL DEFAULT 0')

        # Old prepared jobs already have wire Parts and receipts. Adopt those
        # plans without resending confirmed fragments or rerendering in-flight.
        self.db.execute('''UPDATE delivery_parts SET transport_payload=(
            SELECT value FROM deliveries d,json_each(d.parts)
            WHERE d.delivery_id=delivery_parts.delivery_id AND key=delivery_parts.ordinal)
            WHERE transport_payload IS NULL AND delivery_id IN
            (SELECT delivery_id FROM deliveries WHERE prepared=1 AND state!='delivered')''')
        self.db.executemany('INSERT OR IGNORE INTO cortex_schema VALUES(?)', [(2,), (3,)])

    def close(self):
        self.db.close()

    @staticmethod
    def semantic_equal(left, right):
        def normalize(value):
            if isinstance(value,list):return [normalize(x) for x in value]
            if isinstance(value,tuple):return [normalize(x) for x in value]
            if isinstance(value,dict):
                return {k:normalize(v) for k,v in value.items()
                        if not (value.get('kind') and k in {'files','source'} and not v)}
            return value
        return normalize(left)==normalize(right)

    @contextmanager
    def tx(self):
        nested=self.db.in_transaction
        savepoint='tx_'+uid() if nested else None
        self.db.execute('SAVEPOINT '+savepoint if nested else 'BEGIN IMMEDIATE')
        try:
            yield
            self.db.execute('RELEASE '+savepoint if nested else 'COMMIT')
        except BaseException:
            if nested:
                self.db.execute('ROLLBACK TO '+savepoint);self.db.execute('RELEASE '+savepoint)
            else:self.db.execute('ROLLBACK')
            raise

    def put_session(self, session: Session, *, default_mode='steer'):
        if default_mode not in {'interrupt', 'steer'}:
            raise ValueError('invalid default input mode')
        with self.tx():
            self._write_session(session, default_mode, self._encode_session(asdict(session)))

    def _write_session(self, session, default_mode, data):
        fields = tuple(getattr(session, key) for key in _SESSION_METADATA)
        if any(value is not None and not isinstance(value, str) for value in fields):
            raise TypeError('session metadata values must be text or null')
        self.db.execute(
            'INSERT INTO sessions(session_id,data,default_mode,session_role,mission_id,execution_phase) '
            'VALUES(?,?,?,?,?,?) ON CONFLICT(session_id) DO UPDATE SET data=excluded.data,'
            'default_mode=excluded.default_mode,session_role=excluded.session_role,'
            'mission_id=excluded.mission_id,execution_phase=excluded.execution_phase',
            (session.session_id, data, default_mode, *fields),
        )

    def related_sessions(self, *, mission_id=None, parent_session_id=None):
        if (mission_id is None) == (parent_session_id is None):
            raise ValueError('one_session_relation_required')
        where, value = ('mission_id', mission_id) if mission_id is not None else (_PARENT_SESSION, parent_session_id)
        # Materialize before asynchronous caller-side authorization.
        with closing(self.db.execute(f'SELECT {_SESSION_SELECT} FROM sessions WHERE {where}=? ORDER BY session_id', (value,))) as rows:
            blobs = {}
            return [self._decode_session(row, blobs) for row in rows]

    def session(self, session_id):
        row = self.db.execute(f'SELECT {_SESSION_SELECT} FROM sessions WHERE session_id=?', (session_id,)).fetchone()
        if row is None:
            raise KeyError(session_id)
        return self._decode_session(row)

    def _encode_session(self, data):
        # Topology resides in columns only; preserve the old JSON wire document.
        data = {key: value for key, value in data.items() if key not in _SESSION_METADATA}
        return dumps(SessionInstructions(self.db).encode(pack_session(normalize_session_mcp(data))))

    def _decode_session(self, row, blobs=None):
        return replace(decode_session(self.db, row['data'], blobs),
                       **{key: row[key] for key in _SESSION_METADATA})

    def route_sessions(self):
        """Compatibility for offline enumeration; do not use for routing."""
        return self._route_lookup()

    def _route_lookup(self, where='', params=()):
        blobs = {}
        return [self._decode_session(r, blobs) for r in self.db.execute(
            f'SELECT {_SESSION_SELECT} FROM sessions WHERE {_ROUTE} {where} ORDER BY rowid', params)]

    def sessions_at(self, target, *, durable=False):
        """Exact IM binding(s), in the same insertion order as legacy routing."""
        return self._route_lookup(f'AND {_PLATFORM}=? AND {_CHANNEL}=? AND {_THREAD} IS ?'
                                  + (f' AND {_DURABLE}' if durable else ''),
                                  (target.platform, target.channel, target.thread))

    def channel_sessions(self, platform, channel, *, durable=False):
        return self._route_lookup(f'AND {_PLATFORM}=? AND {_CHANNEL}=?'
                                  + (f' AND {_DURABLE}' if durable else ''), (platform, channel))

    def session_for_spawn_request(self, parent_session_id, request_key):
        row = self.db.execute(
            f'SELECT {_SESSION_SELECT} FROM sessions WHERE {_PARENT_SESSION}=? AND {_SPAWN_KEY}=? ORDER BY rowid LIMIT 1',
            (parent_session_id, request_key)).fetchone()
        return self._decode_session(row) if row else None

    def wakeup_target_session(self, platform, channel, thread):
        predicate, args = (f'{_THREAD}=?', (thread,)) if thread else (
            f'({_THREAD} IS NULL OR {_THREAD}=?)', ('',))
        row = self.db.execute(f'SELECT session_id FROM sessions WHERE {_ROUTE} AND {_DURABLE} '
                              f'AND {_PLATFORM}=? AND {_CHANNEL}=? AND {predicate} ORDER BY rowid LIMIT 1',
                              (platform, channel, *args)).fetchone()
        return row[0] if row else None

    def discoverable_targets(self, query=''):
        from .contracts import Target
        rows = self.db.execute(
            f'SELECT session_id,{_PLATFORM},{_CHANNEL},{_THREAD} FROM sessions INDEXED BY sessions_discoverable '
            f'WHERE {_ROUTE} AND {_DURABLE} AND {_PRIVATE} '
            f'AND instr(session_id || {_CHANNEL}, ?) > 0 ORDER BY rowid', (query,))
        return [(sid, Target(platform, channel, thread)) for sid, platform, channel, thread in rows]


    def annotate_context_decision(self, turn_id, annotations):
        """Merge telemetry with rebuild evidence without deleting explicit nulls."""
        from .context_rebuild import ensure_schema
        with self.tx():
            ensure_schema(self)
            row = self.db.execute('SELECT context_decision FROM turns WHERE turn_id=?', (turn_id,)).fetchone()
            if row is not None:
                decision = json.loads(row['context_decision'] or '{}')
                self.db.execute('UPDATE turns SET context_decision=? WHERE turn_id=?',
                                (dumps({**decision, **annotations}), turn_id))

    def update_native(self, session_id, native_session_id):
        with self.tx():
            data = json.loads(self.db.execute('SELECT data FROM sessions WHERE session_id=?', (session_id,)).fetchone()[0])
            data['native_session_id'] = native_session_id
            self.db.execute('UPDATE sessions SET data=? WHERE session_id=?', (dumps(data), session_id))

    def bind_harness(self, session_id, backend, native_session_id, *, runtime=None):
        with self.tx():
            previous = self.session(session_id)
            value=asdict(previous);config=value['config'];old=value['harness']
            from .harness_registry import native_key, provider_native
            # Once runtime differs from the preferred route, keep that choice
            # independently even for rows created before model_binding.
            if (backend == old and provider_native(backend) and runtime
                    and 'provider' in runtime and runtime['provider'] != config.get('provider')):
                from .model_selection import legacy_binding
                if not config.get('model_binding') and not config.get('session_choice'):
                    config['model_binding'] = legacy_binding(previous)
            config.setdefault('preferred_harness',old)
            if value.get('native_session_id'):
                config.setdefault('native_sessions', {})[native_key(old, config)] = value['native_session_id']
            if backend!=old:
                saved=config.setdefault('harnesses',{}).setdefault(old,{})
                for field in ('model','effort','provider','context_window','max_tokens'):
                    if config.get(field) is not None:saved.setdefault(field,config[field])
                    config.pop(field,None)
                for field,val in config.get('harnesses',{}).get(backend,{}).items():config[field]=val
            native=config.setdefault('native_sessions',{})
            from .harness_registry import apply_native_binding
            apply_native_binding(backend, config, runtime)
            config.pop('runtime_model_evidence', None)
            if runtime and runtime.get('transport'):
                config['runtime_model_evidence'] = {
                    'harness': backend,
                    **{key: runtime[key] for key in ('transport', 'provider', 'effective_provider', 'model', 'effort', 'supports_audio_input')
                       if key in runtime},
                }
            native[native_key(backend, config)]=native_session_id
            value['harness']=backend;value['native_session_id']=native_session_id
            self.db.execute('UPDATE sessions SET data=? WHERE session_id=?',(self._encode_session(value),session_id))
            # Failure may occur before a TurnResult exists. Keep the actual
            # running attempt identity on the turn, independent of later
            # session recovery/model changes.
            self.db.execute("UPDATE turns SET native_session_id=? WHERE session_id=? AND state='running'",
                            (native_session_id, session_id))

    def ingest(self, session_id, source_key, parts, *, kind='user', mode=None, preparing=False, target=None,actor=None,control=None,source_context=None,author_input=None):
        if kind not in {'user', 'c2c', 'delivery_recovery', 'observation','control','provider','automatic'}:
            raise ValueError('invalid input kind')
        with self.tx():
            session = self.db.execute('SELECT default_mode FROM sessions WHERE session_id=?', (session_id,)).fetchone()
            if session is None:
                raise KeyError(session_id)
            mode = mode or ('queue' if kind in {'observation','provider','automatic'} else 'steer' if kind != 'user' else session['default_mode'])
            from .platform_registry import supports
            if mode == 'interrupt' and kind == 'user' and target and supports(target.platform, 'collaborator_interrupt_queue') and (
                    source_context or {}).get('actor_role') == 'collaborator':
                mode = 'queue'
            if mode not in {'steer', 'interrupt','queue', 'passive'}:
                raise ValueError('invalid input mode')
            if mode == 'passive':
                from .passive_c2c import require_target, validate_options
                if kind != 'c2c' or preparing:
                    raise ValueError('passive_input_requires_ready_c2c')
                ctx = dict(source_context or {})
                validate_options('c2c', {'wake': 'next_turn', 'coalesce_key': ctx.get('coalesce_key')})
                require_target(self.session(session_id), ctx.get('c2c_provenance'))
                existing = self.db.execute('SELECT item_id FROM inbox WHERE session_id=? AND kind=? AND source_key=?',
                                           (session_id, kind, source_key)).fetchone()
                if existing:
                    return existing[0]
                key = ctx.get('coalesce_key')
                if key is not None:
                    ctx['coalesce_key'] = key.strip()
                    if not ctx.get('source_session'):
                        raise ValueError('passive_coalesce_requires_source_session')
                    self.db.execute("UPDATE inbox SET state='superseded' WHERE session_id=? AND state='buffered' "
                                    "AND json_extract(source_context,'$.source_session')=? "
                                    "AND json_extract(source_context,'$.coalesce_key')=?",
                                    (session_id, ctx['source_session'], ctx['coalesce_key']))
                source_context = ctx
            if kind == 'user' and mode != 'queue' and target and supports(target.platform, 'model_switch_queue'):
                # Group model changes and message admission serialize on this DB.
                # A turn already sent to the old model may finish but not take new text.
                if self.db.execute("""SELECT 1 FROM turns JOIN sessions USING(session_id)
                        WHERE turns.session_id=? AND turns.state='running'
                        AND turns.turn_id=json_extract(sessions.data,'$.config.model_switch_after_turn')""",
                        (session_id,)).fetchone():
                    mode = 'queue'
            item_id = uid()
            self.db.execute('INSERT OR IGNORE INTO inbox(item_id,session_id,source_key,kind,mode,parts,state,created,target,actor,control,source_context,author_input) '
                            'VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?)', (item_id, session_id, source_key, kind, mode,
                            dumps([asdict(p) for p in parts]), 'buffered' if mode == 'passive' else 'preparing' if preparing else 'queued', time.time(), dumps(asdict(target)) if target else None,actor,dumps(control) if control else None,dumps(source_context) if source_context else None,
                            dumps(asdict(author_input)) if author_input is not None and kind == 'user' and actor and control is None else None))
            return self.db.execute('SELECT item_id FROM inbox WHERE session_id=? AND kind=? AND source_key=?',
                                   (session_id, kind, source_key)).fetchone()[0]

    async def read_snapshot(self, read, *args):
        """Run a read-only projection without holding up an async host."""
        if self.path == ':memory:':
            return read(self.db, *args)

        def snapshot():
            uri = Path(self.path).resolve().as_uri() + '?mode=ro'
            with closing(sqlite3.connect(uri, uri=True, timeout=1)) as db:
                db.row_factory = sqlite3.Row
                db.execute('BEGIN')
                return read(db, *args)

        return await asyncio.to_thread(snapshot)

    def _group_busy_unlocked(self, group_id: str) -> dict | None:
        return self._group_busy_detail(self.db, group_id)

    @staticmethod
    def _group_busy_detail(db, group_id: str, platform=None) -> dict | None:
        if platform is None:
            from .platform_registry import lifecycle
            platform = next(iter(lifecycle('legacy_group_platform')), None)
        channel = str(group_id)
        for row in db.execute(
            "SELECT t.turn_id, t.session_id, coalesce(nullif(t.target,''),json_extract(s.data,'$.target')) AS target "
            f"FROM turns t JOIN sessions s USING(session_id) WHERE t.state IN {ACTIVE_TURN_STATES}"
        ):
            target = json.loads(row['target'] or '{}')
            if target.get('platform') == platform and str(target.get('channel')) == channel:
                return {'busy': True, 'reason': 'active_turn', 'session_id': row['session_id'], 'turn_id': row['turn_id']}
        for row in db.execute(
            "SELECT i.item_id, i.session_id, i.kind, coalesce(nullif(i.target,''),json_extract(s.data,'$.target')) AS target "
            f"FROM inbox i JOIN sessions s USING(session_id) WHERE i.state IN {LIVE_INBOX_STATES} AND i.state!='unknown'"
        ):
            target = json.loads(row['target'] or '{}')
            if target.get('platform') == platform and str(target.get('channel')) == channel:
                return {'busy': True, 'reason': 'pending_inbox', 'session_id': row['session_id'], 'item_id': row['item_id'], 'kind': row['kind']}
        return None

    def group_activity_state(self, group_id: str, *, platform=None) -> dict:
        if platform is None:
            from .platform_registry import lifecycle
            platform = next(iter(lifecycle('legacy_group_platform')), None)
        busy = self._group_busy_detail(self.db, str(group_id), platform)
        # One indexed newest-turn lookup per session in this group. Fetch the
        # result body only for the final winner, not for each candidate.
        last_completed = self.db.execute("""
            SELECT turn_id, session_id, finished, result FROM turns WHERE rowid=(
                SELECT t.rowid FROM sessions s JOIN turns t ON t.rowid=(
                    SELECT recent.rowid FROM turns recent
                    WHERE recent.session_id=s.session_id AND recent.state='completed'
                    ORDER BY recent.finished DESC LIMIT 1
                )
                WHERE json_extract(s.data,'$.target.platform')=?
                  AND json_extract(s.data,'$.target.channel')=?
                ORDER BY t.finished DESC LIMIT 1
            )""",
            (platform, str(group_id)),
        ).fetchone()
        return {
            'group_id': str(group_id),
            'busy': bool(busy),
            'idle': not bool(busy),
            'busy_detail': busy,
            'last_completed_turn': dict(last_completed) if last_completed else None,
        }

    def admit_observation(self, group_id: str, session: Session, source_key: str, parts, *, target=None, control=None) -> dict:
        with self.tx():
            old = self.db.execute(
                "SELECT item_id FROM inbox WHERE session_id=? AND source_key=? AND kind='observation'",
                (session.session_id, source_key),
            ).fetchone()
            if old:
                return {'admitted': True, 'session_id': session.session_id, 'item_id': old[0]}
            busy = self._group_busy_detail(self.db, str(group_id), session.target.platform)
            if busy is not None:
                return {'admitted': False, 'disposition': 'busy_skip', **busy}
            cfg = {**session.config, 'ephemeral': True, 'no_capacity_wait': True, 'observation': True}
            bound = replace(session, config=cfg)
            from .model_selection import refresh_model
            bound = refresh_model(self, bound, new=True)
            self._write_session(bound, 'steer', dumps(SessionInstructions(self.db).encode(
                {key: value for key, value in asdict(bound).items() if key not in _SESSION_METADATA}
            )))
            from .source_events import admit
            actual = admit(self, bound.session_id, source_key, parts,
                source=session.target.platform+'.observation', event_type='observation.admitted',
                scope=Target(session.target.platform,str(group_id)), payload={},
                target=target, actor='activity-observer', control=control, kind='observation', mode='queue')
            return {'admitted': True, 'session_id': bound.session_id, 'item_id': actual}

    def skip_unstarted_observations(self, session_id: str, *, reason: str = 'busy_skip') -> int:
        with self.tx():
            cur = self.db.execute(
                "UPDATE inbox SET state='completed',disposition=? "
                "WHERE session_id=? AND kind='observation' AND state='queued' AND turn_id IS NULL",
                (reason, session_id),
            )
            return int(cur.rowcount or 0)

    def mark_explicit_final(
        self,
        session_id: str,
        turn_id: str,
        *,
        silent: bool = False,
        watch_followup: bool = False,
        delivery_id: str | None = None,
        text: str = '',
        message_id: str | None = None,
    ):
        with self.tx():
            data = asdict(self.session(session_id))
            cfg = data.setdefault('config', {})
            previous_turn_id = cfg.get('explicit_final_turn_id')
            cfg['explicit_final_turn_id'] = turn_id
            cfg['explicit_final_silent'] = bool(silent)
            cfg['explicit_final_watch_followup'] = bool(watch_followup)
            cfg['explicit_final_text'] = str(text or '')
            cfg['explicit_final_message_id'] = str(message_id) if message_id else None
            if delivery_id:
                cfg['explicit_final_delivery_id'] = delivery_id
            elif previous_turn_id != turn_id or silent:
                cfg.pop('explicit_final_delivery_id', None)
            self.db.execute('UPDATE sessions SET data=? WHERE session_id=?', (self._encode_session(data), session_id))

    def mark_confirmed_reaction(
        self,
        session_id: str,
        turn_id: str,
        *,
        emoji_id: int,
        message_id: str,
        reaction: str | None = None,
    ):
        with self.tx():
            data = asdict(self.session(session_id))
            cfg = data.setdefault('config', {})
            existing = cfg.get('confirmed_reactions') if cfg.get('confirmed_reaction_turn_id') == turn_id else []
            if not isinstance(existing, list):
                existing = []
            entry = {
                'emoji_id': int(emoji_id),
                'message_id': str(message_id),
                **({'reaction': str(reaction)} if reaction else {}),
            }
            if entry not in existing:
                existing.append(entry)
            cfg['confirmed_reaction_turn_id'] = turn_id
            cfg['confirmed_reactions'] = existing
            self.db.execute('UPDATE sessions SET data=? WHERE session_id=?', (self._encode_session(data), session_id))

    def prepared(self, item_id, parts):
        self.db.execute("UPDATE inbox SET parts=?,state='queued' WHERE item_id=? AND state='preparing'",
                        (dumps([asdict(p) for p in parts]), item_id))

    def active_turn(self, session_id):
        row = self.db.execute("SELECT * FROM turns WHERE session_id=? AND state='running'", (session_id,)).fetchone()
        return dict(row) if row else None

    def admitted_turn_principals(self, session_id, turn_id):
        return self.db.execute("""SELECT kind, actor, source_context FROM inbox
            WHERE turn_id=? AND session_id=? AND control IS NULL
              AND coalesce(disposition,'')<>'steer_rejected'""", (turn_id, session_id)).fetchall()

    @staticmethod
    def input_item(row):
        context = json.loads(row['source_context']) if row['source_context'] else {}
        kind = _input_kind(row['kind'], row['source_key'], row['actor'], context)
        return InputItem(row['item_id'], kind, row['mode'], tuple(Part(**p) for p in json.loads(row['parts'])),
                         Target(**json.loads(row['target'])) if row['target'] else None, row['actor'],
                         json.loads(row['control']) if row['control'] else None, row['source_key'], context)

    @contextmanager
    def reserve_core_native(self, session):
        """Arbitrate Surface admission before starting a Worker for a known native id."""
        if not session.native_session_id:
            yield True
            return
        reservation = uid()
        acquired = False
        with self.tx():
            now = time.time()
            row = self.db.execute('SELECT * FROM native_leases WHERE harness=? AND native_session_id=?',
                                  (session.harness, session.native_session_id)).fetchone()
            busy = False
            if row:
                if row['owner_kind'] == 'surface_attach':
                    busy = row['expires'] > now
                else:
                    active = self.db.execute("SELECT 1 FROM turns WHERE session_id=? AND state='running'",
                                             (row['session_id'],)).fetchone()
                    busy = bool(active or (row['lease_token'] and row['expires'] > now))
            if not busy:
                metadata = json.loads(row['metadata'] or '{}') if row else {}
                if row and row['owner_kind'] == 'surface_attach' and row['surface_instance_id']:
                    retired = list(metadata.get('retired_instances') or [])
                    if row['surface_instance_id'] not in retired:
                        retired.append(row['surface_instance_id'])
                    metadata['retired_instances'] = retired
                self.db.execute('''INSERT INTO native_leases
                    (harness,native_session_id,owner_kind,session_id,lease_token,acquired,heartbeat,expires,metadata)
                    VALUES(?,?,'core_worker',?,?,?,?,?,?)
                    ON CONFLICT(harness,native_session_id) DO UPDATE SET owner_kind=excluded.owner_kind,
                    session_id=excluded.session_id,surface=NULL,surface_instance_id=NULL,
                    lease_token=excluded.lease_token,acquired=excluded.acquired,heartbeat=excluded.heartbeat,
                    expires=excluded.expires,metadata=excluded.metadata''',
                    (session.harness, session.native_session_id, session.session_id, reservation,
                     now, now, now+60, dumps(metadata)))
                acquired = True
        try:
            yield acquired
        finally:
            if acquired:
                self.db.execute("UPDATE native_leases SET lease_token=NULL,expires=0 WHERE owner_kind='core_worker' AND lease_token=?", (reservation,))

    @asynccontextmanager
    async def reserve_core_native_while_waiting(self, session):
        with self.reserve_core_native(session) as acquired:
            renewal = None
            if acquired and session.native_session_id:
                row = self.db.execute('SELECT lease_token FROM native_leases WHERE harness=? AND native_session_id=?',
                                      (session.harness, session.native_session_id)).fetchone()
                token = row['lease_token']

                async def renew():
                    while True:
                        await asyncio.sleep(20)
                        now = time.time()
                        self.db.execute("UPDATE native_leases SET heartbeat=?,expires=? WHERE owner_kind='core_worker' AND lease_token=?",
                                        (now, now + 60, token))

                renewal = asyncio.create_task(renew())
            try:
                yield acquired
            finally:
                if renewal:
                    renewal.cancel()
                    await asyncio.gather(renewal, return_exceptions=True)

    def take_box(self, session_id):
        with self.tx():
            from .update.gate import admission_paused
            if (self.db.execute(f'SELECT 1 FROM turns WHERE session_id=? AND state IN {ACTIVE_TURN_STATES}',
                                (session_id,)).fetchone() or admission_paused(self.path)):
                return None
            session = self.session(session_id)
            if session.config.get('execution_owner') == 'surface':
                return None
            if session.native_session_id and self.db.execute(
                    "SELECT 1 FROM native_leases WHERE harness=? AND native_session_id=? "
                    "AND owner_kind='surface_attach' AND expires>?",
                    (session.harness, session.native_session_id, time.time())).fetchone():
                return None
            if session.native_session_id and self.db.execute(
                    "SELECT 1 FROM native_leases l JOIN turns t ON t.session_id=l.session_id "
                    "WHERE l.harness=? AND l.native_session_id=? AND l.owner_kind='core_worker' "
                    "AND t.state='running' LIMIT 1", (session.harness, session.native_session_id)).fetchone():
                return None
            if session.native_session_id and self.db.execute(
                    "SELECT 1 FROM native_leases WHERE harness=? AND native_session_id=? AND owner_kind='core_worker' "
                    "AND session_id!=? AND lease_token IS NOT NULL AND expires>?",
                    (session.harness, session.native_session_id, session_id, time.time())).fetchone():
                return None
            pending = self.db.execute("SELECT * FROM inbox WHERE session_id=? AND state IN ('queued','preparing') AND turn_id IS NULL "
                                   'ORDER BY created,rowid', (session_id,)).fetchall()
            rows = []
            from .managed_actions import managed
            managed_binding = managed(session)
            from .platform_registry import supports
            speaker_boundary = (managed_binding or session.config.get('profile_preferences_file') or
                                (supports(session.target.platform, 'owner_speaker_boundary') and session.config.get('owner_user_id')))
            principal = None
            for row in pending:
                if (row["actor"] or "").startswith(("cortex:event", "cortex:wakeup", "companion:")):
                    from .events.settlement import authorize_input
                    if not authorize_input(self, row):continue
                if row['state'] == 'preparing' or row['control']: break
                actor = self._admission_boundary(row, managed=managed_binding, humans=speaker_boundary)
                if rows and actor != principal:
                    break
                principal = actor
                rows.append(row)
            if not rows:
                return None
            box_id, turn_id = uid(), uid()
            destination = next((r['target'] for r in reversed(rows) if r['target']), dumps(asdict(session.target)))
            from .grants import binding
            origin, _, _ = binding(self, session_id)
            if origin:
                # The canonical lease -> turn -> target relationship also
                # serves older audience ACL readers. Keep the admitted origin
                # here even when a child executes under another binding.
                destination = dumps({key: origin[key] for key in ('platform','channel','thread')})
            from .passive_c2c import compatible_trigger
            if compatible_trigger(session, rows):
                # A staged snapshot can be returned after a newer one arrived
                # (or was consumed). Preserve the same latest-snapshot contract.
                self.db.execute("""UPDATE inbox AS old SET state='superseded'
                    WHERE old.session_id=? AND old.state='buffered'
                      AND json_extract(old.source_context,'$.coalesce_key') IS NOT NULL
                      AND EXISTS(SELECT 1 FROM inbox newer
                        WHERE newer.session_id=old.session_id AND newer.mode='passive'
                          AND (newer.created,newer.rowid)>(old.created,old.rowid)
                          AND json_extract(newer.source_context,'$.source_session')=json_extract(old.source_context,'$.source_session')
                          AND json_extract(newer.source_context,'$.coalesce_key')=json_extract(old.source_context,'$.coalesce_key'))""",
                                (session_id,))
                buffered = self.db.execute("SELECT * FROM inbox WHERE session_id=? AND state='buffered' "
                                           "AND turn_id IS NULL ORDER BY created,rowid", (session_id,)).fetchall()
                rows = [r for r in buffered if json.loads(r['source_context'] or '{}').get('c2c_provenance') == 'owner'] + rows
            lineage, owner_input = self._admit_authority(session, rows)
            self.db.execute('''INSERT INTO turns(turn_id,session_id,box_id,state,native_session_id,started,target,
                            trust_lineage,owner_input) VALUES(?,?,?,?,?,?,?,?,?)''',
                            (turn_id, session_id, box_id, 'running', session.native_session_id, time.time(),
                             destination, lineage or 'external', owner_input))
            if session.native_session_id:
                now = time.time()
                previous = self.db.execute('SELECT * FROM native_leases WHERE harness=? AND native_session_id=?',
                                           (session.harness, session.native_session_id)).fetchone()
                metadata = json.loads(previous['metadata'] or '{}') if previous else {}
                if previous and previous['owner_kind'] == 'surface_attach' and previous['surface_instance_id']:
                    retired = list(metadata.get('retired_instances') or [])
                    if previous['surface_instance_id'] not in retired:
                        retired.append(previous['surface_instance_id'])
                    metadata['retired_instances'] = retired
                self.db.execute('''INSERT INTO native_leases
                    (harness,native_session_id,owner_kind,session_id,acquired,heartbeat,expires,metadata)
                    VALUES(?,?,'core_worker',?,?,?,?,?)
                    ON CONFLICT(harness,native_session_id) DO UPDATE SET
                      owner_kind=excluded.owner_kind,session_id=excluded.session_id,surface=NULL,
                      surface_instance_id=NULL,lease_token=NULL,acquired=excluded.acquired,
                      heartbeat=excluded.heartbeat,expires=excluded.expires,metadata=excluded.metadata''',
                    (session.harness, session.native_session_id, session_id, now, now, 1e100, dumps(metadata)))
            # Bound inputs are staged for this turn's native prompt, never queued:
            # only a probe that watched the native can prove them consumed. The
            # 'turn_input' disposition keeps their deterministic-failure boundary
            # (terminal, not replayed) distinct from a re-stageable steer.
            self.db.executemany("UPDATE inbox SET state='staged',box_id=?,turn_id=?,disposition='turn_input',error=NULL,"
                                "deferred_turn_id=NULL WHERE item_id=?",
                                [(box_id, turn_id, r['item_id']) for r in rows])
            return InputBox(box_id, turn_id, session_id, tuple(self.input_item(r) for r in rows))

    def _admit_authority(self, session, rows):
        from .actor_trust import merge, session_lineage, stamp
        lineage = session_lineage(self, session.session_id)
        owner_input = False
        for row in rows:
            if row['mode'] == 'passive':
                # A FYI can accompany a real trigger, but cannot anchor it.
                self.db.execute("UPDATE inbox SET trust_lineage='external' WHERE item_id=?", (row['item_id'],))
                continue
            context = json.loads(row['source_context'] or '{}')
            kind = _input_kind(row['kind'], row['source_key'], row['actor'], context)
            # An automated host-stamped C2C notice still carries its producer.
            if row['kind'] == 'c2c' and context.get('c2c_provenance'):
                kind = 'c2c'
            incoming, owner = stamp(session, kind, row['actor'], context, db=self.db)
            lineage = merge(lineage, incoming)
            self.db.execute('UPDATE inbox SET trust_lineage=? WHERE item_id=?',
                            (lineage or 'external', row['item_id']))
            owner_input |= owner
        self.db.execute('UPDATE sessions SET trust_lineage=? WHERE session_id=?',
                        (lineage, session.session_id))
        return lineage, bool(lineage == 'owner' and owner_input)

    def defer_unsubmitted(self, turn_id):
        with self.tx():
            if self.db.execute("SELECT 1 FROM inbox WHERE turn_id=? AND state IN ('processing','unknown')",(turn_id,)).fetchone():
                raise ValueError('cannot defer consumed/uncertain input')
            self.db.execute("UPDATE inbox SET state=CASE WHEN mode='passive' THEN 'buffered' ELSE 'queued' END,turn_id=NULL,box_id=NULL,disposition=NULL,error=NULL,"
                            "deferred_turn_id=? WHERE turn_id=? AND state IN ('queued','staged')",(turn_id,turn_id))
            self.db.execute("UPDATE turns SET state='deferred',finished=? WHERE turn_id=? AND state='running'",(time.time(),turn_id))
            self._resolve_controls()
            self._resolve_turns()

    def defer_box_suffix(self, turn_id, item_ids, target):
        """Release an unsubmitted prompt suffix at an executor boundary.

        The original order and the declined-turn marker keep younger steers
        behind the suffix and tell reconciliation when the wait ends.
        """
        with self.tx():
            turn = self.db.execute("SELECT session_id FROM turns WHERE turn_id=? AND state='running'",
                                   (turn_id,)).fetchone()
            if not turn:
                raise ValueError('cannot split a settled input box')
            changed = self.db.executemany(
                "UPDATE inbox SET state=CASE WHEN mode='passive' THEN 'buffered' ELSE 'queued' END,box_id=NULL,turn_id=NULL,disposition=NULL,error=NULL,"
                "deferred_turn_id=? WHERE item_id=? AND turn_id=? AND state='staged' AND disposition='turn_input'",
                [(turn_id, item_id, turn_id) for item_id in item_ids],
            )
            if changed.rowcount != len(item_ids):
                raise ValueError('cannot defer submitted or unowned input')
            from .grants import binding
            if not binding(self, turn['session_id'])[0]:
                self.db.execute('UPDATE turns SET target=? WHERE turn_id=?', (dumps(asdict(target)),turn_id))

    # One session runs one turn at a time, so the steer prefix is the whole pending
    # order: steers this turn holds but has not confirmed, and steers a turn already
    # declined (deferred to the next turn), are barriers. A younger steer may never
    # overtake an older unstarted steer. The turn's own prompt is not a steer
    # barrier, so correcting a running turn never waits on its prompt receipt.
    _STEER_PREFIX = (
        "SELECT * FROM inbox i WHERE i.session_id=? AND "
        "((i.turn_id IS NULL AND i.state IN ('queued','preparing')) "
        # Only once the native holds this turn's prompt (some item confirmed) can a
        # staged steer be a finished submission awaiting receipt; before that the
        # prompt is still being assembled and a correction must merge into it.
        " OR (i.turn_id=? AND i.state='staged' AND i.mode='steer' AND EXISTS("
        "SELECT 1 FROM inbox p WHERE p.session_id=i.session_id AND p.turn_id=? AND p.state='processing'))) "
        "ORDER BY i.created,i.rowid")

    @staticmethod
    def _steer_prefix_eligible(row, turn_id):
        return bool(row) and (row['state'] == 'queued' and row['mode'] == 'steer'
                              and not row['control'] and row['deferred_turn_id'] != turn_id)

    @staticmethod
    def _inbox_calibration_actor(row, *, humans=True):
        # Match InputItem's normalized kind, including legacy scheduled users.
        kind = row['kind']
        if kind == 'c2c':
            context = json.loads(row['source_context'] or '{}')
            provenance = context.get('c2c_provenance')
            if provenance in ('collaborator', 'owner'):
                # Neither selects a human personal calibration profile.
                return ('c2c', provenance)
        if not humans:
            return None
        if kind == 'user':
            context = json.loads(row['source_context']) if row['source_context'] else {}
            kind = _input_kind(kind, row['source_key'], row['actor'], context)
        return input_actor(kind, row['actor'])

    @classmethod
    def _admission_boundary(cls, row, *, managed, humans):
        calibration = cls._inbox_calibration_actor(row, humans=humans)
        if managed:
            from .managed_actions import admission_principal
            return admission_principal(row), calibration
        return calibration

    @classmethod
    def steer_calibration_boundary(cls, db, session_id, turn_id, config):
        """Read the turn's principal from its bound FIFO head, without writing.

        Used by both staging and reconciliation. No anchor means no evidence
        of a calibration barrier; an anchor with actor None is a neutral turn.
        """
        managed_binding = 'managed_capabilities' in config
        anchor = db.execute(
            "SELECT kind,actor,source_key,source_context,target FROM inbox "
            "WHERE session_id=? AND turn_id=? ORDER BY created,rowid LIMIT 1",
            (session_id, turn_id),
        ).fetchone()
        if anchor is None:
            return None
        from .platform_registry import supports
        humans = (config.get('profile_preferences_file') or
                  (config.get('owner_user_id') and supports(json.loads(anchor['target'] or '{}').get('platform'), 'owner_speaker_boundary')))
        def boundary(row):
            return cls._admission_boundary(row, managed=managed_binding, humans=humans)
        principal = boundary(anchor)
        return lambda row: boundary(row) != principal

    @classmethod
    def _steer_matches(cls, row, turn_id, default, expected, calibration_boundary):
        return (cls._steer_prefix_eligible(row, turn_id)
                and (json.loads(row['target']) if row['target'] else default) == expected
                and (calibration_boundary is None or not calibration_boundary(row)))

    def stage_steers(self, turn_id):
        # The common idle tick must not join the single SQLite writer queue.
        # The snapshot is only a negative hint; eligibility is re-read inside tx().
        turn = self.db.execute("SELECT session_id,target FROM turns WHERE turn_id=? AND state='running'",
                               (turn_id,)).fetchone()
        if turn is None:
            return ()
        head = self.db.execute(self._STEER_PREFIX + ' LIMIT 1',
                               (turn['session_id'], turn_id, turn_id)).fetchone()
        if not self._steer_prefix_eligible(head, turn_id):
            return ()
        session = self.session(turn['session_id'])
        default = asdict(session.target)
        expected = json.loads(turn['target']) if turn['target'] else default
        boundary = self.steer_calibration_boundary(self.db, session.session_id, turn_id, session.config)
        if not self._steer_matches(head, turn_id, default, expected, boundary):
            return ()
        with self.tx():
            turn=self.db.execute("SELECT * FROM turns WHERE turn_id=? AND state='running'",(turn_id,)).fetchone()
            if turn is None:return ()
            queued=self.db.execute(self._STEER_PREFIX,(turn['session_id'],turn_id,turn_id)).fetchall()
            session = self.session(turn['session_id'])
            default = asdict(session.target)
            expected = json.loads(turn['target']) if turn['target'] else default
            boundary = self.steer_calibration_boundary(self.db, session.session_id, turn_id, session.config)
            rows = []
            for row in queued:
                if (row["actor"] or "").startswith(("cortex:event", "cortex:wakeup", "companion:")):
                    from .events.settlement import authorize_input
                    if not authorize_input(self, row):continue
                if not self._steer_matches(row, turn_id, default, expected, boundary):
                    break
                rows.append(row)
            if rows:
                lineage, _ = self._admit_authority(session, rows)
                from .actor_trust import merge
                self.db.execute('UPDATE turns SET trust_lineage=? WHERE turn_id=?',
                                (merge(turn['trust_lineage'], lineage), turn_id))
            self.db.executemany("UPDATE inbox SET state='staged',box_id=?,turn_id=?,disposition=NULL,error=NULL,"
                                "deferred_turn_id=NULL WHERE item_id=?",
                                [(turn['box_id'],turn_id,r['item_id']) for r in rows])
            return tuple(self.input_item(row) for row in rows)

    def defer_rejected_steers(self, turn_id, item_ids):
        """Record a proven pre-consumption rejection as an explicit next-turn input.

        ``deferred_turn_id`` keeps it out of this turn's steer prefix (no retry
        spin, no overtaking) while staying visible to takeover and reconciliation.
        """
        ids = tuple(item_ids or ())
        if not ids:
            return 0
        with self.tx():
            cur = self.db.executemany(
                "UPDATE inbox SET state=CASE WHEN mode='passive' THEN 'buffered' ELSE 'queued' END,box_id=NULL,turn_id=NULL,disposition=NULL,error=NULL,"
                "deferred_turn_id=? WHERE item_id=? AND turn_id=? AND state IN ('staged','failed','unknown')",
                [(turn_id, iid, turn_id) for iid in ids],
            )
            self._resolve_controls()
            return int(cur.rowcount or 0)

    def consumed(self, turn_id, item_ids):
        with self.tx():
            sequence = self.db.execute(
                'SELECT coalesce(max(consumption_order),0) FROM inbox WHERE turn_id=? AND consumption_order IS NOT NULL',
                (turn_id,)
            ).fetchone()[0]
            for item in item_ids:
                updated = self.db.execute(
                    "UPDATE inbox SET state='processing',disposition=NULL,error=NULL,deferred_turn_id=NULL,consumption_order=? "
                    "WHERE item_id=? AND turn_id=? AND state IN ('queued','staged')",
                    (sequence + 1, item, turn_id))
                sequence += updated.rowcount
            self._resolve_controls()
            self._resolve_turns()

    def interrupt(self, turn_id, consumed_item_ids, spin=None):
        """Run only after native cancellation/consumption reconciliation."""
        with self.tx():
            turn = self.db.execute("SELECT * FROM turns WHERE turn_id=? AND state='running'", (turn_id,)).fetchone()
            if turn is None:
                return
            rows = self.db.execute('SELECT * FROM inbox WHERE turn_id=?', (turn_id,)).fetchall()
            for row in rows:
                known = row['state'] == 'processing' or (consumed_item_ids is not None and row['item_id'] in consumed_item_ids)
                if known:
                    self.db.execute("UPDATE inbox SET state='interrupted' WHERE item_id=?", (row['item_id'],))
                elif consumed_item_ids is None and row['disposition'] != 'steer_rejected':
                    self.db.execute("UPDATE inbox SET state='unknown',error=? WHERE item_id=?",
                                    (dumps({'code': 'consumption_unknown'}), row['item_id']))
                else:
                    self.db.execute("UPDATE inbox SET state=CASE WHEN mode='passive' THEN 'buffered' ELSE 'queued' END,box_id=NULL,turn_id=NULL,disposition=NULL,error=NULL,"
                                    "deferred_turn_id=? WHERE item_id=?", (turn_id, row['item_id']))
            self.db.execute("UPDATE turns SET state='interrupted',finished=? WHERE turn_id=?", (time.time(), turn_id))
            if spin:
                from .context_rebuild import ensure_schema
                ensure_schema(self)
                self.db.execute("""UPDATE turns SET context_decision=json_set(
                    coalesce(context_decision,'{}'),'$.worker_spin_guard',json(?)),result=?
                    WHERE turn_id=?""", (dumps(spin), dumps({'code': 'spin_guard_repeated_failure'}), turn_id))
            self.db.execute('UPDATE leases SET active=0 WHERE task_id=?', (turn_id,))
            self._resolve_controls()
            self._resolve_turns()

    def force_stop_snapshot(self, session_id, *, expected_turn_id=None, cutoff_ts=None):
        """Caller holds tx(): bind a stop to the admission boundary, not execution time."""
        cutoff = time.time() if cutoff_ts is None else cutoff_ts
        turn = self.db.execute("SELECT turn_id,started FROM turns WHERE session_id=? "
                              "AND state IN ('running','presenting') ORDER BY started DESC LIMIT 1",
                              (session_id,)).fetchone()
        expected = expected_turn_id if expected_turn_id is not None else (
            turn['turn_id'] if turn and turn['started'] <= cutoff else '')
        owner = None
        if self.db.execute("SELECT 1 FROM sqlite_master WHERE name='runtime_owners'").fetchone():
            owner = self.db.execute("SELECT token,pid,birth,state FROM runtime_owners WHERE session_id=?",
                                    (session_id,)).fetchone()
        if owner is None:
            owner = self.db.execute("SELECT '' AS token,pid,birth,state FROM workers WHERE session_id=?",
                                    (session_id,)).fetchone()
        if turn and (turn['turn_id'] != expected or turn['started'] > cutoff):
            owner = None
        return {'expected_turn_id': expected, 'cutoff_ts': cutoff,
                'expected_owner': dict(owner) if owner else {}}

    def force_stop(self, session_id: str, *, expected_turn_id: str | None = None,
                   cutoff_ts: float | None = None, force_close_owner: bool = False,
                   expected_owner: dict | None = None, member_actor: str | None = None,
                   member_starter: str | None = None) -> dict:
        """Immediately terminate active/pending session work in SQLite without waiting on worker RPC."""
        from .runtime.pool import alive
        now = time.time()
        cutoff = now if cutoff_ts is None else float(cutoff_ts)
        with self.tx():
            if member_actor is not None:
                from azimuthd.core.actor_trust import may_interrupt
                if not may_interrupt(self, self.session(session_id), member_actor, expected_turn_id,
                                     verified_starter=member_starter):
                    return {'forbidden': True}
            if expected_owner is None:
                snapshot = self.force_stop_snapshot(session_id, expected_turn_id=expected_turn_id, cutoff_ts=cutoff)
                expected_owner = snapshot['expected_owner']
            has_owners_table = bool(self.db.execute(
                "SELECT 1 FROM sqlite_master WHERE name='runtime_owners'").fetchone())
            current = self.db.execute('SELECT token,pid,birth,state FROM runtime_owners WHERE session_id=?',
                                      (session_id,)).fetchone() if has_owners_table else None
            if current is None:
                current = self.db.execute("SELECT '' AS token,pid,birth,state FROM workers WHERE session_id=?",
                                          (session_id,)).fetchone()
            same_owner = bool(current and expected_owner and all(
                current[k] == expected_owner.get(k) for k in ('token','pid','birth')))
            successor = self.db.execute('SELECT 1 FROM turns WHERE session_id=? AND started>? '
                'AND turn_id!=? LIMIT 1', (session_id, cutoff + 1e-6, expected_turn_id or '')).fetchone()
            if successor:
                return {'stale': True, 'turn_id': None, 'cancelled_items': [], 'cancelled_wakeups': [],
                        'owner': dict(expected_owner) if expected_owner and not same_owner else None}
            stopped_turn_id = None
            turn = self.db.execute(
                "SELECT * FROM turns WHERE session_id=? AND state IN ('running','presenting') ORDER BY started DESC LIMIT 1",
                (session_id,),
            ).fetchone()
            if turn is not None:
                eligible = (
                    (turn['started'] <= cutoff + 1e-6)
                    if expected_turn_id is None
                    else (bool(expected_turn_id) and turn['turn_id'] == expected_turn_id)
                )
                if not eligible:
                    # A replayed control belongs to its captured turn, not a
                    # later execution owner, queue, wakeup or Goal.
                    return {'stale': True, 'turn_id': None, 'cancelled_items': [],
                            'cancelled_wakeups': [], 'owner': None}
                if eligible:
                    stopped_turn_id = turn['turn_id']
                    self.db.execute('DELETE FROM outputs WHERE turn_id=?', (stopped_turn_id,))
                    self.db.execute(
                        "UPDATE inbox SET state='interrupted',disposition=coalesce(disposition,'force_stopped') "
                        "WHERE turn_id=? AND state IN ('processing','queued','staged','preparing')",
                        (stopped_turn_id,),
                    )
                    self.db.execute(
                        "UPDATE turns SET state='interrupted',finished=? WHERE turn_id=?",
                        (now, stopped_turn_id),
                    )
                    self.db.execute('UPDATE leases SET active=0 WHERE task_id=?', (stopped_turn_id,))

            pending_rows = self.db.execute(
                "SELECT item_id FROM inbox WHERE session_id=? AND turn_id IS NULL AND control IS NULL "
                "AND state IN ('preparing','queued','staged') AND created<=? "
                "AND (? IS NULL OR (kind='user' AND actor=?))",
                (session_id, cutoff + 1e-6, member_actor, member_actor),
            ).fetchall()
            cancelled_items = [r['item_id'] for r in pending_rows]
            if cancelled_items:
                err_json = dumps({'code': 'force_stopped'})
                self.db.executemany(
                    "UPDATE inbox SET state='interrupted',disposition='force_stopped',error=? WHERE item_id=?",
                    [(err_json, iid) for iid in cancelled_items],
                )

            wakeup_rows = () if member_actor is not None else self.db.execute(
                "SELECT wakeup_id, runtime_state FROM wakeups WHERE session_id=? AND state='armed' AND created_at<=?",
                (session_id, cutoff + 1e-6),
            ).fetchall()
            cancelled_wakeups = []
            for w in wakeup_rows:
                try:
                    rt = json.loads(w['runtime_state'] or '{}')
                except ValueError:
                    rt = {}
                if not isinstance(rt, dict):
                    rt = {}
                rt['cancel_reason'] = 'force_stop'
                rt['cancelled_at'] = now
                self.db.execute(
                    "UPDATE wakeups SET state='cancelled',runtime_state=?,updated_at=? WHERE wakeup_id=?",
                    (dumps(rt), now, w['wakeup_id']),
                )
                cancelled_wakeups.append(w['wakeup_id'])

            owner_info = None
            cand_pid, cand_birth = expected_owner.get('pid', 0), expected_owner.get('birth', '')
            should_kill_owner = bool(
                expected_owner
                and (
                    stopped_turn_id is not None
                    or bool(cancelled_items)
                    or bool(cancelled_wakeups)
                    or force_close_owner
                    or expected_owner.get('state') in ('running', 'starting')
                    or (cand_pid and cand_birth and alive(cand_pid, cand_birth))
                )
            )
            if should_kill_owner:
                owner_info = dict(expected_owner)
                if has_owners_table and same_owner:
                    self.db.execute("UPDATE runtime_owners SET state='closed' WHERE session_id=?", (session_id,))
                self.db.execute("UPDATE workers SET state='closed',updated=? WHERE session_id=? AND pid=? AND birth=?",
                                (now, session_id, cand_pid, cand_birth))

            self._resolve_controls()
            self._resolve_turns()
            return {
                'turn_id': stopped_turn_id,
                'cancelled_items': cancelled_items,
                'cancelled_wakeups': cancelled_wakeups,
                'owner': owner_info,
            }


    def direct_work_pending(self,session):
        return bool(self.db.execute(f"""SELECT 1 FROM inbox i JOIN sessions s USING(session_id)
            WHERE i.session_id!=? AND i.state IN {LIVE_INBOX_STATES} AND i.state!='unknown'
            AND coalesce(json_extract(s.data,'$.config.observation'),0)=0
            AND json_extract(coalesce(i.target,json_extract(s.data,'$.target')),'$.platform')=?
            AND json_extract(coalesce(i.target,json_extract(s.data,'$.target')),'$.channel')=? LIMIT 1""",
            (session.session_id,session.target.platform,session.target.channel)).fetchone())


    def fail_turn(self, turn_id, error, *, unknown=False, uncertain_staged_ids=None):
        from .contracts import INVALID_NATIVE_MEDIA
        with self.tx():
            state = 'unknown' if unknown else 'failed'
            changed = self.db.execute("UPDATE turns SET state=?,finished=? WHERE turn_id=? AND state='running'", (state, time.time(), turn_id))
            # A persisted output belongs to the presenter, not this RPC. The
            # owner may already have finished before its transport closes.
            if not changed.rowcount:
                return False
            if error.get('code') == INVALID_NATIVE_MEDIA:
                rejected = self.db.execute(
                    'SELECT session_id,native_session_id FROM turns WHERE turn_id=?', (turn_id,)
                ).fetchone()
                if rejected['native_session_id']:
                    self.detach_native(rejected['session_id'], rejected['native_session_id'],
                                       request_key='invalid-native-media:' + turn_id)
            err_json = dumps(error)
            # Initial box items ('queued') and confirmed consumed items ('processing')
            # belong to the failed turn and must never be blindly replayed.
            self.db.execute(
                "UPDATE inbox SET state=?,error=? WHERE turn_id=? AND state IN ('processing','queued')",
                (state, err_json, turn_id),
            )
            # Staged steers are not consumed yet (an RPC/hook ack is not consumption).
            # Return proven-unconsumed staged steers to queued while preserving the
            # anti-replay boundary for staged steers whose native consumption is uncertain.
            staged_rows = self.db.execute(
                "SELECT item_id, disposition FROM inbox WHERE turn_id=? AND state='staged'",
                (turn_id,),
            ).fetchall()
            if staged_rows:
                uncertain_set = None if uncertain_staged_ids is None else set(uncertain_staged_ids)
                to_requeue = []
                to_fail = []
                for row in staged_rows:
                    item_id = row['item_id']
                    if row['disposition'] == 'turn_input':
                        # The turn's own prompt: a deterministic failure is terminal
                        # for this input (no crash loop), while a harness-proven
                        # pre-submission failure leaves it queueable for the next turn.
                        if unknown and uncertain_set is not None and item_id not in uncertain_set:
                            to_requeue.append(item_id)
                        else:
                            to_fail.append(item_id)
                    elif row['disposition'] == 'steer_rejected' or not unknown:
                        to_requeue.append(item_id)
                    elif uncertain_set is not None and item_id not in uncertain_set:
                        to_requeue.append(item_id)
                    else:
                        to_fail.append(item_id)
                if to_requeue:
                    self.db.executemany(
                        "UPDATE inbox SET state=CASE WHEN mode='passive' THEN 'buffered' ELSE 'queued' END,box_id=NULL,turn_id=NULL,disposition=NULL,error=NULL,"
                        "deferred_turn_id=? WHERE item_id=? AND turn_id=? AND state='staged'",
                        [(turn_id, iid, turn_id) for iid in to_requeue],
                    )
                if to_fail:
                    self.db.executemany(
                        "UPDATE inbox SET state=?,error=? WHERE item_id=? AND turn_id=? AND state='staged'",
                        [(state, err_json, iid, turn_id) for iid in to_fail],
                    )
            self.db.execute('UPDATE leases SET active=0 WHERE task_id=?', (turn_id,))
            self._resolve_controls()
            self._resolve_turns()
            return True

    def detach_native(self, session_id, native_id, *, request_key):
        """Remove only the rejected identity, including its fallback route aliases."""
        if not native_id:
            return False
        with self.tx():
            value = asdict(self.session(session_id))
            cfg = value['config']
            routes = cfg.get('native_sessions') or {}
            kept = {key: other for key, other in routes.items() if other != native_id}
            current = value['native_session_id'] == native_id
            if not current and len(kept) == len(routes):
                return False
            cfg['native_sessions'] = kept
            if current:
                value['native_session_id'] = None
                # Rebuild from the durable conversation projection, not the
                # rejected native model history. Keep any existing owner request.
                cfg.setdefault('context_rebuild_request',
                               {'request_key': request_key, 'created': time.time(), 'mode': 'task_close',
                                'reason': 'Native media rejected; continue with the durable text history.',
                                'keep_recent_turns': 1})
            self.db.execute('UPDATE sessions SET data=? WHERE session_id=?',
                            (dumps(value), session_id))
            return True

    def delivery(self, delivery_id):
        row = self.db.execute('SELECT * FROM deliveries WHERE delivery_id=?', (delivery_id,)).fetchone()
        if row is None:
            raise KeyError(delivery_id)
        value = dict(row)
        for key in ('target', 'parts', 'error','source_target'):
            value[key] = json.loads(value[key]) if value[key] is not None else None
        value['receipts'] = [dict(r) | {'receipt': json.loads(r['receipt'])} for r in
                             self.db.execute('SELECT * FROM delivery_parts WHERE delivery_id=? ORDER BY ordinal', (delivery_id,))]
        return value

    def claim_delivery(self):
        due = "SELECT delivery_id FROM deliveries WHERE state IN ('pending','retrying','delivery_unknown') AND due<=? ORDER BY due,created LIMIT 1"
        now = time.time()
        if not self.db.execute(due, (now,)).fetchone():
            return None
        with self.tx():
            row = self.db.execute(due, (now,)).fetchone()
            from .update.gate import admission_paused
            if row is None or admission_paused(self.path):
                return None
            self.set_delivery(row[0], 'sending', attempts=True)
            return self.delivery(row[0])

    def set_delivery(self, delivery_id, state, *, error=None, delay=0, attempts=False, recovery=None):
        with self.tx():
            # Claiming changes ownership, not the last known failure. Recovery
            # needs that failure (including any readback-only state).
            self.db.execute("UPDATE deliveries SET state=?,error=CASE WHEN ?='sending' THEN error ELSE ? END,"
                            'due=?,updated=?,version=version+1,attempts=attempts+? WHERE delivery_id=?',
                            (state, state, dumps(error) if error else None, time.time()+delay, time.time(), int(attempts), delivery_id))
            if state=='delivered':
                # Every delivered transition closes the matching incident,
                # including migration imports that do
                # not pass through Delivery.once.
                self.resolved('delivery:'+delivery_id, recovery or {
                    'functional_check':'delivery_state','result':'passed','delivery_id':delivery_id})

    def checkpoint(self, delivery_id, ordinal, receipt, *, delivered=False):
        with self.tx():
            previous=self.db.execute('SELECT receipt FROM delivery_parts WHERE delivery_id=? AND ordinal=?',(delivery_id,ordinal)).fetchone()
            budget=json.loads(previous[0]).get('transfer_bytes') if previous else None
            if budget is not None:receipt={**receipt,'transfer_bytes':budget}
            self.db.execute('UPDATE delivery_parts SET state=?,receipt=? WHERE delivery_id=? AND ordinal=?',
                            ('delivered' if delivered else 'sending', dumps(receipt), delivery_id, ordinal))
            self.db.execute(
                "UPDATE deliveries SET updated=?,version=version+1,"
                "error=CASE WHEN ? AND json_extract(error,'$.ordinal')=? "
                "AND json_extract(error,'$.readback_only') IS NOT NULL THEN NULL ELSE error END "
                "WHERE delivery_id=?", (time.time(), delivered, ordinal, delivery_id))

    def recover_deliveries(self):
        # Called by the one Delivery owner after acquiring its process lock.
        self.db.execute("UPDATE deliveries SET state='delivery_unknown',due=?,version=version+1 WHERE state='sending'", (time.time(),))

    def retry_delivery(self, delivery_id):
        """Reschedule, preserving platform custody and reconciliation evidence."""
        now = time.time()
        with self.tx():
            return bool(self.db.execute(
                "UPDATE deliveries SET state='delivery_unknown',due=?,updated=?,version=version+1 "
                "WHERE delivery_id=? AND state IN ('delivery_failed','delivery_unknown')",
                (now, now, delivery_id),
            ).rowcount)

    def issue_lease(self, session_id, task_id, *, ttl=3600, context=None):
        token = secrets.token_urlsafe(32)
        self.db.execute('''INSERT INTO leases
            SELECT ?,?,?,?,NOT EXISTS(
                SELECT 1 FROM sessions s JOIN grants g ON s.authority_grant=g.grant_id
                WHERE s.session_id=? AND g.status='revoked'),?''',
                        (token, session_id, task_id, time.time()+ttl, session_id, dumps(context or {})))
        return token

    def extend_lease(self, task_id, *, ttl=None):
        with self.tx():
            turn = self.db.execute("SELECT session_id FROM turns WHERE turn_id=? AND state='running'", (task_id,)).fetchone()
            if turn is None:
                return False
            if ttl is None:
                cfg = self.session(turn['session_id']).config
                ttl = turn_lease_ttl(cfg)
            target_expires = time.time() + float(ttl)
            cur = self.db.execute(
                'UPDATE leases SET expires=MAX(expires,?) WHERE task_id=? AND active=1',
                (target_expires, task_id),
            )
            return bool(cur.rowcount)

    def lease(self, token):
        row = self.db.execute('SELECT * FROM leases WHERE token=?', (token,)).fetchone()
        if row is None:raise PermissionError('task_lease_unknown')
        if not row['active']:raise PermissionError('task_lease_inactive')
        if row['expires'] <= time.time():raise PermissionError('task_lease_expired')
        return dict(row) | {'context': json.loads(row['context'])}

    def incident(self, key, error):
        if key.startswith('turn:') and _non_incident_turn_error(error.get('code'), error):
            return
        now=time.time();detail=json.dumps(error,ensure_ascii=False,sort_keys=True)
        with self.tx():
            prior=self.db.execute('SELECT resolved,reported_details FROM incidents WHERE incident_key=?',(key,)).fetchone()
            if prior is not None and prior['resolved'] is not None:
                self.db.execute('DELETE FROM incident_samples WHERE incident_key=?',(key,))
                self.db.execute('UPDATE incidents SET code=?,detail=?,first_seen=?,last_seen=?,count=1,resolved=NULL,recovery=NULL,published_recovery=NULL,public_refs=NULL,reported_details=NULL WHERE incident_key=?',
                                (error.get('code','internal'),detail,now,now,key))
                reported={}
            else:
                self.db.execute('INSERT INTO incidents(incident_key,code,detail,first_seen,last_seen) VALUES(?,?,?,?,?) '
                                'ON CONFLICT(incident_key) DO UPDATE SET code=excluded.code,detail=excluded.detail,'
                                'last_seen=excluded.last_seen,count=incidents.count+1,resolved=NULL,recovery=NULL,published_recovery=NULL',
                                (key,error.get('code','internal'),detail,now,now))
                reported=json.loads((prior['reported_details'] if prior else None) or '{}')
            # A real Outbox job has one durable incident row with the latest
            # error and attempt count. The bridge publishes its terminal result
            # directly; attempt diagnostics are not separate public samples.
            outbox_delivery = key.startswith('delivery:') and self.db.execute(
                'SELECT 1 FROM deliveries WHERE delivery_id=?', (key.split(':',1)[1],)
            ).fetchone()
            if not outbox_delivery and detail not in reported:
                self.db.execute('INSERT INTO incident_samples VALUES(?,?,?,1,?,?) ON CONFLICT(incident_key,detail) '
                                'DO UPDATE SET count=incident_samples.count+1,last_seen=excluded.last_seen',
                                (uid(),key,detail,now,now))
            self._resolve_controls()
            self._resolve_turns()

    def _resolve_turns(self):
        # Most unresolved turn incidents have no successful result. Probe the
        # sparse result index before fetching a turn row, not the full ledger
        # for each unresolved historical failure on every reconciliation tick.
        candidates = self.db.execute("""SELECT i.incident_key,t.turn_id,t.session_id,t.result
            FROM incidents i JOIN turns t INDEXED BY turns_recoverable_result
                ON t.turn_id=substr(i.incident_key,6)
            WHERE i.incident_key LIKE 'turn:%' AND i.resolved IS NULL
                AND t.state='completed' AND t.result IS NOT NULL""").fetchall()
        for turn in candidates:
            turn_id = turn['turn_id']
            result = json.loads(turn['result'] or '{}')
            if not result or result.get('summary', {}).get('kind') == 'turn_audit':
                continue
            # A terminal process, an error notification, or another question
            # starting in the session is not recovery of this failed task.
            if result.get('disposition') == 'no_reply' and not result.get('parts'):
                self.resolved(turn['incident_key'], {'functional_check': 'turn_silent_completion',
                    'result': 'passed', 'turn_id': turn_id, 'native_session_id': result.get('native_session_id')})
                continue
            cfg = self.session(turn['session_id']).config
            explicit = (cfg.get('explicit_final_delivery_id')
                        if cfg.get('explicit_final_turn_id') == turn_id else None)
            delivered = self.db.execute("""SELECT delivery_id FROM deliveries
                WHERE source_session=? AND request_key=? AND state='delivered'
                UNION ALL SELECT delivery_id FROM deliveries WHERE delivery_id=? AND state='delivered' LIMIT 1""",
                (turn['session_id'], 'turn:'+turn_id, explicit)).fetchone()
            if delivered:
                self.resolved(turn['incident_key'], {'functional_check': 'turn_business_delivery',
                    'result': 'passed', 'turn_id': turn_id, 'delivery_id': delivered[0]})
        self._resolve_memory()
    def _resolve_memory(self):
        from pathlib import Path
        for row in self.db.execute("SELECT incident_key,detail FROM incidents WHERE incident_key='admission:capacity_wait' AND resolved IS NULL").fetchall():
            waiting = self.db.execute(
                "SELECT 1 FROM inbox i WHERE i.state IN ('queued','preparing','staged') AND i.turn_id IS NULL "
                "AND NOT EXISTS (SELECT 1 FROM turns t WHERE t.session_id=i.session_id AND t.state='running') LIMIT 1"
            ).fetchone()
            if not waiting:
                self.resolved(row['incident_key'], {
                    'functional_check': 'inbox_waiting_drained',
                    'result': 'passed',
                })
        for row in self.db.execute("SELECT incident_key,detail FROM incidents WHERE incident_key LIKE 'memory:%' AND resolved IS NULL").fetchall():
            session_id = row['incident_key'].split(':', 1)[1]
            has_turns = self.db.execute("SELECT 1 FROM turns WHERE session_id=?", (session_id,)).fetchone()
            if has_turns:
                active_turn = self.db.execute("SELECT turn_id FROM turns WHERE session_id=? AND state='running'", (session_id,)).fetchone()
                if not active_turn:
                    self.resolved(row['incident_key'], {
                        'functional_check': 'session_execution_idle',
                        'result': 'passed',
                        'session_id': session_id
                    })
                    continue
            if not self.db.execute("SELECT 1 FROM sqlite_master WHERE name='runtime_owners'").fetchone():
                continue
            owner = self.db.execute("SELECT pid, socket_path FROM runtime_owners WHERE session_id=?", (session_id,)).fetchone()
            if owner and owner['pid']:
                try:
                    cgroup_file = Path(f"/proc/{owner['pid']}/cgroup")
                    if cgroup_file.exists():
                        cg_rel = cgroup_file.read_text().strip().split('::')[-1].lstrip('/')
                        cg_path = Path('/sys/fs/cgroup') / cg_rel
                        if cg_path.exists():
                            stat_file = cg_path / 'memory.stat'
                            max_file = cg_path / 'memory.max'
                            if stat_file.exists() and max_file.exists():
                                max_raw = max_file.read_text().strip()
                                if max_raw != 'max':
                                    limit = int(max_raw)
                                    anon = None
                                    for line in stat_file.read_text().splitlines():
                                        if line.startswith('anon '):
                                            anon = int(line.split()[1])
                                            break
                                    if anon is not None and limit - anon >= min(536870912, limit // 4):
                                        self.resolved(row['incident_key'], {
                                            'functional_check': 'memory_headroom',
                                            'result': 'passed',
                                            'actual_limit_bytes': limit,
                                            'used_bytes': anon,
                                            'headroom_bytes': limit - anon
                                        })
                except Exception:
                    pass

    def _resolve_controls(self):
        for row in self.db.execute("SELECT incident_key,detail FROM incidents WHERE code='steer_unconfirmed' AND resolved IS NULL").fetchall():
            detail=json.loads(row['detail'])
            ids=detail.get('item_ids',[])
            if 'steer_rejected' in str(detail.get('detail','')):
                self.resolved(row['incident_key'],{'functional_check':'steer_rejected_deferred_to_next_turn','result':'passed','item_ids':ids})
                continue
            if not ids:continue
            states=[self.db.execute('SELECT state FROM inbox WHERE item_id=?',(item,)).fetchone() for item in ids]
            if all(state and state[0] in {'processing','completed','interrupted','queued'} for state in states):
                self.resolved(row['incident_key'],{'functional_check':'native_input_consumption','result':'passed','item_ids':ids})
        for row in self.db.execute("SELECT incident_key,detail FROM incidents WHERE code='interrupt_unconfirmed' AND resolved IS NULL").fetchall():
            turn_id=row['incident_key'].removeprefix('interrupt:')
            turn=self.db.execute('SELECT state FROM turns WHERE turn_id=?',(turn_id,)).fetchone()
            if turn and turn[0] in {'interrupted','completed','failed','unknown'}:
                self.resolved(row['incident_key'],{'functional_check':'native_turn_interrupted','result':'passed','turn_id':turn_id})

    def resolved(self, key, evidence=None):
        # Healthy loops routinely call this without an open incident. A
        # zero-row UPDATE still takes the WAL write lock.
        if not self.db.execute('SELECT 1 FROM incidents WHERE incident_key=? AND resolved IS NULL',(key,)).fetchone():
            return
        self.db.execute('UPDATE incidents SET resolved=?,recovery=? WHERE incident_key=? AND resolved IS NULL',
                        (time.time(),dumps(evidence) if evidence else None,key))

    # Incident records are failed-attempt evidence, not a service health enum.
    # Recovering keys have an active in-process retry or staged-input path, so
    # they stay visible without waking the incident model or failing /health.
    # Request keys are terminal for one request and are reported, while only
    # service keys describe an inability to operate Cortex itself.
    _RECOVERING_INCIDENT_PREFIXES = (
        'steer:', 'interrupt:', 'memory:', 'worker-acquire:',
        'ingress-control:', 'legacy-owner:', 'wakeup:',
    )
    _REQUEST_INCIDENT_PREFIXES = (
        'turn:', 'output:', 'context:', 'context-rebuild:', 'context-distill:', 'indicator:', 'capability:', 'compat-input:', 'ingress-media', 'admission:',
    )

    def reconcile_incidents(self):
        """Discard non-incidents and resolve incidents whose object recovered."""
        self._discard_non_incident_turns()
        self._resolve_controls()
        self._resolve_turns()
        for row in self.db.execute("SELECT incident_key FROM incidents "
                                   "WHERE incident_key LIKE 'delivery:%' AND resolved IS NULL").fetchall():
            delivery_id=row[0].split(':',1)[1]
            state=self.db.execute('SELECT state FROM deliveries WHERE delivery_id=?',(delivery_id,)).fetchone()
            if state and state[0]=='delivered':
                self.resolved(row[0],{'functional_check':'delivery_state','result':'passed',
                                      'delivery_id':delivery_id})

    def _discard_non_incident_turns(self):
        codes = (*_NON_INCIDENT_TURN_CODES, *_LEGACY_PROVIDER_ERROR_CODES)
        slots = ','.join('?' for _ in codes)
        candidates = self.db.execute(
            f"SELECT incident_key,code,detail FROM incidents "
            f"WHERE incident_key LIKE 'turn:%' AND lower(code) IN ({slots})", codes,
        ).fetchall()
        non_incidents = [
            tuple(row) for row in candidates
            if row['code'].lower() in _NON_INCIDENT_TURN_CODES
            or _non_incident_turn_error(row['code'], json.loads(row['detail']))
        ]
        if not non_incidents:
            return  # No write lock on the steady-state health/bridge tick.
        # The turn and inbox retain the outcome. This was never an outage, so
        # do not emit a recovery receipt; already-published Center history stays.
        with self.tx():
            for key, code, detail in non_incidents:
                deleted = self.db.execute(
                    'DELETE FROM incidents WHERE incident_key=? AND code=? AND detail=?',
                    (key, code, detail),
                )
                if deleted.rowcount:
                    self.db.execute('DELETE FROM incident_samples WHERE incident_key=?', (key,))

    def incident_class(self, key):
        if key.endswith(':presentation'):
            return 'request'
        if key.startswith('delivery:'):
            state=self.db.execute('SELECT state FROM deliveries WHERE delivery_id=?',
                                  (key.split(':',1)[1],)).fetchone()
            if state is None or state[0]=='delivery_failed':
                return 'request'
            return 'recovering'
        if key.startswith(self._RECOVERING_INCIDENT_PREFIXES):
            return 'recovering'
        if key.startswith(self._REQUEST_INCIDENT_PREFIXES):
            return 'request'
        return 'service'

    def service_incidents(self, *, reconcile=True):
        """Split unresolved incidents into service, request and recovering."""
        if reconcile:
            self.reconcile_incidents()
        buckets={'service':[],'request':[],'recovering':[]}
        for row in self.db.execute('SELECT incident_key,code,last_seen,count FROM incidents '
                                   'WHERE resolved IS NULL').fetchall():
            buckets[self.incident_class(row['incident_key'])].append(dict(row))
        return buckets['service'],buckets['request'],buckets['recovering']
