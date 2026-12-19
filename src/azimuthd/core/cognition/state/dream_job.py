"""Schedule a single revision-aware consumer; inference is outside the ledger lock."""
from contextlib import nullcontext
from dataclasses import dataclass
import json
import time
from uuid import uuid4

from azimuthd.core.cognition.state.cognitive_evidence import QA, verified_author
from azimuthd.core.cognition.state.cognitive_store import digest, encode, readonly, record_revision

SCHEMA = """
CREATE TABLE IF NOT EXISTS dream_jobs(
 domain TEXT, name TEXT, mode TEXT NOT NULL, generation INTEGER NOT NULL,
 pending INTEGER NOT NULL DEFAULT 0, lease TEXT, lease_until REAL,
 PRIMARY KEY(domain,name)
);
CREATE TABLE IF NOT EXISTS dream_progress(
 domain TEXT, name TEXT, mode TEXT, seq INTEGER NOT NULL, rev INTEGER NOT NULL,
 PRIMARY KEY(domain,name,mode)
);
CREATE TABLE IF NOT EXISTS dream_receipts(
 domain TEXT, name TEXT, mode TEXT, event_id INTEGER, text_revision INTEGER, operation TEXT,
 PRIMARY KEY(domain,name,mode,event_id,text_revision,operation)
);
CREATE TABLE IF NOT EXISTS dream_observations(
 domain TEXT, name TEXT, candidate TEXT, recorded REAL
);
CREATE TABLE IF NOT EXISTS dream_changes(
 id INTEGER PRIMARY KEY, domain TEXT, job TEXT NOT NULL, revision INTEGER NOT NULL, payload TEXT NOT NULL,
 published INTEGER NOT NULL DEFAULT 0
);
CREATE TABLE IF NOT EXISTS dream_rejections(
 domain TEXT, name TEXT, rejection TEXT, recorded REAL
);
CREATE TABLE IF NOT EXISTS memory_dependencies(
 claim_id TEXT, claim_kind TEXT, domain TEXT, event_id INTEGER, text_revision INTEGER,
 speaker TEXT NOT NULL, excerpt TEXT NOT NULL, visibility TEXT NOT NULL, valid INTEGER NOT NULL DEFAULT 1,
 PRIMARY KEY(claim_id,claim_kind,event_id)
);
CREATE INDEX IF NOT EXISTS memory_dependencies_source ON memory_dependencies(domain,event_id);
CREATE VIRTUAL TABLE IF NOT EXISTS memory_events_fts USING fts5(domain UNINDEXED, summary);
"""
TRIGGERS = {'watermark', 'schedule', 'event', 'on_demand'}
MODES = {'off', 'observe', 'auto'}
OPERATIONS = {'add_event', 'assert_state', 'supersede_state', 'demote_state', 'retract_state'}
CLAIMS = {'stable_state', 'single_event', 'weak_contact', 'entity_version'}


@dataclass(frozen=True)
class Evidence:
    event_id: int
    revision: int
    speaker: str
    excerpt: str


@dataclass(frozen=True)
class Delta:
    op: str
    claim_type: str
    evidence: Evidence
    slot: str
    entity: str = ''
    edition: str = ''
    situation: str = ''
    validity: str = ''
    prior_id: str = ''
    internal_disambiguation: str = ''
    independent_support: tuple[Evidence, ...] = ()


@dataclass(frozen=True)
class Claim:
    domain: str
    job: str
    mode: str
    generation: int
    lease: str
    base: int
    seq: int
    rev: int


def _head(db):
    return db.execute('SELECT coalesce(max(revision),0) FROM ledger_revisions').fetchone()[0]


class DreamJob:
    def __init__(self, store, qa, core, *, max_events=64, max_tokens=8192, lease_seconds=60):
        if min(max_events, max_tokens, lease_seconds) <= 0:
            raise ValueError('invalid DreamJob limits')
        self.store, self.qa, self.core = store, qa, core
        self.max_events, self.max_tokens, self.lease_seconds = max_events, max_tokens, lease_seconds

    def initialize(self):
        with self.store.connect(transaction=False) as db:
            db.executescript(SCHEMA)

    def configure(self, domain, job, mode):
        if mode not in MODES or ':' not in domain or not job:
            raise ValueError('invalid DreamJob configuration')
        with self.store.connect(write=True) as db:
            db.execute("""INSERT INTO dream_jobs(domain,name,mode,generation) VALUES(?,?,?,1)
                ON CONFLICT(domain,name) DO UPDATE SET mode=excluded.mode,generation=generation+1,
                pending=0,lease=NULL,lease_until=NULL WHERE dream_jobs.mode<>excluded.mode""", (domain, job, mode))

    def wake(self, domain, job, trigger):
        if trigger not in TRIGGERS:
            raise ValueError('invalid DreamJob trigger')
        with self.store.connect(write=True) as db:
            return bool(db.execute("UPDATE dream_jobs SET pending=1 WHERE domain=? AND name=? AND mode<>'off'",
                                   (domain, job)).rowcount)

    def claim(self, domain, job):
        with self.store.connect(write=True) as db:
            row = db.execute("""SELECT * FROM dream_jobs WHERE domain=? AND name=? AND mode<>'off'
                AND (pending=1 OR lease_until<=?) AND (lease IS NULL OR lease_until<=?)""",
                             (domain, job, time.time(), time.time())).fetchone()
            if not row:
                return None
            lease = uuid4().hex
            cursor = db.execute('SELECT seq,rev FROM dream_progress WHERE domain=? AND name=? AND mode=?',
                                (domain, job, row['mode'])).fetchone()
            db.execute('UPDATE dream_jobs SET pending=0,lease=?,lease_until=? WHERE domain=? AND name=?',
                       (lease, time.time() + self.lease_seconds, domain, job))
            return Claim(domain, job, row['mode'], row['generation'], lease, _head(db),
                         *(cursor or (0, 0)))

    def batch(self, claim):
        key = claim.domain.split(':', 1)
        with readonly(self.qa) as qa:
            qa.execute('BEGIN')
            tail = " AND e.kind IN ('user','final')"
            seq, rev = claim.seq, claim.rev
            seen, items = set(), []
            # Count UTF-8 bytes as a conservative BPE upper bound. Split long
            # bodies upstream or provision a sufficiently large job budget.
            remaining = self.max_tokens
            more = False
            for row in qa.execute(QA + tail + ' AND e.event_id>? ORDER BY e.event_id LIMIT ?',
                                  (*key, seq, self.max_events + 1)):
                cost = len(encode(dict(row)).encode())
                if len(items) >= self.max_events or cost > remaining:
                    if not items:
                        raise ValueError('dream_input_exceeds_budget')
                    more = True
                    break
                items.append(dict(row))
                seen.add(row['event_id'])
                remaining -= cost
                seq = row['event_id']
            for row in qa.execute(QA + tail + ' AND e.event_id<=? AND e.text_revision>? ORDER BY e.text_revision LIMIT ?',
                                  (*key, claim.seq, rev, self.max_events + 1)):
                if row['event_id'] not in seen:
                    cost = len(encode(dict(row)).encode())
                    if len(items) >= self.max_events or cost > remaining:
                        if not items:
                            raise ValueError('dream_input_exceeds_budget')
                        more = True
                        break
                    items.append(dict(row))
                    remaining -= cost
                rev = row['text_revision']
        return items, seq, rev, more

    def has_fresh_evidence(self, domain, job, mode):
        with self.store.connect() as db:
            cursor = db.execute('SELECT seq,rev FROM dream_progress WHERE domain=? AND name=? AND mode=?',
                                (domain,job,mode)).fetchone()
        seq, rev = cursor or (0,0)
        with readonly(self.qa) as qa:
            return bool(qa.execute(QA + " AND e.kind IN ('user','final') AND (e.event_id>? OR e.text_revision>?) LIMIT 1",
                                   (*domain.split(':',1),seq,rev)).fetchone())

    def consume(self, domain, job, extract, *, admission=None, claim_policy=None):
        total = None
        while True:
            with (claim_policy(domain, job) if claim_policy else nullcontext()) as mode:
                if mode == 'off':
                    self.configure(domain, job, 'off')
                    return total
                if mode is not None:
                    self.configure(domain, job, mode)
                claim = self.claim(domain, job)
            if claim is None:
                return total
            batch, seq, rev, more = self.batch(claim)
            # The config-lock check is the launch boundary; inference never
            # holds that lock. Recheck again at commit as before.
            with (admission(claim) if admission else nullcontext(True)) as permitted:
                with self.store.connect(write=True) as db:
                    if not permitted:
                        db.execute('UPDATE dream_jobs SET pending=0,lease=NULL,lease_until=NULL WHERE lease=?',
                                   (claim.lease,))
                        return total
                    if not db.execute("""SELECT 1 FROM dream_jobs WHERE generation=? AND lease=?
                                        AND lease_until>?""", (claim.generation,claim.lease,time.time())).fetchone():
                        return total
            deltas = tuple(extract(tuple(batch)))
            count = self.commit(claim, batch, deltas, seq, rev, admission=admission, more=more)
            total = (total or 0) + count
            if not more:
                return total

    def commit(self, claim, batch, deltas, seq, rev, *, admission=None, more=False):
        try:
            with (admission or nullcontext)(claim) as permitted:
                return self._commit(claim, batch, deltas, seq, rev,
                                    permitted=bool(permitted) or admission is None, more=more)
        except ValueError as exc:
            with self.store.connect(write=True) as db:
                db.execute('INSERT INTO dream_rejections VALUES(?,?,?,?)',
                           (claim.domain, claim.job, str(exc), time.time()))
                db.execute('UPDATE dream_jobs SET pending=1,lease=NULL,lease_until=NULL WHERE lease=?',
                           (claim.lease,))
            raise

    def _commit(self, claim, batch, deltas, seq, rev, *, permitted, more=False):
        offered = {(row['event_id'], row['text_revision']): row for row in batch}
        with self.store.connect(write=True) as db, readonly(self.qa) as qa, readonly(self.core) as core:
            qa.execute('BEGIN')
            core.execute('BEGIN')
            platform, channel = claim.domain.split(':', 1)
            row = db.execute('SELECT * FROM dream_jobs WHERE domain=? AND name=?',
                             (claim.domain, claim.job)).fetchone()
            if (row is None or dict(row)['lease'] != claim.lease or row['lease_until'] <= time.time()
                    or (row['mode'], row['generation']) != (claim.mode, claim.generation)):
                return 0
            if not permitted:
                db.execute('UPDATE dream_jobs SET pending=0,lease=NULL,lease_until=NULL WHERE lease=?',
                           (claim.lease,))
                return 0
            if _head(db) != claim.base:
                db.execute('UPDATE dream_jobs SET pending=1,lease=NULL,lease_until=NULL WHERE lease=?',
                           (claim.lease,))
                return 0
            revision = None
            count = (self._recheck_dependencies(db, qa, core, claim.domain, platform, channel, batch)
                     if claim.mode == 'auto' else 0)
            if count:
                revision = record_revision(db, 'dream', 'auto', 'revised memory evidence')
            for delta in deltas:
                if not isinstance(delta, Delta) or delta.op not in OPERATIONS or delta.claim_type not in CLAIMS:
                    raise ValueError('invalid_dream_delta')
                ev = delta.evidence
                actual = qa.execute(QA + ' AND e.event_id=?', (*claim.domain.split(':', 1), ev.event_id)).fetchone()
                if not actual or (ev.event_id, ev.revision) not in offered or actual['text_revision'] != ev.revision:
                    raise ValueError('dream_evidence_mismatch')
                visibility = verified_author(core, actual, platform, channel, ev.speaker, ev.excerpt)
                if not visibility:
                    raise ValueError('dream_evidence_mismatch')
                operation = encode((delta.op, delta.slot, delta.edition, delta.situation, delta.validity))
                # Stable state is not promoted from repetition of a single native event.
                if delta.claim_type == 'stable_state' and delta.op in ('assert_state', 'supersede_state'):
                    support = {ev.event_id: ev}
                    for proof in delta.independent_support:
                        cited = qa.execute(QA + ' AND e.event_id=?',
                                           (*claim.domain.split(':', 1), proof.event_id)).fetchone()
                        if (not cited or proof.speaker != ev.speaker or cited['trust_scope'] != actual['trust_scope']
                                or cited['text_revision'] != proof.revision or proof.excerpt != ev.excerpt
                                or visibility != verified_author(core, cited, platform, channel, proof.speaker, proof.excerpt)):
                            raise ValueError('dream_evidence_mismatch')
                        support[proof.event_id] = proof
                    if len(support) < 2:
                        # A weak or one-off observation is not durable state.
                        continue
                else:
                    support = {ev.event_id: ev}
                if not db.execute('INSERT OR IGNORE INTO dream_receipts VALUES(?,?,?,?,?,?)',
                                  (claim.domain, claim.job, claim.mode, ev.event_id, ev.revision, operation)).rowcount:
                    continue
                scope = (claim.domain, ev.speaker, delta.slot, 'learned', delta.situation, delta.edition, delta.validity)
                signature = digest(encode((scope, delta.claim_type, ev.excerpt)))
                if db.execute('SELECT 1 FROM negative_guards WHERE guard_id=? AND active=1',
                              (signature,)).fetchone():
                    continue
                if claim.mode == 'observe':
                    db.execute('INSERT INTO dream_observations VALUES(?,?,?,?)',
                               (claim.domain, claim.job, encode((delta.op, ev.event_id, ev.revision)), time.time()))
                    continue
                if revision is None:
                    revision = record_revision(db, 'dream', 'auto', 'memory changed')
                if self._apply(db, delta, scope, signature, ev, revision, visibility, support):
                    count += 1
            db.execute("""INSERT INTO dream_progress VALUES(?,?,?,?,?)
                 ON CONFLICT(domain,name,mode) DO UPDATE SET seq=excluded.seq,rev=excluded.rev""",
                       (claim.domain, claim.job, claim.mode, seq, rev))
            db.execute('UPDATE dream_jobs SET pending=max(pending,?),lease=NULL,lease_until=NULL WHERE lease=?',
                       (int(more),claim.lease))
            if count:
                payload = {'title': 'Memory review', 'action': 'Updated', 'summary': f'{count} changes',
                           'status': 'Committed'}
                db.execute('INSERT INTO dream_changes(domain,job,revision,payload) VALUES(?,?,?,?)',
                           (claim.domain, claim.job, revision, encode(payload)))
            return count

    @staticmethod
    def _recheck_dependencies(db, qa, core, domain, platform, channel, batch):
        affected = set()
        for event in batch:
            current = None
            reads = list(db.execute("""SELECT * FROM memory_dependencies
                WHERE domain=? AND event_id=? AND valid=1 AND text_revision<>?""",
                (domain, event['event_id'], event['text_revision'])))
            if not reads:
                continue
            current = qa.execute(QA + ' AND e.event_id=?', (platform, channel, event['event_id'])).fetchone()
            for item in reads:
                valid = bool(current and item['visibility'] ==
                             verified_author(core, current, platform, channel, item['speaker'], item['excerpt']))
                db.execute("""UPDATE memory_dependencies SET valid=?,text_revision=?
                    WHERE claim_id=? AND claim_kind=? AND event_id=?""",
                    (int(valid), current['text_revision'] if current else event['text_revision'],
                     item['claim_id'], item['claim_kind'], item['event_id']))
                if not valid:
                    affected.add((item['claim_id'], item['claim_kind']))
        count = 0
        for ident, kind in affected:
            support = db.execute('SELECT sum(valid) FROM memory_dependencies WHERE claim_id=? AND claim_kind=?',
                                 (ident, kind)).fetchone()[0]
            if kind == 'event' and not support:
                count += db.execute("""DELETE FROM memory_events_fts
                    WHERE rowid=(SELECT rowid FROM memory_events WHERE mem_event_id=?)""", (ident,)).rowcount
            elif kind == 'state':
                count += db.execute("""UPDATE memory_states SET status='demoted',updated_at=?
                    WHERE state_id=? AND status='active'
                    AND ? < CASE claim_type WHEN 'stable_state' THEN 2 ELSE 1 END""",
                                    (time.time(), ident, support)).rowcount
        return count

    @staticmethod
    def _dependencies(db, ident, kind, domain, visibility, support):
        db.executemany("""INSERT INTO memory_dependencies
            (claim_id,claim_kind,domain,event_id,text_revision,speaker,excerpt,visibility)
            VALUES(?,?,?,?,?,?,?,?)""",
                       [(ident, kind, domain, p.event_id, p.revision, p.speaker, p.excerpt, visibility)
                        for p in support.values()])

    @staticmethod
    def _apply(db, delta, scope, signature, evidence, revision, visibility, support):
        domain, subject, slot, layer, situation, edition, validity = scope
        now = time.time()
        # A display value is mechanically copied from a verified in-domain source,
        # never composed from internal analysis or copied from internal fields.
        text = evidence.excerpt
        ident = digest(encode((signature, evidence.event_id, evidence.revision)))
        if delta.op == 'add_event':
            inserted = db.execute('INSERT OR IGNORE INTO memory_events VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)',
                (ident, domain, subject, delta.claim_type, delta.entity, edition, text,
                 delta.internal_disambiguation, evidence.event_id, None, None, evidence.event_id, subject, 1, now))
            if inserted.rowcount:
                db.execute('INSERT INTO memory_events_fts(rowid,domain,summary) VALUES(?,?,?)',
                           (inserted.lastrowid, domain, text))
                DreamJob._dependencies(db, ident, 'event', domain, visibility, support)
            return bool(inserted.rowcount)
        current = db.execute("""SELECT * FROM memory_states WHERE domain_key=? AND subject_key=?
            AND slot_key=? AND layer=? AND situation=? AND entity_edition=? AND validity=? AND visibility=? AND status='active'""",
                             (*scope, visibility)).fetchall()
        if delta.op in ('demote_state', 'retract_state', 'supersede_state') and (
                len(current) != 1 or current[0]['state_id'] != delta.prior_id):
            raise ValueError('dream_prior_state_mismatch')
        for prior in current:
            new_status = {'assert_state': 'demoted', 'supersede_state': 'superseded',
                          'demote_state': 'demoted', 'retract_state': 'retracted'}[delta.op]
            if delta.op == 'assert_state' and prior['value_public'] == text:
                return False
            db.execute('UPDATE memory_states SET status=?,superseded_by=?,updated_at=? WHERE state_id=?',
                       (new_status, ident if new_status == 'superseded' else None, now, prior['state_id']))
            if new_status == 'retracted':
                old = digest(encode((scope, prior['claim_type'], prior['value_public'])))
                db.execute('INSERT OR IGNORE INTO negative_guards VALUES(?,?,?,?,?,?,1)',
                           (old, domain, 'claim', old, delta.internal_disambiguation, revision))
        if delta.op in ('assert_state', 'supersede_state'):
            db.execute('INSERT INTO memory_states VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)',
                       (ident, domain, subject, slot, delta.claim_type, delta.entity, edition, text,
                        'active', None, encode(sorted(support)), 1, now, layer, situation, validity, visibility))
            DreamJob._dependencies(db, ident, 'state', domain, visibility, support)
        return bool(current) or delta.op == 'assert_state'

    def publish(self, core, admission):
        """Retry by stable event identity; authorization is rechecked before each delivery."""
        from azimuthd.core.edge.ports.contracts import Target
        from azimuthd.core.events.bus.routing import publish

        with self.store.connect() as db:
            changes = list(db.execute('SELECT * FROM dream_changes WHERE published=0 ORDER BY id LIMIT 64'))
        for change in changes:
            with core.tx(), admission(change['domain'], change['job']) as permitted:
                if not permitted:
                    continue
                payload = json.loads(change['payload'])
                publish(core, source='dream.memory', type='dream.memory.changed', subject=change['domain'],
                        payload=payload, event_id='memory:' + str(change['revision']),
                        scope=Target(*change['domain'].split(':', 1)), public_payload=payload)
            with self.store.connect(write=True) as db:
                db.execute('UPDATE dream_changes SET published=1 WHERE id=?', (change['id'],))


async def maintain(config, core, table):
    """Host maintenance only; do not join user turn settlement."""
    import asyncio
    from contextlib import contextmanager
    import logging
    import sqlite3
    import ctypes
    import os
    from pathlib import Path

    from azimuthd.core.edge.ports.components import load
    from azimuthd.core.edge.ports.contracts import Target
    from azimuthd.core.cognition.state.cognitive_store import CognitiveStore
    from azimuthd.core.policy.routes.route_view import require_enabled_route as route
    from azimuthd.tools.process.config_guard import config_lock
    from azimuthd.core.cognition.state.member_cognitive import reconcile, state_for
    from azimuthd.tools.history import history_path

    location = state_for(config)
    if location is None:
        return
    options = config['cognitive']
    specs = options.get('dream_jobs', [])
    qa = Path(options.get('qa_path') or history_path(config['state_dir']))
    job = None
    active_jobs = set()
    interval = float(options.get('poll_interval', 30))
    if interval <= 0:
        raise ValueError('cognitive poll_interval must be positive')
    schedules = {}
    from azimuthd.core.events.bus.settlement import configure_dream_watch, dream_watch_key, retire_dream_watches
    log = logging.getLogger(__name__)

    def allowed(domain):
        platform, channel = domain.split(':', 1)
        try:
            return route(table, Target(platform, channel))
        except PermissionError:
            return {}

    def live_mode(domain, name):
        modes = ('off', 'observe', 'auto')
        spec = next((spec for spec in specs if (spec['domain'], spec['job']) == (domain, name)), {})
        configured = (allowed(domain).get('dream_jobs') or {}).get(name, 'off')
        return modes[min(modes.index(spec.get('mode', 'off')), modes.index(configured))]

    @contextmanager
    def admission(claim):
        # This is the same file lock held by the tracked route editor. It
        # linearizes policy revocation with the cognitive write, not inference.
        with config_lock(table.path):
            yield live_mode(claim.domain, claim.job) == claim.mode

    @contextmanager
    def publisher_admission(domain, name):
        with config_lock(table.path):
            yield live_mode(domain, name) == 'auto'

    @contextmanager
    def claim_policy(domain, name):
        with config_lock(table.path):
            yield live_mode(domain, name)

    retained = {dream_watch_key(spec['domain'],spec['job'],spec['event_source'],spec['event_type'])
                for spec in specs if spec.get('event_source')}
    retire_dream_watches(core,retained)

    loop = asyncio.get_running_loop()
    changed = asyncio.Event()
    libc = ctypes.CDLL(None, use_errno=True)
    fd = libc.inotify_init1(os.O_NONBLOCK | os.O_CLOEXEC)
    installed = fd >= 0 and libc.inotify_add_watch(fd, os.fsencode(core.path + '-wal'), 2) >= 0
    def signal():
        try:
            os.read(fd, 65536)
        except BlockingIOError:
            return
        changed.set()
    if installed:
        loop.add_reader(fd, signal)
    next_housekeeping = 0
    try:
        while True:
            changed.clear()
            now = time.time()
            housekeeping = now >= next_housekeeping
            if housekeeping:
                next_housekeeping = now + interval
                if qa.is_file():
                    try:
                        await asyncio.to_thread(reconcile, location, core.path, qa)
                    except (OSError, ValueError, sqlite3.Error):
                        log.warning('Cognitive member reconciliation deferred')
            for spec in specs:
                domain, name = spec['domain'], spec['job']
                try:
                    mode = live_mode(domain, name)
                    matches = []
                    if source := spec.get('event_source'):
                        watch = dream_watch_key(domain,name,source,spec['event_type'])
                        with config_lock(table.path):
                            mode = live_mode(domain,name)
                            record = core.db.execute('SELECT state FROM event_subscriptions WHERE id=?',(watch,)).fetchone()
                            rearm = mode != 'off' and record is not None and record['state']=='cancelled'
                            if rearm:
                                if job is None:
                                    job = DreamJob(CognitiveStore(location),qa,core.path)
                                    job.initialize()
                                # No Core transaction spans this cognitive write.
                                job.configure(domain,name,'off')
                            configure_dream_watch(core,domain,name,source,spec['event_type'],mode != 'off',rearm=rearm)
                        if mode != 'off':
                            matches = core.db.execute("""SELECT source,event_id FROM event_matches
                                WHERE subscription=? AND state='dream_pending' ORDER BY rowid LIMIT 64""",
                                                      (watch,)).fetchall()
                    key = (domain,name)
                    if mode == 'off':
                        if key in active_jobs:
                            await asyncio.to_thread(job.configure,domain,name,'off')
                            active_jobs.remove(key)
                        continue
                    if not qa.is_file() or not (housekeeping or matches):
                        continue
                    if job is None:
                        job = DreamJob(CognitiveStore(location),qa,core.path)
                        await asyncio.to_thread(job.initialize)
                    await asyncio.to_thread(job.configure,domain,name,mode)
                    active_jobs.add(key)
                    if matches:
                        if await asyncio.to_thread(job.wake, domain, name, 'event'):
                            with core.tx():
                                core.db.executemany("""UPDATE event_matches SET state='consumed'
                                    WHERE subscription=? AND source=? AND event_id=? AND state='dream_pending'""",
                                    [(watch, m['source'], m['event_id']) for m in matches])
                    if housekeeping:
                        if spec.get('schedule_seconds') and schedules.get((domain,name),0) <= now:
                            schedules[domain,name] = now + spec['schedule_seconds']
                            await asyncio.to_thread(job.wake,domain,name,'schedule')
                        if spec.get('watermark') and await asyncio.to_thread(job.has_fresh_evidence,domain,name,mode):
                            await asyncio.to_thread(job.wake,domain,name,'watermark')
                    await asyncio.to_thread(job.consume, domain, name, load(spec['extractor']), admission=admission, claim_policy=claim_policy)
                except (OSError, ValueError, PermissionError, sqlite3.Error) as exc:
                    log.warning('Cognitive consumer deferred: %s', type(exc).__name__)
            if job is not None and any(live_mode(*key)=='auto' for key in active_jobs):
                try:
                    job.publish(core, publisher_admission)
                except (OSError, ValueError, sqlite3.Error):
                    log.warning('Cognitive event publication deferred')
            try:
                await asyncio.wait_for(changed.wait(), min(interval, 1) if not installed else
                                       max(.05, next_housekeeping - time.time()))
            except asyncio.TimeoutError:
                pass
    finally:
        if installed:
            loop.remove_reader(fd)
        if fd >= 0:
            os.close(fd)
