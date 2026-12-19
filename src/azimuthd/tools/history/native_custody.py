"""Identify Core-owned native sessions and fence retirement on durable IO custody."""
from collections import defaultdict

from azimuthd.tools.process.process import boot_process_alive

from .project import HUMAN_INBOX, LIVE, obj, read_delivery, readable_delivery, turn_preserved


class Custody:
    """Read-only Core/QA decision; cutoff and now are Unix seconds.

    Use a new view for each sweep. Ownership discovery is indexed once per
    sweep; decisions read current leases, bindings, turns, and IO. The caller
    supplies native timestamps and rechecks under the native writer lock before
    marking retirement or removing anything.
    """

    def __init__(self, core, qa, cutoff, now):
        self.core, self.qa, self.cutoff, self.now = core, qa, cutoff, now
        self.owners = defaultdict(set)
        self.kinds = defaultdict(set)
        self.worker_tables = [r[0] for r in core.execute(
            "SELECT name FROM sqlite_master WHERE type='table' AND name IN ('runtime_owners','workers')")]
        for sid, kind, native, bindings in core.execute(
                "SELECT session_id,json_extract(data,'$.harness'),json_extract(data,'$.native_session_id'),"
                "json_extract(data,'$.config.native_sessions') FROM sessions"):
            self._register(sid, kind, native)
            for key, bound in obj(bindings).items():
                # Native keys are <harness>[:<route>][@<account>].
                self._register(sid, key.split('@', 1)[0].split(':', 1)[0], bound)
        decision = 'context_decision' if any(
            r[1] == 'context_decision' for r in core.execute('PRAGMA table_info(turns)')) else 'NULL'
        for sid, native, recorded in core.execute(f"""
                SELECT session_id,native_session_id,
                    CASE WHEN json_extract({decision},'$.fallbacks') IS NULL
                         THEN json_extract({decision},'$.harness') END
                FROM turns WHERE native_session_id IS NOT NULL"""):
            # A historical turn can prove the original harness, never infer
            # it from today's session choice or a pre-fallback route.
            self._register(sid, recorded, native)
        for kind, native, sid in core.execute(
                "SELECT harness,native_session_id,session_id FROM native_leases"):
            self._register(sid, kind, native)

    def reason(self, kind, native):
        """Empty if Core custody is settled, otherwise a machine-readable reason.

        Only literal 'unmanaged' permits a proven AGY child to inherit native
        tree custody. Active or independently imported children must not inherit.
        """
        lease = self.core.execute(
            "SELECT session_id,owner_kind,lease_token,expires,acquired,heartbeat "
            "FROM native_leases WHERE harness=? AND native_session_id=?", (kind, native)).fetchone()
        if lease and lease['expires'] > self.now:
            if lease['owner_kind'] == 'surface_attach':
                return 'surface_attach'
            # A tokenless 1e100 Core placeholder is not an active reservation.
            if lease['lease_token']:
                return 'native_reservation'

        # Check even unregistered AGY children before returning 'unmanaged'.
        if self.core.execute(
                "SELECT 1 FROM turns WHERE state IN ('running','presenting') AND native_session_id=? LIMIT 1",
                (native,)).fetchone():
            return 'active_turn'
        if self.qa.execute(
                """SELECT 1 FROM import_cursors WHERE source_kind=:kind AND native_session_id=:native
                   UNION ALL SELECT 1 FROM conversations WHERE origin='imported_harness'
                   AND source_kind=:kind AND native_session_id!='' AND native_session_id=:native LIMIT 1""",
                dict(kind=kind, native=native)).fetchone():
            return 'external_import'

        known_kinds = self.kinds.get(native, set())
        if known_kinds and known_kinds != {kind}:
            return 'identity_conflict'
        ledger = self.qa.execute(
            'SELECT conv_id,first_seen_at FROM managed_native_sessions WHERE native_session_id=?', (native,)).fetchone()
        owners = self.owners.get(native, set()).copy()
        if lease:
            owners.add(lease['session_id'])
        if ledger:
            sid, first_seen = ledger
            if sid in ('azimuthd:structured:agy', 'azimuthd:structured:dsh'):
                if not owners:
                    if sid != 'azimuthd:structured:' + kind:
                        return 'identity_conflict'
                    return 'recent_activity' if first_seen >= self.cutoff * 1000 else ''
            else:
                owners.add(sid)
        if not owners:
            return 'unmanaged'
        if not known_kinds and not lease:
            return 'harness_unknown'
        for sid in sorted(owners):
            lease_activity = max(lease['acquired'], lease['heartbeat']) if lease and lease['session_id'] == sid else 0
            if reason := self._owner_reason(sid, kind, native, lease_activity):
                return reason
        return ''

    def _register(self, sid, kind, native):
        if isinstance(native, str) and native:
            self.owners[native].add(sid)
            if kind:
                self.kinds[native].add(kind)

    def _owner_reason(self, sid, kind, native, lease_activity):
        binding = self.core.execute(
            "SELECT json_extract(data,'$.harness'),json_extract(data,'$.native_session_id') "
            "FROM sessions WHERE session_id=?", (sid,)).fetchone()
        current = binding is not None and tuple(binding) == (kind, native)
        if current and self._live_worker(sid):
            return 'active_worker'
        turns = self.core.execute(
            "SELECT turn_id,state,native_session_id,started,finished FROM turns "
            "WHERE session_id=?", (sid,)).fetchall()
        bound = {r['turn_id']: r for r in turns if r['native_session_id'] == native}
        unbound = {r['turn_id']: r for r in turns if not r['native_session_id']}
        if any(r['state'] in LIVE['core_turns'] for r in bound.values()):
            return 'active_turn'
        if current and any(not r['native_session_id'] and r['state'] in LIVE['core_turns'] for r in turns):
            return 'active_turn'
        last_use = max(lease_activity, max((max(r['started'], r['finished'] or 0) for r in bound.values()), default=0))
        if last_use >= self.cutoff:
            return 'recent_activity'

        if current and self.core.execute("""
                SELECT 1 FROM inbox i LEFT JOIN turns t ON t.turn_id=i.turn_id AND t.session_id=i.session_id
                WHERE i.session_id=? AND i.state IN ('queued','processing','preparing','staged','unknown','buffered')
                AND (t.native_session_id IS NULL OR t.native_session_id=?) LIMIT 1""", (sid, native)).fetchone():
            return 'active_input'

        # An input linked to a different native ID cannot block this one.
        # For old inputs with no surviving binding, do not assume a specific
        # identity unless QA already recorded it. New unbound inputs can
        # affect the current binding, not a prior retired generation.
        # Restrict by conversation, not the global events_kind_time index.
        applied_human = bool(self.qa.execute(
            "SELECT 1 FROM qa_events WHERE conv_id=? AND native_ref=? AND +kind='user' LIMIT 1",
            (sid, native)).fetchone())
        related = bound.copy()
        for item, state, created, turn_id, linked in self.core.execute(f"""
                SELECT i.item_id,i.state,i.created,i.turn_id,t.native_session_id FROM inbox i
                LEFT JOIN turns t ON t.turn_id=i.turn_id AND t.session_id=i.session_id
                WHERE i.session_id=? AND {HUMAN_INBOX}""", (sid,)):
            # The QA producer admits the logical session starting with its
            # first human message. Preserve user-facing finals from a later
            # C2C turn in that conversation, too.
            applied_human |= bool(bound and created <= last_use)
            if linked and linked != native:
                continue
            if not linked and not current and last_use and created > last_use:
                continue
            if state in LIVE['core_inbox']:
                return 'active_input'
            event = self.qa.execute(
                "SELECT native_ref FROM qa_events WHERE conv_id=? AND source_event_key=? AND kind='user'",
                (sid, 'inbox:' + item)).fetchone()
            if not event:
                return 'qa_user_missing'
            if not linked and event['native_ref'] and event['native_ref'] != native:
                continue
            applied_human = True
            if turn_id in unbound:
                turn = unbound[turn_id]
                if turn['state'] in LIVE['core_turns']:
                    return 'active_turn'
                if max(turn['started'], turn['finished'] or 0) >= self.cutoff:
                    return 'recent_activity'
                related[turn_id] = turn

        # The permanent registry can outlive Core bindings/turns. In that
        # case use the projected native_ref, not the conversation's newest
        # event or a global projection cursor.
        if not current and not bound and not lease_activity:
            event = self.qa.execute("""
                SELECT max(event_ts) FROM qa_events
                WHERE conv_id=? AND native_ref=? AND +kind IN ('user','final')""", (sid, native)).fetchone()
            if event[0] is None:
                return 'custody_unknown'
            if event[0] >= self.cutoff * 1000:
                return 'recent_activity'

        # Projector deliberately skips sessions with no human admission.
        # If a bound generation does have human input, enforce final custody,
        # including exact receipts for genuinely quiet results.
        if applied_human:
            for turn in related.values():
                if turn['state'] != 'completed':
                    continue
                turn = dict(turn, session_id=sid)
                if (not turn_preserved(self.qa, turn)
                        or (readable_delivery(self.core, turn)
                            and not self._event(sid, 'turn:' + turn['turn_id'], 'final'))):
                    return 'qa_final_missing'
        return self._delivery_reason(sid, related, applied_human) if related else ''

    def _live_worker(self, sid):
        for table in self.worker_tables:
            row = self.core.execute(
                f"SELECT pid,birth,state FROM {table} WHERE session_id=? "
                "AND state NOT IN ('closed','retired','lost')", (sid,)).fetchone()
            if row and (row['state'] == 'starting' or boot_process_alive(row['pid'], row['birth'])):
                return True
        return False

    def _event(self, sid, key, kind):
        return self.qa.execute(
            'SELECT 1 FROM qa_events WHERE conv_id=? AND source_event_key=? AND kind=?',
            (sid, key, kind)).fetchone()

    def _delivery_reason(self, sid, bound, human):
        for row in self.core.execute("""
                SELECT delivery_id,request_key,request,state FROM deliveries
                WHERE source_session=? AND (request_key GLOB 'turn:*' OR mode='display')""", (sid,)):
            if row['request_key'].startswith('turn:'):
                turn = row['request_key'][5:]
            else:
                request = obj(row['request'])
                turn = request.get('source_turn_id') if isinstance(request, dict) else None
            if turn not in bound:
                continue
            if row['state'] in ('pending', 'sending', 'retrying', 'delivery_unknown'):
                return 'active_delivery'
            if not human or row['state'] != 'delivered' or row['request_key'].startswith('turn:'):
                continue
            delivery = self.core.execute(
                'SELECT * FROM deliveries WHERE delivery_id=?', (row['delivery_id'],)).fetchone()
            if (read_delivery(self.core, delivery, qa=True)[0]
                    and not self._event(sid, 'delivery:' + row['delivery_id'], 'display')):
                return 'qa_display_missing'
        return ''


def _settled(core, qa, sid, native, cutoff, now):
    """Legacy retention predicate; never bypass the native ownership fence."""
    custody = Custody(core, qa, cutoff, now)
    if sid not in custody.owners.get(native, ()):
        return False
    kinds = custody.kinds.get(native, ())
    if len(kinds) == 1:
        kind, = kinds
    else:
        row = core.execute("SELECT json_extract(data,'$.harness') FROM sessions WHERE session_id=?",
                           (sid,)).fetchone()
        kind = row[0] if row else None
    return bool(kind) and not custody.reason(kind, native)
