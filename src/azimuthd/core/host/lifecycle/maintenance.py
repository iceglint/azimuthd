"""Release derived artifacts and compact consumed operational payloads.

Native/IM databases remain the original conversation sources. Unconsumed,
unknown, failed and not-yet-delivered work keeps its full recovery payload.
"""
import asyncio
from contextlib import ExitStack, closing
import fcntl
import json
import logging
from pathlib import Path
import sqlite3
import time
from azimuthd.tools.process.sqlite_maintenance import incremental_vacuum
from azimuthd.core.custody.outbox.transport_retention import discard_uncommitted, generated_paths, release_transport, track_generated
from azimuthd.core.runtime.sessions.store import sqlite_busy, without_busy_wait
from azimuthd.tools.history import history_path, ro
from azimuthd.tools.history.project import (
    HUMAN_INBOX, empty_result, final_preserved, human_session, project, read_delivery,
    readable_delivery, turn_preserved,
)

log = logging.getLogger('uvicorn.error.cortex.maintenance')

_RELEASABLE = (" FROM deliveries d LEFT JOIN inbox i ON d.target_item=i.item_id "
               "WHERE d.state='delivered' AND d.released=0 AND d.updated<? "
               "AND (d.mode!='c2c' OR i.state IN ('completed','interrupted'))")

# Native adapters and retained voice derivations are source evidence, not
# disposable projections. Use the same eligibility rules when rechecking.
_CAN_COMPACT_INPUT = (
    "i.state IN ('completed','interrupted') AND t.finished<? "
    "AND NOT EXISTS(SELECT 1 FROM outputs o WHERE o.turn_id=i.turn_id) "
    "AND i.parts!='[]' "
    "AND NOT EXISTS(SELECT 1 FROM json_each(i.parts) p WHERE json_extract(p.value,'$.kind')='audio') "
    "AND coalesce(json_array_length(i.source_context,'$.audio_files'),0)=0 "
    "AND json_extract(i.source_context,'$.input_parts_retention') IS NOT 'source' "
    "AND coalesce(json_array_length(json_extract(i.source_context,'$.prepared_audio')),0)=0 "
    "AND coalesce(json_array_length(json_extract(i.source_context,'$.historical_audio')),0)=0"
)
_RETAINS_INPUT = "json_extract(s.data,'$.config.input_parts_retention')"
_INPUT_AND_TURN = "inbox i CROSS JOIN turns t ON t.turn_id=i.turn_id"
_COMPACT_INPUT_CANDIDATES = (
    "SELECT i.item_id FROM sessions s CROSS JOIN " + _INPUT_AND_TURN +
    " WHERE i.session_id=s.session_id AND " + _RETAINS_INPUT + " IS NOT 'source' "
    "AND " + _CAN_COMPACT_INPUT + " LIMIT ?"
)
_STALE_PROJECTION = (
    "i.state IN ('completed','interrupted','failed') "
    "AND t.state IN ('completed','failed','interrupted','cancelled') "
    "AND json_type(i.source_context,'$.history_pending') IS NOT NULL"
)
_PROJECTION_CANDIDATES = ("SELECT i.item_id FROM inbox i JOIN turns t USING(turn_id) WHERE " +
                          _STALE_PROJECTION + " LIMIT ?")

_EPHEMERAL_CANDIDATES = (
    " FROM sessions WHERE json_extract(data,'$.config.ephemeral')=1 "
    "AND IFNULL(json_extract(data,'$.config.compacted'),0)=0 "
    "AND NOT EXISTS(SELECT 1 FROM event_subscriptions e WHERE e.session_id=sessions.session_id AND e.state='active') "
    "AND NOT EXISTS(SELECT 1 FROM turns t WHERE t.session_id=sessions.session_id "
    "    AND (t.state IN ('running','presenting','unknown') OR t.finished IS NULL OR t.finished>=?)) "
    "AND NOT EXISTS(SELECT 1 FROM inbox i WHERE i.session_id=sessions.session_id "
    "    AND (i.state IN ('preparing','queued','staged','processing','unknown','buffered') OR (i.turn_id IS NULL AND i.created>=?))) "
    "AND NOT EXISTS(SELECT 1 FROM deliveries d WHERE d.source_session=sessions.session_id "
    "    AND (d.state IN ('pending','sending','retrying','delivery_unknown','delivery_failed') OR d.updated>=?)) "
    "AND NOT EXISTS(SELECT 1 FROM outputs o JOIN turns t USING(turn_id) WHERE t.session_id=sessions.session_id) "
    "AND NOT EXISTS(SELECT 1 FROM leases l WHERE l.session_id=sessions.session_id AND (l.active=1 OR l.expires>=?))"
)

_RESULT_CANDIDATES = (
    " WHERE result IS NOT NULL AND finished<? "
    "AND json_extract(result,'$.summary.kind') IS NOT 'turn_audit' "
    "AND NOT EXISTS(SELECT 1 FROM imports m JOIN inbox i ON i.item_id=m.dest_id "
    "WHERE m.kind='live-input' AND i.turn_id=turns.turn_id) "
    "AND NOT EXISTS(SELECT 1 FROM outputs o WHERE o.turn_id=turns.turn_id)"
)

class Maintenance:
    INTERVAL = 30

    def __init__(self,store,*,grace_seconds=3600,ephemeral_retention=None,batch_size=100,state_dir=None,
                 plugin_config=None,update_scheduler=None):
        self.update_scheduler = update_scheduler
        self.store=store;self.grace=grace_seconds;self.batch=batch_size;self.stop=asyncio.Event()
        self.ephemeral_grace=grace_seconds if ephemeral_retention is None else ephemeral_retention
        self.state_dir=Path(state_dir) if state_dir else Path(store.path).resolve().parent
        self._receipt_gc_at = 0
        from azimuthd.core.capabilities.plugins.plugin_registry import callbacks
        self.plugin_config = plugin_config or {}
        self.plugin_ticks = callbacks(self.plugin_config, 'tick')
        self.qa_path = history_path(self.state_dir)
        retention = self.plugin_config.get('retention') or {}
        self.queue_days = float(retention.get('core_queue_days', 30))
        self.trace_days = float(retention.get('tool_trace_days', 3))
        self._trace_gc_at = 0
        self._retirement = None

    def _project(self):
        if self.store.path not in ('', ':memory:'):
            path = self.plugin_config.get('profile_preferences_file')
            if not path:
                path = self.state_dir/'profile-preferences.json'
            elif not Path(path).is_absolute():
                configured = self.plugin_config.get('_config_path') or self.plugin_config.get('config_file')
                path = (Path(configured).parent if configured else self.state_dir)/path
            project(Path(self.store.path), self.qa_path, preference_file=path)

    def _turn_preserved(self, turn):
        if self.store.path in ('', ':memory:'):
            return True
        if not self.qa_path.is_file():
            return False
        with closing(ro(self.qa_path)) as qa:
            qa.execute('BEGIN')
            return turn_preserved(qa,turn)

    def _confirmed(self, stream, key, ts):
        if self.store.path in ('', ':memory:'):
            return True  # non-durable, no independent Core snapshot exists
        if not self.qa_path.is_file():
            return False
        with closing(ro(self.qa_path)) as qa:
            return bool(qa.execute('''SELECT 1 FROM projection_confirmed c
                JOIN projection_cursors w USING(stream_name)
                WHERE c.stream_name=? AND c.source_id=? AND c.source_ts=?
                AND (c.source_ts,c.source_id)<=(w.cursor_ts,w.cursor_id)''', (stream,key,ts)).fetchone())

    def clean_launches(self, *, now=None):
        """Startup artifacts are useful only while an owner is starting/alive."""
        from azimuthd.core.runtime.sessions.pool import alive
        cutoff=(time.time() if now is None else now)-600
        if not (self.state_dir/'launches').is_dir():return 0
        if not self.store.db.execute("SELECT 1 FROM sqlite_master WHERE name='runtime_owners'").fetchone():return 0
        owners={row['token']: row for row in self.store.db.execute('SELECT token,pid,birth,state FROM runtime_owners')}
        count=0
        for path in (self.state_dir/'launches').glob('*'):
            if not path.name.endswith(('.bootstrap.json', '.error')) or path.is_symlink():continue
            try:
                if not path.is_file() or path.stat().st_mtime>=cutoff:continue
                token=path.name.split('.',1)[0];owner=owners.get(token)
                if owner and (owner['state']=='starting' or alive(owner['pid'],owner['birth'])):continue
                path.unlink(missing_ok=True);count+=1
            except FileNotFoundError:pass
        return count

    def _compact_ephemeral_sessions(self,cutoff):
        tables={r[0] for r in self.store.db.execute("SELECT name FROM sqlite_master WHERE type='table'")}
        eligible = _EPHEMERAL_CANDIDATES
        args=(cutoff,)*4
        candidates=self.store.db.execute(
            "SELECT session_id"+eligible+" LIMIT ?", (*args,self.batch),
        ).fetchall()
        for (sid,) in candidates:
            if self._has_live_compaction_owner(sid,tables):
                continue
            # A writer may admit input after the read-only sweep. Reread all
            # dependencies under the same write lock as stub/ledger changes.
            with ExitStack() as locks:
                with self.store.tx():
                    row=self.store.db.execute("SELECT data"+eligible+" AND session_id=?",(*args,sid)).fetchone()
                    if row is None:
                        continue
                    allowed, lock_path=self._claim_compaction_lock(sid,tables,locks)
                    if not allowed:
                        continue
                    self._replace_with_stub(sid,row['data'],tables)
                if lock_path:
                    lock_path.unlink(missing_ok=True)
            safe_dir=self.state_dir/'artifacts'/sid.replace('/','_')
            if safe_dir.is_dir():
                try:safe_dir.rmdir()
                except OSError:pass

    def _has_live_compaction_owner(self,sid,tables):
        from azimuthd.core.runtime.sessions.pool import alive
        db=self.store.db
        for table in ('runtime_owners','workers'):
            if table not in tables:
                continue
            owner=db.execute(f"SELECT pid,birth,state FROM {table} WHERE session_id=? "
                             "AND state NOT IN ('closed','retired','lost')",(sid,)).fetchone()
            if owner and (owner['state']=='starting' or alive(owner['pid'],owner['birth'])):
                return True
        return False

    def _claim_compaction_lock(self,sid,tables,locks):
        if self._has_live_compaction_owner(sid,tables):
            return False,None
        db=self.store.db
        if 'runtime_launch_locks' not in tables:
            return True,None
        row=db.execute('SELECT lock_id FROM runtime_launch_locks WHERE session_id=?',(sid,)).fetchone()
        path=None
        if row:
            path=self.state_dir/'owner-locks'/(str(row[0])+'.lock')
            try:
                handle=locks.enter_context(path.open('rb'))
                fcntl.flock(handle,fcntl.LOCK_EX|fcntl.LOCK_NB)
            except FileNotFoundError:
                path=None
            except OSError:
                return False,None
            db.execute('DELETE FROM runtime_launch_locks WHERE session_id=?',(sid,))
        return True,path

    def _replace_with_stub(self,sid,data,tables):
        raw=json.loads(data)
        old_cfg=raw.get('config') or {}
        stub_cfg={'ephemeral':True,'compacted':True}
        for key in ('access', 'observation'):
            if key in old_cfg:
                stub_cfg[key] = old_cfg[key]
        # These small locators are still consumed by native history,
        # business continuation and voice recovery after execution retires.
        for field in ('archive_source','legacy_source','legacy_session','preferred_harness',
                      'native_binding_authority','input_parts_retention','core_db',
                      'voice','voice_recorder','voice_cache_reader','renderer_url','artifact_dir'):
            if field in old_cfg:stub_cfg[field]=old_cfg[field]
        stub={
            'session_id':sid,
            'target':raw.get('target'),
            'workspace':raw.get('workspace',''),
            'harness':raw.get('harness','codex'),
            'native_session_id':raw.get('native_session_id'),
            'config':stub_cfg,
        }
        self.store.db.execute(
            'UPDATE sessions SET data=? WHERE session_id=?',
            (json.dumps(stub,ensure_ascii=False,separators=(',',':')),sid),
        )
        if 'workers' in tables:
            self.store.db.execute('DELETE FROM workers WHERE session_id=?',(sid,))
        if 'runtime_owners' in tables:
            self.store.db.execute('DELETE FROM runtime_owners WHERE session_id=?',(sid,))
        if 'runtime_bindings' in tables:
            self.store.db.execute('DELETE FROM runtime_bindings WHERE session_id=?',(sid,))

    @staticmethod
    def _timings():
        start = previous = time.monotonic()
        timings = {}

        def mark(stage):
            nonlocal previous
            now = time.monotonic()
            timings[stage] = round((now - previous) * 1000, 1)
            previous = now

        return start, timings, mark

    def _scan_outbox(self, path, cutoff):
        # The foreground rechecks by primary key before changing files or rows.
        uri = Path(path).resolve().as_uri() + '?mode=ro'
        with closing(sqlite3.connect(uri, uri=True)) as db:
            return [row[0] for row in db.execute(
                'SELECT d.delivery_id' + _RELEASABLE + ' LIMIT ?', (cutoff, self.batch))]

    def _prepare_cycle(self, mark, cutoff, candidate_ids=None, *, sweep_assets=True):
        self.clean_launches()
        if time.monotonic() >= self._receipt_gc_at:
            self._receipt_gc_at = time.monotonic() + 3600
            try:
                from azimuthd.core.policy.routes.document_consumption import gc_receipts
                gc_receipts(self.state_dir / 'document-receipts')
            except Exception:
                log.warning('Receipt cleanup failed', exc_info=True)
        from azimuthd.core.events.bus.settlement import prune as prune_events
        prune_events(self.store, batch=self.batch)
        mark('launches_events')
        before_changes=self.store.db.total_changes
        select = 'SELECT d.delivery_id,d.request,d.created' + _RELEASABLE
        if candidate_ids is None:
            candidate_ids = [row[0] for row in self.store.db.execute(
                'SELECT d.delivery_id' + _RELEASABLE + ' LIMIT ?', (cutoff, self.batch))]
        from azimuthd.core.edge.ports.platform_registry import adapters
        legacy_fields = tuple(field for adapter in adapters(discover=True) for field in adapter.legacy_send_fields)
        count = 0
        for delivery_id in candidate_ids:
            # Recheck under the same write lock as the wire/request update:
            # foreground retry can change the row after candidate discovery.
            with self.store.tx():
                row = self.store.db.execute(select + ' AND d.delivery_id=?', (cutoff, delivery_id)).fetchone()
                if row is None or not self._confirmed('core_deliveries',delivery_id,row['created']):
                    continue
                request=json.loads(row['request']) if row['request'] else None
                identity=({key:request[key] for key in ('source_turn_id','destination','requested_target','title','source_label','reply_to_message_id','implicit_reply_to','prepended_root','platform_options', *legacy_fields,
                                    'native_quote_spec','native_quote_report','source_message_ids',
                                    'task_authority_id','caller_service','system_notice') if key in request}
                          if isinstance(request,dict) else None)
                release_transport(self.store,delivery_id,sweep_assets=False)
                self.store.db.execute("UPDATE deliveries SET request=?,released=1 WHERE delivery_id=? AND state='delivered'",
                                      (json.dumps(identity) if identity else None,delivery_id))
                count += 1
        if sweep_assets:
            release_transport(self.store)
        mark('outbox')
        return count, self.store.db.total_changes > before_changes

    def once(self):
        clock = self._timings()
        self._project()
        cutoff=time.time()-self.grace
        count, changed = self._prepare_cycle(clock[2], cutoff)
        self._compact_cycle(cutoff, changed, clock)
        return count

    def _inbox_compaction_candidates(self, cutoff, projection):
        if projection:
            sql, args = _PROJECTION_CANDIDATES, (self.batch,)
        else:
            # Nearly every active session retains its input. Start with the
            # session and use the Inbox session index, not a scan of bodies.
            sql, args = _COMPACT_INPUT_CANDIDATES, (cutoff, self.batch)
        return [row[0] for row in self.store.db.execute(sql, args)]

    def _compact_inbox(self, cutoff, *, projection=False):
        if not projection and self.store.path not in ('', ':memory:'):
            cutoff = min(cutoff, time.time() - self.queue_days * 86400)
        ids = self._inbox_compaction_candidates(cutoff, projection)
        if not projection:
            ids = [key for key in ids if self._confirmed('core_inbox', key, self.store.db.execute(
                'SELECT created FROM inbox WHERE item_id=?', (key,)).fetchone()[0])]
        if not ids:
            return
        if projection:
            eligible, params = _STALE_PROJECTION, ()
            assignment = "source_context=json_remove(source_context,'$.history_pending')"
        else:
            eligible = (_CAN_COMPACT_INPUT +
                        " AND NOT EXISTS(SELECT 1 FROM sessions s WHERE s.session_id=i.session_id AND " +
                        _RETAINS_INPUT + "='source')")
            params = (cutoff,)
            assignment = "parts='[]',author_input=NULL"
        # The scan above is read-only. Recheck the exact IDs in the UPDATE's
        # transaction: an output or new retention policy may have arrived.
        placeholders = ','.join('?' for _ in ids)
        self.store.db.execute(
            f"UPDATE inbox SET {assignment} WHERE item_id IN ("
            f"SELECT i.item_id FROM {_INPUT_AND_TURN} WHERE i.item_id IN ({placeholders}) AND {eligible})",
            (*ids, *params))

    def _compact_cycle(self, cutoff, changed, clock):
        start, timings, mark = clock
        before_changes=self.store.db.total_changes
        db = self.store.db
        self._compact_inbox(cutoff)
        mark('inbox_payloads')
        expired_lease = ' FROM leases WHERE active=0 AND expires<?'
        if db.execute('SELECT 1' + expired_lease + ' LIMIT 1', (cutoff,)).fetchone():
            db.execute('DELETE' + expired_lease, (cutoff,))
        # Pending context projections are not consumed history. Terminal inputs
        # keep their source/seen evidence, not an uncommitted projection cache.
        self._compact_inbox(cutoff, projection=True)
        mark('inbox_projection_leases')
        stale_result = _RESULT_CANDIDATES + (
            " AND (turns.finished<? OR turns.state!='completed'"
            " OR json_array_length(turns.result,'$.parts')=0"
            " OR EXISTS(SELECT 1 FROM inbox i WHERE i.session_id=turns.session_id AND "+HUMAN_INBOX+")"
            " OR EXISTS(SELECT 1 FROM deliveries d WHERE d.source_session=turns.session_id"
            " AND d.request_key='turn:'||turns.turn_id AND d.state IN ('delivered','delivery_failed')"
            " AND d.parts IS NOT NULL AND d.parts!='[]'))")
        queue_cutoff = min(cutoff,time.time()-self.queue_days*86400)
        for turn in db.execute(
                'SELECT turn_id,session_id,state,result,started,finished,native_session_id FROM turns' +
                stale_result + ' LIMIT ?', (cutoff, queue_cutoff, self.batch)).fetchall():
            with self.store.tx():
                if not self._confirmed('core_turns', turn['turn_id'], turn['started']):
                    continue
                if turn['state'] == 'completed':
                    if human_session(db, turn['session_id']):
                        if not self._turn_preserved(turn):
                            continue
                    elif (turn['finished'] >= queue_cutoff and not empty_result(turn)
                          and not readable_delivery(db, turn)):
                        continue
                raw = json.loads(turn['result'])
                parts = raw.get('parts') or []
                delivery_states = [r[0] for r in db.execute(
                'SELECT state FROM deliveries WHERE source_session=? AND (request_key=? OR '
                "json_extract(request,'$.source_turn_id')=?) ORDER BY created,delivery_id",
                (turn['session_id'], 'turn:' + turn['turn_id'], turn['turn_id']))]
                result = {'parts': [], 'disposition': raw.get('disposition'),
                      'native_session_id': turn['native_session_id'],
                      'summary': {'kind': 'turn_audit', 'state': turn['state'], 'body_released': True,
                                  'elapsed_ms': round((turn['finished'] - turn['started']) * 1000, 1),
                                  'part_count': len(parts),
                                  'text_chars': sum(len(p.get('text') or '') for p in parts),
                                  'delivery_states_at_compaction': delivery_states}}
                db.execute('UPDATE turns SET result=? WHERE turn_id=? AND result IS ?',
                           (json.dumps(result, ensure_ascii=False), turn['turn_id'], turn['result']))
        mark('turn_results')
        self._compact_queue()
        self._compact_ephemeral_sessions(time.time()-self.ephemeral_grace)
        mark('ephemeral_sessions')
        self.store._resolve_turns()
        mark('reconcile_turns')
        changed=changed or self.store.db.total_changes>before_changes
        if changed:
            self.store.db.execute('PRAGMA wal_checkpoint(PASSIVE)')
        incremental_vacuum(db, max_pages=64)
        mark('checkpoint_vacuum')
        elapsed=time.monotonic()-start
        if elapsed >= 1.0:
            log.warning('Core maintenance cycle exceeded 1s; wall_ms=%.1f stages_ms=%s',
                        elapsed * 1000, timings)

    def _resolve_cycle(self):
        if self.store.db.execute("SELECT 1 FROM incidents WHERE incident_key='maintenance' AND resolved IS NULL").fetchone():
            with self.store.tx():
                self.store.resolved('maintenance',{'functional_check':'maintenance_cycle','result':'passed'})

    def _compact_queue(self):
        if self.store.path in ('', ':memory:'):
            return
        cutoff = time.time() - self.queue_days * 86400
        db = self.store.db
        # Keep the semantic delivery ID and retry coordinates. The wire
        # receipt and body are not needed once delivered and projected.
        for row in db.execute("""SELECT delivery_id,created FROM deliveries
            WHERE state='delivered' AND released=1 AND updated<? AND parts!='[]'
            ORDER BY updated LIMIT ?""", (cutoff,self.batch)).fetchall():
            key = row['delivery_id']
            if not self._confirmed('core_deliveries',key,row['created']):
                continue
            with self.store.tx():
                current = db.execute('SELECT * FROM deliveries WHERE delivery_id=?',
                                     (key,)).fetchone()
                if current is None:
                    continue
                sid = current['source_session']
                if current['request_key'].startswith('turn:') and human_session(db,sid):
                    with closing(ro(self.qa_path)) as qa:
                        if not final_preserved(qa,sid,current['request_key'][5:]):
                            continue
                elif human_session(db,sid) and read_delivery(db,current,qa=True)[0]:
                    with closing(ro(self.qa_path)) as qa:
                        if not qa.execute('SELECT 1 FROM qa_events WHERE conv_id=? AND source_event_key=?',
                                          (sid,'delivery:'+key)).fetchone():
                            continue
                if db.execute("UPDATE deliveries SET parts='[]' WHERE delivery_id=? AND state='delivered' "
                              "AND released=1 AND updated<?",(key,cutoff)).rowcount:
                    db.execute("UPDATE delivery_parts SET receipt='{}' WHERE delivery_id=?", (key,))

    def _disk_cycle(self, path, cutoff, candidates, clock):
        from azimuthd.core.host.composition.ledger import Store
        # SQLite connections are thread-affine. The API's Store never leaves
        # its own thread; this cycle owns its connection through close().
        with closing(Store(path)) as store:
            cycle = Maintenance(store, grace_seconds=self.grace, ephemeral_retention=self.ephemeral_grace,
                                batch_size=self.batch, state_dir=self.state_dir, plugin_config=self.plugin_config)
            cycle._project()
            _, changed = cycle._prepare_cycle(clock[2], cutoff, candidates, sweep_assets=False)
            cycle._compact_cycle(cutoff, changed, clock)
            cycle._resolve_cycle()

    def _retire(self, path):
        # An inventory can outlast the regular maintenance interval. Own
        # separate connections, and yield at item boundaries on shutdown.
        from azimuthd.tools.history.retention import retire
        from azimuthd.core.runtime.sessions.native_lock import lock_path
        from azimuthd.core.capabilities.plugins.plugin_registry import resolve
        policy = resolve(self.plugin_config, 'native_retention')
        if not policy and self.plugin_config.get('workspace_data_root'):
            log.warning('Native retention deferred: workspace accounting adapter unavailable')
            return
        retire(Path(path), self.qa_path, self.state_dir, lock_path, days=self.trace_days,
               policy=(lambda: policy(self.plugin_config)) if policy else None,
               stopped=self.stop.is_set)

    async def _retire_background(self, path):
        try:
            await asyncio.to_thread(self._retire, path)
        except Exception:
            log.exception('Native retention failed; retrying next sweep')
        finally:
            self._trace_gc_at = time.monotonic() + 3600

    def _record_failure(self, exc):
        error = {'code': type(exc).__name__, 'detail': str(exc)}
        if self.store.path in ('', ':memory:'):
            with without_busy_wait(self.store.db):
                self.store.incident('maintenance', error)
        else:
            from azimuthd.core.host.composition.ledger import Store
            with closing(Store(self.store.path)) as store:
                with without_busy_wait(store.db):
                    store.incident('maintenance', error)

    async def run(self):
        first_cycle = True
        while not self.stop.is_set():
            try:
                if self.store.path in ('', ':memory:'):
                    self.once()  # A separate connection cannot see this ledger.
                    self._resolve_cycle()
                else:
                    clock = self._timings()
                    cutoff=time.time()-self.grace
                    candidates=await asyncio.to_thread(self._scan_outbox, self.store.path, cutoff)
                    clock[2]('outbox_candidate_scan')
                    await asyncio.to_thread(self._disk_cycle, self.store.path, cutoff, candidates, clock)
                    if (time.monotonic() >= self._trace_gc_at and not self.stop.is_set()
                            and (self._retirement is None or self._retirement.done())):
                        self._retirement = asyncio.create_task(self._retire_background(self.store.path))
                    # Keep generated-file deletion serialized with delivery's
                    # publication of new references. SQL compaction above is independent.
                    with without_busy_wait(self.store.db):
                        release_transport(self.store)
            except Exception as exc:
                try:
                    if self.store.path in ('', ':memory:'):
                        self._record_failure(exc)
                    else:
                        await asyncio.to_thread(self._record_failure, exc)
                except Exception as ledger_error:
                    if sqlite_busy(exc) and sqlite_busy(ledger_error):
                        log.warning('Maintenance deferred on SQLite writer contention: %s', exc)
                    else:
                        log.error('Could not record maintenance failure (%s): %s', exc, ledger_error,
                                  exc_info=exc)
            if self.plugin_ticks:
                if first_cycle:
                    try:
                        await asyncio.wait_for(self.stop.wait(), 2)
                    except TimeoutError:
                        pass
                if not self.stop.is_set():
                    for tick in self.plugin_ticks:
                        try:
                            await tick(self.plugin_config, self.store)
                        except Exception:
                            log.warning('Plugin maintenance failed: %s', tick.__qualname__, exc_info=True)
            if self.update_scheduler is not None:
                try:
                    await asyncio.to_thread(self.update_scheduler.tick)
                except sqlite3.OperationalError as exc:
                    if not sqlite_busy(exc):
                        raise
                    log.warning('Update eligibility check deferred on SQLite writer contention: %s', exc)
            first_cycle = False
            try:await asyncio.wait_for(self.stop.wait(), self.INTERVAL)
            except TimeoutError:pass
        if self._retirement is not None:
            await self._retirement
