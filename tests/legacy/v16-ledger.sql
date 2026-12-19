-- Empty schema 16 database: sqlite3.Connection.iterdump() of the historical Store
-- at 355db5ec (src/cortex/store.py). Synthetic session rows are added by the test.
BEGIN TRANSACTION;
CREATE TABLE calibration_drafts(
            channel TEXT NOT NULL, thread TEXT NOT NULL, actor TEXT NOT NULL,
            state TEXT, source_key TEXT NOT NULL, response TEXT NOT NULL, PRIMARY KEY(channel,thread,actor));
CREATE TABLE calibration_native_actors(
            harness TEXT NOT NULL, native_id TEXT NOT NULL, actor TEXT NOT NULL, PRIMARY KEY(harness,native_id));
CREATE TABLE cortex_schema(version INTEGER PRIMARY KEY);
INSERT INTO "cortex_schema" VALUES(2);
INSERT INTO "cortex_schema" VALUES(3);
INSERT INTO "cortex_schema" VALUES(13);
INSERT INTO "cortex_schema" VALUES(14);
INSERT INTO "cortex_schema" VALUES(16);
CREATE TABLE deliveries(
 delivery_id TEXT PRIMARY KEY,source_session TEXT NOT NULL REFERENCES sessions(session_id),
 request_key TEXT NOT NULL,target TEXT NOT NULL,parts TEXT NOT NULL,mode TEXT NOT NULL,
 state TEXT NOT NULL,attempts INTEGER NOT NULL DEFAULT 0,due REAL NOT NULL,
 error TEXT,created REAL NOT NULL,updated REAL NOT NULL, target_item TEXT,
 version INTEGER NOT NULL DEFAULT 1, request TEXT,source_target TEXT,prepared INTEGER NOT NULL DEFAULT 1,released INTEGER NOT NULL DEFAULT 0, UNIQUE(source_session,request_key));
CREATE TABLE delivery_parts(
 delivery_id TEXT NOT NULL REFERENCES deliveries(delivery_id),ordinal INTEGER NOT NULL,
 state TEXT NOT NULL,receipt TEXT NOT NULL DEFAULT '{}', transport_payload TEXT, derived_paths TEXT,PRIMARY KEY(delivery_id,ordinal));
CREATE TABLE event_immediate_wakeups(
 session_id TEXT NOT NULL, request_key TEXT NOT NULL, generation TEXT NOT NULL,
 source TEXT NOT NULL, event_id TEXT NOT NULL, wakeup_id TEXT NOT NULL, item_id TEXT,
 created REAL NOT NULL, PRIMARY KEY(session_id,request_key,generation),
 UNIQUE(source,event_id));
CREATE TABLE event_matches(
 source TEXT NOT NULL, event_id TEXT NOT NULL, subscription TEXT NOT NULL, revision INTEGER NOT NULL,
 state TEXT NOT NULL, item_id TEXT, due REAL, ancestry TEXT,
 PRIMARY KEY(source,event_id,subscription),
 FOREIGN KEY(source,event_id) REFERENCES events(source,event_id) ON DELETE CASCADE);
CREATE TABLE event_native_pending(
 seq INTEGER PRIMARY KEY, event_id TEXT NOT NULL, type TEXT NOT NULL, subject TEXT NOT NULL,
 payload TEXT NOT NULL, scope TEXT, cause_turn TEXT, captured REAL NOT NULL, subscribers TEXT NOT NULL);
CREATE TABLE event_subscriptions(
 id TEXT PRIMARY KEY, platform TEXT NOT NULL, channel TEXT NOT NULL,
 manager TEXT NOT NULL, manager_public INTEGER NOT NULL, session_id TEXT NOT NULL,
 type TEXT NOT NULL, source TEXT, subject TEXT, filters TEXT NOT NULL,
 mode TEXT NOT NULL, busy TEXT NOT NULL, cooldown REAL NOT NULL,
 coalesce TEXT NOT NULL, once_only INTEGER NOT NULL, expires REAL, mutex TEXT,
 created REAL NOT NULL, updated REAL NOT NULL, state TEXT NOT NULL,
 last_admitted REAL, revision INTEGER NOT NULL DEFAULT 1);
CREATE TABLE events(
 source TEXT NOT NULL, event_id TEXT NOT NULL, type TEXT NOT NULL, subject TEXT NOT NULL,
 payload TEXT, public_payload TEXT, scope TEXT, occurred REAL NOT NULL, accepted REAL NOT NULL,
 retry_until REAL, primary_items TEXT NOT NULL,
 PRIMARY KEY(source,event_id));
CREATE TABLE generated_assets(path TEXT PRIMARY KEY,delivery_id TEXT NOT NULL REFERENCES deliveries(delivery_id),created REAL NOT NULL);
CREATE TABLE imports(
 source TEXT NOT NULL,kind TEXT NOT NULL,source_id TEXT NOT NULL,dest_id TEXT NOT NULL,
 PRIMARY KEY(source,kind,source_id));
CREATE TABLE inbox(
 item_id TEXT PRIMARY KEY,session_id TEXT NOT NULL REFERENCES sessions(session_id),source_key TEXT NOT NULL,
 kind TEXT NOT NULL, mode TEXT NOT NULL, parts TEXT NOT NULL,state TEXT NOT NULL,
 box_id TEXT,turn_id TEXT, disposition TEXT,error TEXT,created REAL NOT NULL,target TEXT,actor TEXT,control TEXT,
 deferred_turn_id TEXT, source_context TEXT, author_input TEXT, consumption_order INTEGER,
 UNIQUE(session_id,kind,source_key));
CREATE TABLE incident_samples(
 sample_id TEXT PRIMARY KEY,incident_key TEXT NOT NULL,detail TEXT NOT NULL,count INTEGER NOT NULL,
 first_seen REAL NOT NULL,last_seen REAL NOT NULL,UNIQUE(incident_key,detail));
CREATE TABLE incidents(
 incident_key TEXT PRIMARY KEY,code TEXT NOT NULL,detail TEXT NOT NULL,
 first_seen REAL NOT NULL,last_seen REAL NOT NULL,count INTEGER NOT NULL DEFAULT 1,
 resolved REAL,recovery TEXT,published_recovery REAL,public_refs TEXT,reported_details TEXT);
CREATE TABLE instruction_blobs (sha256 TEXT PRIMARY KEY, content TEXT NOT NULL) WITHOUT ROWID;
CREATE TABLE instruction_storage (singleton INTEGER PRIMARY KEY CHECK(singleton=1), active INTEGER NOT NULL);
INSERT INTO "instruction_storage" VALUES(1,0);
CREATE TABLE leases(
 token TEXT PRIMARY KEY, session_id TEXT NOT NULL REFERENCES sessions(session_id),task_id TEXT NOT NULL,
 expires REAL NOT NULL,active INTEGER NOT NULL DEFAULT 1,context TEXT NOT NULL);
CREATE TABLE native_leases(
            harness TEXT NOT NULL, native_session_id TEXT NOT NULL, owner_kind TEXT NOT NULL,
            session_id TEXT NOT NULL, surface TEXT, surface_instance_id TEXT, lease_token TEXT,
            offline_policy TEXT NOT NULL DEFAULT 'queue', acquired REAL NOT NULL,
            heartbeat REAL NOT NULL, expires REAL NOT NULL, metadata TEXT,
            PRIMARY KEY(harness,native_session_id));
CREATE TABLE notices(
            session_id TEXT NOT NULL, notice_id TEXT NOT NULL, data TEXT NOT NULL,
            projection TEXT NOT NULL, delivery_id TEXT, created REAL NOT NULL,
            PRIMARY KEY(session_id,notice_id));
CREATE TABLE outputs(
 turn_id TEXT PRIMARY KEY REFERENCES turns(turn_id),result TEXT NOT NULL,due REAL NOT NULL,
 attempts INTEGER NOT NULL DEFAULT 0,error TEXT);
CREATE TABLE qq_route_previews(
 session_id TEXT NOT NULL REFERENCES sessions(session_id), actor TEXT NOT NULL,
 preview_id TEXT NOT NULL, turn_id TEXT NOT NULL, created REAL NOT NULL, data TEXT NOT NULL,
 PRIMARY KEY(session_id, actor));
CREATE TABLE sessions(
 session_id TEXT PRIMARY KEY, data TEXT NOT NULL, default_mode TEXT NOT NULL DEFAULT 'steer');
CREATE TABLE turns(
 turn_id TEXT PRIMARY KEY,session_id TEXT NOT NULL REFERENCES sessions(session_id),box_id TEXT NOT NULL,
 state TEXT NOT NULL,native_session_id TEXT,started REAL NOT NULL,finished REAL,target TEXT, result TEXT, owner_mode TEXT NOT NULL DEFAULT 'core_driven', owner_surface TEXT, origin_marker TEXT, lease_expires REAL, native_turn_key TEXT, surface_instance_id TEXT);
CREATE TABLE wakeup_origins(
            delivery_id TEXT PRIMARY KEY REFERENCES deliveries(delivery_id) ON DELETE CASCADE,
            recipient_session TEXT UNIQUE REFERENCES sessions(session_id) ON DELETE CASCADE,
            brief TEXT);
CREATE TABLE wakeups(
 wakeup_id TEXT PRIMARY KEY,session_id TEXT NOT NULL REFERENCES sessions(session_id),
 request_key TEXT NOT NULL,kind TEXT NOT NULL,state TEXT NOT NULL,
 spec TEXT NOT NULL,runtime_state TEXT NOT NULL DEFAULT '{}',
 due_at REAL NOT NULL,created_at REAL NOT NULL,updated_at REAL NOT NULL,fired_at REAL,
 UNIQUE(session_id,request_key));
CREATE TABLE workers(
 session_id TEXT PRIMARY KEY,generation TEXT NOT NULL,pid INTEGER NOT NULL,birth TEXT NOT NULL,
 state TEXT NOT NULL,updated REAL NOT NULL, host_generation TEXT, pipeline_generation TEXT);
CREATE INDEX inbox_ready ON inbox(session_id,state,created);
CREATE INDEX inbox_buffered ON inbox(session_id,created) WHERE state='buffered';
CREATE INDEX inbox_source_key ON inbox(source_key,created);
CREATE UNIQUE INDEX one_active_turn ON turns(session_id) WHERE state='running';
CREATE INDEX turns_session_started ON turns(session_id,started);
CREATE INDEX delivery_due ON deliveries(state,due);
CREATE INDEX deliveries_source_created ON deliveries(source_session,created);
CREATE INDEX deliveries_mode_updated ON deliveries(mode,updated);
CREATE INDEX wakeups_active ON wakeups(state,due_at);
CREATE INDEX wakeups_session ON wakeups(session_id,state);
CREATE INDEX turns_attached_reconcile ON turns(session_id,native_turn_key) WHERE owner_mode='attached';
CREATE INDEX native_leases_session ON native_leases(session_id);
CREATE INDEX native_leases_surface_expires ON native_leases(surface,expires);
CREATE INDEX inbox_consumption_order ON inbox(turn_id,consumption_order) WHERE consumption_order IS NOT NULL;
CREATE INDEX deliveries_delivered_updated ON deliveries(updated DESC) WHERE state='delivered';
CREATE INDEX deliveries_unreleased_updated ON deliveries(state,updated) WHERE state='delivered' AND released=0;
CREATE INDEX sessions_compactable_input ON sessions(session_id) WHERE json_extract(data,'$.config.input_parts_retention') IS NOT 'source';
CREATE INDEX inbox_pending_projection ON inbox(turn_id) WHERE state IN ('completed','interrupted','failed') AND json_type(source_context,'$.history_pending') IS NOT NULL;
CREATE INDEX inbox_waiting_created ON inbox(created) WHERE state IN ('preparing','queued','staged');
CREATE INDEX incidents_unresolved ON incidents(resolved,code) WHERE resolved IS NULL;
CREATE INDEX incidents_turn_code ON incidents(lower(code)) WHERE incident_key LIKE 'turn:%';
CREATE INDEX turns_recoverable_result ON turns(turn_id) WHERE state='completed' AND result IS NOT NULL;
CREATE INDEX turns_active_lookup ON turns(state,session_id,started DESC) WHERE state IN ('running','presenting');
CREATE INDEX inbox_live_lookup ON inbox(state,session_id,created) WHERE state IN ('preparing','queued','staged','processing','unknown');
CREATE INDEX turns_completed_session_finished ON turns(session_id,finished DESC) WHERE state='completed';
CREATE INDEX sessions_qq_channel ON sessions(json_extract(data,'$.target.channel'),session_id) WHERE json_extract(data,'$.target.platform')='qq';
CREATE INDEX event_subscriptions_match
 ON event_subscriptions(type,source,subject) WHERE state='active';
CREATE INDEX event_subscriptions_scope ON event_subscriptions(platform,channel,created);
CREATE INDEX event_subscriptions_target ON event_subscriptions(session_id) WHERE state='active';
CREATE INDEX event_subscriptions_expiry ON event_subscriptions(expires) WHERE state='active';
CREATE INDEX events_retry_until ON events(retry_until) WHERE retry_until IS NOT NULL;
CREATE INDEX events_payload ON events(accepted) WHERE payload IS NOT NULL;
CREATE INDEX event_matches_pending
 ON event_matches(subscription,due) WHERE state='pending';
CREATE INDEX event_matches_due ON event_matches(due) WHERE state='pending';
CREATE INDEX event_matches_item ON event_matches(item_id) WHERE item_id IS NOT NULL;
CREATE INDEX event_immediate_old_wakeup ON event_immediate_wakeups(wakeup_id);
CREATE TRIGGER event_capture_turns_insert AFTER INSERT ON turns
        WHEN (NEW.state='running') AND EXISTS(
          SELECT 1 FROM event_subscriptions WHERE state='active' AND type=('turn.' || NEW.state)
          AND (source IS NULL OR source='cortex') AND (subject IS NULL OR subject=NEW.turn_id))
        BEGIN
          INSERT INTO event_native_pending(event_id,type,subject,payload,scope,cause_turn,captured,subscribers)
          VALUES(NEW.turn_id || ':' || NEW.state || ':' || lower(hex(randomblob(16))),
                 ('turn.' || NEW.state),NEW.turn_id,json_object('state',NEW.state),NEW.target,NEW.turn_id,
                 (julianday('now') - 2440587.5)*86400.0,
                 (SELECT json_group_object(id,revision) FROM event_subscriptions WHERE state='active' AND type=('turn.' || NEW.state)
                  AND (source IS NULL OR source='cortex') AND (subject IS NULL OR subject=NEW.turn_id)
                  AND (expires IS NULL OR expires>(julianday('now') - 2440587.5)*86400.0)));
        END;
CREATE TRIGGER event_capture_turns_update AFTER UPDATE OF state ON turns
        WHEN (OLD.state!=NEW.state) AND EXISTS(
          SELECT 1 FROM event_subscriptions WHERE state='active' AND type=('turn.' || NEW.state)
          AND (source IS NULL OR source='cortex') AND (subject IS NULL OR subject=NEW.turn_id))
        BEGIN
          INSERT INTO event_native_pending(event_id,type,subject,payload,scope,cause_turn,captured,subscribers)
          VALUES(NEW.turn_id || ':' || NEW.state || ':' || lower(hex(randomblob(16))),
                 ('turn.' || NEW.state),NEW.turn_id,json_object('state',NEW.state),NEW.target,NEW.turn_id,
                 (julianday('now') - 2440587.5)*86400.0,
                 (SELECT json_group_object(id,revision) FROM event_subscriptions WHERE state='active' AND type=('turn.' || NEW.state)
                  AND (source IS NULL OR source='cortex') AND (subject IS NULL OR subject=NEW.turn_id)
                  AND (expires IS NULL OR expires>(julianday('now') - 2440587.5)*86400.0)));
        END;
CREATE TRIGGER event_capture_deliveries_insert AFTER INSERT ON deliveries
        WHEN (NEW.state='pending') AND EXISTS(
          SELECT 1 FROM event_subscriptions WHERE state='active' AND type=('delivery.' || NEW.state)
          AND (source IS NULL OR source='cortex') AND (subject IS NULL OR subject=NEW.delivery_id))
        BEGIN
          INSERT INTO event_native_pending(event_id,type,subject,payload,scope,cause_turn,captured,subscribers)
          VALUES(NEW.delivery_id || ':' || NEW.state || ':' || lower(hex(randomblob(16))),
                 ('delivery.' || NEW.state),NEW.delivery_id,json_object('state',NEW.state),NEW.source_target,json_extract(NEW.request,'$.source_turn_id'),
                 (julianday('now') - 2440587.5)*86400.0,
                 (SELECT json_group_object(id,revision) FROM event_subscriptions WHERE state='active' AND type=('delivery.' || NEW.state)
                  AND (source IS NULL OR source='cortex') AND (subject IS NULL OR subject=NEW.delivery_id)
                  AND (expires IS NULL OR expires>(julianday('now') - 2440587.5)*86400.0)));
        END;
CREATE TRIGGER event_capture_deliveries_update AFTER UPDATE OF state ON deliveries
        WHEN (OLD.state!=NEW.state) AND EXISTS(
          SELECT 1 FROM event_subscriptions WHERE state='active' AND type=('delivery.' || NEW.state)
          AND (source IS NULL OR source='cortex') AND (subject IS NULL OR subject=NEW.delivery_id))
        BEGIN
          INSERT INTO event_native_pending(event_id,type,subject,payload,scope,cause_turn,captured,subscribers)
          VALUES(NEW.delivery_id || ':' || NEW.state || ':' || lower(hex(randomblob(16))),
                 ('delivery.' || NEW.state),NEW.delivery_id,json_object('state',NEW.state),NEW.source_target,json_extract(NEW.request,'$.source_turn_id'),
                 (julianday('now') - 2440587.5)*86400.0,
                 (SELECT json_group_object(id,revision) FROM event_subscriptions WHERE state='active' AND type=('delivery.' || NEW.state)
                  AND (source IS NULL OR source='cortex') AND (subject IS NULL OR subject=NEW.delivery_id)
                  AND (expires IS NULL OR expires>(julianday('now') - 2440587.5)*86400.0)));
        END;
CREATE TRIGGER event_capture_inbox_update AFTER UPDATE OF state ON inbox
        WHEN (NEW.kind='c2c' AND OLD.state!=NEW.state AND NEW.state IN ('processing','completed','interrupted','failed','unknown')) AND EXISTS(
          SELECT 1 FROM event_subscriptions WHERE state='active' AND type=('c2c.consumption.' || NEW.state)
          AND (source IS NULL OR source='cortex') AND (subject IS NULL OR subject=NEW.item_id))
        BEGIN
          INSERT INTO event_native_pending(event_id,type,subject,payload,scope,cause_turn,captured,subscribers)
          VALUES(NEW.item_id || ':' || NEW.state || ':' || lower(hex(randomblob(16))),
                 ('c2c.consumption.' || NEW.state),NEW.item_id,json_object('state',NEW.state),NEW.target,NEW.turn_id,
                 (julianday('now') - 2440587.5)*86400.0,
                 (SELECT json_group_object(id,revision) FROM event_subscriptions WHERE state='active' AND type=('c2c.consumption.' || NEW.state)
                  AND (source IS NULL OR source='cortex') AND (subject IS NULL OR subject=NEW.item_id)
                  AND (expires IS NULL OR expires>(julianday('now') - 2440587.5)*86400.0)));
        END;
CREATE INDEX sessions_uncompacted_ephemeral ON sessions(session_id) WHERE json_extract(data,'$.config.ephemeral')=1 AND IFNULL(json_extract(data,'$.config.compacted'),0)=0;
CREATE INDEX leases_session_active_expiry ON leases(session_id,active,expires);
CREATE INDEX turns_compactable_result ON turns(finished) WHERE result IS NOT NULL AND json_extract(result,'$.summary.kind') IS NOT 'turn_audit';
CREATE INDEX sessions_route ON sessions(json_extract(data,'$.target.platform'),json_extract(data,'$.target.channel'),json_extract(data,'$.target.thread'));
CREATE INDEX sessions_discoverable ON sessions(session_id,json_extract(data,'$.target.platform'),json_extract(data,'$.target.channel'),json_extract(data,'$.target.thread')) WHERE json_extract(data,'$.config.execution_base_session') IS NULL AND (CASE json_type(data,'$.config.ephemeral') WHEN 'text' THEN length(json_extract(data,'$.config.ephemeral')) WHEN 'array' THEN json_array_length(data,'$.config.ephemeral') WHEN 'object' THEN json_extract(data,'$.config.ephemeral') <> '{}' ELSE coalesce(json_extract(data,'$.config.ephemeral'),0) END)=0 AND (CASE json_type(data,'$.config.public') WHEN 'text' THEN length(json_extract(data,'$.config.public')) WHEN 'array' THEN json_array_length(data,'$.config.public') WHEN 'object' THEN json_extract(data,'$.config.public') <> '{}' ELSE coalesce(json_extract(data,'$.config.public'),0) END)=0;
CREATE INDEX sessions_spawn_request ON sessions(json_extract(data,'$.config.parent_session_id'),json_extract(data,'$.config.spawn_request_key')) WHERE json_extract(data,'$.config.spawn_request_key') IS NOT NULL;
COMMIT;
