-- HookFlow RC5 canonical schema. Initialize only in a fresh database.
CREATE TABLE IF NOT EXISTS config_revisions (revision INTEGER PRIMARY KEY, body TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS events (
 id TEXT PRIMARY KEY, source TEXT NOT NULL, external_id TEXT NOT NULL,
 event_type TEXT NOT NULL, body BLOB NOT NULL, created_at INTEGER NOT NULL,
 processing_state TEXT NOT NULL DEFAULT 'processed' CHECK(processing_state IN ('pending','processed','failed')),
 processing_error TEXT, processing_next_at INTEGER NOT NULL DEFAULT 0, config_revision INTEGER REFERENCES config_revisions(revision),
 UNIQUE(source, external_id)
);
CREATE TABLE IF NOT EXISTS deliveries (
 id TEXT PRIMARY KEY, event_id TEXT NOT NULL REFERENCES events(id) ON DELETE CASCADE,
 destination TEXT NOT NULL, state TEXT NOT NULL CHECK(state IN ('pending','running','delivered','dead')),
 attempts INTEGER NOT NULL DEFAULT 0, max_attempts INTEGER NOT NULL,
 next_at INTEGER NOT NULL, last_error TEXT, updated_at INTEGER NOT NULL,
 endpoint_key TEXT NOT NULL DEFAULT '',
 retry_deadline INTEGER NOT NULL DEFAULT 9223372036854775807,
 retry_base INTEGER NOT NULL DEFAULT 10 CHECK(retry_base>0),
 retry_cap INTEGER NOT NULL DEFAULT 28800 CHECK(retry_cap>=retry_base),
 retry_window INTEGER NOT NULL DEFAULT 86400 CHECK(retry_window>0),
 lease_token TEXT, lease_until INTEGER, destination_snapshot TEXT,
 parent_delivery_id TEXT,
 config_revision_snapshot INTEGER,
 quota_original_bytes INTEGER NOT NULL DEFAULT 0 CHECK(quota_original_bytes>=0),
 quota_payload_bytes INTEGER CHECK(quota_payload_bytes>=0)
);
CREATE INDEX IF NOT EXISTS deliveries_due ON deliveries(state,next_at);
CREATE INDEX IF NOT EXISTS events_created ON events(created_at);
CREATE TABLE IF NOT EXISTS delivery_attempts (
 id INTEGER PRIMARY KEY, delivery_id TEXT NOT NULL REFERENCES deliveries(id) ON DELETE CASCADE,
 attempt INTEGER NOT NULL, at INTEGER NOT NULL, outcome TEXT NOT NULL,
 success INTEGER CHECK(success IN (0,1)), duration_ms INTEGER CHECK(duration_ms>=0),
 http_status INTEGER CHECK(http_status BETWEEN 100 AND 599)
);
CREATE INDEX IF NOT EXISTS attempts_delivery ON delivery_attempts(delivery_id);

-- Single current integration snapshot and append-only administrative change metadata.
CREATE TABLE IF NOT EXISTS integration_config (
 singleton INTEGER PRIMARY KEY CHECK(singleton=1),
 revision INTEGER NOT NULL CHECK(revision>=1),
 body TEXT NOT NULL, updated_at INTEGER NOT NULL
);
CREATE TABLE IF NOT EXISTS config_audit (
 revision INTEGER PRIMARY KEY, at INTEGER NOT NULL,
 source_count INTEGER NOT NULL, destination_count INTEGER NOT NULL, route_count INTEGER NOT NULL
);
CREATE INDEX IF NOT EXISTS deliveries_destination ON deliveries(destination);

-- Immutable outbound payload snapshot; unmapped deliveries reference the original event.
CREATE TABLE IF NOT EXISTS delivery_payloads (
 delivery_id TEXT PRIMARY KEY REFERENCES deliveries(id) ON DELETE CASCADE,
 body BLOB NOT NULL
);

CREATE INDEX IF NOT EXISTS attempts_window ON delivery_attempts(at) WHERE success IS NOT NULL;
CREATE INDEX IF NOT EXISTS deliveries_dead ON deliveries(updated_at DESC,id DESC) WHERE state='dead';

CREATE INDEX IF NOT EXISTS inbox_pending ON events(processing_state,created_at,id);
CREATE INDEX IF NOT EXISTS delivery_leases ON deliveries(state,lease_until);
CREATE TABLE IF NOT EXISTS destination_schedule(destination TEXT PRIMARY KEY,last_claim INTEGER NOT NULL);

CREATE INDEX IF NOT EXISTS deliveries_running_destination ON deliveries(destination) WHERE state='running';

CREATE TABLE IF NOT EXISTS destination_control (
 destination TEXT PRIMARY KEY, paused INTEGER NOT NULL DEFAULT 0 CHECK(paused IN (0,1)),
 failures INTEGER NOT NULL DEFAULT 0 CHECK(failures>=0), open_until INTEGER NOT NULL DEFAULT 0
);
CREATE TABLE endpoint_circuit(endpoint_key TEXT PRIMARY KEY, failures INTEGER NOT NULL DEFAULT 0 CHECK(failures>=0), open_until INTEGER NOT NULL DEFAULT 0);
CREATE INDEX deliveries_endpoint_running ON deliveries(endpoint_key) WHERE state='running';
CREATE TABLE IF NOT EXISTS operational_audit (
 id INTEGER PRIMARY KEY, at INTEGER NOT NULL, action TEXT NOT NULL, target TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS events_source ON events(source);
CREATE INDEX IF NOT EXISTS delivery_destination_state ON deliveries(destination,state);

CREATE UNIQUE INDEX IF NOT EXISTS original_fanout ON deliveries(event_id,destination) WHERE parent_delivery_id IS NULL;
CREATE INDEX IF NOT EXISTS delivery_parent ON deliveries(parent_delivery_id);

CREATE INDEX inbox_due ON events(processing_state,processing_next_at,created_at,id);

CREATE TABLE capacity_global (
 singleton INTEGER PRIMARY KEY CHECK(singleton=1),
 events INTEGER NOT NULL CHECK(events>=0),
 pending INTEGER NOT NULL CHECK(pending>=0),
 stored_bytes INTEGER NOT NULL CHECK(stored_bytes>=0)
);

INSERT INTO capacity_global VALUES(1,0,0,0);

CREATE TABLE capacity_source (
 source TEXT PRIMARY KEY, events INTEGER NOT NULL CHECK(events>=0)
);

CREATE TABLE capacity_destination (
 destination TEXT PRIMARY KEY,
 deliveries INTEGER NOT NULL CHECK(deliveries>=0),
 outstanding INTEGER NOT NULL CHECK(outstanding>=0 AND outstanding<=deliveries),
 stored_bytes INTEGER NOT NULL CHECK(stored_bytes>=0)
);

CREATE TABLE fanout_receipts (
 event_id TEXT NOT NULL REFERENCES events(id) ON DELETE CASCADE,
 destination TEXT NOT NULL,
 PRIMARY KEY(event_id,destination)
) WITHOUT ROWID;

CREATE TRIGGER quota_event_immutable BEFORE UPDATE OF body,source,id ON events
 WHEN NEW.body IS NOT OLD.body OR NEW.source IS NOT OLD.source OR NEW.id IS NOT OLD.id
 BEGIN SELECT RAISE(ABORT,'event payload and identity are immutable'); END;

CREATE TRIGGER quota_event_insert AFTER INSERT ON events BEGIN
 UPDATE capacity_global SET events=events+1,stored_bytes=stored_bytes+length(NEW.body) WHERE singleton=1;
 INSERT INTO capacity_source VALUES(NEW.source,1) ON CONFLICT(source) DO UPDATE SET events=events+1;
END;

CREATE TRIGGER quota_event_delete AFTER DELETE ON events BEGIN
 UPDATE capacity_global SET events=events-1,stored_bytes=stored_bytes-length(OLD.body) WHERE singleton=1;
 UPDATE capacity_source SET events=events-1 WHERE source=OLD.source;
 DELETE FROM capacity_source WHERE source=OLD.source AND events=0;
END;

CREATE TRIGGER quota_revision_insert AFTER INSERT ON config_revisions BEGIN
 UPDATE capacity_global SET stored_bytes=stored_bytes+length(CAST(NEW.body AS BLOB)) WHERE singleton=1;
END;

CREATE TRIGGER quota_revision_delete AFTER DELETE ON config_revisions BEGIN
 UPDATE capacity_global SET stored_bytes=stored_bytes-length(CAST(OLD.body AS BLOB)) WHERE singleton=1;
END;

CREATE TRIGGER quota_revision_immutable BEFORE UPDATE ON config_revisions
 WHEN NEW.revision IS NOT OLD.revision OR NEW.body IS NOT OLD.body
 BEGIN SELECT RAISE(ABORT,'configuration revision is immutable'); END;

CREATE TRIGGER quota_delivery_immutable BEFORE UPDATE OF id,event_id,destination,destination_snapshot ON deliveries
 WHEN NEW.id IS NOT OLD.id OR NEW.event_id IS NOT OLD.event_id OR NEW.destination IS NOT OLD.destination OR NEW.destination_snapshot IS NOT OLD.destination_snapshot
 BEGIN SELECT RAISE(ABORT,'delivery snapshot is immutable'); END;

CREATE TRIGGER quota_payload_insert AFTER INSERT ON delivery_payloads BEGIN
 UPDATE capacity_global SET stored_bytes=stored_bytes+length(NEW.body) WHERE singleton=1;
 UPDATE capacity_destination SET stored_bytes=stored_bytes+length(NEW.body)-
 (SELECT quota_original_bytes FROM deliveries WHERE id=NEW.delivery_id)
 WHERE destination=(SELECT destination FROM deliveries WHERE id=NEW.delivery_id);
 UPDATE deliveries SET quota_payload_bytes=length(NEW.body) WHERE id=NEW.delivery_id;
END;

CREATE TRIGGER quota_payload_delete AFTER DELETE ON delivery_payloads BEGIN
 UPDATE capacity_global SET stored_bytes=stored_bytes-length(OLD.body) WHERE singleton=1;
 UPDATE capacity_destination SET stored_bytes=stored_bytes-length(OLD.body)+
 (SELECT quota_original_bytes FROM deliveries WHERE id=OLD.delivery_id)
 WHERE destination=(SELECT destination FROM deliveries WHERE id=OLD.delivery_id);
 UPDATE deliveries SET quota_payload_bytes=NULL WHERE id=OLD.delivery_id;
END;

CREATE TRIGGER quota_payload_immutable BEFORE UPDATE ON delivery_payloads
 WHEN NEW.delivery_id IS NOT OLD.delivery_id OR NEW.body IS NOT OLD.body
 BEGIN SELECT RAISE(ABORT,'delivery payload is immutable'); END;

CREATE TRIGGER quota_delivery_insert AFTER INSERT ON deliveries BEGIN
 UPDATE deliveries SET quota_original_bytes=(SELECT length(body) FROM events WHERE id=NEW.event_id),
 quota_payload_bytes=NULL WHERE id=NEW.id;
 UPDATE capacity_global SET pending=pending+(NEW.state IN ('pending','running')),
 stored_bytes=stored_bytes+coalesce(length(CAST(NEW.destination_snapshot AS BLOB)),0) WHERE singleton=1;
 INSERT INTO capacity_destination VALUES(NEW.destination,1,NEW.state IN ('pending','running'),
 (SELECT quota_original_bytes FROM deliveries WHERE id=NEW.id)+coalesce(length(CAST(NEW.destination_snapshot AS BLOB)),0))
 ON CONFLICT(destination) DO UPDATE SET deliveries=deliveries+1,
 outstanding=outstanding+excluded.outstanding,stored_bytes=stored_bytes+excluded.stored_bytes;
 INSERT INTO fanout_receipts(event_id,destination) SELECT NEW.event_id,NEW.destination
 WHERE NEW.parent_delivery_id IS NULL ON CONFLICT DO NOTHING;
END;

CREATE TRIGGER quota_delivery_state AFTER UPDATE OF state ON deliveries
 WHEN NEW.state<>OLD.state BEGIN
 UPDATE capacity_global SET pending=pending+(NEW.state IN ('pending','running'))-(OLD.state IN ('pending','running')) WHERE singleton=1;
 UPDATE capacity_destination SET outstanding=outstanding+(NEW.state IN ('pending','running'))-(OLD.state IN ('pending','running')) WHERE destination=NEW.destination;
END;

CREATE TRIGGER quota_delivery_delete BEFORE DELETE ON deliveries BEGIN
 UPDATE capacity_global SET pending=pending-(OLD.state IN ('pending','running')),
 stored_bytes=stored_bytes-coalesce(length(CAST(OLD.destination_snapshot AS BLOB)),0) WHERE singleton=1;
 UPDATE capacity_destination SET deliveries=deliveries-1,
 outstanding=outstanding-(OLD.state IN ('pending','running')),
 stored_bytes=stored_bytes-coalesce(OLD.quota_payload_bytes,OLD.quota_original_bytes)-coalesce(length(CAST(OLD.destination_snapshot AS BLOB)),0)
 WHERE destination=OLD.destination;
 DELETE FROM capacity_destination WHERE destination=OLD.destination AND deliveries=0;
END;

-- Compact deduplication keys outlive retained event payloads.
CREATE TABLE deduplication_keys (
 source TEXT NOT NULL, external_id TEXT NOT NULL,
 event_id TEXT NOT NULL, event_type TEXT NOT NULL,
 body_hash BLOB NOT NULL CHECK(length(body_hash)=32),
 expires_at INTEGER NOT NULL,
 PRIMARY KEY(source,external_id)
) WITHOUT ROWID;
CREATE INDEX deduplication_expiry ON deduplication_keys(expires_at);

CREATE INDEX deliveries_retry_deadline ON deliveries(retry_deadline) WHERE state='pending';
CREATE TABLE managed_settings (singleton INTEGER PRIMARY KEY CHECK(singleton=1), body TEXT NOT NULL);
CREATE TABLE admin_account(singleton INTEGER PRIMARY KEY CHECK(singleton=1),salt BLOB NOT NULL CHECK(length(salt)=32),password_hash BLOB NOT NULL CHECK(length(password_hash)=32));
CREATE TABLE admin_sessions(id TEXT PRIMARY KEY,token_hash BLOB NOT NULL UNIQUE CHECK(length(token_hash)=32),created_at INTEGER NOT NULL,expires_at INTEGER NOT NULL CHECK(expires_at>created_at));
CREATE INDEX admin_sessions_expiry ON admin_sessions(expires_at);
PRAGMA user_version = 10;
