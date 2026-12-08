CREATE TABLE IF NOT EXISTS config_revisions (revision INTEGER PRIMARY KEY, body TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS events (
 id TEXT PRIMARY KEY, source TEXT NOT NULL, external_id TEXT NOT NULL,
 event_type TEXT NOT NULL, body BLOB NOT NULL, created_at INTEGER NOT NULL,
 processing_state TEXT NOT NULL DEFAULT 'processed' CHECK(processing_state IN ('pending','processed','failed')),
 processing_error TEXT, config_revision INTEGER REFERENCES config_revisions(revision),
 UNIQUE(source, external_id)
);
CREATE TABLE IF NOT EXISTS deliveries (
 id TEXT PRIMARY KEY, event_id TEXT NOT NULL REFERENCES events(id) ON DELETE CASCADE,
 destination TEXT NOT NULL, state TEXT NOT NULL CHECK(state IN ('pending','running','delivered','dead')),
 attempts INTEGER NOT NULL DEFAULT 0, max_attempts INTEGER NOT NULL,
 next_at INTEGER NOT NULL, last_error TEXT, updated_at INTEGER NOT NULL,
 lease_token TEXT, lease_until INTEGER, destination_snapshot TEXT,
 parent_delivery_id TEXT,
 config_revision_snapshot INTEGER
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
CREATE TABLE IF NOT EXISTS operational_audit (
 id INTEGER PRIMARY KEY, at INTEGER NOT NULL, action TEXT NOT NULL, target TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS events_source ON events(source);
CREATE INDEX IF NOT EXISTS delivery_destination_state ON deliveries(destination,state);

CREATE UNIQUE INDEX IF NOT EXISTS original_fanout ON deliveries(event_id,destination) WHERE parent_delivery_id IS NULL;
CREATE INDEX IF NOT EXISTS delivery_parent ON deliveries(parent_delivery_id);
