-- RC4 capacity accounting. All changes roll back with the originating write.
CREATE TABLE capacity_global (
 singleton INTEGER PRIMARY KEY CHECK(singleton=1),
 events INTEGER NOT NULL CHECK(events>=0),
 pending INTEGER NOT NULL CHECK(pending>=0),
 stored_bytes INTEGER NOT NULL CHECK(stored_bytes>=0)
);
INSERT INTO capacity_global SELECT 1,
 (SELECT count(*) FROM events),
 (SELECT count(*) FROM deliveries WHERE state IN ('pending','running')),
 (SELECT coalesce(sum(length(body)),0) FROM events)
 + (SELECT coalesce(sum(length(body)),0) FROM delivery_payloads)
 + (SELECT coalesce(sum(length(CAST(body AS BLOB))),0) FROM config_revisions)
 + (SELECT coalesce(sum(length(CAST(destination_snapshot AS BLOB))),0) FROM deliveries);

CREATE TABLE capacity_source (
 source TEXT PRIMARY KEY, events INTEGER NOT NULL CHECK(events>=0)
);
INSERT INTO capacity_source SELECT source,count(*) FROM events GROUP BY source;

-- Cache immutable lengths on the delivery itself so cascading deletes never
-- need to look up an event that has already been removed.
ALTER TABLE deliveries ADD COLUMN quota_original_bytes INTEGER NOT NULL DEFAULT 0 CHECK(quota_original_bytes>=0);
ALTER TABLE deliveries ADD COLUMN quota_payload_bytes INTEGER CHECK(quota_payload_bytes>=0);
UPDATE deliveries SET quota_original_bytes=(SELECT length(body) FROM events WHERE id=deliveries.event_id),
 quota_payload_bytes=(SELECT length(body) FROM delivery_payloads WHERE delivery_id=deliveries.id);

CREATE TABLE capacity_destination (
 destination TEXT PRIMARY KEY,
 deliveries INTEGER NOT NULL CHECK(deliveries>=0),
 outstanding INTEGER NOT NULL CHECK(outstanding>=0 AND outstanding<=deliveries),
 stored_bytes INTEGER NOT NULL CHECK(stored_bytes>=0)
);
INSERT INTO capacity_destination SELECT destination,count(*),
 sum(state IN ('pending','running','dead')),
 sum(coalesce(quota_payload_bytes,quota_original_bytes)+coalesce(length(CAST(destination_snapshot AS BLOB)),0))
 FROM deliveries GROUP BY destination;

-- The payload and logical identity of an accepted event are immutable.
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
CREATE TRIGGER quota_delivery_insert AFTER INSERT ON deliveries BEGIN
 UPDATE deliveries SET quota_original_bytes=(SELECT length(body) FROM events WHERE id=NEW.event_id),
 quota_payload_bytes=NULL WHERE id=NEW.id;
 UPDATE capacity_global SET pending=pending+(NEW.state IN ('pending','running')),
 stored_bytes=stored_bytes+coalesce(length(CAST(NEW.destination_snapshot AS BLOB)),0) WHERE singleton=1;
 INSERT INTO capacity_destination VALUES(NEW.destination,1,NEW.state IN ('pending','running','dead'),
 (SELECT quota_original_bytes FROM deliveries WHERE id=NEW.id)+coalesce(length(CAST(NEW.destination_snapshot AS BLOB)),0))
 ON CONFLICT(destination) DO UPDATE SET deliveries=deliveries+1,
 outstanding=outstanding+excluded.outstanding,stored_bytes=stored_bytes+excluded.stored_bytes;
END;
CREATE TRIGGER quota_delivery_state AFTER UPDATE OF state ON deliveries
 WHEN NEW.state<>OLD.state BEGIN
 UPDATE capacity_global SET pending=pending+(NEW.state IN ('pending','running'))-(OLD.state IN ('pending','running')) WHERE singleton=1;
 UPDATE capacity_destination SET outstanding=outstanding+(NEW.state IN ('pending','running','dead'))-(OLD.state IN ('pending','running','dead')) WHERE destination=NEW.destination;
END;
-- AFTER DELETE of child payload sees no parent delivery in a cascading delete.
CREATE TRIGGER quota_delivery_delete BEFORE DELETE ON deliveries BEGIN
 UPDATE capacity_global SET pending=pending-(OLD.state IN ('pending','running')),
 stored_bytes=stored_bytes-coalesce(length(CAST(OLD.destination_snapshot AS BLOB)),0) WHERE singleton=1;
 UPDATE capacity_destination SET deliveries=deliveries-1,
 outstanding=outstanding-(OLD.state IN ('pending','running','dead')),
 stored_bytes=stored_bytes-coalesce(OLD.quota_payload_bytes,OLD.quota_original_bytes)-coalesce(length(CAST(OLD.destination_snapshot AS BLOB)),0)
 WHERE destination=OLD.destination;
 DELETE FROM capacity_destination WHERE destination=OLD.destination AND deliveries=0;
END;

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
