-- P0: separate active capacity from retained dead letters, and record fan-out
-- admission independently of the lifetime of the delivery row.
UPDATE capacity_destination SET outstanding=(SELECT count(*) FROM deliveries d WHERE d.destination=capacity_destination.destination AND d.state IN ('pending','running'));
DROP TRIGGER quota_delivery_insert;
DROP TRIGGER quota_delivery_state;
DROP TRIGGER quota_delivery_delete;
CREATE TABLE fanout_receipts (
 event_id TEXT NOT NULL REFERENCES events(id) ON DELETE CASCADE,
 destination TEXT NOT NULL,
 PRIMARY KEY(event_id,destination)
) WITHOUT ROWID;
INSERT INTO fanout_receipts SELECT event_id,destination FROM deliveries WHERE parent_delivery_id IS NULL;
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
