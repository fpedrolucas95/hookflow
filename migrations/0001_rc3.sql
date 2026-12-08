-- RC2 baseline is schema.sql. Preserve existing events and delivery snapshots.
ALTER TABLE events ADD COLUMN processing_next_at INTEGER NOT NULL DEFAULT 0;
CREATE INDEX inbox_due ON events(processing_state,processing_next_at,created_at,id);
CREATE INDEX operational_audit_at ON operational_audit(at,id);
-- Requeue only the exact legacy capacity failure, preserving its original revision.
UPDATE events SET processing_state='pending', processing_next_at=0
WHERE processing_state='failed'
  AND processing_error='delivery capacity exceeded; reprocess after freeing capacity'
  AND config_revision IS NOT NULL
  AND NOT EXISTS(SELECT 1 FROM deliveries WHERE event_id=events.id);
