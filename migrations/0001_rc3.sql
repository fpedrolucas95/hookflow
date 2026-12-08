-- Additive schema features for the first versioned baseline.
ALTER TABLE events ADD COLUMN processing_next_at INTEGER NOT NULL DEFAULT 0;
CREATE INDEX inbox_due ON events(processing_state,processing_next_at,created_at,id);
