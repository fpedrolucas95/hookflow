"""RC3 migration and deferred inbox SQL regression tests."""
import sqlite3
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]


class MigrationTest(unittest.TestCase):
    def setUp(self):
        self.db = sqlite3.connect(":memory:")
        self.addCleanup(self.db.close)
        self.db.execute("PRAGMA foreign_keys=ON")
        self.db.executescript((ROOT / "schema.sql").read_text())
        self.db.execute("INSERT INTO config_revisions VALUES(1,'{}')")
        self.db.execute("INSERT INTO integration_config VALUES(1,1,'{}',0)")
        self.db.commit()

    def event(self, ident, state, error=None):
        self.db.execute(
            "INSERT INTO events(id,source,external_id,event_type,body,created_at,"
            "processing_state,processing_error,config_revision) VALUES(?,?,?,?,?,?,?,?,1)",
            (ident, "source", ident, "event", b"{}", 1, state, error),
        )

    def migrate(self):
        self.db.commit()
        self.db.executescript(
            "BEGIN;\n" + (ROOT / "migrations/0001_rc3.sql").read_text()
            + "\nPRAGMA user_version=1; COMMIT;"
        )

    def test_schema_version_and_foreign_keys(self):
        self.migrate()
        self.assertEqual(self.db.execute("PRAGMA user_version").fetchone(), (1,))
        self.assertEqual(self.db.execute("PRAGMA foreign_key_check").fetchall(), [])

    def test_deferred_event_does_not_block_other_events(self):
        self.event("a", "pending")
        self.event("b", "pending")
        self.migrate()
        self.db.execute("UPDATE events SET processing_next_at=130 WHERE id='a'")
        query = ("SELECT id FROM events WHERE processing_state='pending' "
                 "AND processing_next_at<=? ORDER BY created_at,id LIMIT 1")
        self.assertEqual(self.db.execute(query, (100,)).fetchone(), ("b",))
        self.assertEqual(self.db.execute(query, (130,)).fetchone(), ("a",))

    def test_migration_rollback(self):
        self.event("a", "pending")
        self.db.commit()
        with self.assertRaises(sqlite3.OperationalError):
            self.db.executescript("BEGIN;\n" + (ROOT / "migrations/0001_rc3.sql").read_text()
                                  + "\nSELECT * FROM nonexistent_table;")
        self.db.rollback()
        self.assertNotIn("processing_next_at", [x[1] for x in self.db.execute("PRAGMA table_info(events)")])
        self.assertEqual(self.db.execute("SELECT id FROM events").fetchone(), ("a",))
        self.assertEqual(self.db.execute("PRAGMA user_version").fetchone(), (0,))


if __name__ == "__main__":
    unittest.main()
