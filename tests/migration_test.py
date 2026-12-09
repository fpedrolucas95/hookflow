"""Canonical schema creation and transactional initialization."""
import pathlib
import sqlite3
import unittest

ROOT = pathlib.Path(__file__).resolve().parents[1]
SCHEMA = (ROOT / "schema.sql").read_text()


class SchemaTest(unittest.TestCase):
    def setUp(self):
        self.db = sqlite3.connect(":memory:")
        self.addCleanup(self.db.close)
        self.db.execute("PRAGMA foreign_keys=ON")

    def test_schema_version_and_foreign_keys(self):
        self.db.executescript("BEGIN;\n" + SCHEMA + "\nCOMMIT;")
        self.assertEqual(self.db.execute("PRAGMA user_version").fetchone(), (10,))
        self.assertEqual(self.db.execute("PRAGMA foreign_key_check").fetchall(), [])
        self.assertEqual(self.db.execute("SELECT events,pending,stored_bytes FROM capacity_global").fetchone(), (0, 0, 0))

    def test_auth_migration_preserves_existing_data(self):
        auth = (ROOT / "sql/auth_schema.sql").read_text()
        legacy = SCHEMA.split("CREATE TABLE admin_account", 1)[0] + "PRAGMA user_version = 9;"
        self.db.executescript(legacy)
        self.db.execute("INSERT INTO managed_settings VALUES(1,'v1:example')")
        self.db.execute("INSERT INTO events(id,source,external_id,event_type,body,created_at) VALUES('e','s','x','test',X'7B7D',1)")
        self.db.commit()
        self.db.executescript("BEGIN;\n" + auth + "\nCOMMIT;")
        self.assertEqual(self.db.execute("PRAGMA user_version").fetchone(), (10,))
        self.assertEqual(self.db.execute("SELECT body FROM managed_settings").fetchone(), ("v1:example",))
        self.assertEqual(self.db.execute("SELECT id FROM events").fetchone(), ("e",))
        self.assertEqual(self.db.execute("SELECT count(*) FROM admin_sessions").fetchone(), (0,))
        self.assertEqual(self.db.execute("PRAGMA foreign_key_check").fetchall(), [])

    def test_deferred_event_does_not_block_other_events(self):
        self.db.executescript(SCHEMA)
        for ident, due in (("a", 130), ("b", 0)):
            self.db.execute("INSERT INTO events(id,source,external_id,event_type,body,created_at,processing_state,processing_next_at) VALUES(?,?,?,?,?,1,'pending',?)", (ident,"source",ident,"event",b"{}",due))
        query = "SELECT id FROM events WHERE processing_state='pending' AND processing_next_at<=? ORDER BY created_at,id LIMIT 1"
        self.assertEqual(self.db.execute(query,(100,)).fetchone(), ("b",))
        self.assertEqual(self.db.execute(query,(130,)).fetchone(), ("a",))

    def test_initialization_rollback(self):
        with self.assertRaises(sqlite3.OperationalError):
            self.db.executescript("BEGIN;\n" + SCHEMA + "\nSELECT * FROM nonexistent_table;")
        self.db.rollback()
        self.assertEqual(self.db.execute("PRAGMA user_version").fetchone(), (0,))
        self.assertEqual(self.db.execute("SELECT name FROM sqlite_schema WHERE type='table'").fetchall(), [])


if __name__ == "__main__":
    unittest.main()
