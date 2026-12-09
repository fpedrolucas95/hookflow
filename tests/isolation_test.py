"""P0 schema invariants: active quotas, durable fanout and reusable pages."""
import pathlib
import re
import sqlite3
import tempfile
import unittest

ROOT = pathlib.Path(__file__).resolve().parents[1]


class IsolationTest(unittest.TestCase):
    def setUp(self):
        self.db = sqlite3.connect(":memory:")
        self.addCleanup(self.db.close)
        self.db.execute("PRAGMA foreign_keys=ON")
        for name in ("schema.sql", "migrations/0001_rc3.sql",
                     "migrations/0002_rc4_capacity.sql"):
            self.db.executescript((ROOT / name).read_text())
        self.db.execute("INSERT INTO events(id,source,external_id,event_type,body,created_at) VALUES('e','s','x','test',X'7B7D',0)")
        self.delivery("original", "a", "dead")
        self.db.commit()
        self.db.executescript((ROOT / "migrations/0003_rc4_isolation.sql").read_text())

    def delivery(self, ident, dest, state="pending", parent=None):
        self.db.execute("""INSERT INTO deliveries(id,event_id,destination,state,max_attempts,next_at,updated_at,destination_snapshot,parent_delivery_id)
                         VALUES(?,'e',?,?,3,0,0,'{}',?)""", (ident, dest, state, parent))

    def active(self, dest):
        return self.db.execute("SELECT outstanding FROM capacity_destination WHERE destination=?", (dest,)).fetchone()[0]

    def receipts(self):
        return self.db.execute("SELECT destination FROM fanout_receipts ORDER BY destination").fetchall()

    def test_backfill_dead_does_not_consume_active_capacity(self):
        self.assertEqual(self.active("a"), 0)
        self.assertEqual(self.receipts(), [("a",)])
        self.db.execute("UPDATE deliveries SET state='pending' WHERE id='original'")
        self.assertEqual(self.active("a"), 1)
        self.db.execute("UPDATE deliveries SET state='dead' WHERE id='original'")
        self.assertEqual(self.active("a"), 0)

    def test_discard_does_not_erase_fanout_receipt(self):
        self.db.execute("DELETE FROM deliveries WHERE id='original'")
        self.assertEqual(self.receipts(), [("a",)])
        self.delivery("next", "b")
        self.assertEqual(self.receipts(), [("a",), ("b",)])
        self.db.execute("DELETE FROM events WHERE id='e'")
        self.assertEqual(self.receipts(), [])
        self.assertEqual(self.db.execute("SELECT events,pending,stored_bytes FROM capacity_global").fetchone(), (0, 0, 0))

    def test_payload_and_rollback(self):
        self.db.commit()
        self.delivery("b", "b")
        self.db.execute("INSERT INTO delivery_payloads VALUES('b',X'616263')")
        self.assertEqual(self.active("b"), 1)
        self.assertEqual(self.receipts(), [("a",), ("b",)])
        self.db.rollback()
        self.assertEqual(self.receipts(), [("a",)])
        self.assertEqual(self.db.execute("SELECT pending FROM capacity_global").fetchone(), (0,))
        self.assertEqual(self.db.execute("PRAGMA foreign_key_check").fetchall(), [])

    def test_replay_is_not_new_fanout(self):
        self.delivery("replay", "a", parent="original")
        self.assertEqual(self.receipts(), [("a",)])
        self.assertEqual(self.active("a"), 1)

    def test_reusable_pages_are_not_live_capacity(self):
        source = (ROOT / "src/resilience.rs").read_text()
        query = re.search(r'"(SELECT \(p.page_count-f.freelist_count\)\*s.page_size[^"]+)"', source).group(1)
        with tempfile.TemporaryDirectory() as tmp:
            path = pathlib.Path(tmp) / "pages.db"
            conn = sqlite3.connect(path)
            try:
                conn.execute("CREATE TABLE data(body BLOB)")
                conn.executemany("INSERT INTO data VALUES(zeroblob(32768))", [()] * 128)
                conn.commit()
                before_file = path.stat().st_size
                before_live = conn.execute(query).fetchone()[0]
                conn.execute("DELETE FROM data")
                conn.commit()
                self.assertEqual(path.stat().st_size, before_file)
                self.assertLess(conn.execute(query).fetchone()[0], before_live)
            finally:
                conn.close()


if __name__ == "__main__":
    unittest.main()
