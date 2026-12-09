"""Regression tests against the exact scheduler SQL used by Rust."""
import pathlib
import re
import sqlite3
import unittest

ROOT = pathlib.Path(__file__).resolve().parents[1]

def scheduler_sql(path):
    source = (ROOT / path).read_text().split("async fn next_wait", 1)[1]
    return re.search(r'sqlx::query_scalar\(\s*"(SELECT[^"]+)"', source).group(1)

class SchedulerTest(unittest.TestCase):
    def setUp(self):
        self.db = sqlite3.connect(":memory:")
        self.addCleanup(self.db.close)
        self.db.executescript((ROOT / "schema.sql").read_text())
        self.db.execute("INSERT INTO events(id,source,external_id,event_type,body,created_at) VALUES('e','s','x','test',X'7B7D',1)")
        self.worker = scheduler_sql("src/worker.rs")
        self.inbox = scheduler_sql("src/inbox.rs")

    def delivery(self, ident, destination, state="pending", due=100, lease=None, attempts=0):
        self.db.execute("INSERT INTO deliveries(id,event_id,destination,state,attempts,max_attempts,next_at,updated_at,lease_until,parent_delivery_id,endpoint_key) VALUES(?,'e',?,?,?,3,?,1,?,'parent',?)",
                        (ident,destination,state,attempts,due,lease,destination))

    def deadline(self):
        return self.db.execute(self.worker).fetchone()[0]

    def test_empty(self):
        self.assertIsNone(self.deadline())
        self.assertIsNone(self.db.execute(self.inbox).fetchone()[0])

    def test_retry_circuit_pause_and_lease(self):
        self.delivery("a","a",due=100)
        self.delivery("b","b",due=50)
        self.delivery("c","c",due=20)
        self.db.execute("INSERT INTO destination_control(destination,paused) VALUES('b',0),('c',1)")
        self.db.execute("INSERT INTO endpoint_circuit(endpoint_key,open_until) VALUES('b',200)")
        self.assertEqual(self.deadline(),100)
        self.db.execute("UPDATE destination_control SET paused=1 WHERE destination='a'") 
        self.db.execute("INSERT OR REPLACE INTO destination_control(destination,paused) VALUES('a',1)")
        self.assertEqual(self.deadline(),200)
        self.delivery("r","b","running",lease=160)
        self.assertEqual(self.deadline(),160)

    def test_exhausted_pending_is_due_for_terminalization(self):
        self.delivery("a","a",due=1,attempts=3)
        self.delivery("b","b","delivered",due=2)
        self.delivery("c","c","dead",due=3)
        self.assertEqual(self.deadline(),0)

    def test_deferred_inbox(self):
        self.db.execute("UPDATE events SET processing_state='pending',processing_next_at=123 WHERE id='e'")
        self.assertEqual(self.db.execute(self.inbox).fetchone()[0],123)

if __name__ == "__main__":
    unittest.main()
