"""Reconcile RC4 persisted capacity against authoritative rows after each mutation."""
import pathlib
import sqlite3
import unittest

ROOT = pathlib.Path(__file__).resolve().parents[1]


class CapacityTest(unittest.TestCase):
    def setUp(self):
        self.db = sqlite3.connect(":memory:")
        self.addCleanup(self.db.close)
        self.db.execute("PRAGMA foreign_keys=ON")
        self.db.executescript((ROOT/"schema.sql").read_text())
        self.db.executescript((ROOT/"migrations/0001_rc3.sql").read_text())

    def migrate(self):
        self.db.commit()
        self.db.executescript("BEGIN;\n"+(ROOT/"migrations/0002_rc4_capacity.sql").read_text()+"\nPRAGMA user_version=2; COMMIT;")
        self.reconcile()

    def reconcile(self):
        q = self.db.execute
        self.assertEqual(q("SELECT events,pending,stored_bytes FROM capacity_global").fetchone(),
                         q("""SELECT (SELECT count(*) FROM events),
                           (SELECT count(*) FROM deliveries WHERE state IN ('pending','running')),
                           (SELECT coalesce(sum(length(body)),0) FROM events)
                           +(SELECT coalesce(sum(length(body)),0) FROM delivery_payloads)
                           +(SELECT coalesce(sum(length(CAST(body AS BLOB))),0) FROM config_revisions)
                           +(SELECT coalesce(sum(length(CAST(destination_snapshot AS BLOB))),0) FROM deliveries)""").fetchone())
        self.assertEqual(q("SELECT source,events FROM capacity_source ORDER BY source").fetchall(),
                         q("SELECT source,count(*) FROM events GROUP BY source ORDER BY source").fetchall())
        self.assertEqual(q("SELECT destination,deliveries,outstanding,stored_bytes FROM capacity_destination ORDER BY destination").fetchall(),
                         q("""SELECT d.destination,count(*),sum(d.state IN ('pending','running','dead')),
                            sum(length(coalesce(p.body,e.body))+coalesce(length(CAST(d.destination_snapshot AS BLOB)),0))
                            FROM deliveries d JOIN events e ON e.id=d.event_id LEFT JOIN delivery_payloads p ON p.delivery_id=d.id
                            GROUP BY d.destination ORDER BY d.destination""").fetchall())
        self.assertEqual(q("PRAGMA foreign_key_check").fetchall(), [])

    def event(self, ident, source="a"):
        self.db.execute("INSERT INTO events(id,source,external_id,event_type,body,created_at) VALUES(?,?,?,?,?,0)",
                        (ident,source,ident,"test",b'{"data":"123456789"}'))

    def delivery(self, ident, event="e", dest="d", state="pending", parent=None):
        self.db.execute("""INSERT INTO deliveries(id,event_id,destination,state,max_attempts,next_at,updated_at,destination_snapshot,parent_delivery_id)
                         VALUES(?,?,?,?,3,0,0,?,?)""",(ident,event,dest,state,'{"url":"é"}',parent))

    def payload(self, ident, body=b'{}'):
        self.db.execute("INSERT INTO delivery_payloads VALUES(?,?)",(ident,body))

    def test_backfill_and_cascade(self):
        self.event("e")
        self.delivery("d1")
        self.delivery("d2",dest="second",state="dead")
        self.payload("d1")
        self.db.execute("INSERT INTO config_revisions VALUES(1,?)",('{"name":"ação"}',))
        self.migrate()
        self.db.execute("DELETE FROM events WHERE id='e'")
        self.reconcile()
        self.db.execute("DELETE FROM config_revisions WHERE revision=1")
        self.reconcile()
        self.assertEqual(self.db.execute("SELECT stored_bytes FROM capacity_global").fetchone(),(0,))

    def test_state_transitions_redelivery_and_rollback(self):
        self.migrate()
        self.event("e")
        self.event("e2","b")
        self.delivery("d1")
        self.payload("d1")
        self.reconcile()
        self.db.commit()
        for state in ("running","pending","running","dead","delivered"):
            self.db.execute("UPDATE deliveries SET state=? WHERE id='d1'",(state,))
            self.reconcile()
        self.delivery("d2",parent="d1")
        self.payload("d2",b'{"bigger":"payload"}')
        self.reconcile()
        self.db.rollback()
        self.reconcile()
        self.assertEqual(self.db.execute("SELECT state FROM deliveries WHERE id='d1'").fetchone(),("pending",))

    def test_payload_remove_and_independent_delivery_delete(self):
        self.migrate()
        self.event("e")
        self.delivery("d1")
        self.payload("d1")
        self.reconcile()
        self.db.execute("DELETE FROM delivery_payloads WHERE delivery_id='d1'")
        self.reconcile()
        self.payload("d1")
        self.db.execute("DELETE FROM deliveries WHERE id='d1'")
        self.reconcile()

    def test_duplicate_ingress_and_revision_are_not_charged_twice(self):
        self.migrate()
        self.event("e")
        self.db.execute("INSERT OR IGNORE INTO events(id,source,external_id,event_type,body,created_at) VALUES('other','a','e','test',X'7B7D',0)")
        self.db.execute("INSERT INTO config_revisions VALUES(1,'{}') ON CONFLICT DO NOTHING")
        self.db.execute("INSERT INTO config_revisions VALUES(1,'{}') ON CONFLICT DO NOTHING")
        self.reconcile()

    def test_immutable_payloads(self):
        self.migrate()
        self.event("e")
        self.delivery("d1")
        self.payload("d1")
        for sql in ("UPDATE events SET body=X'00'", "UPDATE deliveries SET destination='x'", "UPDATE delivery_payloads SET body=X'00'"):
            with self.assertRaises(sqlite3.IntegrityError):
                self.db.execute(sql)
            self.reconcile()


if __name__ == "__main__":
    unittest.main()
