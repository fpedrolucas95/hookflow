"""SQLite-only checks runnable without Rust."""
import pathlib, sqlite3, unittest
SCHEMA=(pathlib.Path(__file__).resolve().parents[1]/'schema.sql').read_text()
class Schema(unittest.TestCase):
    def setUp(self):
        self.db=sqlite3.connect(':memory:');self.db.execute('PRAGMA foreign_keys=ON');self.db.executescript(SCHEMA)
        self.db.execute("INSERT INTO events(id,source,external_id,event_type,body,created_at) VALUES('e','s','external','type',x'7b7d',1)")
        self.db.execute("INSERT INTO deliveries(id,event_id,destination,state,max_attempts,next_at,updated_at) VALUES('d','e','dest','pending',3,1,1)")
    def tearDown(self):self.db.close()
    def test_dedup(self):
        with self.assertRaises(sqlite3.IntegrityError):self.db.execute("INSERT INTO events(id,source,external_id,event_type,body,created_at) VALUES('e2','s','external','type',x'7b7d',1)")
    def test_claim(self):
        sql=(pathlib.Path(__file__).resolve().parents[1]/'sql/claim.sql').read_text()
        self.assertEqual(self.db.execute(sql,(2,'lease')).fetchone()[:7],('d','e','dest',1,3,'lease',None));self.assertIsNone(self.db.execute(sql,(2,'other')).fetchone())
    def test_cascade(self):
        self.db.execute("INSERT INTO delivery_attempts(delivery_id,attempt,at,outcome) VALUES('d',1,2,'HTTP 200')");self.db.execute("DELETE FROM events WHERE id='e'")
        self.assertEqual(self.db.execute('SELECT count(*) FROM deliveries').fetchone()[0],0);self.assertEqual(self.db.execute('SELECT count(*) FROM delivery_attempts').fetchone()[0],0)
    def test_state_constraint(self):
        with self.assertRaises(sqlite3.IntegrityError):self.db.execute("UPDATE deliveries SET state='invalid'")
    def test_config_singleton(self):
        self.db.execute("INSERT INTO integration_config VALUES(1,1,'{}',1)")
        with self.assertRaises(sqlite3.IntegrityError):self.db.execute("INSERT INTO integration_config VALUES(2,1,'{}',1)")
        with self.assertRaises(sqlite3.IntegrityError):self.db.execute("UPDATE integration_config SET revision=0")
    def test_config_revision_and_audit_rollback(self):
        self.db.execute("INSERT INTO integration_config VALUES(1,1,'{}',1)");self.db.commit()
        self.db.execute("UPDATE integration_config SET revision=2 WHERE revision=1")
        self.db.execute("INSERT INTO config_audit VALUES(2,1,1,1,1)");self.db.rollback()
        self.assertEqual(self.db.execute("SELECT revision FROM integration_config").fetchone()[0],1)
        self.assertEqual(self.db.execute("SELECT count(*) FROM config_audit").fetchone()[0],0)
        self.assertEqual(self.db.execute("UPDATE integration_config SET revision=3 WHERE revision=2").rowcount,0)
    def test_mapping_snapshot(self):
        self.db.execute("INSERT INTO delivery_payloads VALUES('d',?)",(b'{"mapped":42}',))
        self.db.execute("UPDATE integration_config SET body='{}'")
        self.assertEqual(self.db.execute("SELECT coalesce(p.body,e.body) FROM deliveries d JOIN events e ON e.id=d.event_id LEFT JOIN delivery_payloads p ON p.delivery_id=d.id WHERE d.id='d'").fetchone()[0],b'{"mapped":42}')
        self.db.execute("DELETE FROM events WHERE id='e'")
        self.assertEqual(self.db.execute('SELECT count(*) FROM delivery_payloads').fetchone()[0],0)
if __name__=='__main__':unittest.main()
