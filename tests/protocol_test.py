import pathlib,sqlite3,unittest
ROOT=pathlib.Path(__file__).resolve().parents[1]
class Protocol(unittest.TestCase):
 def setUp(self):
  self.db=sqlite3.connect(':memory:');self.db.execute('PRAGMA foreign_keys=ON');self.db.executescript((ROOT/'schema.sql').read_text());self.sql=(ROOT/'sql/redeliver.sql').read_text()
  self.db.execute("INSERT INTO events(id,source,external_id,event_type,body,created_at) VALUES('e','s','ext','type',x'7b7d',1)")
  self.db.execute("INSERT INTO deliveries(id,event_id,destination,state,attempts,max_attempts,next_at,updated_at,destination_snapshot,config_revision_snapshot) VALUES('old','e','d','delivered',2,5,1,2,'snapshot',7)")
 def tearDown(self):self.db.close()
 def test_new_identity(self):
  self.assertEqual(self.db.execute(self.sql,('new',10,'old')).rowcount,1)
  self.assertEqual(self.db.execute("SELECT state,attempts,max_attempts,parent_delivery_id,destination_snapshot,config_revision_snapshot FROM deliveries WHERE id='new'").fetchone(),('pending',0,5,'old','snapshot',7))
  self.assertEqual(self.db.execute("SELECT state,attempts FROM deliveries WHERE id='old'").fetchone(),('delivered',2))
 def test_pending_not_redeliverable(self):
  self.db.execute("UPDATE deliveries SET state='pending'");self.assertEqual(self.db.execute(self.sql,('new',10,'old')).rowcount,0)
 def test_original_unique(self):
  with self.assertRaises(sqlite3.IntegrityError):self.db.execute("INSERT INTO deliveries(id,event_id,destination,state,max_attempts,next_at,updated_at) VALUES('duplicate','e','d','pending',5,1,1)")
 def test_rollback(self):
  self.db.commit();self.db.execute(self.sql,('new',10,'old'));self.db.rollback();self.assertEqual(self.db.execute('SELECT count(*) FROM deliveries').fetchone()[0],1)
if __name__=='__main__':unittest.main()
