import pathlib,sqlite3,unittest,tempfile,concurrent.futures
from contextlib import closing
ROOT=pathlib.Path(__file__).resolve().parents[1]
SQL=lambda name:(ROOT/'sql'/f'{name}.sql').read_text()
SCHEMA=(ROOT/'schema.sql').read_text()
class Reliability(unittest.TestCase):
 def setUp(self):
  self.tmp=tempfile.TemporaryDirectory();self.path=pathlib.Path(self.tmp.name)/'db';self.db=sqlite3.connect(self.path);self.db.executescript(SCHEMA)
  self.db.execute("INSERT INTO config_revisions VALUES(1,'{}')")
  for i,dest in [('a','slow'),('b','slow'),('c','fast')]:
   self.db.execute("INSERT INTO events(id,source,external_id,event_type,body,created_at,processing_state,config_revision) VALUES(?,?,?,?,?,1,'pending',1)",(i,'s',i,'e',b'{}'))
   self.db.execute("INSERT INTO deliveries(id,event_id,destination,state,max_attempts,next_at,updated_at) VALUES(?,?,?,'pending',2,1,1)",(i,i,dest))
  self.db.commit()
 def tearDown(self):self.db.close();self.tmp.cleanup()
 def claim(self,now,token):return self.db.execute(SQL('claim'),(now,token)).fetchone()
 def test_isolation(self):
  self.assertEqual(self.claim(2,'a')[0],'a');self.assertEqual(self.claim(2,'b')[0],'c');self.assertIsNone(self.claim(2,'c'))
 def test_expiry_and_fencing(self):
  self.assertEqual(self.claim(2,'old')[0],'a');self.db.execute(SQL('recover'),(62,));self.assertEqual(self.db.execute(SQL('finish'),('delivered',70,None,63,'a','old')).rowcount,0)
  self.db.execute("UPDATE deliveries SET next_at=999 WHERE id!='a'");self.assertEqual(self.claim(67,'new')[0],'a');self.assertEqual(self.db.execute(SQL('finish'),('delivered',70,None,68,'a','old')).rowcount,0);self.assertEqual(self.db.execute(SQL('finish'),('delivered',70,None,68,'a','new')).rowcount,1)
 def test_exhausted_lease(self):
  self.db.execute("UPDATE deliveries SET max_attempts=1 WHERE id='a'");self.claim(2,'old');self.db.execute(SQL('recover'),(62,));self.assertEqual(self.db.execute("SELECT state FROM deliveries WHERE id='a'").fetchone()[0],'dead')
 def test_concurrent_claims(self):
  def run(i):
   with closing(sqlite3.connect(self.path,timeout=5)) as c:
    with c:return c.execute(SQL('claim'),(2,str(i))).fetchone()
  with concurrent.futures.ThreadPoolExecutor(max_workers=4) as p:r=list(p.map(run,range(4)))
  self.assertEqual(sorted(x[0] for x in r if x),['a','c'])
 def test_failed_inbox_keeps_body(self):
  self.db.execute("UPDATE events SET processing_state='failed',processing_error='mapping' WHERE id='a'");self.db.commit();self.assertEqual(self.db.execute("SELECT body,config_revision FROM events WHERE id='a'").fetchone(),(b'{}',1))
 def test_fanout_rollback(self):
  self.db.execute("UPDATE events SET processing_state='processed' WHERE id='a'");self.db.execute("DELETE FROM deliveries WHERE id='a'");self.db.rollback();self.assertEqual(self.db.execute("SELECT processing_state FROM events WHERE id='a'").fetchone()[0],'pending');self.assertEqual(self.db.execute("SELECT count(*) FROM deliveries WHERE id='a'").fetchone()[0],1)
 def test_fair_order(self):
  self.db.execute("INSERT INTO destination_schedule VALUES('slow',9)");self.assertEqual(self.claim(2,'x')[0],'c')
if __name__=='__main__':unittest.main()
