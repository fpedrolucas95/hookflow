import sqlite3, pathlib, unittest
R=pathlib.Path(__file__).resolve().parents[1]
class Resilience(unittest.TestCase):
 def setUp(self):
  self.c=sqlite3.connect(':memory:');self.c.execute('PRAGMA foreign_keys=ON');self.c.executescript((R/'schema.sql').read_text())
  for i,d in [('a','slow'),('b','slow'),('c','fast')]:
   self.c.execute('INSERT INTO events(id,source,external_id,event_type,body,created_at) VALUES(?,?,?,?,?,0)',(i,'s',i,'e',b'{}'))
   self.c.execute("INSERT INTO deliveries(id,event_id,destination,state,max_attempts,next_at,updated_at,endpoint_key) VALUES(?,?,?,'pending',5,0,0,?)",(i,i,d,d))
 def tearDown(self):self.c.close()
 def claim(self,t):return self.c.execute((R/'sql/claim.sql').read_text(),(t,str(t))).fetchone()
 def failure(self,t,after=0):self.c.execute((R/'sql/circuit_failure.sql').read_text(),('slow',t,after,3,60))
 def test_breaker(self):
  for t in [1,2,3]:self.failure(t)
  self.assertEqual(self.claim(4)[0],'c');self.assertIsNone(self.claim(62));self.assertEqual(self.claim(63)[0],'a');self.assertIsNone(self.claim(64))
 def test_retry_after(self):
  self.failure(1,120);self.assertEqual(self.claim(2)[0],'c');self.assertIsNone(self.claim(120));self.assertEqual(self.claim(121)[0],'a')
 def test_pause(self):
  self.c.execute("INSERT INTO destination_control(destination,paused) VALUES('slow',1)");self.assertEqual(self.claim(1)[0],'c');self.assertIsNone(self.claim(2));self.c.execute("UPDATE destination_control SET paused=0 WHERE destination='slow'");self.assertEqual(self.claim(3)[0],'a')
 def test_discard_cascade(self):
  self.c.execute("INSERT INTO delivery_payloads VALUES('a',?)",(b'{}',));self.c.execute("UPDATE deliveries SET state='dead' WHERE id='a'");self.c.execute("DELETE FROM deliveries WHERE id='a' AND state='dead'");self.assertEqual(self.c.execute('SELECT count(*) FROM delivery_payloads').fetchone()[0],0);self.assertEqual(self.c.execute("SELECT count(*) FROM events WHERE id='a'").fetchone()[0],1)
if __name__=='__main__':unittest.main()
