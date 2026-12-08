import pathlib,re,sqlite3,unittest
ROOT=pathlib.Path(__file__).resolve().parents[1]
SQL=re.findall(r'sqlx::query\("([^"\n]+)"\)',(ROOT/'src/observability.rs').read_text())
class Observability(unittest.TestCase):
 def setUp(self):
  self.db=sqlite3.connect(':memory:');self.db.executescript((ROOT/'schema.sql').read_text())
  self.db.execute("INSERT INTO events(id,source,external_id,event_type,body,created_at) VALUES('e','s','ext','kind',x'7b7d',1)")
  for ident,dest in [('a','one'),('b','two'),('c','three')]:
   self.db.execute("INSERT INTO deliveries(id,event_id,destination,state,max_attempts,next_at,updated_at) VALUES(?,?,?,'dead',3,1,10)",(ident,'e',dest))
  self.db.executemany('INSERT INTO delivery_attempts(delivery_id,attempt,at,outcome,success,duration_ms,http_status) VALUES(?,?,?,?,?,?,?)',[('a',1,10,'HTTP 500',0,30,500),('a',2,11,'HTTP 200',1,10,200),('a',0,12,'manual replay',None,None,None),('b',1,1,'timeout',0,100,None)])
 def tearDown(self):self.db.close()
 def test_window(self):
  self.assertEqual(self.db.execute(SQL[0],(10,20)).fetchall(),[('one',2,1,20.0,30)])
 def test_latest_excludes_manual(self):
  rows=self.db.execute(SQL[2]).fetchall(); self.assertIn(('one',11,1,10,200,'HTTP 200'),rows)
 def test_cursor_ties(self):
  q=SQL[3];first=self.db.execute(q,(None,None,99,99,'',2)).fetchall();self.assertEqual([r[0] for r in first],['c','b']);second=self.db.execute(q,(None,None,10,10,'b',2)).fetchall();self.assertEqual([r[0] for r in second],['a'])
 def test_retry_only_pending(self):
  self.assertEqual(self.db.execute(SQL[4],(20,20,'a')).rowcount,0);self.db.execute("UPDATE deliveries SET state='pending' WHERE id='a'");self.assertEqual(self.db.execute(SQL[4],(20,20,'a')).rowcount,1)
 def test_invalid_metrics(self):
  with self.assertRaises(sqlite3.IntegrityError):self.db.execute("INSERT INTO delivery_attempts(delivery_id,attempt,at,outcome,success,duration_ms) VALUES('a',1,1,'bad',1,-1)")
if __name__=='__main__':unittest.main()
