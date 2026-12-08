import pathlib, tempfile, sqlite3, unittest, sys, stat
from contextlib import closing
sys.path.insert(0,str(pathlib.Path(__file__).resolve().parents[1]/'deploy'))
from backup import copy_database, rotate_backups
class Backup(unittest.TestCase):
 def test_wal_and_restore(self):
  with tempfile.TemporaryDirectory() as temp:
   root=pathlib.Path(temp); source=root/'live.db'; backup=root/'backup.db'; restored=root/'restored.db'
   with closing(sqlite3.connect(source)) as live:
    live.execute('PRAGMA journal_mode=WAL');live.execute('CREATE TABLE events(id TEXT)');live.execute("INSERT INTO events VALUES('committed')");live.commit();live.execute("INSERT INTO events VALUES('uncommitted')")
    copy_database(source,backup)
    with closing(sqlite3.connect(backup)) as db:self.assertEqual(db.execute('SELECT * FROM events').fetchall(),[('committed',)])
    live.rollback()
   copy_database(backup,restored)
   with closing(sqlite3.connect(restored)) as db:self.assertEqual(db.execute('SELECT * FROM events').fetchall(),[('committed',)])
   self.assertEqual(stat.S_IMODE(backup.stat().st_mode),0o600)
   with self.assertRaises(FileExistsError):copy_database(source,backup)
 def test_missing_and_sidecar(self):
  with tempfile.TemporaryDirectory() as temp:
   root=pathlib.Path(temp);source=root/'missing';destination=root/'out'
   with self.assertRaises(FileNotFoundError):copy_database(source,destination)
   with closing(sqlite3.connect(source)) as db:db.execute('CREATE TABLE t(x)');db.commit()
   (root/'out-wal').touch()
   with self.assertRaises(FileExistsError):copy_database(source,destination)
 def test_rotation_preserves_unrelated_files(self):
  with tempfile.TemporaryDirectory() as temp:
   root=pathlib.Path(temp)
   for day in range(1,5): (root/f'hookflow-2026120{day}T000000Z.db').touch()
   (root/'other.db').touch()
   (root/'hookflow-20261205T000000Z.db').symlink_to(root/'other.db')
   rotate_backups(root,2)
   self.assertEqual(sorted(p.name for p in root.iterdir()),['hookflow-20261203T000000Z.db','hookflow-20261204T000000Z.db','hookflow-20261205T000000Z.db','other.db'])
if __name__=='__main__':unittest.main()
