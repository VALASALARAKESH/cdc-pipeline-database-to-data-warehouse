import json, unittest, tempfile
from pathlib import Path
from src.replay import Replay

EVENTS=[json.loads(l) for l in (Path(__file__).resolve().parents[1]/'examples/events.jsonl').read_text().splitlines()]

class TestReplay(unittest.TestCase):
    def setUp(self): self.r=Replay()
    def tearDown(self): self.r.db.close()
    def feed(self, events):
        for e in events: self.r.ingest(e); self.r.drain()
    def test_end_before_rows(self):
        self.feed(EVENTS[:2]); self.assertEqual(self.r.report()['history_events'],0)
        self.feed(EVENTS[2:]); self.assertEqual(self.r.report()['applied_transactions'],3)
    def test_replay(self):
        self.feed(EVENTS); a=self.r.report(); self.feed(EVENTS); self.assertEqual(a,self.r.report())
    def test_rollback(self):
        for e in EVENTS: self.r.ingest(e)
        with self.assertRaises(RuntimeError): self.r.drain(fail_after=1)
        self.assertEqual(self.r.report()['rows'],[]); self.assertEqual(self.r.report()['history_events'],0)
        self.r.drain(); self.assertEqual(self.r.report()['applied_transactions'],3)
    def test_soft_delete(self):
        self.feed(EVENTS); rows=self.r.report()['rows']; self.assertTrue(next(x for x in rows if x['table']=='orders')['deleted'])
    def test_gap(self):
        self.feed([e for e in EVENTS if e['tx']!='tx-1']); self.assertEqual(self.r.report()['applied_transactions'],0)
    def test_conflicting_replay(self):
        self.feed(EVENTS); e=next(e for e in EVENTS if e['kind']=='ROW').copy(); e['after']={'bad':True}
        with self.assertRaises(ValueError): self.r.ingest(e)
    def test_restart(self):
        with tempfile.TemporaryDirectory() as d:
            path=Path(d)/'state.db'; r=Replay(path)
            for e in EVENTS[:2]: r.ingest(e)
            r.db.close(); r=Replay(path)
            for e in EVENTS[2:]: r.ingest(e); r.drain()
            self.assertEqual(r.report()['applied_transactions'],3); r.db.close()

if __name__=='__main__': unittest.main()
