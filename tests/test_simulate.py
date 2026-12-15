import json, tempfile, unittest
from pathlib import Path
from src.simulate import Pipeline

def event(id='1', ts=0, product='facebook', **extra):
    return json.dumps(dict(event_id=id,product=product,user_id='u1',event_type='view',event_ts_ms=ts,**extra))

class TestPipeline(unittest.TestCase):
    def setUp(self): self.p=Pipeline()
    def tearDown(self): self.p.db.close()
    def ingest(self,*rows): self.p.ingest('demo',rows)
    def test_isolation(self):
        self.ingest(event(),event('2')); self.p.consume('dashboard'); self.assertEqual(self.p.lag(),dict(dashboard=0,warehouse=2,ml=2))
    def test_duplicate(self):
        self.ingest(event(),event()); self.p.consume('dashboard'); self.assertEqual(len(self.p.events('dashboard')),1)
    def test_conflict(self):
        self.ingest(event(),event(ts=3)); self.p.consume('dashboard'); self.assertEqual(self.p.report()['rejected']['dashboard'],1)
    def test_bad_json(self):
        self.ingest('{',event()); self.p.consume('ml'); self.assertEqual(self.p.report()['rejected']['ml'],1)
    def test_optional_field(self):
        self.ingest(event(),event('2',device_type='mobile')); self.p.consume('ml'); self.assertEqual(len(self.p.events('ml')),2)
    def test_rollback(self):
        self.ingest(event());
        with self.assertRaises(RuntimeError): self.p.consume('dashboard',fail=True)
        self.assertEqual(self.p.lag()['dashboard'],1); self.assertEqual(self.p.events('dashboard'),[]); self.p.consume('dashboard'); self.assertEqual(len(self.p.events('dashboard')),1)
    def test_restart(self):
        with tempfile.TemporaryDirectory() as d:
            path=Path(d)/'state.db'; p=Pipeline(path); p.ingest('demo',[event()]); p.consume('ml'); p.db.close(); p=Pipeline(path); p.ingest('demo',[event()]); self.assertEqual(p.consume('ml'),0); self.assertEqual(len(p.events('ml')),1); p.db.close()
    def test_session_boundary(self):
        self.ingest(event('3',1800000),event('1',0),event('2',100)); self.p.consume('warehouse'); self.assertEqual(len(self.p.report()['sessions']),1)
        self.p.ingest('next',[event('4',3600000)]); self.p.consume('warehouse'); self.assertEqual(len(self.p.report()['sessions']),2)
    def test_product_scope(self):
        self.ingest(event(),event(product='instagram')); self.p.consume('warehouse'); self.assertEqual(len(self.p.report()['sessions']),2)
    def test_source_identity(self):
        self.ingest(event());
        with self.assertRaises(ValueError): self.ingest(event(ts=1))
    def test_invalid_properties(self):
        self.ingest(event(properties={'a':1})); self.p.consume('ml'); self.assertEqual(self.p.report()['rejected']['ml'],1)
    def test_exact_gap(self):
        self.ingest(event(),event('2',1800000)); self.p.consume('warehouse'); self.assertEqual(len(self.p.report()['sessions']),2)
