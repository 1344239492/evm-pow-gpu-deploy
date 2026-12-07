import unittest
import dashboard
from dashboard import aggregate, validate
dashboard.NODES=[dict(id='node-1',name='Server 1',ip='127.0.0.1',gpu='GPU'),dict(id='node-2',name='Server 2',ip='127.0.0.1',gpu='GPU')]
dashboard.SUPPLY=10000

class DashboardTests(unittest.TestCase):
    def report(self,ghs,difficulty,minted=10):
        return dict(received=100,data=dict(age=0,ghs=ghs,difficulty=difficulty,minted=minted,supply=10000,price='0'))
    def test_weighted_eta(self):
        s=aggregate({'node-1':self.report(1,10e9),'node-2':self.report(2,40e9)},101)
        self.assertEqual(s['ghs'],3)
        self.assertAlmostEqual(s['meanSeconds'],1/(.1+.05))
    def test_offline(self):
        s=aggregate({'node-1':self.report(100,1e9)},120)
        self.assertEqual(s['ghs'],0)
        self.assertIsNone(s['meanSeconds'])
    def test_old_job(self):
        s=aggregate({'node-1':self.report(100,1e9,9),'node-2':self.report(2,40e9,10)},101)
        self.assertEqual(s['meanSeconds'],20)
        self.assertTrue(s['nodes'][0]['syncing'])
    def test_invalid(self):
        with self.assertRaises(ValueError):validate({'ghs':float('nan'),'difficulty':1,'age':0,'minted':1})

if __name__=='__main__':unittest.main()
