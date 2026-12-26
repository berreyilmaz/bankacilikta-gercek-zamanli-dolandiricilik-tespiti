import sys
import unittest
from pathlib import Path
from tempfile import TemporaryDirectory

sys.path.insert(0, str(Path(__file__).resolve().parents[1]/'src'))
from benchmark_v3 import report, summarize


class BenchmarkTest(unittest.TestCase):
    def setUp(self):
        self.rows = [(1,1,True,10),(2,0,True,20),(3,1,False,30),(4,0,False,40)]

    def test_metrics(self):
        row, _ = summarize({1,2,3,4}, self.rows, 5, 2, [(20,500),(40,600)])
        for key in ['TP','FP','FN','TN']:
            self.assertEqual(row[key], 1)
        self.assertEqual([row[k] for k in ['mean_ms','p50_ms','p95_ms','p99_ms',
                                          'effective_tps','cpu_avg_pct','peak_rss_mib']],
                         [25,25,38.5,39.7,2,30,600])

    def test_integrity(self):
        for rows in [self.rows[:-1], self.rows*2, self.rows+[(5,0,False,5)]]:
            with self.assertRaises(ValueError):
                summarize({1,2,3,4}, rows, 5, 2, [])

    def test_report(self):
        row, _ = summarize({1,2,3,4}, self.rows, 5, 2, [])
        row.update(changed=0, send_tps=5, drain_s=1)
        with TemporaryDirectory() as tmp:
            report(Path(tmp), [row], 5)
            for name in ['results.csv','report.md','performance.png']:
                self.assertGreater((Path(tmp)/name).stat().st_size, 0)


if __name__ == '__main__':
    unittest.main()
