import sys
import unittest
from datetime import datetime, timezone
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))
import benchmark_e2e as e


class EndToEnd(unittest.TestCase):
    progress = [dict(batchId=0, numInputRows=0),
                dict(batchId=1, numInputRows=2, batchDuration=2023,
                     durationMs={"triggerExecution": 2020})]

    def test_durations(self):
        self.assertEqual(e.durations(self.progress, {1: 2}),
                         [dict(batch=1, rows=2, ms=2023, trigger_ms=2020)])
        with self.assertRaises(ValueError):
            e.durations(self.progress, {1: 3})

    def test_latency(self):
        rows = [dict(produced_at=datetime.fromtimestamp(n, timezone.utc)) for n in (1, 2)]
        self.assertEqual(e.latencies(rows, 2500), [1500, 500])
        with self.assertRaises(ValueError):
            e.latencies(rows, 1900)

    @patch("benchmark_e2e.es")
    def test_ids(self, es):
        es.return_value = {"acknowledged": True}
        sink = e.SearchSink("example")
        sink.batches = {1: 2}
        q = SimpleNamespace(recentProgress=self.progress, runId="test")
        es.return_value = {"hits": {"total": {"value": 2}, "hits": [{"_id":"1"}, {"_id":"2"}]}}
        sink.finish(q, {1, 2})
        with self.assertRaises(ValueError):
            sink.finish(q, {2, 3})

    def test_report(self):
        row = dict(target_tps=500, send_tps=499, effective_tps=450, ack=2)
        item = dict(row=row, name="test", delays=[100, 300],
                    progress=e.durations(self.progress, {1: 2}))
        report = e.report([item], "abc", 2)
        self.assertIn("| 500 | 499 | 450 | 2 | 2 | 200 |", report)
        self.assertIn("| 500 | `test` | 1 | 2 | 2023 | 2020 |", report)

    def test_missing_batch_duration(self):
        progress = [dict(batchId=1, numInputRows=2, durationMs={"triggerExecution": 3402})]
        data = e.durations(progress, {1: 2})
        self.assertEqual(data, [dict(batch=1, rows=2, ms=None, trigger_ms=3402)])
        row = dict(target_tps=10, send_tps=10, effective_tps=9, ack=2)
        item = dict(row=row, name="test", delays=[100, 300], progress=data)
        self.assertIn("| 1 | 2 | — | 3402 |", e.report([item], "abc", 2))

    def test_partial_progress(self):
        data = e.durations([dict(batchId=1, numInputRows=1, batchDuration=0)], {1: 1, 2: 1})
        self.assertEqual(data[0]["ms"], 0)
        self.assertIsNone(data[0]["trigger_ms"])
        self.assertIsNone(data[1]["ms"])


if __name__ == "__main__":
    unittest.main()
