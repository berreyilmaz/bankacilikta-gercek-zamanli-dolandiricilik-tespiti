import json
import sys
import tempfile
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))
import pandas as pd
import producer
from stream_contract import BASE, NUM, CAT, CUTOFF, compute, config, feature_row


class StreamTest(unittest.TestCase):
    def test_config(self):
        self.assertEqual(config("v1")[-1], 0.7147783960651073)
        self.assertEqual(config("v3")[-1], 0.8509116312741564)
        self.assertEqual(len(set(BASE + NUM + CAT + ["ProductCD"])), 61)

    def test_messages(self):
        with tempfile.TemporaryDirectory() as folder:
            raw = dict.fromkeys(producer.TXN_COLS + NUM + CAT)
            raw.update(TransactionID=2, TransactionDT=CUTOFF+1, TransactionAmt=5,
                       isFraud=1, M4="M2", card4="visa", C1=0, ProductCD="W")
            pd.DataFrame([raw, dict(raw, TransactionID=1, TransactionDT=CUTOFF)]).to_csv(
                Path(folder)/"train_transaction.csv", index=False)
            pd.DataFrame({"TransactionID":[1], "DeviceInfo":["abc"]}).to_csv(
                Path(folder)/"train_identity.csv", index=False)
            for version in ["v1", "v3"]:
                data = producer.load_transactions(folder, CUTOFF, 0, version)
                self.assertEqual(len(data), 1)
                _, txn = producer.to_message(next(data.itertuples(index=False)), version)
                json.dumps(txn, allow_nan=False)
                self.assertIsNone(txn["DeviceInfo"])
                _, f = next(compute([txn], {}))
                features = feature_row(txn, f, version)
                self.assertNotIn("isFraud", features)
                if version == "v3":
                    self.assertEqual(len(features), 62)
                    self.assertEqual(features["M4"], "M2")
                    self.assertEqual(features["C1"], 0.)
                    self.assertIsNone(features["D7"])
                    del txn["D7"]
                    with self.assertRaises(KeyError):
                        feature_row(txn, f, version)
                else:
                    self.assertEqual(len(features), 17)

    def test_batch_boundary(self):
        states = {}
        def at(dt):
            txn = dict(user_id="x", TransactionID=1, TransactionDT=dt, TransactionAmt=10.,
                       P_emaildomain=None, DeviceInfo=None)
            return next(compute([txn], states))[1]["txn_count_1h"]
        self.assertEqual([at(10), at(10), at(11)], [0, 0, 2])
        with self.assertRaises(ValueError):
            at(9)


if __name__ == "__main__":
    unittest.main()
