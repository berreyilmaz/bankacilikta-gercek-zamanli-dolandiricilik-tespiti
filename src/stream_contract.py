"""IEEE-CIS tekrar oynatımı için ortak v1/v3 girdi sözleşmesi."""
import json
import math
from pathlib import Path

BASE = """
log_amount amount_zscore amount_history_ready txn_count_1h txn_count_24h
time_since_last_txn has_previous_txn is_new_email_domain is_new_device
is_unusual_hour email_missing device_missing email_history_ready
device_history_ready hour_history_ready
""".split()
NUM = ([f"C{i}" for i in range(1, 15)] + [f"D{i}" for i in range(1, 16)]
       + ["card2", "card3", "card5", "addr2", "dist1"])
CAT = [f"M{i}" for i in range(1, 10)] + ["card4", "card6"]
CUTOFF = 13145590


def config(version, path=None):
    if version not in ("v1", "v3"):
        raise ValueError(version)
    v3 = version == "v3"
    default = "model_training_metadata_v3.json" if v3 else "model_training_metadata.json"
    file = Path(path) if path else Path("docs") / default
    meta = json.loads(file.read_text(encoding="utf-8"))
    nums = BASE + (NUM if v3 else [])
    cats = ["ProductCD"] + (CAT if v3 else [])
    if (meta["model_version"] != version or meta["numeric_features"] != nums
            or meta["categorical_features"] != cats
            or meta["chronological_split"]["validation_cutoff"] != CUTOFF):
        raise ValueError("Sürüm, özellik sırası veya test sınırı uyumsuz")
    if v3:
        threshold = float(meta["threshold"])
        if meta["model_input_order"] != nums + cats or meta["tree_count"] != 100:
            raise ValueError("v3 model bilgisi uyumsuz")
        model = meta["model_path"]
    else:
        selection = json.loads(file.with_name("threshold_selection.json").read_text())
        threshold = float(selection["models"]["gbt"]["threshold"])
        model = meta["models"]["gbt"]["path"]
    if not 0 < threshold < 1:
        raise ValueError("Geçersiz alarm eşiği")
    return model, nums, cats, threshold


def feature_row(txn, features, version):
    result = {"transaction_id": txn["TransactionID"]}
    for key in BASE:
        value = float(features[key])
        if not math.isfinite(value):
            raise ValueError(f"Geçersiz davranışsal değer: {key}")
        result[key] = value
    result["ProductCD"] = txn["ProductCD"]
    if version == "v3":
        for key in NUM:
            value = txn[key]
            result[key] = None if value is None else float(value)
        for key in CAT:
            result[key] = txn[key]
    return result


def compute(rows, states):
    """Aynı saniye farklı batch'lere dağılsa da yalnızca önceki geçmişi kullan."""
    from feature_state import UserFeatureState
    rows.sort(key=lambda r: (r["TransactionDT"], r["user_id"], r["TransactionID"]))
    for txn in rows:
        uid = txn["user_id"]
        if uid not in states:
            states[uid] = UserFeatureState()
        yield txn, states[uid].stream_features(txn)
