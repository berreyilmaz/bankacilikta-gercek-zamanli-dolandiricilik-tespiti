"""İlk N test işlemini Kafka ve veritabanlarına yazmadan karşılaştır."""
import argparse
import json
import math
from datetime import datetime, timezone

from pyspark.sql import SparkSession, functions as F

import streaming_job as job
from producer import load_transactions, to_message
from stream_contract import BASE, CUTOFF, compute


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--limit", type=int, default=1000)
    n = parser.parse_args().limit
    if not 1 <= n <= 5000:
        parser.error("1 ile 5000 arasında bir örneklem seçin")
    directory = "data/raw/ieee"
    job.warm_history(directory)
    data = load_transactions(directory, CUTOFF, n, "v3")
    messages = [to_message(r, "v3")[1] for r in data.itertuples(index=False)]
    spark = SparkSession.builder.master("local[2]").appName("v3-check").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    try:
        job.load_model(version="v3")
        raw = spark.createDataFrame([(json.dumps(m, allow_nan=False),) for m in messages], ["value"])
        parsed = [r.asDict() for r in job.parse_messages(raw, "v3").collect()]
        for txn in parsed:
            job.validate_message(txn)
        pairs = list(compute(parsed, job.USER_STATES))
        scores = job.model_scores(spark, pairs)
        ids = [str(m["TransactionID"]) for m in messages]
        offline = spark.read.parquet("data/processed/ieee_features.parquet")
        saved = {int(r.TransactionID): r.asDict() for r in
                 offline.filter(F.col("TransactionID").isin(ids)).select("TransactionID", *BASE).collect()}
        if len(saved) != n or len(scores) != n:
            raise ValueError("İşlem sayıları uyuşmuyor")
        reference = [(m, saved[m["TransactionID"]]) for m in messages]
        expected = job.model_scores(spark, reference)
        for txn, f in pairs:
            key = txn["TransactionID"]
            for name in BASE:
                if not math.isclose(f[name], saved[key][name], rel_tol=1e-6, abs_tol=1e-6):
                    raise ValueError(f"{key} {name}: {f[name]} / {saved[key][name]}")
            if not math.isclose(scores[key], expected[key], rel_tol=0, abs_tol=1e-10):
                raise ValueError(f"Skor uyuşmuyor: {key}")
        print(f"{n} işlemde 15 davranışsal özellik ve v3 skorları eşleşti.")
        now = datetime.now(timezone.utc)
        records = [job.build_record(t, f, scores[t["TransactionID"]], now) for t, f in pairs]
        for mode in ("model", "kural", "hibrit"):
            def alarm(r):
                if mode == "model":
                    return r["fraud_score"] >= job.MODEL_THRESHOLD
                if mode == "kural":
                    return sum(p for name, _, p in job.RULES if name in r["triggered_rules"]) >= 70
                return r["is_alert"]
            hits = [r for r in records if alarm(r)]
            tp = sum(r["is_fraud"] for r in hits)
            print(f"{mode}: alarm={len(hits)} TP={tp} FP={len(hits)-tp}")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
