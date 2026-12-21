"""
Gercek zamanli dolandiricilik tespiti - Structured Streaming isi
Surum 2: MLlib modeli + kural skoru (hibrit risk skoru)

Kullanim (proje klasorunde, venv acik):
    python src/streaming_job.py
    python src/streaming_job.py --model models/gbt_v1 --trigger 2
"""
import argparse
import json
import time
from datetime import datetime, timezone
from itertools import groupby

from pyspark.ml import PipelineModel
from pyspark.ml.functions import vector_to_array
from pyspark.sql import SparkSession, functions as F, types as T

from feature_state import UserFeatureState

KAFKA = "localhost:9092"
PACKAGES = ",".join([
    "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.3",
    "com.datastax.spark:spark-cassandra-connector_2.12:3.5.1",
    "org.elasticsearch:elasticsearch-spark-30_2.12:8.15.3",
])

# ---------- Kafka mesaj semasi (producer.py ile ayni) ----------
MESSAGE_SCHEMA = T.StructType([
    T.StructField("TransactionID", T.LongType()),
    T.StructField("TransactionDT", T.LongType()),
    T.StructField("TransactionAmt", T.DoubleType()),
    T.StructField("ProductCD", T.StringType()),
    T.StructField("card1", T.IntegerType()),
    T.StructField("addr1", T.IntegerType()),
    T.StructField("P_emaildomain", T.StringType()),
    T.StructField("DeviceInfo", T.StringType()),
    T.StructField("user_id", T.StringType()),
    T.StructField("isFraud", T.IntegerType()),
    T.StructField("produced_at", T.LongType()),
])

# ---------- Kural skoru (0-100) ----------
RULES = [
    ("tutar_sapmasi",    lambda f: bool(f["amount_history_ready"]) and (f["amount_zscore"] or 0) >= 3, 30),
    ("yogun_islem_1s",   lambda f: f["txn_count_1h"] >= 3, 25),
    ("yeni_cihaz",       lambda f: f["is_new_device"] == 1, 15),
    ("yeni_email",       lambda f: f["is_new_email_domain"] == 1, 15),
    ("alisilmadik_saat", lambda f: f["is_unusual_hour"] == 1, 15),
]

# ---------- Hibrit risk skoru ----------
MODEL_WEIGHT = 0.8
RULE_WEIGHT = 0.2
HIGH_THRESHOLD = 70    # >= 70 -> Yuksek (alarm)
MEDIUM_THRESHOLD = 40  # 40-69 -> Orta
MODEL_THRESHOLD = 0.7147783960651073  # Asama 5: validation max F1 esigi (gbt_v1)

# ---------- Cikti semasi (Cassandra + Elasticsearch) ----------
RECORD_SCHEMA = T.StructType([
    T.StructField("transaction_id", T.LongType()),
    T.StructField("user_id", T.StringType()),
    T.StructField("transaction_dt", T.LongType()),
    T.StructField("produced_at", T.TimestampType()),
    T.StructField("scored_at", T.TimestampType()),
    T.StructField("amount", T.DoubleType()),
    T.StructField("product_cd", T.StringType()),
    T.StructField("card1", T.IntegerType()),
    T.StructField("addr1", T.IntegerType()),
    T.StructField("p_emaildomain", T.StringType()),
    T.StructField("device_info", T.StringType()),
    T.StructField("amount_zscore", T.DoubleType()),
    T.StructField("txn_count_1h", T.IntegerType()),
    T.StructField("txn_count_24h", T.IntegerType()),
    T.StructField("time_since_last_txn", T.DoubleType()),
    T.StructField("is_new_device", T.IntegerType()),
    T.StructField("is_new_email_domain", T.IntegerType()),
    T.StructField("is_unusual_hour", T.IntegerType()),
    T.StructField("fraud_score", T.DoubleType()),
    T.StructField("risk_score", T.DoubleType()),
    T.StructField("risk_level", T.StringType()),
    T.StructField("is_alert", T.BooleanType()),
    T.StructField("is_fraud", T.IntegerType()),
    T.StructField("latency_ms", T.LongType()),
    T.StructField("triggered_rules", T.ArrayType(T.StringType())),
])
CASSANDRA_COLS = [f.name for f in RECORD_SCHEMA.fields if f.name != "triggered_rules"]
ALERT_COLS = ["alert_date", "scored_at", "transaction_id", "user_id", "amount",
              "fraud_score", "risk_score", "risk_level", "is_fraud"]

# main() icinde doldurulur
MODEL = None
NUMERIC_FEATURES = []
CATEGORICAL_FEATURES = []
FEATURE_SCHEMA = None

USER_STATES = {}  # user_id -> UserFeatureState (driver bellegi)
TOTALS = {"islem": 0, "alarm": 0, "atlanan": 0}


def load_model(model_path, metadata_path):
    """Modeli ve modelin bekledigi kolon listesini yukler."""
    global MODEL, NUMERIC_FEATURES, CATEGORICAL_FEATURES, FEATURE_SCHEMA
    with open(metadata_path) as fh:
        meta = json.load(fh)
    NUMERIC_FEATURES = meta["numeric_features"]
    CATEGORICAL_FEATURES = meta["categorical_features"]
    FEATURE_SCHEMA = T.StructType(
        [T.StructField("transaction_id", T.LongType())]
        + [T.StructField(c, T.DoubleType()) for c in NUMERIC_FEATURES]
        + [T.StructField(c, T.StringType()) for c in CATEGORICAL_FEATURES]
    )
    MODEL = PipelineModel.load(model_path)
    print(f"Model yuklendi: {model_path} | {len(NUMERIC_FEATURES)} sayisal + "
          f"{len(CATEGORICAL_FEATURES)} kategorik ozellik")


def score_rules(f):
    fired = [name for name, cond, _ in RULES if cond(f)]
    rule_score = float(sum(points for name, _, points in RULES if name in fired))
    return rule_score, fired


def risk_level(score):
    if score >= HIGH_THRESHOLD:
        return "Yuksek"
    if score >= MEDIUM_THRESHOLD:
        return "Orta"
    return "Dusuk"


def model_scores(spark, computed):
    """Her islem icin modelin fraud olasiligini hesaplar: {TransactionID: olasilik}."""
    rows = []
    for txn, f in computed:
        row = {"transaction_id": txn["TransactionID"]}
        for c in NUMERIC_FEATURES:
            row[c] = float(f[c] or 0.0)
        for c in CATEGORICAL_FEATURES:
            row[c] = txn[c]
        rows.append(row)
    feat_df = spark.createDataFrame(rows, FEATURE_SCHEMA)
    scored = (MODEL.transform(feat_df)
              .select("transaction_id",
                      vector_to_array("probability")[1].alias("fraud_score"))
              .collect())
    return {r["transaction_id"]: float(r["fraud_score"]) for r in scored}


def build_record(txn, f, fraud_score, scored_at):
    rule_score, fired = score_rules(f)
    risk = round(MODEL_WEIGHT * fraud_score * 100 + RULE_WEIGHT * rule_score, 2)
    # Alarm: dogrulanmis model esigi VEYA hibrit risk >= 70
    is_alert = fraud_score >= MODEL_THRESHOLD or risk >= HIGH_THRESHOLD
    level = "Yuksek" if is_alert else risk_level(risk)
    produced_at = datetime.fromtimestamp(txn["produced_at"] / 1000, tz=timezone.utc)
    return {
        "transaction_id": txn["TransactionID"],
        "user_id": txn["user_id"],
        "transaction_dt": txn["TransactionDT"],
        "produced_at": produced_at,
        "scored_at": scored_at,
        "amount": txn["TransactionAmt"],
        "product_cd": txn["ProductCD"],
        "card1": txn["card1"],
        "addr1": txn["addr1"],
        "p_emaildomain": txn["P_emaildomain"],
        "device_info": txn["DeviceInfo"],
        "amount_zscore": float(f["amount_zscore"] or 0.0),
        "txn_count_1h": int(f["txn_count_1h"]),
        "txn_count_24h": int(f["txn_count_24h"]),
        "time_since_last_txn": float(f["time_since_last_txn"]),
        "is_new_device": int(f["is_new_device"]),
        "is_new_email_domain": int(f["is_new_email_domain"]),
        "is_unusual_hour": int(f["is_unusual_hour"]),
        "fraud_score": fraud_score,
        "risk_score": risk,
        "risk_level": level,
        "is_alert": is_alert,
        "is_fraud": txn["isFraud"],
        "latency_ms": int((scored_at - produced_at).total_seconds() * 1000),
        "triggered_rules": fired,
    }


def process_batch(batch_df, batch_id):
    t0 = time.time()
    rows = [r.asDict() for r in batch_df.collect()]
    if not rows:
        return

    # 1) Zaman sirasina diz; ayni kullanicinin ayni saniyedeki islemleri yan yana gelsin
    rows.sort(key=lambda r: (r["TransactionDT"], r["user_id"], r["TransactionID"]))

    # 2) Kullanici bazli ozellikler (feature_state.py)
    computed = []
    for (dt, uid), group in groupby(rows, key=lambda r: (r["TransactionDT"], r["user_id"])):
        group = list(group)
        state = USER_STATES.setdefault(uid, UserFeatureState())
        try:
            results = state.process_timestamp_group(dt, group)
        except ValueError:
            TOTALS["atlanan"] += len(group)
            continue
        by_id = {r["TransactionID"]: r for r in results}
        for txn in group:
            computed.append((txn, by_id[txn["TransactionID"]]))

    if not computed:
        return

    spark = batch_df.sparkSession

    # 3) Model skoru + kural skoru -> hibrit risk skoru
    scores = model_scores(spark, computed)
    scored_at = datetime.now(timezone.utc)
    records = [build_record(t, f, scores[t["TransactionID"]], scored_at) for t, f in computed]

    df = spark.createDataFrame(records, RECORD_SCHEMA).cache()

    # 4) Cassandra: tum islemler
    (df.select(*CASSANDRA_COLS).write.format("org.apache.spark.sql.cassandra")
       .options(keyspace="fraud", table="transactions_by_user").mode("append").save())

    # 5) Alarmlar: Cassandra + Kafka
    alerts = df.filter(F.col("is_alert"))
    n_alert = alerts.count()
    if n_alert:
        (alerts.withColumn("alert_date", F.to_date("scored_at")).select(*ALERT_COLS)
           .write.format("org.apache.spark.sql.cassandra")
           .options(keyspace="fraud", table="fraud_alerts_by_day").mode("append").save())
        (alerts.select(
            F.col("user_id").alias("key"),
            F.to_json(F.struct("transaction_id", "user_id", "amount", "fraud_score", "risk_score",
                               "risk_level", "triggered_rules", "scored_at", "is_fraud")).alias("value"))
           .write.format("kafka")
           .option("kafka.bootstrap.servers", KAFKA)
           .option("topic", "fraud-alerts").save())

    # 6) Elasticsearch: gunluk index, transaction_id ile (tekrar yazimda kopya olusmaz)
    (df.write.format("org.elasticsearch.spark.sql")
       .option("es.resource", f"transactions-{scored_at:%Y.%m.%d}")
       .option("es.mapping.id", "transaction_id")
       .mode("append").save())

    df.unpersist()

    n = len(records)
    TOTALS["islem"] += n
    TOTALS["alarm"] += n_alert
    avg_latency = sum(r["latency_ms"] for r in records) / n
    avg_score = sum(r["fraud_score"] for r in records) / n
    print(f"[batch {batch_id}] islem={n} alarm={n_alert} ort_model_skoru={avg_score:.3f} "
          f"ort_gecikme={avg_latency:.0f} ms sure={time.time() - t0:.2f} sn | "
          f"TOPLAM islem={TOTALS['islem']} alarm={TOTALS['alarm']} atlanan={TOTALS['atlanan']}")


def main():
    ap = argparse.ArgumentParser(description="Fraud streaming skorlama isi (model + kural)")
    ap.add_argument("--model", default="models/gbt_v1")
    ap.add_argument("--metadata", default="docs/model_training_metadata.json")
    ap.add_argument("--trigger", type=int, default=2, help="micro-batch araligi (sn)")
    ap.add_argument("--starting-offsets", default="latest", choices=["latest", "earliest"])
    ap.add_argument("--checkpoint", default="checkpoints/streaming_job")
    args = ap.parse_args()

    spark = (SparkSession.builder
             .appName("fraud-streaming")
             .master("local[*]")
             .config("spark.jars.packages", PACKAGES)
             .config("spark.sql.session.timeZone", "UTC")
             .config("spark.sql.shuffle.partitions", "4")
             .config("spark.cassandra.connection.host", "localhost")
             .config("spark.cassandra.connection.port", "9042")
             .config("spark.es.nodes", "localhost")
             .config("spark.es.port", "9200")
             .config("spark.es.nodes.wan.only", "true")
             .getOrCreate())
    spark.sparkContext.setLogLevel("WARN")

    load_model(args.model, args.metadata)

    raw = (spark.readStream.format("kafka")
           .option("kafka.bootstrap.servers", KAFKA)
           .option("subscribe", "transactions")
           .option("startingOffsets", args.starting_offsets)
           .option("maxOffsetsPerTrigger", 5000)
           .option("failOnDataLoss", "false")
           .load())

    txns = (raw.select(F.from_json(F.col("value").cast("string"), MESSAGE_SCHEMA).alias("t"))
               .select("t.*")
               .filter(F.col("TransactionID").isNotNull())
               .withColumn("event_time", F.expr("timestamp_millis(produced_at)"))
               .withWatermark("event_time", "1 minute")
               .dropDuplicatesWithinWatermark(["TransactionID"]))

    query = (txns.writeStream
                 .foreachBatch(process_batch)
                 .option("checkpointLocation", args.checkpoint)
                 .trigger(processingTime=f"{args.trigger} seconds")
                 .start())

    print("Streaming basladi. Durdurmak icin Ctrl+C")
    try:
        query.awaitTermination()
    except KeyboardInterrupt:
        query.stop()
        print("Durduruldu. TOPLAM:", TOTALS)


if __name__ == "__main__":
    main()
