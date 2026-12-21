"""
Gercek zamanli dolandiricilik tespiti - Structured Streaming isi
Surum 1: kural tabanli risk skoru (model #10'da eklenecek)

Kullanim (proje klasorunde, venv acik):
    python src/streaming_job.py
    python src/streaming_job.py --trigger 2 --starting-offsets latest
"""
import argparse
import time
from datetime import datetime, timezone
from itertools import groupby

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

# ---------- Kural tabanli risk skoru ----------
# (kural adi, kosul, puan)
RULES = [
    ("tutar_sapmasi",    lambda f: bool(f["amount_history_ready"]) and (f["amount_zscore"] or 0) >= 3, 30),
    ("yogun_islem_1s",   lambda f: f["txn_count_1h"] >= 3, 25),
    ("yeni_cihaz",       lambda f: f["is_new_device"] == 1, 15),
    ("yeni_email",       lambda f: f["is_new_email_domain"] == 1, 15),
    ("alisilmadik_saat", lambda f: f["is_unusual_hour"] == 1, 15),
]
ALERT_THRESHOLD = 50   # >= 50 -> Yuksek (alarm)
MEDIUM_THRESHOLD = 25  # 25-49 -> Orta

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

# Kullanici bazli ozellik gecmisi (driver bellegi): user_id -> UserFeatureState
USER_STATES = {}
TOTALS = {"islem": 0, "alarm": 0, "atlanan": 0}


def score_rules(f):
    fired = [name for name, cond, _ in RULES if cond(f)]
    score = float(sum(points for name, _, points in RULES if name in fired))
    if score >= ALERT_THRESHOLD:
        level = "Yuksek"
    elif score >= MEDIUM_THRESHOLD:
        level = "Orta"
    else:
        level = "Dusuk"
    return score, level, fired


def build_record(txn, f, scored_at):
    risk_score, level, fired = score_rules(f)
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
        "fraud_score": None,  # model #10'da eklenecek
        "risk_score": risk_score,
        "risk_level": level,
        "is_alert": risk_score >= ALERT_THRESHOLD,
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
            # Kullanicinin gecmisinden eski islem (or. producer bastan calistirildi)
            TOTALS["atlanan"] += len(group)
            continue
        by_id = {r["TransactionID"]: r for r in results}
        for txn in group:
            computed.append((txn, by_id[txn["TransactionID"]]))

    if not computed:
        return

    # 3) Kural skoru
    scored_at = datetime.now(timezone.utc)
    records = [build_record(t, f, scored_at) for t, f in computed]

    spark = batch_df.sparkSession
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
            F.to_json(F.struct("transaction_id", "user_id", "amount", "risk_score",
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
    print(f"[batch {batch_id}] islem={n} alarm={n_alert} ort_gecikme={avg_latency:.0f} ms "
          f"sure={time.time() - t0:.2f} sn | TOPLAM islem={TOTALS['islem']} "
          f"alarm={TOTALS['alarm']} atlanan={TOTALS['atlanan']} kullanici={len(USER_STATES)}")


def main():
    ap = argparse.ArgumentParser(description="Fraud streaming skorlama isi")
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
