"""
Gercek zamanli dolandiricilik tespiti - Structured Streaming isi
Surum 2: MLlib modeli + kural skoru (hibrit risk skoru)

Kullanim (proje klasorunde, venv acik):
    python src/streaming_job.py
    python src/streaming_job.py --model models/gbt_v1 --trigger 2
"""
import argparse
import time
from datetime import datetime, timezone
from pathlib import Path
import math

from pyspark.ml import PipelineModel
from pyspark.ml.functions import vector_to_array
from pyspark.sql import SparkSession, functions as F, types as T

from feature_state import UserFeatureState
from stream_contract import BASE, NUM, CAT, CUTOFF, compute, config, feature_row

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
VERIFY_THRESHOLD = 0.60  # model skoru 0.60 - esik arasi -> Dogrulama (SMS / 3D Secure)
MODEL_THRESHOLD = None
VERSION = None
PREVIEW = False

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


def parse_messages(raw, version, broker_time=False):
    extra = ([T.StructField(c, T.DoubleType()) for c in NUM]
             + [T.StructField(c, T.StringType()) for c in CAT]) if version == "v3" else []
    schema = T.StructType(MESSAGE_SCHEMA.fields + extra)
    value = F.col("value").cast("string")
    # from_json tek başına eksik anahtar ile açık JSON null değerini ayıramaz.
    missing = F.array_except(F.array(*[F.lit(k) for k in schema.names]),
                             F.json_object_keys(value))
    # Yalnızca LogAppendTime ayarlı deney konularında başlangıç Kafka yazım anıdır.
    extra_cols = []
    if broker_time:
        extra_cols = [F.when(F.col("timestampType") == 1, F.unix_millis("timestamp"))
                      .alias("_append_ms")]
    parsed = raw.select(F.from_json(value, schema, {"mode": "FAILFAST"}).alias("t"),
                      missing.alias("_missing"), *extra_cols)
    if broker_time:
        return parsed.select("t.*", "_missing", "_append_ms").withColumn(
            "produced_at", F.col("_append_ms")).drop("_append_ms")
    return parsed.select("t.*", "_missing")


def validate_message(txn):
    missing = txn.get("_missing")
    if missing is None or missing:
        raise ValueError(f"Kafka şeması eksik: {missing}")
    for key in ("TransactionID", "TransactionDT", "TransactionAmt", "user_id", "produced_at"):
        if txn[key] is None:
            raise ValueError(f"Zorunlu alan boş: {key}")
    if not math.isfinite(txn["TransactionAmt"]) or txn["TransactionAmt"] < 0:
        raise ValueError("Geçersiz işlem tutarı")
    if VERSION == "v3" and txn["TransactionDT"] <= CUTOFF:
        raise ValueError("v3 simülasyonu yalnızca test dönemi içindir")


def warm_history(data_dir):
    from producer import clean, load_transactions, make_user_id
    history = load_transactions(data_dir, CUTOFF, 0, history=True)
    if len(history) != 501820:
        raise ValueError(f"Beklenen geçmiş 501820, bulunan {len(history)}")
    for row in history.itertuples(index=False):
        uid = make_user_id(row.card1, row.addr1, row.TransactionID)
        if uid.startswith("txn:"):
            continue
        if uid not in USER_STATES:
            USER_STATES[uid] = UserFeatureState()
        USER_STATES[uid]._update_history(int(row.TransactionDT), float(row.TransactionAmt),
                                         clean(row.P_emaildomain), clean(row.DeviceInfo))
    print(f"Geçmiş hazır: {len(USER_STATES)} kullanıcı", flush=True)


def load_model(model_path=None, metadata_path=None, version="v1"):
    global MODEL, NUMERIC_FEATURES, CATEGORICAL_FEATURES, FEATURE_SCHEMA
    global MODEL_THRESHOLD, VERSION
    default, NUMERIC_FEATURES, CATEGORICAL_FEATURES, MODEL_THRESHOLD = config(version, metadata_path)
    VERSION = version
    model_path = model_path or default
    FEATURE_SCHEMA = T.StructType(
        [T.StructField("transaction_id", T.LongType())]
        + [T.StructField(c, T.DoubleType()) for c in NUMERIC_FEATURES]
        + [T.StructField(c, T.StringType()) for c in CATEGORICAL_FEATURES]
    )
    MODEL = PipelineModel.load(model_path)
    clf = MODEL.stages[-1]
    expected = (BASE + ["v2_numeric_" + c for c in NUM]
                + ["v2_index_" + c for c in CATEGORICAL_FEATURES]
                if version == "v3" else BASE + ["ProductCD_index"])
    if (clf.numFeatures != len(expected) or clf.numClasses != 2
            or clf.getNumTrees != (100 if version == "v3" else 30)
            or MODEL.stages[-2].getInputCols() != expected):
        raise ValueError("Model ve metadata uyuşmuyor")
    print(f"Sürüm {VERSION} | Eşik {MODEL_THRESHOLD}")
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
    rows = [feature_row(txn, f, VERSION) for txn, f in computed]
    feat_df = spark.createDataFrame(rows, FEATURE_SCHEMA)
    scored = (MODEL.transform(feat_df)
              .select("transaction_id",
                      vector_to_array("probability")[1].alias("fraud_score"))
              .collect())
    result = {r["transaction_id"]: float(r["fraud_score"]) for r in scored}
    if len(result) != len(rows) or not all(0 <= x <= 1 for x in result.values()):
        raise ValueError("Geçersiz veya eksik skor")
    return result


def build_record(txn, f, fraud_score, scored_at):
    rule_score, fired = score_rules(f)
    risk = round(MODEL_WEIGHT * fraud_score * 100 + RULE_WEIGHT * rule_score, 2)
    # Alarm: dogrulanmis model esigi VEYA hibrit risk >= 70
    is_alert = fraud_score >= MODEL_THRESHOLD or risk >= HIGH_THRESHOLD
    if is_alert:
        level = "Yuksek"
    elif fraud_score >= VERIFY_THRESHOLD:
        level = "Dogrulama"
    else:
        level = risk_level(risk)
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


def score_batch(batch_df):
    rows = [r.asDict() for r in batch_df.collect()]
    if not rows:
        return []

    for txn in rows:
        validate_message(txn)
    computed = list(compute(rows, USER_STATES))
    spark = batch_df.sparkSession

    # 3) Model skoru + kural skoru -> hibrit risk skoru
    scores = model_scores(spark, computed)
    scored_at = datetime.now(timezone.utc)
    return [build_record(t, f, scores[t["TransactionID"]], scored_at) for t, f in computed]


def write_elasticsearch(df, index):
    (df.write.format("org.elasticsearch.spark.sql")
       .option("es.resource", index)
       .option("es.mapping.id", "transaction_id")
       .mode("append").save())


def process_batch(batch_df, batch_id):
    t0 = time.time()
    records = score_batch(batch_df)
    if not records:
        return
    spark = batch_df.sparkSession
    if PREVIEW:
        model_hits = sum(r["fraud_score"] >= MODEL_THRESHOLD for r in records)
        hits = sum(r["is_alert"] for r in records)
        TOTALS["islem"] += len(records)
        TOTALS["alarm"] += hits
        print(f"[Önizleme {batch_id}] işlem={len(records)} model={model_hits} "
              f"hibrit={hits} toplam={TOTALS['islem']}", flush=True)
        return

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
    write_elasticsearch(df, f"transactions-{records[0]['scored_at']:%Y.%m.%d}")
    df.unpersist()

    model_alerts = sum(r["fraud_score"] >= MODEL_THRESHOLD for r in records)
    print(f"Model alarmı={model_alerts} hibrit ek alarm={n_alert-model_alerts}")
    n = len(records)
    TOTALS["islem"] += n
    TOTALS["alarm"] += n_alert
    avg_latency = sum(r["latency_ms"] for r in records) / n
    avg_score = sum(r["fraud_score"] for r in records) / n
    print(f"[batch {batch_id}] islem={n} alarm={n_alert} ort_model_skoru={avg_score:.3f} "
          f"ort_gecikme={avg_latency:.0f} ms sure={time.time() - t0:.2f} sn | "
          f"TOPLAM islem={TOTALS['islem']} alarm={TOTALS['alarm']} atlanan={TOTALS['atlanan']}")


def transaction_stream(spark, topic, version, offsets, broker_time=False):
    raw = (spark.readStream.format("kafka")
           .option("kafka.bootstrap.servers", KAFKA)
           .option("subscribe", topic)
           .option("startingOffsets", offsets)
           .option("maxOffsetsPerTrigger", 5000)
           .option("failOnDataLoss", "true" if version == "v3" else "false")
           .load())

    return (parse_messages(raw, version, broker_time)
               .withColumn("event_time", F.expr("timestamp_millis(produced_at)"))
               .withWatermark("event_time", "1 minute")
               .dropDuplicatesWithinWatermark(["TransactionID"]))

def main():
    ap = argparse.ArgumentParser(description="Fraud streaming skorlama isi (model + kural)")
    ap.add_argument("--version", choices=["v1", "v3"], default="v1")
    ap.add_argument("--topic")
    ap.add_argument("--preview", action="store_true", help="Sadece Kafka oku, sonuçları konsola yaz")
    ap.add_argument("--data-dir", default="data/raw/ieee")
    ap.add_argument("--model")
    ap.add_argument("--metadata")
    ap.add_argument("--trigger", type=int, default=2, help="micro-batch araligi (sn)")
    ap.add_argument("--starting-offsets", default="latest", choices=["latest", "earliest"])
    ap.add_argument("--checkpoint")
    args = ap.parse_args()

    global PREVIEW
    PREVIEW = args.preview
    v3 = args.version == "v3"
    args.topic = args.topic or ("transactions-v3" if v3 else "transactions")
    args.checkpoint = args.checkpoint or ("checkpoints/streaming_v3" if v3 else "checkpoints/streaming_job")
    if PREVIEW:
        args.checkpoint += "_preview"
    if v3 and Path(args.checkpoint).exists():
        ap.error("Geçmiş bellekte tutulur. Yeni --checkpoint seçip test dönemini baştan oynatın.")
    if v3:
        warm_history(args.data_dir)

    spark = (SparkSession.builder
             .appName("fraud-streaming")
             .master("local[2]")
             .config("spark.jars.packages", PACKAGES.split(",")[0] if PREVIEW else PACKAGES)
             .config("spark.sql.session.timeZone", "UTC")
             .config("spark.sql.shuffle.partitions", "4")
             .config("spark.cassandra.connection.host", "localhost")
             .config("spark.cassandra.connection.port", "9042")
             .config("spark.es.nodes", "localhost")
             .config("spark.es.port", "9200")
             .config("spark.es.nodes.wan.only", "true")
             .getOrCreate())
    spark.sparkContext.setLogLevel("WARN")

    load_model(args.model, args.metadata, args.version)

    txns = transaction_stream(spark, args.topic, args.version, args.starting_offsets)

    query = (txns.writeStream
                 .foreachBatch(process_batch)
                 .option("checkpointLocation", args.checkpoint)
                 .trigger(processingTime=f"{args.trigger} seconds")
                 .start())

    if args.starting_offsets == "latest" and v3:
        query.processAllAvailable()
    print("Streaming basladi. Durdurmak icin Ctrl+C")
    try:
        query.awaitTermination()
    except KeyboardInterrupt:
        query.stop()
        print("Durduruldu. TOPLAM:", TOTALS)


if __name__ == "__main__":
    main()
