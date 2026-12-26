"""Issue #14: Kafka broker yazımından Elasticsearch arama doğrulamasına."""
import argparse
import json
import time
import uuid
from datetime import datetime, timezone
from pathlib import Path
from statistics import mean
from urllib.request import Request, urlopen

import numpy as np

ES = "http://127.0.0.1:9200"
PLAN = [(10, 200), (100, 2000), (500, 5000)]


def es(path, method="GET", body=None):
    data = None if body is None else json.dumps(body).encode()
    req = Request(ES + path, data, {"Content-Type": "application/json"}, method=method)
    with urlopen(req, timeout=45) as response:
        result = json.load(response)
    if result.get("timed_out") or result.get("_shards", {}).get("failed"):
        raise RuntimeError(f"ES sorgusu tamamlanamadı: {path}")
    return result


def durations(progress, batches):
    by_id = {int(p["batchId"]): p for p in progress if p["numInputRows"] > 0}
    result = []
    for bid, count in sorted(batches.items()):
        p = by_id.get(bid)
        if p is None:
            result.append(dict(batch=bid, rows=count, ms=None, trigger_ms=None))
            continue
        if p["numInputRows"] != count:
            raise ValueError(f"Spark girdi sayısı farklı: {bid}")
        # JSON çıktısında iki süre bağımsız olarak eksik olabilir.
        batch_ms = p.get("batchDuration")
        trigger_ms = (p.get("durationMs") or {}).get("triggerExecution")
        result.append(dict(batch=bid, rows=count,
                           ms=int(batch_ms) if batch_ms is not None else None,
                           trigger_ms=int(trigger_ms) if trigger_ms is not None else None))
    return result


def latencies(records, end_ms):
    values = [end_ms - round(r["produced_at"].timestamp()*1000) for r in records]
    if min(values) < 0:
        raise ValueError("Kafka ve bilgisayar saatlerini kontrol edin.")
    return values


class SearchSink:
    def __init__(self, index):
        self.index = index
        self.batches = {}
        self.delays = []
        template = json.loads(Path("infra/elasticsearch/transactions_template.json").read_text())
        if not es("/"+index, "PUT", template["template"])["acknowledged"]:
            raise RuntimeError("Deney indeksi oluşturulamadı")

    def write(self, spark, batch_id, records):
        import streaming_job as job
        frame = spark.createDataFrame(records, job.RECORD_SCHEMA)
        job.write_elasticsearch(frame, self.index)
        es(f"/{self.index}/_refresh", "POST")
        total = es(f"/{self.index}/_count")["count"]
        end = time.time_ns() // 1_000_000
        if total != len(self.delays) + len(records) or batch_id in self.batches:
            raise ValueError(f"ES kayıt sayısı veya batch kimliği hatalı: {total}, {batch_id}")
        self.delays.extend(latencies(records, end))
        self.batches[batch_id] = len(records)

    def finish(self, query, expected):
        hits = es(f"/{self.index}/_search", "POST",
                  {"size": len(expected), "_source": False, "track_total_hits": True})["hits"]
        if (hits["total"]["value"] != len(expected)
                or {int(h["_id"]) for h in hits["hits"]} != expected):
            raise ValueError("ES işlem kimlikleri kaynakla eşleşmedi")
        self.progress = durations(query.recentProgress, self.batches)
        self.run_id = str(query.runId)


def report(results, run, trigger):
    lines = ["# Kafka → Spark GBT v3 → Elasticsearch", "",
             f"Deney `{run}` · Spark local[2] · {trigger} sn tetikleme · 100 işlem ısınma hariç", "",
             "Başlangıç, Kafka broker'ının LogAppendTime damgasıdır. Bitiş, ilgili grubun yazımından "
             "sonra açık yenileme ve Elasticsearch kayıt sayısı sorgusunun başarılı dönüşüdür. "
             "Bu süre aramada görünürlük için bir üst sınırdır. Spark sürücüsü ile Docker saatlerinin "
             "uyumlu olduğu varsayılır. Cassandra, alarm yayını ve Kibana kapsam dışındadır.", "",
             "| Hedef/sn | Gönderilen/sn | Etkin/sn | Kafka onayı | ES belge | Ort. ms | P50 ms | P95 ms | P99 ms |",
             "|---:|---:|---:|---:|---:|---:|---:|---:|---:|"]
    for item in results:
        row, delays = item["row"], item["delays"]
        values = [row[k] for k in ("target_tps", "send_tps", "effective_tps", "ack")]
        values += [len(delays), round(mean(delays), 2), *np.percentile(delays, [50, 95, 99]).round(2)]
        lines.append("| " + " | ".join(map(str, values)) + " |")
    lines += ["", "Etkin hız ilk gönderimden son ES sayımına kadar hesaplanır. Her hızda test "
              "döneminin başından farklı sayıda kayıt kullanıldı. Tek koşu sürekli kapasiteyi göstermez.",
              "", "## Spark mikro grupları", "",
              "Kaynak StreamingQueryProgress. Spark UI'da Structured Streaming sekmesinde aynı sorgunun "
              "Batch Duration grafiğiyle karşılaştırılır. Yalnızca veri içeren gruplar listelenir.", "",
              "— işareti Spark ilerleme çıktısında bulunmayan ölçümü gösterir. "
              "triggerExecution tetikleme süresidir. Batch Duration ayrıca Spark UI üzerinden kontrol edilir.", "",
              "| Hedef/sn | Sorgu | Batch ID | İşlem | Batch Duration (ms) | triggerExecution (ms) |",
              "|---:|---|---:|---:|---:|---:|"]
    for item in results:
        for b in item["progress"]:
            batch = b["ms"] if b["ms"] is not None else "—"
            trigger_ms = b["trigger_ms"] if b["trigger_ms"] is not None else "—"
            lines.append(f"| {item['row']['target_tps']} | `{item['name']}` | {b['batch']} | "
                         f"{b['rows']} | {batch} | {trigger_ms} |")
    lines += ["", "## Spark UI kontrolü", "",
              "Ekran görüntüleri ve karşılaştırma henüz eklenmedi.", "",
              "## Tekrar çalıştırma", "",
              "Kafka ve Elasticsearch hazırken `python src/benchmark_e2e.py` çalıştırılır. "
              "Her koşu yeni konu, checkpoint ve ES indeksi kullanır. ES indeksleri elle temizlenene kadar kalır.",
              "", "[Önceki skorlama deneyleri](performance/README.md)"]
    return "\n".join(lines)+"\n"


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--trigger", type=int, default=2, choices=[2, 5])
    args = parser.parse_args()
    import producer
    import streaming_job as job
    from benchmark_v3 import measure
    from confluent_kafka.admin import AdminClient, NewTopic
    from pyspark.sql import SparkSession

    es("/")
    admin = AdminClient({"bootstrap.servers": job.KAFKA})
    admin.list_topics(timeout=15)
    run = uuid.uuid4().hex[:12]
    folder = Path("checkpoints")/("e2e-"+run)
    folder.mkdir(parents=True)
    source = producer.load_transactions("data/raw/ieee", producer.TEST_START_DT, 5000, "v3")
    rows = list(source.itertuples(index=False))
    if len(rows) != 5000:
        raise ValueError("5.000 test işlemi bulunamadı")
    jars = job.PACKAGES.split(",")
    spark = (SparkSession.builder.master("local[2]").appName("gbt-v3-e2e-"+run)
             .config("spark.jars.packages", ",".join([jars[0], jars[-1]]))
             .config("spark.es.nodes", "127.0.0.1").config("spark.es.port", "9200")
             .config("spark.es.nodes.wan.only", "true")
             .config("spark.sql.session.timeZone", "UTC")
             .config("spark.sql.streaming.numRecentProgressUpdates", "500")
             .config("spark.sql.shuffle.partitions", "4")
             .config("spark.ui.enabled", "true").getOrCreate())
    try:
        spark.sparkContext.setLogLevel("WARN")
        ui = spark.sparkContext.uiWebUrl
        if not ui:
            raise RuntimeError("Spark UI kapalı")
        print("Spark UI:", ui, flush=True)
        job.load_model(version="v3")
        results = []
        for n, (rate, size) in enumerate([(50, 100)] + PLAN):
            name = f"e2e-{run}-" + (str(rate) if n else "warmup")
            print(name, size, "işlem", flush=True)
            topic = NewTopic(name, num_partitions=3, replication_factor=1,
                             config={"retention.ms": "3600000", "message.timestamp.type": "LogAppendTime"})
            admin.create_topics([topic], request_timeout=30)[name].result(timeout=35)
            sink = SearchSink(name)
            row, _ = measure(spark, name, folder/name, rows[:size], rate, args.trigger, sink)
            if not n:
                continue
            item = dict(name=name, run_id=sink.run_id, row=row, delays=sink.delays, progress=sink.progress)
            (folder/f"{rate}.json").write_text(json.dumps(item), encoding="utf8")
            results.append(item)
            print(f"{rate}/sn | ES {len(sink.delays)} | ortalama {mean(sink.delays):.2f} ms", flush=True)
        output = Path("docs/performance.md")
        if output.exists():
            output = folder/"performance.md"
        output.write_text(report(results, run, args.trigger), encoding="utf8")
        print(f"Rapor: {output}\nSpark UI: {ui} → Structured Streaming → Completed Queries", flush=True)
        print("10, 100, 500 sorgularında Batch Duration grafiklerini kaydedin.", flush=True)
        input("Spark UI açık. Görüntüleri aldıktan sonra Enter ile kapatın. ")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
