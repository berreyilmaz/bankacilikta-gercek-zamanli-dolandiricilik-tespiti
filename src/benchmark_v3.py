"""Kafka → Spark GBT v3. Her hızda aynı işlemleri bağımsız olarak skorlar."""
import argparse
import csv
import json
import os
from pathlib import Path
import statistics
import subprocess
import threading
import time
import uuid

import numpy as np


def summarize(expected, results, rate, elapsed, resources):
    decisions = {i: (label, alarm) for i, label, alarm, _ in results}
    missing = len(expected - decisions.keys())
    extra = len(decisions.keys() - expected)
    duplicates = len(results) - len(decisions)
    if missing or extra or duplicates:
        raise ValueError(f"Eksik={missing}, beklenmeyen={extra}, mükerrer={duplicates}")
    ms = [r[3] for r in results]
    if not ms or min(ms) < 0 or elapsed <= 0:
        raise ValueError("Geçersiz süre veya boş sonuç")
    row = dict(target_tps=rate, scored=len(ms), seconds=round(elapsed, 3),
               effective_tps=round(len(ms)/elapsed, 2), mean_ms=round(statistics.mean(ms), 2),
               missing=missing, duplicates=duplicates)
    for p in (50, 95, 99):
        row[f"p{p}_ms"] = round(float(np.percentile(ms, p)), 2)
    for name, pair in [('TP',(1,True)), ('FP',(0,True)), ('FN',(1,False)), ('TN',(0,False))]:
        row[name] = sum(x == pair for x in decisions.values())
    if sum(row[k] for k in ('TP','FP','FN','TN')) != len(ms):
        raise ValueError("Eksik veya geçersiz etiket")
    row['cpu_avg_pct'] = round(statistics.mean(x[0] for x in resources), 1) if resources else ''
    row['peak_rss_mib'] = round(max(x[1] for x in resources), 1) if resources else ''
    return row, decisions


def monitor(stop, samples, pids):
    while not stop.is_set():
        try:
            out = subprocess.check_output(
                ['ps', '-p', ','.join(map(str, pids)), '-o', 'pcpu=,rss='],
                text=True, env=dict(os.environ, LC_ALL='C'), timeout=3)
            rows = [list(map(float, line.split())) for line in out.splitlines()]
            if len(rows) == len(pids):
                samples.append((sum(r[0] for r in rows), sum(r[1] for r in rows)/1024))
        except (OSError, ValueError, subprocess.SubprocessError):
            return
        stop.wait(1)


def measure(spark, topic, checkpoint, rows, rate, trigger, sink=None):
    from confluent_kafka import Producer
    import producer
    import streaming_job as job

    job.USER_STATES.clear()
    job.warm_history('data/raw/ieee')
    expected = {int(r.TransactionID) for r in rows}
    if len(expected) != len(rows):
        raise ValueError("Tekrarlanan kaynak kimliği")
    results, samples, errors, batches = [], [], [], []
    ack = 0
    stop = threading.Event()
    gateway = getattr(spark.sparkContext._gateway, 'proc', None)
    watcher = None

    def delivered(err, msg):
        nonlocal ack
        if err is None:
            ack += 1
        else:
            errors.append(str(err))

    def score(df, batch_id):
        begin = time.monotonic()
        records = job.score_batch(df)
        if records:
            if sink is not None:
                sink.write(spark, batch_id, records)
            batches.append((time.monotonic(), time.monotonic()-begin))
            results.extend((r['transaction_id'], r['is_fraud'], r['is_alert'], r['latency_ms'])
                           for r in records)
            print(f"  Batch {batch_id} | {len(results)}/{len(rows)}", flush=True)

    sender = Producer({'bootstrap.servers': job.KAFKA, 'acks':'all', 'linger.ms':5})
    sender.list_topics(topic=topic, timeout=15)
    stream = job.transaction_stream(spark, topic, 'v3', 'earliest', broker_time=sink is not None)
    query = (stream.writeStream.foreachBatch(score)
             .option('checkpointLocation', str(checkpoint))
             .trigger(processingTime=f'{trigger} seconds'))
    if sink is not None:
        query = query.queryName(topic)
    query = query.start()
    try:
        query.processAllAvailable()
        if gateway:
            watcher = threading.Thread(target=monitor, args=(stop, samples, [os.getpid(), gateway.pid]),
                                       daemon=True)
            watcher.start()
        start = time.monotonic()
        for n, txn in enumerate(rows):
            time.sleep(max(0, start + n/rate - time.monotonic()))
            if not query.isActive:
                raise RuntimeError(str(query.exception()))
            key, msg = producer.to_message(txn, 'v3')
            sender.produce(topic, key=key, value=json.dumps(msg, allow_nan=False), on_delivery=delivered)
            sender.poll(0)
        sent = time.monotonic()
        if sender.flush(30) or errors or ack != len(rows):
            raise RuntimeError(f'Kafka onayı {ack}/{len(rows)}, hatalar {errors[:3]}')
        deadline = sent + 180
        while len(results) < len(rows):
            if time.monotonic() >= deadline:
                raise TimeoutError(f'180 saniyede tamamlanmadı: {len(results)}/{len(rows)}')
            if query.awaitTermination(0.5):
                raise RuntimeError('Spark erken durdu')
        stop.set()
        query.processAllAvailable()
        if sink is not None:
            sink.finish(query, expected)
    finally:
        stop.set()
        if watcher:
            watcher.join(4)
        query.stop()
    row, decisions = summarize(expected, results, rate, batches[-1][0]-start, samples)
    row.update(ack=ack, send_tps=round((len(rows)-1)/(sent-start), 2),
               batches=len(batches), slow_batches=sum(duration > trigger for _,duration in batches),
               drain_s=round(max(0, batches[-1][0]-sent), 3))
    return row, decisions


def report(folder, rows, trigger):
    with (folder/'results.csv').open('w', newline='') as file:
        writer = csv.DictWriter(file, fieldnames=rows[0])
        writer.writeheader()
        writer.writerows(rows)
    text = ['# GBT v3 skorlama deneyi', '',
            f'Kafka ve Spark local[2] kullanıldı. Tetikleme aralığı {trigger} saniye.',
            'Her hızda aynı işlemler ve ayrı checkpoint kullanıldı. İlk 100 işlemlik ısınma ölçüm dışıdır.',
            'Gecikme, mesaj oluşturma ile skorlama arasındaki süredir. Etkin hız ilk gönderimden son skora kadar hesaplandı.',
            'Cassandra, Elasticsearch, alarm yayını ve Kibana bu ölçüme dahil değildir.',
            'CPU ve RSS yaklaşık bir saniye arayla Python ve Spark JVM süreçlerinden örneklendi. Kafka hariçtir. CPU %100 değerini aşabilir.',
            'Boş kaynak alanları ölçüm alınamadığını gösterir. Tek koşu kapasite sınırını kanıtlamaz.',
            'Yavaş batch sayısı yalnızca skorlama fonksiyonunun tetikleme aralığını aştığı grupları sayar.',
            'Eksik ve mükerrer kayıtlar Spark tekilleştirmesinden sonra kontrol edildi.', '',
            '| Hedef/sn | Gönderim/sn | Etkin/sn | Ortalama ms | P50 | P95 | P99 | Son gönderim sonrası sn | Karar farkı |',
            '|---|---|---|---|---|---|---|---|---|']
    for row in rows:
        text.append('| {target_tps} | {send_tps} | {effective_tps} | {mean_ms} | {p50_ms} | {p95_ms} | {p99_ms} | {drain_s} | {changed} |'.format(**row))
    text += ['', 'Karar farkı, ilk ölçümle karşılaştırıldığında hibrit alarm kararı değişen işlem sayısıdır.',
             'Ayrıntılar [CSV dosyasında](results.csv) bulunur.', '', '![Hız ve gecikme](performance.png)']
    (folder/'report.md').write_text('\n'.join(text)+'\n', encoding='utf8')
    import matplotlib
    matplotlib.use('Agg')
    import matplotlib.pyplot as plt
    fig, axes = plt.subplots(1, 2, figsize=(10, 4), layout='constrained')
    x = [str(r['target_tps']) for r in rows]
    axes[0].bar(x, [r['effective_tps'] for r in rows], color='#087e83', label='Etkin')
    axes[0].plot(x, [r['send_tps'] for r in rows], 'o--', color='#25365a', label='Gönderim')
    for k, c in [('p50_ms','#087e83'),('p95_ms','#ef8438'),('p99_ms','#962e56')]:
        axes[1].plot(x, [r[k]/1000 for r in rows], 'o-', color=c, label=k[:3].upper())
    for ax, title in zip(axes, ['İşlem hızı (işlem/sn)', 'Skorlama gecikmesi (sn)']):
        ax.set(title=title, xlabel='Hedef hız (işlem/sn)', ylim=(0,None))
        ax.legend()
        ax.grid(axis='y', alpha=.2)
    fig.savefig(folder/'performance.png', dpi=160)
    plt.close(fig)


def main():
    import producer
    import streaming_job as job
    from confluent_kafka.admin import AdminClient, NewTopic
    from pyspark.sql import SparkSession

    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--rates', nargs='+', type=int, default=[5,10,25,50,100])
    parser.add_argument('--limit', type=int, default=1000)
    parser.add_argument('--trigger', type=int, default=5)
    args = parser.parse_args()
    if not (100 <= args.limit <= 5000 and 1 <= args.trigger <= 30 and
            all(1 <= r <= 500 for r in args.rates)):
        parser.error('100–5000 işlem, 1–30 sn tetikleme ve 1–500 işlem/sn seçin.')
    run = uuid.uuid4().hex[:12]
    folder = Path('docs/performance')/run
    print(f'Çıktı dizini {folder}', flush=True)
    source = producer.load_transactions('data/raw/ieee', producer.TEST_START_DT, args.limit, 'v3')
    rows = list(source.itertuples(index=False))
    if len(rows) != args.limit:
        raise ValueError('Kaynak kayıt sayısı yetersiz')
    admin = AdminClient({'bootstrap.servers': job.KAFKA})
    admin.list_topics(timeout=15)
    spark = (SparkSession.builder.master('local[2]').appName('gbt-v3-benchmark')
             .config('spark.jars.packages', job.PACKAGES.split(',')[0])
             .config('spark.sql.session.timeZone', 'UTC')
             .config('spark.sql.shuffle.partitions', '4').getOrCreate())
    spark.sparkContext.setLogLevel('WARN')
    data = []
    try:
        job.load_model(version='v3')
        for i, rate in enumerate([10] + args.rates):
            print('Isınma' if not i else f'Deney {i} / {len(args.rates)} — {rate} işlem/sn', flush=True)
            topic = f'perf-v3-{run}-{i}'
            spec = NewTopic(topic, num_partitions=3, replication_factor=1,
                            config={'retention.ms':'3600000'})
            admin.create_topics([spec], request_timeout=30)[topic].result(timeout=35)
            row, decisions = measure(spark, topic, Path('checkpoints')/topic,
                                     rows if i else rows[:100], rate, args.trigger)
            if not i:
                continue
            if i == 1:
                reference = decisions
                folder.mkdir(parents=True)
            row['changed'] = sum(decisions[k] != reference[k] for k in reference)
            data.append(row)
            print(row, flush=True)
            report(folder, data, args.trigger)
    finally:
        spark.stop()
    print(f'Tamamlandı: {folder}/report.md')


if __name__ == '__main__':
    main()
