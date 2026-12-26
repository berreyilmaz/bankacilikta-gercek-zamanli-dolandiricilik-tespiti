# Kafka → Spark GBT v3 → Elasticsearch

Deney `09a400d09ea8` · Spark local[2] · 2 sn tetikleme · 100 işlem ısınma hariç

Başlangıç, Kafka broker'ının LogAppendTime damgasıdır. Bitiş, ilgili grubun yazımından sonra açık yenileme ve Elasticsearch kayıt sayısı sorgusunun başarılı dönüşüdür. Bu süre aramada görünürlük için bir üst sınırdır. Spark sürücüsü ile Docker saatlerinin uyumlu olduğu varsayılır. Cassandra, alarm yayını ve Kibana kapsam dışındadır.

| Hedef/sn | Gönderilen/sn | Etkin/sn | Kafka onayı | ES belge | Ort. ms | P50 ms | P95 ms | P99 ms |
|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 10 | 10.0 | 9.02 | 200 | 200 | 2501.49 | 2476.0 | 3466.25 | 3968.05 |
| 100 | 99.99 | 90.08 | 2000 | 2000 | 2191.12 | 2190.0 | 3218.6 | 4018.1 |
| 500 | 499.96 | 382.53 | 5000 | 5000 | 2691.19 | 2699.0 | 3789.1 | 4065.02 |

Etkin hız ilk gönderimden son ES sayımına kadar hesaplanır. Her hızda test döneminin başından farklı sayıda kayıt kullanıldı. Tek koşu sürekli kapasiteyi göstermez.

## Bulgular

27 Aralık 2026 tarihli üç koşuda Kafka'nın onayladığı 7.200 kaydın tamamı Elasticsearch'te doğrulandı. Her koşuda beklenen işlem kimlikleri ayrıca kontrol edildi. Koşular aynı test döneminin başından başladığı için toplam, benzersiz işlem sayısını ifade etmez.

500 işlem/sn hedefinde üretici yaklaşık 10 saniyede 5.000 kayıt gönderdi. Son Elasticsearch kontrolüne kadar yaklaşık 13,07 saniye geçti. Böylece gönderim hızı 499,96 işlem/sn, etkin hız 382,53 işlem/sn oldu. İşlemlerin %95'i için ölçülen gecikme yaklaşık 3,79 saniye veya daha kısaydı.

## Spark UI karşılaştırması

Spark 3.5.3 arayüzünde **Structured Streaming → Completed Streaming Queries** bölümünde üç deney ve ısınma sorgusu FINISHED durumunda görünüyor. Sorgu adları `e2e-09a400d09ea8-` ile başlar. Hız bağlantıları ilgili istatistik ekranını açar.

| Hedef/sn | Spark UI toplam batch | Veri içeren batch | UI tepe süresi (yaklaşık) | Ortalama triggerExecution (ms) | 2 sn aşan tetikleme |
|---:|---:|---:|---:|---:|---:|
| [10](performance/spark-ui/10.webp) | 12 | 10 | 2,3 sn | 1535,00 | 1 |
| [100](performance/spark-ui/100.webp) | 12 | 10 | 2,3 sn | 1246,30 | 1 |
| [500](performance/spark-ui/500.webp) | 8 | 6 | 2,2 sn | 1625,00 | 1 |

Her sorguda baştaki ve sondaki sıfır girdili gruplar UI toplamına dahildir. Aşağıdaki 26 satır yalnızca veri içeren grupları kapsar. 500 işlem/sn koşusundaki son grup sadece 5 kayıt içerdiği için ortalamayı düşürür.

![Spark UI tamamlanan sorgular](performance/spark-ui/queries.webp)

### Mikro grup süreleri

**Batch Duration** değerleri ekran görüntülerindeki çizgilerden zaman sırasıyla yaklaşık 0,1 saniye hassasiyetle okundu. İlerleme çıktısında `batchDuration` alanı yoktu. **triggerExecution** değerleri `StreamingQueryProgress.durationMs` kaydından milisaniye olarak alındı. 2 saniye aşım sayıları bu kayda dayanır.

| Hedef/sn | Batch ID | İşlem | UI Batch Duration (sn) | triggerExecution (ms) |
|---:|---:|---:|---:|---:|
| 10 | 1 | 20 | ≈ 1,6 | 1565 |
| 10 | 2 | 20 | ≈ 1,6 | 1616 |
| 10 | 3 | 20 | ≈ 1,5 | 1466 |
| 10 | 4 | 20 | ≈ 1,4 | 1354 |
| 10 | 5 | 20 | ≈ 1,5 | 1460 |
| 10 | 6 | 20 | ≈ 1,4 | 1400 |
| 10 | 7 | 20 | ≈ 1,4 | 1440 |
| 10 | 8 | 20 | ≈ 1,2 | 1239 |
| 10 | 9 | 20 | ≈ 1,6 | 1554 |
| 10 | 10 | 20 | ≈ 2,3 | 2256 |
| 100 | 1 | 198 | ≈ 1,3 | 1275 |
| 100 | 2 | 202 | ≈ 1,2 | 1224 |
| 100 | 3 | 199 | ≈ 1,1 | 1093 |
| 100 | 4 | 200 | ≈ 1,1 | 1049 |
| 100 | 5 | 200 | ≈ 1,0 | 1013 |
| 100 | 6 | 200 | ≈ 1,1 | 1106 |
| 100 | 7 | 200 | ≈ 1,2 | 1156 |
| 100 | 8 | 200 | ≈ 1,0 | 1039 |
| 100 | 9 | 200 | ≈ 1,2 | 1221 |
| 100 | 10 | 201 | ≈ 2,3 | 2287 |
| 500 | 1 | 994 | ≈ 2,0 | 1980 |
| 500 | 2 | 992 | ≈ 1,4 | 1369 |
| 500 | 3 | 1007 | ≈ 1,9 | 1934 |
| 500 | 4 | 999 | ≈ 1,3 | 1317 |
| 500 | 5 | 1003 | ≈ 2,2 | 2241 |
| 500 | 6 | 5 | ≈ 0,9 | 909 |

<details>
<summary>10 işlem/sn · Spark UI grafikleri</summary>

![10 işlem/sn için Batch Duration](performance/spark-ui/10.webp)

</details>

<details>
<summary>100 işlem/sn · Spark UI grafikleri</summary>

![100 işlem/sn için Batch Duration](performance/spark-ui/100.webp)

</details>

<details>
<summary>500 işlem/sn · Spark UI grafikleri</summary>

![500 işlem/sn için Batch Duration](performance/spark-ui/500.webp)

</details>

## Tekrar çalıştırma

Kafka ve Elasticsearch hazırken `python src/benchmark_e2e.py` çalıştırılır. Her koşu yeni konu, checkpoint ve ES indeksi kullanır. ES indeksleri elle temizlenene kadar kalır.

[Önceki skorlama deneyleri](performance/README.md)
