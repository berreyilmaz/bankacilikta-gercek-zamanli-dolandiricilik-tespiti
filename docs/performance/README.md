# GBT v3 skorlama performansı

26 Aralık 2026 · Kafka ve Spark Structured Streaming local[2]

**Gecikme öncelikliyse 2 saniyelik tetikleme önerilir.** 5.000 işlemle yapılan iki hız denemesinde ortalama gecikme 3,446 sn'den 1,844 sn'ye indi (%46,49). Etkin hız farkı her iki hedefte de 0,5 işlem/sn'nin altında kaldı. Daha sık tetikleme her iki hızda da CPU kullanımını artırdı.

![Ortalama gecikme, P95 ve CPU karşılaştırması](comparison.png)

## Her koşuda 5.000 işlem

| Hedef/sn | Tetikleme | Etkin/sn | Ortalama ms | P95 ms | P99 ms | CPU % | Tepe RSS MiB |
|---:|---:|---:|---:|---:|---:|---:|---:|
| 50 | 5 sn | 49,09 | 3445,01 | 5697,05 | 6024,12 | 24,4 | 758,0 |
| 50 | 2 sn | 49,15 | 1851,74 | 2758,05 | 3013,04 | 48,5 | 840,6 |
| 100 | 5 sn | 96,49 | 3447,14 | 5696,05 | 6305,09 | 26,0 | 824,9 |
| 100 | 2 sn | 96,06 | 1836,58 | 2748,05 | 3565,13 | 40,9 | 856,1 |

100 işlem/sn hedefinde 2 saniyelik tetiklemede işlemlerin %95'i yaklaşık 2,75 saniye içinde skorlandı. Gönderim yaklaşık 50 saniye sürdü. Son skor son gönderimden 2,06 saniye sonra geldi.

## Her koşuda 1.000 işlem

| Hedef/sn | Etkin/sn (5 sn) | Etkin/sn (2 sn) | Ortalama ms (5 sn) | Ortalama ms (2 sn) |
|---:|---:|---:|---:|---:|
| 5 | 4,96 | 4,96 | 4038,45 | 2397,26 |
| 10 | 9,82 | 9,83 | 3721,50 | 2154,94 |
| 25 | 23,96 | 23,79 | 3614,97 | 1964,40 |
| 50 | 46,02 | 46,14 | 3583,42 | 1838,36 |
| 100 | 64,01 | 85,90 | 3848,75 | 1923,65 |

100 işlem/sn hedefindeki kısa koşuda 5 saniyelik tetiklemede son iki işlem üçüncü gruba kaldı. Son gönderimden son skora kadar geçen 5,632 saniye etkin hızı düşürdü. Daha uzun koşuda hız farkı küçüldü. Her yapılandırma bir kez çalıştırıldı. Sürekli kapasiteyi belirlemek için daha uzun ve tekrarlı ölçüm gerekir.

## Veri bütünlüğü ve alarm kararları

14 koşuda 30.000 skorlama yapıldı. Aynı işlemler tekrar kullanıldı. Her koşuda Kafka onay sayısı beklenen kayıt sayısıyla eşleşti. Spark tekilleştirmesinden sonra eksik veya mükerrer kayıt görülmedi. Her çalıştırmada farklı hızların alarm kararları ilk hızla birebir eşleşti. Tetiklemeler arasında yalnızca toplu karar sayıları karşılaştırıldı.

| Örneklem | Doğru alarm | Yanlış alarm | Kaçırılan | Doğru normal | Precision | Recall | F1 |
|---:|---:|---:|---:|---:|---:|---:|---:|
| 1.000 | 15 | 3 | 19 | 963 | %83,33 | %44,12 | %57,69 |
| 5.000 | 54 | 43 | 89 | 4814 | %55,67 | %37,76 | %45,00 |

5.000 işlemde doğruluk %97,36 olsa da 143 dolandırıcılığın 89'u kaçırıldı. Bu ölçüler seçilen örneklemdeki hibrit kararları açıklar. [Model değerlendirmesi](../model_improvement.md) ayrı raporlanmıştır.

## Yöntem ve tekrar

[Kurulum rehberindeki](../streaming_v3.md) veri, geçmiş, GBT v3 modeli ve Kafka hazırken proje kökünde çalıştırın.

```bash
for t in 5 2; do
  python src/benchmark_v3.py --limit 1000 --rates 5 10 25 50 100 --trigger "$t" || break
done
for t in 5 2; do
  python src/benchmark_v3.py --limit 5000 --rates 50 100 --trigger "$t" || break
done
```

- Her çalıştırmada ilk 100 ısınma işlemi ölçüm dışında tutuldu. Her hız için ayrı checkpoint kullanıldı.
- Gecikme mesaj oluşturma ile skorlama arasındaki süreyi ölçer. Etkin hız ilk gönderimden son skora kadar hesaplanır. Cassandra, Elasticsearch, alarm yayını ve Kibana kapsam dışındadır.
- CPU ve RSS yaklaşık saniyede bir Python ve Spark JVM süreçlerinden örneklendi. Kafka kaynakları kapsam dışındadır.
- Skorlama fonksiyonu hiçbir grupta tetikleme süresini aşmadı. Spark'ın tüm grubu kapsayan zamanlayıcısı 2 saniyelik ayarda iki uyarı verdi. 1.000 işlem ve 25 işlem/sn için 2.095 ms, 5.000 işlem ve 100 işlem/sn için 2.137 ms ölçtü.

[14 koşunun ölçümleri (CSV)](comparison.csv) · [Deney kodu](../../src/benchmark_v3.py)
