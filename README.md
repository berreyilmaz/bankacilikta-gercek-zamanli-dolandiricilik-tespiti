# Gerçek Zamanlı Finansal Dolandırıcılık Tespit Sistemi

Bankacılık işlemlerinde **tutar, sıklık ve davranış** verilerinden yararlanarak şüpheli işlemleri gerçek zamanlı tespit eden bir büyük veri sistemi. Her işlem için **0–100 arası bir risk skoru** hesaplanır ve yüksek riskli işlemler için **alarm** üretilir.

> Bilgi Mühendisliği ve Büyük Veriye Giriş dersi projesi

---

## İçindekiler

- [Problem Tanımı](#problem-tanımı)
- [Amaç ve Hedefler](#amaç-ve-hedefler)
- [Mimari](#mimari)
- [Kullanılan Teknolojiler](#kullanılan-teknolojiler)
- [Veri Setleri](#veri-setleri)
- [Klasör Yapısı](#klasör-yapısı)
- [Kurulum](#kurulum)
- [Çalıştırma](#çalıştırma)
- [Risk Skoru](#risk-skoru)
- [Sonuçlar](#sonuçlar)
- [Ekip](#ekip)

---

## Problem Tanımı

Dolandırıcılık işlemleri tüm işlemlerin çok küçük bir kısmını oluşturur (dengesiz veri). Toplu (batch) çalışan analiz sistemleri ise şüpheli bir işlemi ancak gerçekleştikten saatler sonra fark edebilir. Bu projede işlemler akış halinde işlenir ve her işlem gerçekleştiği anda skorlanır.

## Amaç ve Hedefler

- İşlem akışını Kafka üzerinden gerçek zamanlı almak
- Spark Structured Streaming ile tutar, sıklık ve davranış özelliklerini çıkarmak
- Spark MLlib ile eğitilmiş model ve kurallarla risk skoru üretmek
- Sonuçları Cassandra ve Elasticsearch'te saklamak, Kibana ile izlemek
- Yüksek riskli işlemler için alarm üretmek

**Ölçülebilir hedefler:** _(doldurun)_
- Uçtan uca gecikme: < `X` sn
- PR-AUC: ≥ `X`
- Throughput: ≥ `X` işlem/sn

## Mimari

![Mimari](docs/figures/architecture.png)

```
İşlem simülatörü ──► Kafka (transactions) ──► Spark Structured Streaming ──┬──► Cassandra
                                                  ▲                        ├──► Kafka (fraud-alerts) ──► Alarm tüketicisi
                                                  │                        └──► Elasticsearch ──► Kibana
                                    Offline model eğitimi (MLlib)
```

## Kullanılan Teknolojiler

| Bileşen | Görev |
|---|---|
| Apache Kafka | İşlem ve alarm akışı (`transactions`, `fraud-alerts`) |
| Spark Structured Streaming | Gerçek zamanlı özellik çıkarımı ve skorlama |
| Spark MLlib | Model eğitimi (GBT, Logistic Regression) |
| Apache Cassandra | İşlem ve skor geçmişinin saklanması |
| Elasticsearch + Kibana | Arama, indeksleme ve canlı dashboard |
| Docker Compose | Tüm servislerin tek komutla çalıştırılması |
| Python | Producer, eğitim ve streaming kodları |

## Veri Setleri

- **IEEE-CIS Fraud Detection** (ana veri seti): ~590 bin işlem, işlem + kimlik tabloları
- **Credit Card Fraud Detection** (baseline): 284.807 işlem, PCA ile dönüştürülmüş özellikler

Veri setleri boyutları nedeniyle repoya eklenmemiştir. Kaggle'dan indirip `data/raw/` klasörüne koyun.

## Klasör Yapısı

```
.
├── data/                       # Veri setleri (gitignore)
│   ├── raw/                    # Kaggle'dan indirilen ham veriler
│   └── processed/              # Temizlenmiş / birleştirilmiş veriler
│
├── docs/                       # Dokümantasyon
│   ├── figures/                # Grafikler ve mimari şema
│   ├── features.md             # Özellik listesi ve hesaplama mantığı
│   └── performance.md          # Performans testi sonuçları
│
├── infra/                      # Altyapı dosyaları
│   ├── docker-compose.yml      # Kafka, Spark, Cassandra, ES, Kibana
│   ├── cassandra/              # Keyspace ve tablo şemaları (.cql)
│   ├── elasticsearch/          # Index template / mapping
│   └── kibana/                 # Dashboard export dosyaları
│
├── models/                     # Eğitilmiş modeller (gitignore)
│
├── notebooks/                  # Jupyter notebook'lar
│   └── 01_eda.ipynb            # Keşifsel veri analizi
│
├── src/                        # Kaynak kodlar
│   ├── producer.py             # Kafka producer (işlem simülatörü)
│   ├── train_model.py          # MLlib model eğitimi ve değerlendirme
│   ├── streaming_job.py        # Structured Streaming skorlama işi
│   └── alert_consumer.py       # Alarm tüketicisi
│
├── .gitignore
├── requirements.txt
└── README.md
```

## Kurulum

```bash
# 1. Repoyu klonla
git clone https://github.com/<kullanici-adi>/Gercek-Zamanli-Finansal-Dolandiricilik-Tespit-Sistemi.git
cd Gercek-Zamanli-Finansal-Dolandiricilik-Tespit-Sistemi

# 2. Python bağımlılıklarını kur
pip install -r requirements.txt

# 3. Servisleri başlat
docker compose -f infra/docker-compose.yml up -d
```

> Önerilen bellek: en az 16 GB RAM

## Çalıştırma

```bash
# 1. Modeli eğit
python src/train_model.py

# 2. Streaming işini başlat
python src/streaming_job.py

# 3. İşlem akışını başlat (saniyede 50 işlem)
python src/producer.py --rate 50

# 4. Alarm tüketicisini başlat
python src/alert_consumer.py
```

Kibana dashboard: http://localhost:5601

## Risk Skoru

```
risk_skoru = 0.8 × model_olasılığı + 0.2 × kural_skoru   (0–100)
```

| Seviye | Skor | İşlem |
|---|---|---|
| Düşük | < 40 | Kaydedilir |
| Orta | 40–70 | Kaydedilir, izlenir |
| Yüksek | ≥ 70 | `fraud-alerts` topic'ine alarm gönderilir |

## Sonuçlar

_(Proje tamamlandığında doldurulacak)_

- Model metrikleri (PR-AUC, Recall, Precision, F1)
- Performans testi (gecikme, throughput)
- Dashboard ekran görüntüleri

## Ekip

| Üye | Sorumluluk |
|---|---|
| _Ad Soyad_ | Veri analizi, özellik mühendisliği, model eğitimi |
| _Ad Soyad_ | Altyapı, Kafka, streaming, depolama, dashboard |
