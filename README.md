# Gerçek Zamanlı Finansal Dolandırıcılık Tespit Sistemi

Bankacılık işlemlerinde **tutar, sıklık ve davranış** verilerinden yararlanarak şüpheli işlemleri gerçek zamanlı tespit eden bir büyük veri sistemi. Her işlem için **0–100 arası bir risk skoru** hesaplanır ve yüksek riskli işlemler için **alarm** üretilir.

> Bilgi Mühendisliği ve Büyük Veriye Giriş dersi projesi

---

## İçindekiler

- [Problem Tanımı](#problem-tanımı)
- [Amaç](#amaç)
- [Mimari](#mimari)
- [Kullanılan Teknolojiler](#kullanılan-teknolojiler)
- [Veri Setleri](#veri-setleri)
- [Risk Skoru ve Alarm](#risk-skoru-ve-alarm)
- [Sonuçlar](#sonuçlar)
- [Kurulum](#kurulum)
- [Çalıştırma](#çalıştırma)
- [Klasör Yapısı](#klasör-yapısı)
- [Dokümantasyon](#dokümantasyon)
- [Kısıtlar](#kısıtlar)
- [Ekip](#ekip)

---

## Problem Tanımı

Dolandırıcılık işlemleri tüm işlemlerin çok küçük bir kısmını oluşturur (IEEE-CIS veri setinde %3,5). Bu dengesizlik nedeniyle "her işlem normaldir" diyen bir model bile %96'nın üzerinde doğruluk elde eder ama hiçbir dolandırıcılığı yakalayamaz. Ayrıca toplu (batch) çalışan analiz sistemleri şüpheli bir işlemi ancak gerçekleştikten saatler sonra fark edebilir.

Bu projede işlemler **akış halinde** işlenir ve her işlem gerçekleştiği anda skorlanır.

## Amaç

- İşlem akışını **Kafka** üzerinden gerçek zamanlı almak
- **Spark Structured Streaming** ile kullanıcı bazlı tutar, sıklık ve davranış özelliklerini çıkarmak
- **Spark MLlib** ile eğitilmiş model ve kurallarla risk skoru üretmek
- Sonuçları **Cassandra** ve **Elasticsearch**'te saklamak, **Kibana** ile izlemek
- Yüksek riskli işlemler için **alarm** üretmek

## Mimari

```
                                     Offline model eğitimi (Spark MLlib, GBT)
                                                      │
                                                      ▼
İşlem simülatörü ──► Kafka (transactions) ──► Spark Structured Streaming ──┬──► Cassandra
  (producer.py)                               özellik + model + kural      ├──► Elasticsearch ──► Kibana
                                                                           └──► Kafka (fraud-alerts) ──► Alarm tüketicisi
```

- Kafka, Cassandra, Elasticsearch ve Kibana **Docker** konteynerlerinde çalışır.
- Spark bilgisayarda **local mode**'da (PySpark) çalışır ve konteynerlere `localhost` üzerinden bağlanır.
- Kafka mesaj anahtarı `user_id`'dir; aynı kullanıcının işlemleri aynı partition'a gider ve sırası korunur.

## Kullanılan Teknolojiler

| Araç | Ne işe yarar? | Projedeki rolü | Neden seçildi? |
|---|---|---|---|
| **Apache Kafka** | Dağıtık mesaj kuyruğu; veriyi diske yazarak akış halinde taşır | İşlemleri (`transactions`) ve alarmları (`fraud-alerts`) taşır | Üretici ile işleyiciyi ayırır; Spark yavaşlasa veya çökse bile veri kaybolmaz |
| **Spark Structured Streaming** | Akan veriyi küçük parçalar (micro-batch) halinde işler | Kafka'dan işlemleri okur, özellik çıkarır, risk skorunu hesaplar | Batch ve streaming için aynı DataFrame API'si; büyük veriye ölçeklenir |
| **Spark MLlib** | Dağıtık makine öğrenmesi kütüphanesi | Fraud modelini (GBT) eğitir | Eğitilen model doğrudan streaming işinde kullanılır |
| **Apache Cassandra** | Yüksek yazma hızına sahip dağıtık NoSQL veritabanı | Her işlemi risk skoruyla kullanıcı bazında saklar | "Bu kullanıcının son N işlemi" sorgusu milisaniyeler içinde döner |
| **Elasticsearch** | Arama ve analiz motoru | İşlemleri aranabilir ve özetlenebilir hale getirir | Filtreleme ve zaman bazlı gruplamada çok hızlı |
| **Kibana** | Elasticsearch için görselleştirme arayüzü | Canlı izleme dashboard'u | Kod yazmadan grafik ve tablo oluşturulur |
| **Docker Compose** | Birden çok konteyneri tek dosyayla yönetir | Tüm servisleri tek komutla başlatır | Herkes aynı ortamı aynı komutla kurar |

> **Polyglot persistence:** Cassandra anahtar bazlı hızlı okuma/yazma, Elasticsearch arama ve analiz için kullanılır; iki veritabanı farklı sorgu tiplerinde güçlüdür.

## Veri Setleri

| Veri seti | Kullanım | Boyut | Fraud oranı |
|---|---|---|---|
| **IEEE-CIS Fraud Detection** | Ana veri seti (işlem + kimlik tabloları) | 590.540 işlem | %3,5 |
| **Credit Card Fraud Detection** | Karşılaştırma (EDA) | 284.807 işlem | %0,17 |

- Veri zamana göre bölünmüştür: **%70 eğitim, %15 doğrulama, %15 test**. Rastgele bölme kullanılmamıştır (geleceğin bilgisi modele sızmasın diye).
- Gerçek zamanlı simülasyonda yalnızca modelin hiç görmediği **test dönemi (88.720 işlem)** gönderilir.
- Veri setleri boyutları nedeniyle repoya eklenmemiştir; indirme adımları [Kurulum](#kurulum) bölümündedir.

## Risk Skoru ve Alarm

```
risk_skoru = round(80 × model_skoru + 0,2 × kural_skoru, 2)        (0–100)
```

- **Model skoru (0–1):** GBT modelinin işlemin dolandırıcılık olma olasılığı.
- **Kural skoru (0–100):** Tutar sapması, son 1 saatte yoğun işlem, yeni cihaz, yeni e-posta domaini ve alışılmadık saat kurallarından gelen puan.

| Seviye | Koşul |
|---|---|
| **Yüksek (alarm)** | Model skoru ≥ sürümün eşiği **veya** risk skoru ≥ 70 |
| Orta | Alarm yok ve 40 ≤ risk skoru < 70 |
| Düşük | Alarm yok ve risk skoru < 40 |

Model eşikleri doğrulama verisinde maksimum F1 ile seçilmiştir: **GBT v1 için 0,7148**, **GBT v3 için 0,8509**. Her alarmda tetiklenen kurallar da saklanır; böylece bir işlemin *neden* işaretlendiği görülebilir.

## Sonuçlar

### Model performansı (88.720 işlemlik bağımsız test seti)

| Model | Özellik sayısı | PR-AUC | Precision | Recall | Yanlış alarm |
|---|---:|---:|---:|---:|---:|
| GBT v1 | 16 | 0,117 | %13,2 | %42,6 | 8.648 |
| GBT v2 | +45 ham özellik | 0,431 | %53,0 | %40,8 | 1.121 |
| **GBT v3** | 61 (+ hiperparametre ayarı) | **0,475** | **%55,0** | **%43,0** | **1.088** |

- Rastgele bir modelin bu verideki PR-AUC değeri yaklaşık 0,035'tir.
- v1'den v3'e **yakalama oranı (recall) korunurken yanlış alarm sayısı yaklaşık 8 kat azalmıştır.** v1'de her 100 alarmın 13'ü, v3'te 55'i gerçek dolandırıcılıktır.
- Accuracy, dengesiz veride yanıltıcı olduğu için ana ölçüt olarak kullanılmamıştır.

### Gerçek zamanlı sistem performansı (GBT v3, Spark `local[2]`, 2 sn tetikleme)

| Hedef hız (işlem/sn) | Etkin hız (işlem/sn) | Kafka → Elasticsearch ortalama gecikme | P95 gecikme | Kayıp |
|---:|---:|---:|---:|---:|
| 10 | 9,0 | 2,50 sn | 3,47 sn | 0 / 200 |
| 100 | 90,1 | 2,19 sn | 3,22 sn | 0 / 2.000 |
| 500 | 382,5 | 2,69 sn | 3,79 sn | 0 / 5.000 |

- Kafka'nın onayladığı **7.200 kaydın tamamı** Elasticsearch'te doğrulandı; veri kaybı olmadı.
- Tetikleme aralığı 5 sn'den 2 sn'ye indirildiğinde skorlama gecikmesi **3,45 sn'den 1,84 sn'ye** düştü (%46 azalma), CPU kullanımı arttı.
- Streaming'de hesaplanan özelliklerin ve model skorlarının toplu (batch) hesaplamayla birebir aynı olduğu doğrulandı.

Ayrıntılar: [model iyileştirme](docs/model_improvement.md) · [uçtan uca performans](docs/performance.md) · [skorlama performansı](docs/performance/README.md)

## Kurulum

### Gereksinimler
- macOS veya Linux
- Docker Desktop (Settings → Resources → Memory: en az 6 GB)
- Java 17 (Temurin)
- Python 3.11 veya 3.12

### 1. Repoyu klonla ve Python ortamını kur
```bash
git clone https://github.com/berreyilmaz/bankacilikta-gercek-zamanli-dolandiricilik-tespiti.git
cd bankacilikta-gercek-zamanli-dolandiricilik-tespiti
python3 -m venv venv
source venv/bin/activate
pip install -r requirements.txt
```

### 2. Java 17'yi kur (yoksa)
```bash
brew install --cask temurin@17
echo 'export JAVA_HOME=$(/usr/libexec/java_home -v 17)' >> ~/.zshrc
```
Ardından terminali kapatıp açın ve `java -version` ile kontrol edin.

### 3. Veri setlerini indir
Kaggle → Settings → **Create Legacy API Key** ile `kaggle.json` dosyasını indirip `~/.kaggle/` altına koyun. IEEE-CIS yarışmasının **Rules** sayfasından kuralları kabul edin (yoksa `403 Forbidden` hatası alınır).
```bash
kaggle competitions download -c ieee-fraud-detection -p data/raw/ieee
unzip data/raw/ieee/ieee-fraud-detection.zip -d data/raw/ieee
kaggle datasets download -d mlg-ulb/creditcardfraud -p data/raw/creditcard --unzip
```

### 4. Modeller ve işlenmiş veri
`models/` ve `data/processed/` klasörleri boyutları nedeniyle repoda yoktur. Notebook'larla (`02` → `05`) yeniden üretilebilir veya ekipten alınabilir:
- `models/gbt_v1/`, `models/gbt_v3/`
- `data/processed/ieee_features.parquet/` (GBT v3 için kullanıcı geçmişini hazırlamakta kullanılır)

### 5. Servisleri başlat
```bash
docker compose -f infra/docker-compose.yml up -d
```
Cassandra ve Elasticsearch'ün hazır olması 1–2 dakika sürer.

| Servis | Adres |
|---|---|
| Kafka | `localhost:9092` |
| Cassandra | `localhost:9042` |
| Elasticsearch | http://localhost:9200 |
| Kibana | http://localhost:5601 |

### 6. Topic'leri, Cassandra şemasını ve Elasticsearch template'ini oluştur
```bash
./infra/init_schemas.sh
```
Çıktının sonunda `=== Tum semalar hazir ===` görünmelidir. Komut tekrar çalıştırılabilir.

### 7. Kibana dashboard'unu içe aktar
```bash
curl -s -X POST "localhost:5601/api/saved_objects/_import?overwrite=true" \
  -H "kbn-xsrf: true" --form file=@infra/kibana/dashboard_v3.ndjson
```

### Servisleri durdurma
```bash
docker compose -f infra/docker-compose.yml stop     # durdur (veriler kalır)
docker compose -f infra/docker-compose.yml down -v  # konteynerleri ve verileri sil
```

## Çalıştırma

Üç ayrı terminalde, proje klasöründe ve venv açıkken sırayla çalıştırın. Producer'ı başlatmadan önce Spark'ta `Streaming basladi` yazısını bekleyin.

**GBT v3 (önerilen):**
```bash
# Terminal 1 – Streaming skorlama
python src/streaming_job.py --version v3 --checkpoint "checkpoints/v3_$(date +%s)"

# Terminal 2 – Alarm tüketicisi
python src/alert_consumer.py

# Terminal 3 – İşlem akışı (saniyede 50 işlem)
python src/producer.py --version v3 --rate 50
```

- V3 her çalıştırmada **yeni bir checkpoint** ister (kullanıcı geçmişi Spark belleğinde tutulduğu için).
- GBT v1 için `--version v3` ve `--checkpoint` parametreleri olmadan çalıştırın.
- Ayrıntılı rehber: [docs/streaming_v3.md](docs/streaming_v3.md)

Sonuçlar: Kibana → http://localhost:5601 → **Dashboards**

## Klasör Yapısı

```
.
├── README.md
├── requirements.txt
│
├── data/                            # (gitignore) veri setleri
│   ├── raw/ieee/                    # train_transaction.csv, train_identity.csv
│   ├── raw/creditcard/              # creditcard.csv
│   └── processed/                   # ieee_features.parquet
├── models/                          # (gitignore) gbt_v1, gbt_v2, gbt_v3, lr_v1
│
├── docs/                            # Dokümantasyon (bkz. aşağıdaki tablo)
│   ├── figures/                     # Grafikler
│   ├── performance/                 # Skorlama performans testleri ve Spark UI görüntüleri
│   └── *.json                       # Model ayarları, eşikler ve sonuçlar (kod tarafından okunur)
│
├── infra/
│   ├── docker-compose.yml           # Kafka, Cassandra, Elasticsearch, Kibana
│   ├── init_schemas.sh              # Topic'ler + Cassandra şeması + ES template (tek komut)
│   ├── create_topics.sh             # Kafka topic'leri
│   ├── cassandra/schema.cql         # Cassandra tabloları
│   ├── elasticsearch/               # Index template
│   └── kibana/                      # Dashboard dosyaları (v1 ve v3)
│
├── notebooks/
│   ├── 01_eda.ipynb                 # Keşifsel veri analizi
│   ├── 02_feature_engineering.ipynb # Özellik mühendisliği
│   ├── 03_model_training.ipynb      # Model eğitimi (v1)
│   ├── 04_model_evaluation.ipynb    # Değerlendirme ve eşik seçimi
│   └── 05_model_improvement.ipynb   # Model iyileştirme (v2, v3)
│
├── src/
│   ├── producer.py                  # İşlem simülatörü (Kafka producer)
│   ├── stream_contract.py           # Mesaj şeması ve sürüm ayarları
│   ├── features.py                  # Özellik hesapları (batch, PySpark)
│   ├── feature_state.py             # Kullanıcı geçmişi (streaming)
│   ├── streaming_job.py             # Structured Streaming skorlama işi
│   ├── alert_consumer.py            # Alarm tüketicisi
│   ├── train_model.py               # Model eğitimi (v1)
│   ├── train_model_v2.py            # Model eğitimi (v2)
│   ├── train_model_v3.py            # Model eğitimi (v3)
│   ├── evaluate_model.py            # Model değerlendirme
│   ├── check_stream_v3.py           # Streaming ↔ batch tutarlılık kontrolü
│   ├── benchmark_v3.py              # Skorlama performans testi
│   ├── benchmark_e2e.py             # Kafka → Elasticsearch uçtan uca test
│   └── test_connectors.py           # Spark ↔ Kafka / Cassandra / ES bağlantı testi
│
└── tests/                           # Birim testleri
```

## Dokümantasyon

Ayrıntılı dokümanlar, okunma sırasıyla:

| Doküman | İçerik |
|---|---|
| [Geliştirme adımları](docs/gelistirme_adimlari.md) | Aşama 0–13: her aşamada ne yapıldığı, teknik kararlar, testler ve karşılaşılan sorunlar |
| [Özellik mühendisliği](docs/features.md) | 15 davranış özelliği ve hesaplama mantığı |
| [Model eğitimi](docs/model_training.md) | Logistic Regression ve GBT v1 eğitimi |
| [Model değerlendirme](docs/model_evaluation.md) | Test sonuçları ve alarm eşiği seçimi |
| [Model iyileştirme](docs/model_improvement.md) | GBT v2 ve v3 deneyleri |
| [GBT v3 çalıştırma rehberi](docs/streaming_v3.md) | v3 ile streaming'in kurulumu ve doğrulanması |
| [Uçtan uca performans](docs/performance.md) | Kafka → Elasticsearch testi (10/100/500 işlem/sn), Spark UI |
| [Skorlama performansı](docs/performance/README.md) | Tetikleme aralığı ve hıza göre gecikme, CPU ve bellek |

## Kısıtlar

- **Tek düğüm, tek kopya:** Kafka, Cassandra ve Elasticsearch tek node ve replication factor = 1 ile çalışır. Gerçek sistemlerde kümeler ve en az 3 kopya kullanılır.
- **Kullanıcı geçmişi driver belleğinde:** Spark yeniden başlatılırsa kullanıcı geçmişleri sıfırlanır (checkpoint yalnızca Kafka konumunu saklar). Üretim ortamında Spark'ın kendi state yönetimi veya harici bir profil deposu gerekir.
- **Güvenlik kapalı:** Elasticsearch'te kimlik doğrulama ve TLS devre dışıdır.
- **Simülasyon:** Sistem IEEE-CIS veri setinin tekrar oynatılmasıyla test edilmiştir. Anonim `C`/`D` değişkenlerinin gerçek bir bankada anlık erişilebilirliği doğrulanmamıştır.
- **Model:** GBT v3 dolandırıcılıkların yaklaşık %43'ünü yakalar; kaçırılan işlem sayısı hâlâ yüksektir. Sistem akademik bir prototiptir.

## Ekip

| Üye | Sorumluluk |
|---|---|
| Berre Yılmaz | Veri seti, altyapı, Kafka, streaming, depolama, alarm tüketicisi, dashboard |
| Eda Hazar | Keşifsel veri analizi, özellik mühendisliği, model eğitimi, değerlendirme ve iyileştirme |