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
- [Geliştirme Adımları](#geliştirme-adımları)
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

> Kafka, Cassandra, Elasticsearch ve Kibana Docker konteynerlerinde çalışır. Spark ise bilgisayarda **local mode**'da (PySpark) çalışır ve konteynerlere `localhost` üzerinden bağlanır.

## Kullanılan Teknolojiler

| Araç | Ne işe yarar? | Projedeki rolü | Neden seçildi? |
|---|---|---|---|
| **Apache Kafka** | Dağıtık mesaj kuyruğu; veriyi üreticiden tüketiciye akış halinde, diske yazarak taşır | İşlemleri (`transactions`) ve alarmları (`fraud-alerts`) taşır | Üretici ile işleyiciyi ayırır; Spark yavaşlasa/çökse bile veri kaybolmaz, kaldığı yerden okunur |
| **Apache Spark – Structured Streaming** | Akan veriyi küçük parçalar (micro-batch) halinde işleyen motor | Kafka'dan işlemleri okur, özellik çıkarır, risk skorunu hesaplar | Batch ve streaming için aynı DataFrame API'si; büyük veriye ölçeklenir |
| **Apache Spark – MLlib** | Spark'ın dağıtık makine öğrenmesi kütüphanesi | Fraud modelini (GBT, Logistic Regression) eğitir | Eğitilen model doğrudan streaming işinde kullanılabilir |
| **Apache Cassandra** | Yüksek yazma hızına sahip dağıtık NoSQL veritabanı | Her işlemi risk skoruyla kart bazında saklar | "Bu kartın son N işlemi" sorgusu milisaniyeler içinde döner; davranış özellikleri için gerekli |
| **Elasticsearch** | Arama ve analiz (aggregation) motoru | İşlemleri aranabilir ve özetlenebilir hale getirir | Filtreleme, zaman bazlı gruplama ve arama işlerinde çok hızlı |
| **Kibana** | Elasticsearch için görselleştirme arayüzü | Canlı izleme dashboard'u | Kod yazmadan grafik ve tablo oluşturulur |
| **Docker Compose** | Birden çok konteyneri tek dosyayla yöneten araç | Kafka, Cassandra, ES ve Kibana'yı tek komutla başlatır | Herkes aynı ortamı aynı komutla kurar |

> **Polyglot persistence:** Cassandra ve Elasticsearch farklı sorgu tiplerinde güçlü olduğu için birlikte kullanılır. Cassandra anahtar bazlı hızlı okuma/yazma, Elasticsearch arama ve analiz içindir.

**Bir işlemin yolculuğu:** Simülatör → **Kafka** (`transactions`) → **Spark** (özellik + model + kural → risk skoru) → **Cassandra** + **Elasticsearch** → **Kibana**. Risk ≥ 70 ise Spark ayrıca **Kafka** (`fraud-alerts`) topic'ine alarm yazar.

## Veri Setleri

- **IEEE-CIS Fraud Detection** (ana veri seti): ~590 bin işlem, işlem + kimlik tabloları
- **Credit Card Fraud Detection** (baseline): 284.807 işlem, PCA ile dönüştürülmüş özellikler

Veri setleri boyutları nedeniyle repoya eklenmemiştir. İndirme adımları için [Kurulum](#kurulum) bölümüne bakın.

## Klasör Yapısı

```
.
├── data/                       # Veri setleri (gitignore)
│   ├── raw/                    # Kaggle'dan indirilen ham veriler
│   │   ├── ieee/               # IEEE-CIS (train_transaction.csv, train_identity.csv)
│   │   └── creditcard/         # Credit Card Fraud (creditcard.csv)
│   └── processed/              # Temizlenmiş / birleştirilmiş veriler
│
├── docs/                       # Dokümantasyon
│   ├── figures/                # Grafikler ve mimari şema
│   ├── features.md             # Özellik listesi ve hesaplama mantığı
│   └── performance.md          # Performans testi sonuçları
│
├── infra/                      # Altyapı dosyaları
│   ├── docker-compose.yml      # Kafka, Cassandra, Elasticsearch, Kibana
│   ├── create_topics.sh        # Kafka topic'lerini oluşturan script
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
│   ├── test_connectors.py      # Spark ↔ Kafka / Cassandra / ES bağlantı testi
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

### Gereksinimler
- macOS veya Linux
- Docker Desktop (Settings → Resources → Memory: en az 6 GB)
- Java 17 (Temurin)
- Python 3.11 (önerilen)

### 1. Repoyu klonla ve Python ortamını kur
```bash
git clone https://github.com/<kullanici-adi>/<repo-adi>.git
cd <repo-adi>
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

### 4. Servisleri başlat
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

### 5. Kafka topic'lerini ve Cassandra keyspace'ini oluştur
```bash
./infra/create_topics.sh
docker exec cassandra cqlsh -e "CREATE KEYSPACE IF NOT EXISTS fraud WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 1};"
```

### 6. Bağlantıları test et
```bash
docker exec cassandra cqlsh -e "CREATE TABLE IF NOT EXISTS fraud.connector_test (id int PRIMARY KEY, mesaj text);"
python src/test_connectors.py
```
Çıktıda `KAFKA OK`, `CASSANDRA OK` ve `ELASTICSEARCH OK` satırları görünmelidir. İlk çalıştırmada Spark connector jar'larını indirdiği için 1–3 dakika sürebilir.

### Servisleri durdurma
```bash
docker compose -f infra/docker-compose.yml stop     # durdur (veriler kalır)
docker compose -f infra/docker-compose.yml down -v  # konteynerleri ve verileri sil
```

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

## Geliştirme Adımları

### Aşama 0 – Hazırlık

**Amaç:** İki ekip üyesinin de aynı sürümlerle, aynı veriyle çalışabileceği bir geliştirme ortamı kurmak.

#### 0.1 Repo iskeleti ve `.gitignore`
- README'deki klasör yapısı oluşturuldu. Boş klasörlerin GitHub'da görünmesi için içlerine `.gitkeep` dosyası konuldu.
- `.gitignore` ile şunlar repoya **eklenmedi**:
  - `data/` ve `models/` – veri setleri ve modeller çok büyük (yüzlerce MB)
  - `venv/` – her kullanıcı kendi bilgisayarında oluşturur
  - `kaggle.json` – kişisel API anahtarı (gizli bilgi)

#### 0.2 Python ortamı ve sürüm kararı
- Her üye kendi sanal ortamını (`venv`) oluşturup `requirements.txt` ile paketleri kurdu.
- **Sürüm kararı: Spark 3.5.3 + Java 17 + Python 3.11**
  - Spark 4 daha yeni olsa da Cassandra ve Elasticsearch connector'ları Spark 3.5 ile en uyumlu çalışıyor.
  - PySpark, arka planda Java Sanal Makinesi (JVM) üzerinde çalıştığı için bilgisayarda Java kurulu olmalı.

#### 0.3 Java 17 kurulumu
- macOS'ta Homebrew ile `temurin@17` kuruldu.
- `JAVA_HOME` ortam değişkeni `~/.zshrc` dosyasına eklendi; böylece Spark her zaman Java 17'yi kullanır.

#### 0.4 Veri setlerinin indirilmesi
Kaggle API ile indirildi (`kaggle.json` anahtarı `~/.kaggle/` altında).

| Veri seti | Dosya | Satır | Kolon | Fraud oranı |
|---|---|---|---|---|
| IEEE-CIS | `train_transaction.csv` | 590.540 | 394 | ~%3,5 |
| IEEE-CIS | `train_identity.csv` | 144.233 | 41 | – |
| Credit Card Fraud | `creditcard.csv` | 284.807 | 31 | ~%0,17 |

**Doğrulama:** Dosyalar pandas ile okunup kolon sayıları kontrol edildi; Spark oturumu açılıp sürümü (3.5.3) doğrulandı.

**Karşılaşılan sorunlar:**
- Kaggle yeni token sistemine geçtiği için `kaggle.json` inmiyordu → "Create Legacy API Key" ile çözüldü.
- IEEE-CIS indirilirken `403 Forbidden` → yarışma veri seti olduğu için önce Kaggle'da kuralların kabul edilmesi gerekiyor.

---

### Aşama 1 – Altyapı (Docker Compose)

**Amaç:** Kafka, Cassandra, Elasticsearch ve Kibana'yı tek komutla ayağa kaldırmak ve Spark'ın bu servislerle konuşabildiğini doğrulamak.

#### Mimari karar: Spark local mode
Spark Docker'a konmadı; venv'deki PySpark ile bilgisayarda **local mode** (`local[*]`, tüm CPU çekirdekleri) çalışır ve konteynerlere `localhost` üzerinden bağlanır.
- **Neden?** MacBook Air'in belleğinde 2–3 GB yer açılır, kod yazıp test etmek kolaylaşır.

#### 1.1 `infra/docker-compose.yml`

| Servis | Image | Port | Bellek (heap) |
|---|---|---|---|
| Kafka | `apache/kafka:3.8.0` | 9092 | 512 MB |
| Cassandra | `cassandra:4.1` | 9042 | 1 GB |
| Elasticsearch | `elasticsearch:8.15.3` | 9200 | 1 GB |
| Kibana | `kibana:8.15.3` | 5601 | – |

Önemli ayarlar:
- **KRaft modu:** Kafka, eskiden zorunlu olan Zookeeper olmadan kendi controller'ı ile çalışır (`PROCESS_ROLES: broker,controller`).
- **İki listener:** Bilgisayardaki kod `localhost:9092`, konteynerler birbirine `kafka:29092` adresiyle bağlanır.
- **`AUTO_CREATE_TOPICS_ENABLE: false`:** Topic'ler kendiliğinden oluşmaz; partition sayısını bilinçli belirlemek için elle oluşturulur.
- **Heap limitleri:** Dört servisin aynı anda tek bilgisayarda çalışabilmesi için bellek sınırlandı.
- **`xpack.security.enabled: false`:** Geliştirme ortamında Elasticsearch şifresi/sertifikası kapalı (bkz. Kısıtlar).
- **Volume'lar:** Cassandra ve ES verileri konteyner silinse bile korunur.

#### 1.2 Kafka topic'leri (`infra/create_topics.sh`)

| Topic | Partition | Açıklama |
|---|---|---|
| `transactions` | 3 | Ham işlem akışı. Mesaj key'i = kart ID → aynı kartın işlemleri hep aynı partition'a gider, **sıra korunur** |
| `fraud-alerts` | 1 | Yüksek riskli işlemler (az sayıda olduğu için tek partition yeterli) |

- **Partition:** Topic'in paralel şeritleri; Spark üç partition'ı aynı anda okuyabilir.
- **Leader / ISR:** Partition'ı yöneten broker / güncel kopyaların listesi. Tek broker olduğu için hepsi 1.

#### 1.3 Kafka bağlantı testi
Python (`confluent-kafka`) ile `transactions` topic'ine mesaj yazılıp geri okundu → bilgisayardan Kafka'ya erişim doğrulandı.

#### 1.4 Spark connector testi (`src/test_connectors.py`)

| Connector | Maven paketi |
|---|---|
| Kafka | `org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.3` |
| Cassandra | `com.datastax.spark:spark-cassandra-connector_2.12:3.5.1` |
| Elasticsearch | `org.elasticsearch:elasticsearch-spark-30_2.12:8.15.3` |

- `_2.12` Scala sürümünü gösterir; Spark 3.5 ile uyumludur.
- Cassandra'da `fraud` keyspace'i (ilişkisel veritabanındaki "database" karşılığı) ve test tablosu oluşturuldu.
- `es.nodes.wan.only=true`: ES Docker içinde kendi iç IP'sini bildirdiği için Spark'a "sadece `localhost:9200` kullan" denir.

**Sonuç:** Spark; Kafka'dan okudu, Cassandra'ya ve Elasticsearch'e yazıp geri okudu → `KAFKA OK`, `CASSANDRA OK`, `ELASTICSEARCH OK`.

**Karşılaşılan sorunlar:**
- YAML girinti hatası → dosya editöre elle yapıştırıldığında girintiler bozuldu; dosya temiz haliyle yeniden oluşturuldu.
- `TLS handshake timeout` → image'lar aynı anda indirilirken bağlantı zaman aşımına uğradı; `docker pull` ile tek tek indirildi.
- `container name "/kafka" is already in use` → eski bir projeden kalan konteyner `docker rm -f kafka` ile silindi.

#### Kısıtlar (geliştirme ortamı)
- **Replication factor = 1:** Her verinin tek kopyası var. Gerçek sistemlerde 3 olur; bir sunucu çökse bile veri kaybolmaz.
- **Tek düğüm:** Kafka, Cassandra ve ES tek node olarak çalışıyor; gerçek kurulumda kümeler (cluster) kullanılır.
- **Güvenlik kapalı:** ES'te kimlik doğrulama ve TLS devre dışı.

## Sonuçlar

_(Proje tamamlandığında doldurulacak)_

- Model metrikleri (PR-AUC, Recall, Precision, F1)
- Performans testi (gecikme, throughput)
- Dashboard ekran görüntüleri

## Ekip

| Üye | Sorumluluk |
|---|---|
|Berre Yılmaz | Veri analizi, özellik mühendisliği, model eğitimi |
|Eda Hazar| Altyapı, Kafka, streaming, depolama, dashboard |