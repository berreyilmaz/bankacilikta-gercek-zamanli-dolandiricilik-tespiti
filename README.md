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
## Model İyileştirme

GBT v1 modeline 45 ham işlem özelliği eklenmiş (v2) ve hiperparametreler optimize edilmiştir (v3).
Test kümesindeki sonuçlar:

| Model | PR-AUC | Precision | Recall | Yanlış alarm (adet) |
|---|---|---|---|---|
| GBT v1 | 0,117 | 0,132 | 0,426 | 8648 |
| GBT v2 | 0,431 | 0,530 | 0,408 | 1121 |
| GBT v3 (eşik 0,851) | 0,475 | 0,550 | 0,430 | 1088 |

> Varsayılan sürüm GBT v1’dir. GBT v3 için hem producer hem de streaming komutuna `--version v3` ekleyin. [Kurulum ve doğrulama](docs/streaming_v3.md)

Deneyler, sınırlılıklar ve entegrasyon adımları: [docs/model_improvement.md](docs/model_improvement.md)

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

### 5. Kafka topic'lerini, Cassandra şemasını ve Elasticsearch template'ini oluştur
```bash
./infra/init_schemas.sh
```
Çıktının sonunda `=== Tum semalar hazir ===` görünmelidir. Komut tekrar çalıştırılabilir (mevcut yapıları bozmaz).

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

[GBT v3 çalıştırma rehberi](docs/streaming_v3.md) veri hazırlığını, Kafka önizlemesini ve tam akışı açıklar.
Eğitilmiş `models/gbt_v3/` klasörünü ayrıca edinin veya model geliştirme notebook’u ile oluşturun.
V3, `transactions-v3` konusunu kullanır. Her denemede yeni bir checkpoint seçin.

V1 için modeli ve servisleri hazırladıktan sonra aşağıdaki komutları ayrı terminallerde sırayla çalıştırın.
Producer’ı başlatmadan önce Spark ve alarm tüketicisinin hazır olmasını bekleyin.

```bash
python src/streaming_job.py
python src/alert_consumer.py
python src/producer.py --rate 50
```

Kibana arayüzü [localhost:5601](http://localhost:5601) adresindedir.

## Risk Skoru

Hibrit risk skoru = `round(80 × fraud_score + 0.2 × rule_score, 2)`.
Model skoru 0–1, kural skoru 0–100 aralığındadır.
Model skoru sürüme ait eşiğe ulaştığında veya hibrit skor en az 70 olduğunda sistem alarm üretir.
V3 operasyonel eşiği `0.8509116312741564` değerindedir.

| Seviye | Koşul |
|---|---|
| Yüksek | Alarm koşullarından en az biri sağlanır |
| Orta | Alarm yok ve hibrit skor 40 ile 70 arasındadır (40 dahil) |
| Düşük | Alarm yok ve hibrit skor 40’ın altındadır |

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
---

### Aşama 2 – Keşifsel Veri Analizi (EDA)

**Amaç:** Finansal işlem verilerinin yapısını incelemek,
dolandırıcılık davranışlarını anlamak, veri kalitesini
değerlendirmek ve makine öğrenmesi modelinde kullanılacak
özelliklerin belirlenmesine teknik temel oluşturmaktır.

**Notebook:** [01_eda.ipynb](notebooks/01_eda.ipynb)

#### 2.1 Kullanılan teknolojiler ve yöntem

| Teknoloji | Kullanım amacı |
|---|---|
| Apache Spark 3.5.3 | Büyük veri işleme ve gruplama |
| PySpark | Spark işlemlerinin Python üzerinden gerçekleştirilmesi |
| Pandas | Özet tabloların oluşturulması |
| NumPy | Sayısal hesaplamalar |
| Matplotlib | Grafiklerin oluşturulması |
| Seaborn | İstatistiksel görselleştirme |
| Jupyter Notebook | Analiz süreçlerinin yürütülmesi ve belgelenmesi |

Spark oturumu `local[2]` modunda oluşturulmuş ve paralel
işlemler için iki çalışma iş parçacığı kullanılmıştır.
`spark.sql.shuffle.partitions` değeri yerel çalışma
ortamına uygun olarak 8 belirlenmiştir.

Veri işleme ve gruplama işlemleri Spark üzerinde
gerçekleştirilmiş, yalnızca hesaplanan küçük özet
tablolar görselleştirme amacıyla Pandas'a aktarılmıştır.

Bu yaklaşım, büyük veri setlerinin tamamının Python
belleğine aktarılmasını önlemektedir.

#### 2.2 Veri setlerinin yüklenmesi ve birleştirilmesi

IEEE-CIS ve Credit Card Fraud veri setleri PySpark
kullanılarak CSV formatında okunmuştur.

| Veri seti | Satır | Sütun |
|---|---:|---:|
| IEEE-CIS Transaction | 590.540 | 394 |
| IEEE-CIS Identity | 144.233 | 41 |
| Credit Card Fraud | 284.807 | 31 |
| Birleştirilmiş IEEE-CIS | 590.540 | 434 |

IEEE-CIS veri setindeki işlem ve kimlik tabloları
`TransactionID` ortak anahtarı üzerinden LEFT JOIN
yöntemi kullanılarak birleştirilmiştir.

```python
df_ieee = transactions.join(
    identity,
    on="TransactionID",
    how="left"
)
```

**Neden LEFT JOIN kullanıldı?**

Her finansal işlem için kimlik ve cihaz bilgisi
bulunmamaktadır. INNER JOIN kullanılması durumunda
kimlik bilgisi olmayan işlemler veri setinden
çıkarılacaktı.

LEFT JOIN kullanılarak 590.540 işlem kaydı korunmuş
ve kimlik bilgisi bulunmayan alanlar NULL olarak
bırakılmıştır.

Ortak TransactionID sütunu bir kez tutulduğu için
birleştirme sonucunda 394 + 41 - 1 = 434 sütun
elde edilmiştir.

Credit Card Fraud veri seti bağımsız bir karşılaştırma
(baseline) veri seti olarak değerlendirilmiştir.

#### 2.3 Veri tiplerinin düzenlenmesi

CSV dosyalarından metin olarak okunan sayısal
değişkenler analizlere uygun veri tiplerine
dönüştürülmüştür.

| Değişken | Veri tipi | Açıklama |
|---|---|---|
| isFraud | Integer | Dolandırıcılık etiketi |
| TransactionDT | Long | İşlem zamanı |
| TransactionAmt | Double | İşlem tutarı |
| Class | Integer | Baseline hedef değişkeni |
| Time | Double | Geçen süre |
| Amount | Double | İşlem tutarı |

Kategorik özellikler, sayısal büyüklük ifade
etmedikleri için bu aşamada mevcut veri tiplerinde
korunmuştur.

#### 2.4 Sınıf dengesizliği analizi

Finansal dolandırıcılık tespitinde karşılaşılan
temel problemlerden biri sınıf dengesizliğidir
(Class Imbalance).

Spark'ın `groupBy()` ve `count()` fonksiyonları
kullanılarak normal ve dolandırıcılık işlemlerinin
dağılımları hesaplanmıştır.

| Özellik | IEEE-CIS | Credit Card Fraud |
|---|---:|---:|
| Toplam işlem | 590.540 | 284.807 |
| Normal işlem | 569.877 | 284.315 |
| Dolandırıcılık | 20.663 | 492 |
| Normal işlem oranı | %96,501 | %99,8273 |
| Dolandırıcılık oranı | %3,499 | %0,1727 |

![Sınıf Dağılımı](docs/figures/class_distribution.png)

**Sonuçların değerlendirilmesi**

Her iki veri setinde de belirgin bir sınıf
dengesizliği bulunmaktadır.

Örneğin Credit Card Fraud veri setinde bütün
işlemleri normal olarak tahmin eden bir model
yaklaşık %99,83 doğruluk elde edebilir. Ancak bu
model hiçbir dolandırıcılık işlemini yakalayamaz
ve Recall değeri sıfır olur.

Bu nedenle model değerlendirme aşamasında Accuracy
tek başına yeterli bir performans ölçütü değildir.

Değerlendirmede kullanılacak metrikler:

- **Precision:** Dolandırıcılık olarak tahmin edilen
  işlemlerin ne kadarının gerçekten dolandırıcılık
  olduğunu ölçer.
- **Recall:** Gerçek dolandırıcılık işlemlerinin
  ne kadarının yakalandığını ölçer.
- **F1-Score:** Precision ve Recall değerlerinin
  harmonik ortalamasıdır.
- **PR-AUC:** Farklı karar eşiklerindeki Precision
  ve Recall ilişkisini değerlendirir.

#### 2.5 İşlem tutarı dağılımı analizi

Normal ve dolandırıcılık işlemlerinin tutarları
karşılaştırılarak işlem tutarının ayırt ediciliği
incelenmiştir.

Minimum, maksimum, ortalama, yaklaşık medyan,
standart sapma ve çeyrek değerleri Spark üzerinden
hesaplanmıştır.

**IEEE-CIS işlem tutarı istatistikleri**

| İstatistik | Normal | Dolandırıcılık |
|---|---:|---:|
| Minimum | 0,25 | 0,29 |
| Maksimum | 31.937,39 | 5.191,00 |
| Ortalama | 134,51 | 149,24 |
| Medyan | 68,50 | 75,00 |
| Standart sapma | 239,40 | 232,21 |
| Q1 | 43,97 | 35,04 |
| Q3 | 120,00 | 161,00 |

**Credit Card Fraud işlem tutarı istatistikleri**

| İstatistik | Normal | Dolandırıcılık |
|---|---:|---:|
| Minimum | 0,00 | 0,00 |
| Maksimum | 25.691,16 | 2.125,87 |
| Ortalama | 88,29 | 122,21 |
| Medyan | 22,00 | 9,21 |
| Standart sapma | 250,11 | 256,68 |
| Q1 | 5,64 | 1,00 |
| Q3 | 77,00 | 105,89 |

**Neden logaritmik dönüşüm uygulandı?**

İşlem tutarlarının geniş bir değer aralığına sahip
olması, düşük tutarlı işlemlerin doğrusal ölçekte
incelenmesini zorlaştırmaktadır.

Credit Card Fraud veri setinde 1.825 adet sıfır
tutarlı işlem tespit edilmiştir.

Bu işlemlerin korunabilmesi amacıyla aşağıdaki
logaritmik dönüşüm uygulanmıştır.

```text
Log_Tutar = log10(1 + İşlem Tutarı)
```

Her iki sınıftaki işlem sayılarının farklı olması
nedeniyle histogramlar sınıf içi yüzdelik oranlar
üzerinden oluşturulmuştur.

![İşlem Tutarı Dağılımı](docs/figures/transaction_amount.png)

**Sonuçların değerlendirilmesi**

- IEEE-CIS veri setinde dolandırıcılık işlemlerinin
  ortalama tutarı normal işlemlere göre yaklaşık
  %10,95 daha yüksektir.
- Credit Card Fraud veri setinde dolandırıcılık
  işlemlerinin medyanının düşük olması, düşük tutarlı
  işlemlerde de dolandırıcılık görülebildiğini
  göstermektedir.
- Normal ve dolandırıcılık işlemlerinin tutar
  dağılımları belirli aralıklarda örtüşmektedir.

Bu bulgular doğrultusunda işlem tutarının zamansal
ve davranışsal özelliklerle birlikte
değerlendirilmesine karar verilmiştir.

#### 2.6 Zamansal dolandırıcılık analizi

IEEE-CIS veri setindeki `TransactionDT` değişkeni,
belirli bir referans zamanından itibaren geçen
saniye bilgisini ifade etmektedir.

Bu değişkenden göreli saat ve gün özellikleri
türetilmiştir.

```text
Hour = floor(TransactionDT / 3600) mod 24

Day = floor(TransactionDT / 86400)
```

Her zaman aralığı için dolandırıcılık oranı
aşağıdaki formülle hesaplanmıştır.

```text
Fraud Oranı = (Dolandırıcılık Sayısı / Toplam İşlem) × 100
```

**Saat bazlı analiz**

| Göreli saat | Toplam işlem | Fraud sayısı | Fraud oranı |
|---|---:|---:|---:|
| 07 | 3.704 | 393 | %10,61 |
| 08 | 2.591 | 241 | %9,30 |
| 09 | 2.479 | 223 | %9,00 |
| 06 | 6.007 | 467 | %7,77 |
| 05 | 9.701 | 682 | %7,03 |

![Saat Bazlı Fraud Oranı](docs/figures/hourly_fraud_rate.png)

En yüksek dolandırıcılık oranı göreli 7. saatte
%10,61, en düşük oran ise göreli 13. saatte
%2,29 olarak hesaplanmıştır.

Bu iki zaman aralığındaki dolandırıcılık oranları
arasında yaklaşık 4,64 kat fark bulunmaktadır.

**Gün bazlı analiz**

Toplam 182 günlük işlem dönemi incelenmiştir.

| Göreli gün | Dolandırıcılık oranı |
|---|---:|
| 59 | %6,99 |
| 117 | %6,38 |
| 73 | %5,86 |
| 65 | %5,70 |
| 56 | %5,67 |

Günlük dalgalanmaların etkisini azaltarak genel
eğilimi incelemek amacıyla 7 günlük hareketli
dolandırıcılık oranı hesaplanmıştır.

```text
7 Günlük Hareketli Oran =
(Son 7 Günün Fraud Sayısı / Son 7 Günün Toplam İşlem Sayısı)
× 100
```

Bu hesaplamada günlük işlem hacimleri dikkate
alınmıştır.

![Gün Bazlı Fraud Oranı](docs/figures/daily_fraud_rate.png)

**Sonuçların değerlendirilmesi**

- Dolandırıcılık oranları zaman içerisinde değişim
  göstermektedir.
- 59. günde dolandırıcılık oranı genel ortalamanın
  yaklaşık iki katına ulaşmıştır.
- Saat bilgisinin özellik mühendisliği aşamasında
  değerlendirilmesine karar verilmiştir.

> TransactionDT değişkeninin gerçek takvim
> karşılığı bilinmediğinden elde edilen zaman
> bilgileri göreli olarak yorumlanmıştır.

#### 2.7 Eksik değer analizi

Veri kalitesini değerlendirmek amacıyla her sütun
için eksik değer sayısı ve eksiklik yüzdesi
hesaplanmıştır.

```text
Eksiklik Oranı = (Eksik Kayıt Sayısı / Toplam Kayıt Sayısı) × 100
```

| İncelenen özellik | IEEE-CIS | Credit Card Fraud |
|---|---:|---:|
| Toplam sütun | 434 | 31 |
| Eksik değeri olmayan sütun | 20 | 31 |
| Eksik değer içeren sütun | 414 | 0 |
| %50 ve üzeri eksiklik | 214 | 0 |
| %70 ve üzeri eksiklik | 208 | 0 |
| %80 ve üzeri eksiklik | 74 | 0 |
| %90 ve üzeri eksiklik | 12 | 0 |
| Tamamen boş sütun | 0 | 0 |

IEEE-CIS veri setindeki sütunların yaklaşık
%95,39'unda en az bir eksik değer bulunmaktadır.

![Eksik Değer Analizi](docs/figures/missing_values.png)

En yüksek eksiklik oranına sahip özellik %99,20
ile `id_24` olarak belirlenmiştir.

**Önemli özelliklerin eksiklik oranları**

| Özellik | Eksiklik oranı |
|---|---:|
| TransactionID | %0 |
| TransactionDT | %0 |
| TransactionAmt | %0 |
| ProductCD | %0 |
| card1 | %0 |
| isFraud | %0 |
| addr1 | %11,13 |
| P_emaildomain | %15,99 |
| DeviceType | %76,16 |
| R_emaildomain | %76,75 |
| DeviceInfo | %79,91 |

Kimlik tablosunda her işlem için kayıt bulunmaması,
birleştirme sonrasında cihaz ve kimlik özelliklerinde
yüksek eksiklik oranları oluşmasına katkıda bulunmuştur.

#### 2.8 Kolon eleme stratejisi

Başlangıç değerlendirme kriteri olarak %80 eksiklik
eşiği belirlenmiştir.

| Eksiklik oranı | Sütun sayısı | Strateji |
|---|---:|---|
| %0 | 20 | Koruma |
| %0 üzeri ve %50 altı | 200 | Eksik değer yönetimi |
| %50 ve üzeri, %80 altı | 140 | Bilgi değerini inceleme |
| %80 ve üzeri | 74 | Eleme adayı |

![Eksiklik Dağılımı](docs/figures/missing_distribution.png)

%80 eksiklik kriterine göre toplam 434 sütunun
74'ü eleme adayı olarak belirlenmiş, 360 sütun
eşik altında kalmıştır.

Bu kararın amaçları:

- Hesaplama maliyetini azaltmak.
- Yüksek eksikliğe sahip özelliklerin etkisini incelemek.
- Veri temizleme sürecini yönetilebilir hale getirmek.
- Potansiyel olarak anlamlı özellikleri korumak.

Eksiklik bilgisinin kendisi de dolandırıcılık
tespiti açısından ayırt edici olabileceğinden
bu aşamada fiziksel olarak sütun silinmemiştir.

%80 eşiği başlangıç kriteridir. Nihai özellik
seçimi ve eksik değer doldurma işlemleri veri
sızıntısını önlemek amacıyla eğitim verisi
üzerinde belirlenecektir.

#### 2.9 Karşılaşılan sorunlar ve çözümleri

**Problem 1 – Python ve PySpark uyumluluğu**

Python 3.12 ortamında PySpark'ın `toPandas()`
işlemi sırasında aşağıdaki hata alınmıştır.

```text
ModuleNotFoundError: No module named 'distutils'
```

**Çözüm:** Spark üzerinde gruplama ve istatistiksel
hesaplamalar gerçekleştirilmiş, yalnızca küçük
özet sonuçlar `collect()` kullanılarak alınmış
ve Pandas DataFrame yapısına dönüştürülmüştür.

**Problem 2 – Sıfır tutarlı işlemler**

Logaritmik dönüşüm sırasında sıfır değerlerinin
matematiksel olarak doğrudan kullanılamaması
problemiyle karşılaşılmıştır.

**Çözüm:** `log10(1 + x)` dönüşümü uygulanarak
sıfır tutarlı işlemler korunmuştur.

**Problem 3 – Yüksek sınıf dengesizliği**

Normal işlem sayısının dolandırıcılık işlemlerinden
çok daha fazla olması, performans değerlendirmesinde
yanıltıcı sonuçlara neden olabilmektedir.

**Yaklaşım:** Model eğitimi aşamasında sınıf
ağırlıklandırma yöntemleri, değerlendirme aşamasında
ise Precision, Recall, F1-Score ve PR-AUC
metrikleri kullanılacaktır.

#### 2.10 Genel sonuç ve sonraki aşama

Keşifsel veri analizi sonucunda finansal
dolandırıcılık tespitinde işlem tutarı, işlem
zamanı ve kullanıcı davranışlarının birlikte
değerlendirilmesi gerektiği sonucuna ulaşılmıştır.

Bir sonraki aşama olan özellik mühendisliği
(Feature Engineering) sürecinde aşağıdaki
özelliklerin oluşturulması değerlendirilecektir:

- Logaritmik işlem tutarı
- Saat ve döngüsel zaman özellikleri
- Kullanıcı bazlı işlem sıklığı
- Belirli zaman aralıklarındaki işlem sayısı
- Kullanıcının geçmiş ortalama işlem tutarı
- Geçmiş davranıştan sapma oranı
- Eksik değer göstergeleri

Kullanıcı geçmişine dayalı özellikler yalnızca
ilgili işlemden önce gerçekleşen kayıtlar üzerinden
hesaplanarak geleceğe ait bilgilerin modele
sızması önlenecektir.

---

### Aşama 3 — Özellik Mühendisliği (Feature Engineering)

Bu aşamada IEEE-CIS veri setindeki finansal işlemlerden,
dolandırıcılık tespit modelinde kullanılabilecek 15 adet
sayısal özellik üretilmiştir.

Özellikler, geçmiş işlem bilgilerinden yararlanılarak hem
batch hem de streaming ortamlarında hesaplanabilecek
şekilde tasarlanmıştır.

#### 3.1 Kullanıcı Anahtarının Oluşturulması

Veri setinde doğrudan kullanıcı kimliği bulunmadığından
card1 ve addr1 sütunları kullanılarak yaklaşık bir kullanıcı
anahtarı oluşturulmuştur.

Eksik veya geçersiz kullanıcı bilgilerine sahip işlemler
için TransactionID tabanlı geçici anahtar kullanılmıştır.

| Ölçüm | Sonuç |
|---|---:|
| Toplam işlem | 590.540 |
| Benzersiz anahtar | 103.237 |
| Geçerli kullanıcı anahtarına sahip işlem | 524.834 |
| Geçici anahtara sahip işlem | 65.706 |
| Eksik anahtar | 0 |

#### 3.2 Tutar Özellikleri

- `log_amount`: İşlem tutarına logaritmik dönüşüm uygulanması.
- `amount_zscore`: İşlem tutarının kullanıcının geçmiş
  işlem tutarı ortalamasından sapması.
- `amount_history_ready`: Tutar geçmişinin yeterlilik bilgisi.

Kullanıcının geçmiş ortalaması ve standart sapması
kullanılarak z-skor hesaplanmıştır.

    z = (TransactionAmt - historical_mean) / historical_std

459.948 işlemde yeterli tutar geçmişi bulunurken,
130.592 işlemde geçmiş yetersizliği belirlenmiştir.

#### 3.3 Sıklık Özellikleri

- `txn_count_1h`: Son bir saatteki işlem sayısı.
- `txn_count_24h`: Son 24 saatteki işlem sayısı.
- `time_since_last_txn`: Son işlemden geçen süre.
- `has_previous_txn`: Geçmiş işlem bulunma durumu.

| Ölçüm | Ortalama | Maksimum |
|---|---:|---:|
| Son 1 saat işlem sayısı | 0,4837 | 191 |
| Son 24 saat işlem sayısı | 3,9342 | 880 |

Kayan zaman pencerelerinde mevcut işlem ve aynı
zaman damgasındaki işlemler geçmişe dahil edilmemiştir.

#### 3.4 Davranışsal Özellikler

Kullanıcıların e-posta domaini, cihaz bilgisi ve göreli
işlem saati alışkanlıklarından davranışsal özellikler
üretilmiştir.

- `is_new_email_domain`
- `is_new_device`
- `is_unusual_hour`
- `email_missing`
- `device_missing`
- `email_history_ready`
- `device_history_ready`
- `hour_history_ready`

| Davranışsal ölçüm | İşlem sayısı |
|---|---:|
| Yeni e-posta domaini | 37.864 |
| Yeni cihaz | 12.921 |
| Alışılmadık saat | 68.352 |
| Eksik e-posta bilgisi | 94.456 |
| Eksik cihaz bilgisi | 471.874 |

Eksik bilgiler ve kullanıcı geçmişinin yetersiz olması
ayrı göstergeler ile temsil edilmiştir.

#### 3.5 Veri Sızıntısının Önlenmesi

Özellikler hesaplanırken yalnızca mevcut işlemden
daha eski işlemler kullanılmıştır.

Hedef değişken isFraud, özellik üretiminde kullanılmamıştır.

Aynı zaman damgasına sahip işlemlerin birbirini
etkilemesi önlenmiştir.

#### 3.6 Batch ve Streaming Uyumluluğu

Batch hesaplamaları PySpark Window fonksiyonları ile
gerçekleştirilmiştir.

Streaming uyumlu referans hesaplamalar için kullanıcı
bazlı durum yönetimi geliştirilmiştir.

- Tutar istatistikleri: Welford algoritması.
- İşlem sıklığı: deque ve kayan zaman pencereleri.
- E-posta ve cihaz geçmişi: set veri yapısı.
- Saat alışkanlıkları: 24 elemanlı sayaç listesi.

Her işlem grubunun özellikleri hesaplandıktan sonra
kullanıcının geçmiş bilgileri güncellenmektedir.

#### 3.7 Batch-Streaming Karşılaştırma Testi

İki hesaplama yöntemi gerçek veri setinden seçilen
16.376 işlem üzerinde karşılaştırılmıştır.

| Test ölçütü | Sonuç |
|---|---:|
| Test edilen özellik | 15 |
| Test edilen işlem | 16.376 |
| Toplam karşılaştırma | 245.640 |
| Uyumsuz değer | 0 |
| Hesaplama uyumu | %100 |

Test edilen işlemlerde iki yöntemin aynı özellik
sonuçlarını ürettiği doğrulanmıştır.

Canlı Kafka entegrasyonu ve gecikmeli işlem yönetimi
streaming pipeline geliştirme aşamasında ele alınacaktır.

#### 3.8 İşlenmiş Veri Setinin Kaydedilmesi

Özellik mühendisliği sonucunda elde edilen veri seti
Apache Parquet formatında kaydedilmiştir.

| Ölçüm | Değer |
|---|---:|
| Toplam işlem | 590.540 |
| Model özelliği | 15 |
| Yardımcı sütun | 5 |
| Toplam sütun | 20 |
| Dosya formatı | Parquet |
| Sıkıştırma | Snappy |
| Dosya boyutu | 15,52 MiB |

Oluşturulan veri seti tekrar Spark ile okunmuş ve
kaydedilen veri yapısı doğrulanmıştır.

Çıktı konumu:

`data/processed/ieee_features.parquet/`

#### 3.9 İlgili Dosyalar

- [Özellik Mühendisliği Notebook](notebooks/02_feature_engineering.ipynb)
- [PySpark Özellik Fonksiyonları](src/features.py)
- [Streaming State Mekanizması](src/feature_state.py)
- [Detaylı Özellik Dokümantasyonu](docs/features.md)

Bu aşamada oluşturulan veri seti, sonraki aşamada
Spark MLlib ile gerçekleştirilecek model eğitiminde
kullanılacaktır.

### Aşama 4 — Spark MLlib Model Eğitimi

Bu aşamada IEEE-CIS veri seti kullanılarak
Spark MLlib ortamında finansal dolandırıcılık
tespit modelleri eğitilmiştir.

Logistic Regression referans model olarak,
Gradient Boosted Trees ise ana model olarak
seçilmiştir.

#### 4.1 Eğitim Verisinin Hazırlanması

Özellik mühendisliği aşamasında oluşturulan
15 sayısal özelliğe ProductCD kategorik işlem
türü bilgisi eklenmiştir.

Nihai model eğitim veri seti 590.540 işlem ve
21 sütundan oluşmaktadır.

#### 4.2 Kronolojik Veri Ayrımı

Rastgele veri ayrımı yerine TransactionDT
sütununa dayalı kronolojik ayrım kullanılmıştır.

| Veri grubu | İşlem sayısı | Veri oranı |
|---|---:|---:|
| Train | 413.088 | %69,9509 |
| Validation | 88.732 | %15,0256 |
| Test | 88.720 | %15,0235 |

Eğitim ve doğrulama zaman sınırları sırasıyla
10434565 ve 13145590 olarak belirlenmiştir.

Veri gruplarının zaman aralıklarının çakışmadığı
ve toplam işlem sayısının korunduğu doğrulanmıştır.

#### 4.3 Sınıf Ağırlıklandırması

Sınıf dengesizliğini yönetmek amacıyla Spark MLlib
weightCol parametresi kullanılmıştır.

| Sınıf | Eğitim işlemi | Sınıf ağırlığı |
|---|---:|---:|
| Normal | 398.558 | 0,518228 |
| Fraud | 14.530 | 14,215003 |

Dolandırıcılık işlemlerinin eğitimdeki ağırlığı
normal işlemlerden yaklaşık 27,43 kat yüksektir.

Her iki sınıfın toplam eğitim ağırlığı
206.544 olarak dengelenmiştir.

#### 4.4 Logistic Regression Baseline

Pipeline:

    StringIndexer → OneHotEncoder
                  → VectorAssembler
                  → LogisticRegression

Model karşılaştırmaları için referans model
olarak Logistic Regression eğitilmiştir.

#### 4.5 Gradient Boosted Trees (GBTClassifier)

Pipeline:

    StringIndexer → VectorAssembler → GBTClassifier

| Parametre | Değer |
|---|---:|
| Karar ağacı sayısı | 30 |
| Maksimum derinlik | 5 |
| maxBins | 32 |
| Öğrenme adımı | 0.1 |
| subsamplingRate | 0.8 |
| seed | 42 |

#### 4.6 Model Performans Karşılaştırması

88.732 işlemden oluşan doğrulama veri setindeki
model sonuçları:

| Model | PR-AUC | ROC-AUC | Eğitim süresi |
|---|---:|---:|---:|
| Logistic Regression | 0.113095 | 0.745110 | 4.15 sn |
| GBTClassifier | 0.114431 | 0.761224 | 11.95 sn |

GBT modeli her iki doğrulama metriğinde de
daha yüksek sonuç üretmiştir. Ancak PR-AUC
iyileşmesi sınırlıdır.

Bu metrikler bağımsız test sonuçları değildir.

#### 4.7 Özellik Önem Analizi

GBT modelinin göreli özellik önem dereceleri
hesaplanmış ve görselleştirilmiştir.

![GBT Özellik Önem Analizi](docs/figures/gbt_feature_importance.png)

#### 4.8 Model Kaydı

Eğitilen modeller Spark PipelineModel
formatında kaydedilmiştir.

- models/gbt_v1/
- models/lr_v1/

Model klasörleri mevcut .gitignore kuralları
gereğince GitHub'a dahil edilmemektedir.

#### 4.9 Model Yeniden Yükleme Testi

| Model | Test işlemi | Uyumsuz tahmin | Uyum |
|---|---:|---:|---:|
| Logistic Regression | 1.000 | 0 | %100 |
| GBTClassifier | 1.000 | 0 | %100 |

Model kayıt ve yeniden yükleme işlemlerinin
tahmin sonuçlarını değiştirmediği doğrulanmıştır.

Bu uyum oranı model tahmin doğruluğu değildir.

#### 4.10 Eğitim Metadata Bilgileri

Model eğitim parametrelerine ilişkin bilgiler,
zaman sınırları, sınıf ağırlıkları, özellik
listesi ve doğrulama metrikleri JSON formatında
saklanmıştır.

#### 4.11 İlgili Dosyalar

- [Model Eğitim Notebook](notebooks/03_model_training.ipynb)
- [Model Eğitim Fonksiyonları](src/train_model.py)
- [Model Eğitim Dokümantasyonu](docs/model_training.md)
- [Model Eğitim Metadata](docs/model_training_metadata.json)

Sonraki aşamada Precision, Recall, F1-Score,
Confusion Matrix ve karar eşiği optimizasyonu
gerçekleştirilecektir.

### Aşama 5 — Model Değerlendirme ve Eşik Seçimi

Bu aşamada Logistic Regression ve GBTClassifier
modellerinin performansları detaylı olarak
değerlendirilmiştir.

Kaydedilmiş modeller yeniden yüklenmiş ve
kronolojik veri grupları korunmuştur.

#### 5.1 Model Değerlendirme Stratejisi

- Eğitim veri seti: 413.088 işlem
- Doğrulama veri seti: 88.732 işlem
- Bağımsız test veri seti: 88.720 işlem

Alarm eşikleri yalnızca doğrulama veri seti
üzerinde belirlenmiştir.

Bağımsız test verisi model eğitiminde veya
eşik seçiminde kullanılmamıştır.

#### 5.2 Precision-Recall Eğrisi

![Precision-Recall Eğrisi](docs/figures/precision_recall_curve.png)

Sınıf dengesizliği nedeniyle PR-AUC metriğine
öncelik verilmiştir.

#### 5.3 Alarm Eşiği Optimizasyonu

Maksimum F1 kriterine göre her iki modelin
optimal alarm eşikleri belirlenmiştir.

| Model | Varsayılan eşik | Seçilen eşik |
|---|---:|---:|
| Logistic Regression | 0.5 | 0.712340 |
| GBTClassifier | 0.5 | 0.714778 |

![Alarm Eşiği Analizi](docs/figures/threshold_analysis.png)

GBT modelinin doğrulama verisindeki F1 skoru
0.154457 değerinden 0.203484 değerine yükselmiştir.

Yanlış alarm sayısı 19.748'den 7.327'ye düşmüştür.

Bununla birlikte Recall değeri %62,77'den
%38,64'e gerilemiştir.

Eşik seçimi yanlış alarm ve kaçırılan
dolandırıcılık işlemleri arasındaki denge
esas alınarak gerçekleştirilmiştir.

#### 5.4 Nihai Test Performansı

| Metrik | Logistic Regression | GBTClassifier |
|---|---:|---:|
| PR-AUC | 0.091206 | 0.116529 |
| ROC-AUC | 0.746366 | 0.763061 |
| Precision | 0.121765 | 0.132424 |
| Recall | 0.351212 | 0.426494 |
| F1-Score | 0.180835 | 0.202098 |
| Accuracy | 0.888999 | 0.882518 |

![Model Karşılaştırması](docs/figures/model_comparison.png)

![ROC Eğrisi](docs/figures/roc_curve.png)

GBT modeli PR-AUC, ROC-AUC, Precision, Recall
ve F1 metriklerinde Logistic Regression
modelinden daha yüksek sonuç üretmiştir.

#### 5.5 Karmaşıklık Matrisi

| Ölçüm | Logistic Regression | GBTClassifier |
|---|---:|---:|
| Doğru negatif | 77.785 | 76.977 |
| Yanlış pozitif | 7.840 | 8.648 |
| Yanlış negatif | 2.008 | 1.775 |
| Doğru pozitif | 1.087 | 1.320 |

![Karmaşıklık Matrisi](docs/figures/confusion_matrices.png)

GBT modeli bağımsız test veri setindeki
3.095 dolandırıcılık işleminin 1.320 tanesini
yakalamıştır.

#### 5.6 Seçilen Model ve Alarm Eşiği

- Ana model: GBTClassifier
- Model konumu: models/gbt_v1/
- Alarm eşiği: 0.7147783960651073
- Eşik seçim kriteri: Maximum Validation F1

Karar kuralı:

    fraud_score >= 0.7147783960651073

Streaming Pipeline aşamasında risk skoru
bu eşikle karşılaştırılarak alarm üretilecektir.

Varsayılan prediction sütunu yerine fraud
olasılık skoruna seçilen eşik uygulanmalıdır.

#### 5.7 Değerlendirme ve Sınırlılıklar

GBT modeli referans modele göre daha başarılı
olmasına rağmen yanlış alarm ve kaçırılan
dolandırıcılık sayıları halen yüksektir.

Sistem akademik bir prototip olarak
değerlendirilmektedir.

Gerçek bankacılık ortamı için ek model
optimizasyonu, maliyet odaklı eşik seçimi,
olasılık kalibrasyonu ve canlı sistem
performans testleri gerekmektedir.

#### 5.8 İlgili Dosyalar

- [Model Değerlendirme Notebook](notebooks/04_model_evaluation.ipynb)
- [Model Değerlendirme Fonksiyonları](src/evaluate_model.py)
- [Detaylı Değerlendirme Dokümantasyonu](docs/model_evaluation.md)
- [Nihai Model Sonuçları](docs/model_evaluation_results.json)
- [Alarm Eşiği Bilgileri](docs/threshold_selection.json)

### Aşama 6 — Kafka Producer (İşlem Simülatörü)

**Amaç:** IEEE-CIS test dönemindeki işlemleri gerçek zamanlı bir işlem akışı gibi Kafka'ya göndermek.

**Dosya:** [`src/producer.py`](src/producer.py)

#### 6.1 Gönderilen veri
- Yalnızca **test dönemi** (`TransactionDT > 13145590`) gönderilir: **88.720 işlem**, fraud oranı %3,49, 22.591 farklı kullanıcı.
- **Neden test dönemi?** Model bu işlemleri eğitimde hiç görmedi; canlı demodaki sonuçlar dürüst olur.
- İşlemler `TransactionDT`'ye göre sıralanır (gerçek zaman sırası korunur).
- `DeviceInfo` için işlem ve kimlik tabloları `TransactionID` üzerinden LEFT JOIN ile birleştirilir.

#### 6.2 Mesaj formatı

```json
{
  "TransactionID": 3488820,
  "TransactionDT": 13145618,
  "TransactionAmt": 35.95,
  "ProductCD": "W",
  "card1": 13530,
  "addr1": 143,
  "P_emaildomain": "gmail.com",
  "DeviceInfo": null,
  "user_id": "card:13530|addr:143",
  "isFraud": 0,
  "produced_at": 1797854079799
}
```

| Alan | Kullanım |
|---|---|
| `TransactionAmt`, `P_emaildomain`, `DeviceInfo` | Streaming özellik hesabı (`feature_state.py`) |
| `TransactionDT` | Zaman ve sıklık özellikleri |
| `ProductCD` | Model girdisi |
| `user_id` | Kullanıcı anahtarı (`features.py → add_user_key` ile aynı mantık) ve **Kafka mesaj key'i** |
| `isFraud` | Gerçek etiket — **skorlamada kullanılmaz**, yalnızca canlı değerlendirme ve dashboard için |
| `produced_at` | Gönderim zamanı (ms) — uçtan uca gecikme ölçümü için |

#### 6.3 Mesaj key'i ve partition'lar
- Key = `user_id` → Kafka key'i hash'leyerek partition seçer; **aynı kullanıcının tüm işlemleri aynı partition'a** gider.
- Kafka sıralamayı **yalnızca partition içinde** garanti eder. Özellik state'i kullanıcı bazlı tutulduğu için bu yeterlidir: her kullanıcının işlemleri kendi partition'ında doğru sırada işlenir.

#### 6.4 Teknik detaylar
- **Hız kontrolü (`--rate`):** Her işlemin gönderim anı önceden hesaplanır (`başlangıç + i / rate`); bu yöntem sabit `sleep` yerine daha kararlı bir hız sağlar.
- **`acks=all`:** Mesaj, Kafka diske yazdığını onaylamadan başarılı sayılmaz.
- **Delivery callback:** Her mesajın teslim durumu sayılır; sonunda başarılı/hatalı raporu verilir.
- **`Ctrl+C`:** Gönderim güvenli şekilde durdurulur, kuyruktaki mesajlar `flush` ile gönderilir.

| Parametre | Varsayılan | Açıklama |
|---|---|---|
| `--rate` | 50 | Saniyedeki işlem sayısı |
| `--limit` | 0 (hepsi) | Gönderilecek işlem sayısı |
| `--dry-run` | – | Göndermeden veri ve örnek mesaj kontrolü |
| `--start-dt` | 13145590 | Test döneminin başlangıcı |

#### 6.5 Doğrulama

| Test | Sonuç |
|---|---|
| `--dry-run` işlem sayısı | 88.720 (Aşama 4 test seti ile aynı) |
| 20 işlem, `--rate 5` | 20 başarılı, 0 hatalı, 4,0 sn |
| `kafka-console-consumer` | 20 mesaj okundu, key'ler ve JSON doğru |
| Partition dağılımı (20 mesaj) | P0: 7, P1: 10, P2: 3 |

**Karşılaşılan sorun:** Docker Desktop kapalıyken `failed to connect to the docker API` hatası alındı → Docker Desktop açılıp `docker compose up -d` ile servisler yeniden başlatıldı. Ayrıca 1. aşamadaki test mesajı topic'ten temizlemek için `transactions` silinip yeniden oluşturuldu.

### Aşama 7 — Cassandra ve Elasticsearch Şemaları

**Amaç:** Streaming işinin ürettiği skorlanmış işlemlerin saklanacağı yapıları tasarlamak.

**Dosyalar:** [`infra/cassandra/schema.cql`](infra/cassandra/schema.cql), [`infra/elasticsearch/transactions_template.json`](infra/elasticsearch/transactions_template.json), [`infra/init_schemas.sh`](infra/init_schemas.sh)

#### 7.1 Saklanan kayıt

| Grup | Alanlar |
|---|---|
| Kimlik | `transaction_id`, `user_id` |
| Zaman | `transaction_dt` (göreli saniye), `produced_at`, `scored_at` |
| İşlem | `amount`, `product_cd`, `card1`, `addr1`, `p_emaildomain`, `device_info` |
| Özellikler | `amount_zscore`, `txn_count_1h`, `txn_count_24h`, `time_since_last_txn`, `is_new_device`, `is_new_email_domain`, `is_unusual_hour` |
| Skor | `fraud_score` (0–1), `risk_score` (0–100), `risk_level`, `is_alert` |
| Değerlendirme | `is_fraud` (gerçek etiket), `latency_ms` |

- **Özellikler neden saklanıyor?** Bir alarmın *neden* üretildiğini açıklayabilmek için (ör. "son 1 saatte 12 işlem, yeni cihaz").
- **Zaman ekseni neden `scored_at`?** `TransactionDT` göreli bir değerdir ve gerçek bir tarihe karşılık gelmez; dashboard, işlemin sistemde skorlandığı gerçek zamana göre çizilir.

#### 7.2 Cassandra: sorguya göre tablo tasarımı

Cassandra'da önce sorgu belirlenir, tablo o sorguya göre tasarlanır (**query-driven modeling**). Her sorgu için ayrı tablo oluşturulur.

| Sorgu | Tablo | Partition key | Clustering (sıralama) |
|---|---|---|---|
| "Bu kullanıcının son N işlemi" | `transactions_by_user` | `user_id` | `transaction_dt DESC, transaction_id DESC` |
| "Bugünün alarmları, en yenisi önce" | `fraud_alerts_by_day` | `alert_date` | `scored_at DESC, transaction_id DESC` |

- **Partition key:** Verinin hangi düğümde tutulacağını belirler; aynı kullanıcının tüm işlemleri diskte yan yana durur.
- **Clustering key (DESC):** Partition içindeki sıralama; en yeni işlem en başta olduğundan "son N işlem" sorgusu yalnızca ilk N satırı okur.
- **`transaction_id` clustering key'de:** Aynı kullanıcının aynı saniyedeki iki işlemi birbirinin üzerine yazılmasın diye primary key'i benzersiz yapar.
- **`card_id` yerine `user_id`:** Producer ve özellik koduyla tutarlılık için kullanıcı anahtarı (`card1 + addr1`) partition key olarak seçildi.

**Test:** Bir kullanıcıya `transaction_dt` = 100, 300, 200 sırasıyla üç işlem yazıldı; `LIMIT 2` sorgusu **300 ve 200**'ü (en yeni iki işlem) doğru sırayla döndürdü.

#### 7.3 Elasticsearch: index template

- **Index template** (`transactions-template`): Adı `transactions-` ile başlayan her yeni index'e (ör. günlük `transactions-2026.12.21`) aynı mapping'i otomatik uygular.
- **Neden açık mapping?** Dynamic mapping alan tipini ilk gelen veriden tahmin eder; ör. ilk `fraud_score` değeri `0` gelirse alanı tam sayı (`long`) sanır.

| Tip | Kullanım | Alanlar |
|---|---|---|
| `keyword` | Tam eşleşme, filtreleme, gruplama | `user_id`, `risk_level`, `product_cd`, `p_emaildomain`, `device_info` |
| `float` / `double` | Ondalıklı sayı, ortalama, histogram | `fraud_score`, `risk_score`, `amount`, `amount_zscore` |
| `date` | Zaman ekseni | `scored_at`, `produced_at` |
| `boolean` | Evet/hayır filtresi | `is_alert` |

Ayarlar:
- `number_of_replicas: 0` → tek düğümde replika tutulamayacağı için; küme sağlığı **green**.
- `dynamic: false` → mapping'de olmayan alanlar hata vermez, kaydedilir ama indekslenmez; şema bozulmaz.
- Tarih formatı `strict_date_optional_time||epoch_millis` → hem ISO metni hem milisaniye kabul edilir.

**Test:** `fraud_score: 0` içeren bir belge yazıldı; tip yine **float** olarak atandı, index sağlığı **green**.

#### 7.4 Tek komutla kurulum
`infra/init_schemas.sh` Kafka topic'lerini, Cassandra şemasını ve ES template'ini sırayla kurar. Tüm komutlar `IF NOT EXISTS` mantığıyla yazıldığı için tekrar çalıştırılabilir.

### Aşama 8 — Streaming Skorlama İşi (Kural Tabanlı Sürüm)

**Amaç:** Kafka'dan gelen işlemleri gerçek zamanlı okuyup kullanıcı bazlı özellikleri hesaplamak, kural tabanlı risk skoru üretmek ve sonuçları Cassandra, Elasticsearch ve alarm topic'ine yazmak.

**Dosya:** [`src/streaming_job.py`](src/streaming_job.py)

#### 8.1 Mimari

```
Kafka (transactions)
   │ readStream
   ▼
from_json → event_time → withWatermark + dropDuplicatesWithinWatermark
   │
   ▼ foreachBatch (2 sn'de bir micro-batch)
   ├─ 1. İşlemler TransactionDT'ye göre sıralanır
   ├─ 2. Kullanıcı bazlı özellikler (feature_state.py → UserFeatureState)
   ├─ 3. Kural skoru → risk_score, risk_level, is_alert, triggered_rules
   ├─ 4. Cassandra: transactions_by_user + fraud_alerts_by_day
   ├─ 5. Elasticsearch: transactions-YYYY.MM.dd
   └─ 6. Kafka: fraud-alerts
   │
   ▼
checkpoints/streaming_job (Kafka offset'leri)
```

#### 8.2 Teknik kararlar

| Karar | Açıklama |
|---|---|
| **`from_json` + şema** | JSON mesajlar producer ile aynı şemaya göre tipli kolonlara çevrilir; bozuk mesajlar filtrelenir |
| **`withWatermark` + `dropDuplicatesWithinWatermark`** | Aynı `TransactionID` 1 dakika içinde tekrar gelirse atılır (Spark 3.5 özelliği) |
| **Micro-batch (`trigger = 2 sn`)** | Her 2 saniyede o aralıkta gelen işlemler topluca işlenir |
| **`foreachBatch`** | Tek micro-batch üç farklı hedefe (Cassandra, ES, Kafka) yazılır |
| **Özellik state'i driver'da** | `user_id → UserFeatureState` sözlüğü; batch hesaplamayla %100 uyumlu olduğu doğrulanmış sınıf doğrudan kullanılır |
| **Sıralama + gruplama** | İşlemler `(TransactionDT, user_id)` gruplarıyla `process_timestamp_group`'a verilir; aynı saniyedeki işlemler birbirini etkilemez |
| **Idempotent yazım** | Cassandra primary key ve ES `es.mapping.id = transaction_id` sayesinde aynı işlem tekrar yazılırsa kopya oluşmaz |
| **Checkpoint** | Spark yeniden başlatıldığında Kafka'da kaldığı offset'ten devam eder |

#### 8.3 Kural tabanlı risk skoru

| Kural | Koşul | Puan |
|---|---|---:|
| `tutar_sapmasi` | `amount_zscore ≥ 3` (geçmiş yeterliyse) | 30 |
| `yogun_islem_1s` | `txn_count_1h ≥ 3` | 25 |
| `yeni_cihaz` | `is_new_device = 1` | 15 |
| `yeni_email` | `is_new_email_domain = 1` | 15 |
| `alisilmadik_saat` | `is_unusual_hour = 1` | 15 |

- **Risk skoru** = tetiklenen kuralların puan toplamı (0–100)
- **Seviye:** Düşük (< 25), Orta (25–49), **Yüksek (≥ 50) → alarm**
- Alarm için en az iki güçlü sinyal gerekir; üç zayıf davranış sinyali (45) tek başına alarm üretmez.
- Tetiklenen kurallar `triggered_rules` alanında saklanır → **açıklanabilirlik**.
- Eşikler sezgiseldir (doğrulanmamış); model sürümünde alarm kararı doğrulanmış model eşiğine geçecektir.

#### 8.4 Uçtan uca test (1000 işlem, 50 işlem/sn)

| Kontrol | Sonuç |
|---|---|
| Gönderilen işlem | 1000 (646 farklı kullanıcı, %3,4 fraud) |
| Cassandra `transactions_by_user` | 1000 |
| Elasticsearch belge sayısı | 1000 |
| Risk seviyeleri | Düşük 930 · Orta 65 · Yüksek 5 |
| Tetiklenen kurallar | yeni_email 73 · yogun_islem_1s 42 · alisilmadik_saat 38 · tutar_sapmasi 28 |
| Alarm (Cassandra + `fraud-alerts`) | 5 |
| Ortalama uçtan uca gecikme | 1263 ms |

**Değerlendirme:**
- **Gecikme:** 2 sn'lik trigger nedeniyle işlem ortalama ~1 sn sıra bekler; kalan ~0,3 sn işleme ve yazma süresidir.
- **Kurallar tek başına yetersiz:** 5 alarmın 5'i yanlış alarm, gerçek fraud işlemlerinin hiçbiri yakalanamadı → model entegrasyonu için gerekçe (kural tabanlı sürüm = baseline).
- **Soğuk başlangıç:** Kullanıcıların çoğunun geçmişi henüz boş olduğundan geçmişe dayalı kurallar sınırlı çalışır; `yeni_cihaz` kuralı `DeviceInfo`'nun ~%80 eksik olması nedeniyle hiç tetiklenmedi.

#### 8.5 Karşılaşılan sorunlar
- `Ignoring non-Spark config property: es.nodes` → Spark, `spark.` ile başlamayan ayarları yok sayar; Elasticsearch ayarları `spark.es.*` önekiyle verildi.

#### 8.6 Kısıtlar
- **State driver belleğinde:** Spark yeniden başlatılırsa kullanıcı geçmişleri sıfırlanır (checkpoint yalnızca Kafka offset'lerini saklar). Üretim ortamında `applyInPandasWithState` gibi Spark'ın kendi state yönetimi veya Cassandra'dan profil okuma kullanılmalıdır.
- **Tek driver:** Tüm özellik hesabı driver'da yapılır; çok yüksek hacimde ölçeklenmez.

### Aşama 9 — Streaming'e MLlib Modelinin Entegrasyonu

**Amaç:** Arkadaşımızın eğittiği GBT modelini (`models/gbt_v1`) streaming işine ekleyip her işlem için model olasılığı ve hibrit risk skoru üretmek.

**Dosya:** [`src/streaming_job.py`](src/streaming_job.py) (Sürüm 2)

#### 9.1 Modelin yüklenmesi
- Model Spark başlarken **bir kez** `PipelineModel.load()` ile yüklenir; her batch'te yeniden yüklenmez.
- Modelin beklediği kolonlar `docs/model_training_metadata.json` dosyasından **otomatik** okunur: 15 sayısal özellik + `ProductCD`.
- Model ve metadata yolu parametredir → yeni model için kod değişmez:
  ```bash
  python src/streaming_job.py --model models/gbt_v2 --metadata docs/model_training_metadata_v2.json
  ```
- Model olasılığı, `probability` vektörünün fraud sınıfına ait ikinci elemanından alınır (`fraud_score`, 0–1).

#### 9.2 Hibrit risk skoru

```
risk_score = 0,8 × (fraud_score × 100) + 0,2 × kural_skoru     (0–100)
```

| Seviye | Koşul |
|---|---|
| Düşük | risk < 40 |
| Orta | 40 ≤ risk < 70 |
| **Yüksek (alarm)** | `fraud_score ≥ 0,7148` **veya** risk ≥ 70 |

#### 9.3 Alarm kuralı neden değiştirildi?
İlk denemede alarm yalnızca `risk ≥ 70` ile verildi. 1000 işlemde **hiç alarm üretilmedi**:
- En yüksek model skoru 0,846 → formülde `0,8 × 84,6 = 67,7` puan; kurallar eklense de 70'e nadiren ulaşılıyor.
- Formül, modelin doğrulama verisinde seçilen eşiğinden (0,7148) çok daha katı.

Bu nedenle alarm kararı, Aşama 5'te **doğrulama verisinde maksimum F1 ile seçilen model eşiğine** bağlandı. Hibrit risk skoru korunarak işlemleri sıralamak ve dashboard'da göstermek için kullanılır.

#### 9.4 Uçtan uca test (1000 işlem, 50 işlem/sn, 34 gerçek fraud)

| Ölçüt | Kural tabanlı (Aşama 8) | Formül (risk ≥ 70) | **Model eşiği (son hâl)** |
|---|---:|---:|---:|
| Alarm | 5 | 0 | **57** |
| Doğru alarm | 0 | 0 | **14** |
| Precision | %0 | – | **%24,6** |
| Recall | %0 | %0 | **%41,2** |

- Seviye dağılımı: Düşük 782 · Orta 161 · Yüksek 57
- Ortalama uçtan uca gecikme: ~1,3 sn
- **Streaming'deki recall (%41,2), offline test sonucuyla (%42,6) neredeyse aynı** → özelliklerin streaming'de batch ile tutarlı hesaplandığını doğrular.
- 1000 işlemlik örnek küçük olduğundan precision'daki fark (%24,6 – offline %13,2) tesadüfi olabilir.

#### 9.5 Karşılaşılan sorun
- `ModuleNotFoundError: No module named 'distutils'` → Python 3.12+ sürümlerinde `distutils` kaldırıldı; `pyspark.ml` hâlâ kullandığı için `setuptools` paketi kuruldu ve `requirements.txt`'ye eklendi.

### Aşama 10 — Alarm Tüketicisi

**Amaç:** Streaming işinin `fraud-alerts` topic'ine yazdığı yüksek riskli işlemleri dinleyip güvenlik ekibine göstermek ve kaydetmek.

**Dosya:** [`src/alert_consumer.py`](src/alert_consumer.py)

#### 10.1 Çalışma şekli
- `fraud-alerts` topic'ini Kafka consumer olarak dinler (`group.id = alert-consumer`).
- Her alarmı **konsola** okunaklı bir satır olarak yazar:
  ```
  [ALARM #37] islem=3489068 | kullanici=card:12695|addr:325 | tutar=150.00 | model=0.846 | risk=67.7 | kurallar: - | etiket: GERCEK FRAUD
  ```
- Her alarmı **`logs/alerts.log`** dosyasına JSON satırı olarak kaydeder (alındığı zaman `received_at` eklenir). Log klasörü `.gitignore`'dadır.
- `Ctrl+C` ile durdurulduğunda toplam alarm ve gerçek fraud sayısını raporlar.

| Parametre | Açıklama |
|---|---|
| (varsayılan) | Yalnızca yeni gelen alarmları okur |
| `--from-beginning` | Topic'teki tüm alarmları baştan okur (yeni consumer grubu ile) |

#### 10.2 Consumer grubu
Kafka, her consumer grubunun hangi mesaja kadar okuduğunu (offset) `__consumer_offsets` topic'inde saklar. Tüketici yeniden başlatıldığında kaldığı yerden devam eder; aynı alarm iki kez gösterilmez.

#### 10.3 Test
Topic'teki 62 alarmın tamamı okundu (5'i kural tabanlı sürümden, 57'si model sürümünden).

**Gözlemler:**
- Alarmların büyük kısmı `txn:...` anahtarlı, yani **adres bilgisi (`addr1`) eksik** işlemler; model eksik adres bilgisini risk göstergesi olarak öğrenmiştir.
- Alarm #37–#40: dört farklı kart, aynı adres (325), aynı tutar (150,00), art arda işlem numaraları — dördü de gerçek fraud. **Kart deneme (card testing)** saldırısına benzeyen bu örüntü model tarafından yakalanmıştır.

#### 10.4 Opsiyonel geliştirmeler (yapılmadı)
- E-posta / Telegram bildirimi
- .NET arayüzünde alarmların gösterilmesi


### Aşama 11 — Kibana Dashboard

**Amaç:** Elasticsearch'e yazılan skorlanmış işlemleri canlı izlemek için bir dashboard hazırlamak.

**Dosya:** [`infra/kibana/dashboard.ndjson`](infra/kibana/dashboard.ndjson) · **Adres:** http://localhost:5601 → Dashboards → *Dolandiricilik Izleme*

#### 11.1 Data view
- `transactions-*` index'leri için **Islemler** data view'ı oluşturuldu; zaman alanı `scored_at`.
- Tüm grafikler bu data view üzerine kuruludur.

#### 11.2 Paneller

| Panel | Tip | Ne gösterir? |
|---|---|---|
| **Dakika başına işlem sayısı** | Bar (zaman ekseni, 1 dk) | Sisteme gelen işlem hacmi (50 işlem/sn → ~3000/dk) |
| **Risk skoru dağılımı** | Histogram | İşlemlerin çoğu düşük riskli (10–35); 62–63 civarındaki tepe, adres bilgisi eksik (`txn:...`) işlemlere model tarafından verilen ~0,78 skoru yansıtır |
| **Son yüksek riskli işlemler** | Tablo (`is_alert : true`) | En yeni alarm en üstte; tutar, model skoru, risk skoru, tetiklenen kurallar ve gerçek etiket |
| **Fraud oranı (zaman serisi)** | Çizgi (10 sn) | **Alarm oranı** `count(is_alert:true) / count() × 100` ve **gerçek fraud oranı** `count(is_fraud:1) / count() × 100` |

#### 11.3 Test (6000 işlem, 50 işlem/sn, ~2 dk)
- Toplam 6000 işlem, 414 alarm.
- Alarm oranı %6–11, gerçek fraud oranı %1–6 aralığında dalgalandı. Alarm oranının gerçek orandan yüksek olması, sistemin yanlış alarm da ürettiğini (precision < %100) gösterir.

#### 11.4 Dashboard'u başka bilgisayara kurma
```bash
curl -s -X POST "localhost:5601/api/saved_objects/_import?overwrite=true" \
  -H "kbn-xsrf: true" --form file=@infra/kibana/dashboard.ndjson
```
Çıktıda `"success":true` görünmelidir.

### Aşama 12 — GBT v3 ile uçtan uca doğrulama

**Amaç** — GBT v3 modelini gerçek zamanlı işlem akışına eklemek ve aynı işlemlerin Kafka, Spark, Cassandra, Elasticsearch ve Kibana'daki sonuçlarını karşılaştırmak.

**Dosyalar** — [Producer](src/producer.py) · [Mesaj şeması](src/stream_contract.py) · [Davranışsal özellikler](src/feature_state.py) · [Streaming işi](src/streaming_job.py) · [Çalıştırma rehberi](docs/streaming_v3.md)

#### 12.1 Modelin işlem akışına eklenmesi

- GBT v1 varsayılan sürüm olarak korundu. GBT v3 için hem producer hem de streaming işi `--version v3` ile çalıştırıldı. İşlemler `transactions-v3` Kafka konusuna gönderildi.
- GBT v3, 49 sayısal ve 12 kategorik özellik kullanır. [Doğrulama betiği](src/check_stream_v3.py) ile ilk 1.000 test işleminde 15 davranışsal özelliğin ve model skorlarının toplu hesaplamayla eşleştiği doğrulandı.
- Model skoru `0.8509116312741564` eşiğine ulaştığında veya hibrit risk skoru en az 70 olduğunda sistem alarm üretir. Örneğin `3488883` numaralı işlemde risk skoru 68,36 iken model skoru 0,854481 olduğu için alarm üretildi.

#### 12.2 Uçtan uca test

26 Aralık 2026'da Spark ve alarm tüketicisi başlatıldıktan sonra 90 farklı kullanıcıya ait 100 işlem, saniyede 5 işlem hızında gönderildi.

```bash
python src/producer.py --version v3 --limit 100 --rate 5
```

| Kontrol noktası | Gözlenen sonuç |
|---|---|
| Kafka producer | 20 saniyede 100 başarılı gönderim, 0 hata |
| Cassandra | `transactions_by_user` tablosunda 100 işlem, `fraud_alerts_by_day` tablosunda 5 alarm |
| Elasticsearch | `transactions-*` içinde 100 belge, `is_alert: true` filtresiyle 5 belge |
| Kafka alarm tüketicisi | `fraud-alerts` üzerinden 5 alarm |
| Kibana | 100 işlem, 5 alarm ve 5 gerçek dolandırıcılık |

#### 12.3 Alarm kararlarının değerlendirilmesi

| Hibrit karar | Gerçek dolandırıcılık | Normal işlem |
|---|---:|---:|
| Alarm | 3 | 2 |
| Alarm yok | 2 | 93 |

Sistem 5 dolandırıcılığın 3'ünü yakaladı ve 2 normal işlem için yanlış alarm verdi. Bu örneklemde precision, recall ve F1 %60, doğruluk %96 oldu. Gönderimden skorlamaya ortalama gecikme 4.706,79 ms ölçüldü. Depolama ve ekran yenileme süresi bu değere dahil edilmedi.

88.720 işlem üzerindeki model değerlendirmesi [model iyileştirme raporunda](docs/model_improvement.md) yer alır.

#### 12.4 Kibana dashboard'unun genişletilmesi

[Gerçek Zamanlı Dolandırıcılık Tespiti — GBT v3](infra/kibana/dashboard_v3.ndjson) dashboard'u 11 bilgi kartı ve 6 görselleştirmeyle dışa aktarıldı.

| Paneller | Gösterilen bilgiler |
|---|---|
| 6 işlem ve alarm kartı | Toplam işlem, toplam alarm, doğru alarm, yanlış alarm, kaçırılan ve gerçek dolandırıcılık sayıları |
| 5 performans kartı | Precision, recall, F1, doğruluk ve ortalama gecikme |
| 3 dağılım grafiği | Risk seviyesi, gerçek etikete göre model skoru ve hibrit risk skoru |
| 2 zaman grafiği ve 1 tablo | İşlem sayısı, alarm ve gerçek dolandırıcılık oranları, son yüksek riskli işlemler |

Test verilerini yeniden görüntülemek için Kibana'da 26 Aralık 2026 günü Türkiye saatiyle 20.10–20.12 aralığı seçilir. Bu örnekte 85 işlem düşük, 10 işlem orta ve 5 işlem yüksek riskli olarak sınıflandırıldı.

### Aşama 13 — GBT v3 skorlama performansı

**Amaç** — Gönderim hızı ve Spark tetikleme aralığı değiştiğinde skorlama gecikmesini, etkin işlem hızını, kaynak kullanımını ve alarm kararlarının tutarlılığını ölçmek.

**Dosyalar** — [Deney betiği](src/benchmark_v3.py) · [Birim testleri](tests/test_benchmark_v3.py) · [Performans raporu](docs/performance/README.md) · [Ölçümler (CSV)](docs/performance/comparison.csv)

#### 13.1 Deney düzeni

Kafka ve Spark Structured Streaming `local[2]` ile iki deney grubu çalıştırıldı. Her çalıştırmada ilk 100 ısınma işlemi ölçüm dışında tutuldu. Her hız için ayrı Kafka konusu ve checkpoint kullanıldı.

| Koşu başına işlem | Hedef hızlar (işlem/sn) | Tetikleme aralıkları | Koşu sayısı |
|---:|---|---|---:|
| 1.000 | 5, 10, 25, 50, 100 | 5 sn ve 2 sn | 10 |
| 5.000 | 50, 100 | 5 sn ve 2 sn | 4 |

Aynı işlemler farklı ayarlarda tekrar kullanılarak **14 koşuda 30.000 skorlama** yapıldı. Ölçüm mesajın oluşturulmasıyla başladı ve skorlamayla sona erdi. Cassandra, Elasticsearch, alarm yayını ve Kibana bu deneylerin kapsamı dışında tutuldu.

#### 13.2 Deneyleri çalıştırma

[GBT v3 kurulumunu](docs/streaming_v3.md) tamamladıktan sonra Kafka açıkken proje kökünde çalıştırın.

```bash
for t in 5 2; do
  python src/benchmark_v3.py --limit 1000 --rates 5 10 25 50 100 --trigger "$t" || break
  python src/benchmark_v3.py --limit 5000 --rates 50 100 --trigger "$t" || break
done
```

Her çalıştırma `docs/performance/` altında ayrı bir klasöre `results.csv`, `report.md` ve `performance.png` yazar.

#### 13.3 Gecikme ve kaynak kullanımı

1.000 işlemlik koşularda beş hızın ortalama gecikmesi 3,761 sn'den 2,056 sn'ye düştü. Daha uzun koşularda elde edilen sonuçlar aşağıdaki tabloda yer alır.

| Hedef (işlem/sn) | Tetikleme | Etkin hız (işlem/sn) | Ortalama (ms) | P95 (ms) | Ortalama CPU |
|---:|---:|---:|---:|---:|---:|
| 50 | 5 sn | 49,09 | 3.445,01 | 5.697,05 | %24,4 |
| 50 | 2 sn | 49,15 | 1.851,74 | 2.758,05 | %48,5 |
| 100 | 5 sn | 96,49 | 3.447,14 | 5.696,05 | %26,0 |
| 100 | 2 sn | 96,06 | 1.836,58 | 2.748,05 | %40,9 |

![5.000 işlemlik koşularda ortalama gecikme, P95 ve CPU kullanımı](docs/performance/comparison.png)

- **Gecikme** — 5.000 işlemlik koşularda tetikleme aralığı 5 saniyeden 2 saniyeye indirildiğinde iki hızın ortalama gecikmesi 3,446 sn'den 1,844 sn'ye düştü (**%46,49 azalma**).
- **P95** — 100 işlem/sn hedefinde 2 saniyelik tetiklemeyle işlemlerin %95'i yaklaşık 2,75 saniye içinde skorlandı.
- **Etkin hız** — İlk gönderimden son skora kadar geçen süre kullanıldı. 100 işlem/sn hedefinde iki ayar arasındaki fark 0,43 işlem/sn oldu.
- **Kaynak kullanımı** — Daha sık tetikleme iki hızda da CPU kullanımını artırdı. CPU ve bellek ölçümleri Python ve Spark JVM süreçlerini kapsadı. Kafka bu ölçümlere dahil edilmedi.

#### 13.4 Veri bütünlüğü ve alarm kararları

Tüm koşularda Kafka onay sayısı beklenen kayıt sayısıyla eşleşti. Spark tekilleştirmesinden sonra eksik veya mükerrer kayıt görülmedi. Her çalıştırmada hız değiştiğinde ilk hızdaki alarm kararları korundu. İki tetikleme ayarı arasında toplu karar sayıları karşılaştırıldı.

5.000 işlemlik örneklemde 143 dolandırıcılığın 54'ü yakalandı, 89'u kaçırıldı. Sistem 43 yanlış alarm üretti. Doğruluk %97,36 iken recall %37,76 oldu. Bu nedenle dolandırıcılık tespitini değerlendirirken kaçırılan işlem sayısı da dikkate alınmalıdır.

#### 13.5 Zamanlama uyarıları ve sınırlılıklar

2 saniyelik tetiklemede Spark iki kez zamanlama uyarısı verdi. Bir grup 2.095 ms, diğeri 2.137 ms sürdü. Spark tüm grubun süresini ölçerken `slow_batches` yalnızca skorlama fonksiyonunu izlediği için bu sayaç sıfır kaldı.

Gecikmenin öncelikli olduğu yerel denemelerde 2 saniyelik tetikleme tercih edilebilir. Her ayar bir kez denendi. Sürekli işlem kapasitesini belirlemek için daha uzun ve tekrarlı testler gerekir.

#### 13.6 Kafka'dan Elasticsearch'e uçtan uca ölçüm (Issue #14)

[Uçtan uca deney betiği](src/benchmark_e2e.py) ayrı Kafka konuları ve Elasticsearch indeksleriyle 10, 100 ve 500 işlem/sn hedeflerini dener. Java 17, Python ortamı, GBT v3 modeli ve IEEE-CIS kaynakları için [kurulum rehberine](docs/streaming_v3.md) bakın.

```bash
docker compose -f infra/docker-compose.yml up -d kafka elasticsearch
# Kafka ve Elasticsearch hazır olduğunda
python src/benchmark_e2e.py
```

Kafka broker yazımından Elasticsearch arama doğrulamasına kadar geçen süre, 13.3'teki skorlama ölçümünden ayrı raporlanır. Deney Cassandra ve alarm yayını adımlarını atlar. Betik ilk çalışmada `docs/performance.md` oluşturur. Dosya varsa yeni raporu ilgili checkpoint dizinine yazar. Terminaldeki Spark UI adresini açın. Structured Streaming sekmesinde tamamlanan her hızın Batch Duration grafiğini raporla karşılaştırıp kaydedin. Enter ile oturumu kapatın.

27 Aralık 2026 tarihli üç koşuda Kafka'nın onayladığı 7.200 kaydın tamamı Elasticsearch'te doğrulandı. 500 işlem/sn hedefinde gönderim hızı 499,96 işlem/sn, etkin hız 382,53 işlem/sn ve ortalama gecikme 2,69 sn oldu. [Sonuç tablosu ve Spark UI grafikleri](docs/performance.md)

## Ekip

| Üye | Sorumluluk |
|---|---|
| Berre Yılmaz | Veri seti, altyapı, Kafka, streaming, depolama, alarm tüketicisi, dashboard |
| Eda Hazar | Keşifsel veri analizi, özellik mühendisliği, model eğitimi, değerlendirme ve iyileştirme |