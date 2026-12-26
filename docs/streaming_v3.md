# GBT v3 ile işlem simülasyonu

Proje kökünde çalışın. Python ortamını ve Java 17'yi etkinleştirin.
Ayrı terminallerde aynı ortamı hazırlayın.

```bash
source venv/bin/activate
export JAVA_HOME=$(/usr/libexec/java_home -v 17)
export PATH="$JAVA_HOME/bin:$PATH"
python tests/test_v3_stream.py
python src/producer.py --version v3 --dry-run --limit 10
python src/check_stream_v3.py --limit 1000
```

Son kontrol yerel models/gbt_v3, data/raw/ieee altındaki train_transaction.csv ve
train_identity.csv ile data/processed/ieee_features.parquet gerektirir.
Modeli eğitmez. 501.820 geçmiş işlemi okuyarak kullanıcı durumlarını hazırlar.
Test döneminin başındaki 1.000 işlemi JSON olarak Spark'a verir, 15 hesaplanan
özelliği Parquet ile ve skorları aynı modelin Parquet + ham veri skorlarıyla
karşılaştırır. Kural karşılaştırması için tek başına 70 puanı referans alır.
Örneklemden tam test sonuçları çıkarılmamalıdır.

## Yalnızca Kafka ile deneme

Docker belleğini kontrol edin. Spark oturumlarının gereksiz olanlarını kapatın.
İlk Spark çalıştırmasında bağlayıcılar indirilir. Kafka hazır olana kadar bekleyin.

```bash
docker stats --no-stream
docker compose -f infra/docker-compose.yml up -d kafka
docker exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --list
bash infra/create_topics.sh
docker exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --describe --topic transactions-v3
python src/streaming_job.py --version v3 --preview --checkpoint checkpoints/v3_trial01
```

İlk terminalde “Streaming basladi” göründükten sonra ikinci terminalde çalıştırın.

```bash
python src/producer.py --version v3 --limit 100 --rate 5
```

100 başarılı gönderim, sıfır hata ve Spark tarafında toplam 100 işlem beklenir.
Alarm sayısı sıfır olabilir. Önizleme Kafka girişine mesaj yazar. Skorlama
sonuçlarını Cassandra, Elasticsearch veya fraud-alerts hedefine yazmaz.
Ctrl+C ile durdurun. Yeni denemede yeni checkpoint adı kullanın.

## Tam akış

Tam akış mevcut Cassandra tablolarına, transactions-* indekslerine ve
fraud-alerts konusuna yazar. Önceki sonuçlar aynı anahtarlarda güncellenebilir,
alarmlar tekrarlanabilir. Ayrı test ortamında veya yalnızca bu projenin boş
hedeflerinde çalıştırın. Geçmiş sonuçları ayırmak için koşu zaman aralığını kaydedin.
V1 ve v3 tüketicilerini aynı hedeflerde eş zamanlı çalıştırmayın.

```bash
docker compose -f infra/docker-compose.yml up -d kafka cassandra elasticsearch
docker exec cassandra cqlsh -e "DESCRIBE KEYSPACES"
curl -fsS localhost:9200
bash infra/create_topics.sh
docker exec -i cassandra cqlsh < infra/cassandra/schema.cql
bash infra/elasticsearch/create_template.sh
python src/streaming_job.py --version v3 --trigger 5 --checkpoint "checkpoints/v3_full_$(date +%s)"
```

Servisler hazır olmadan şema betiğini çalıştırmayın.
İkinci terminalde tüketiciyi başlatın. Gruba katılması için bekleyin.

```bash
python src/alert_consumer.py --group v3-full01 --log /tmp/v3-full01.log
```

Üçüncü terminalde yeni bir oynatım başlatın.

```bash
python src/producer.py --version v3 --limit 100 --rate 5
```

Ölçüm sonunda son batch'in tamamlanmasını bekleyin. Örnek kontroller için
test verisinden bir işlem kimliği seçin. Cassandra kayıtları, Spark işlem sayısı,
alarm tüketicisi ve ES sonuçlarını aynı koşu için karşılaştırın.

```bash
docker exec cassandra cqlsh -e "SELECT transaction_id, fraud_score, is_alert FROM fraud.transactions_by_user LIMIT 5"
curl -fsS 'localhost:9200/transactions-*/_search?size=5&sort=scored_at:desc'
```

## Kibana ile sonuçları görüntüleme

8 GB bellekli bilgisayarda son kayıtları doğruladıktan sonra Spark ve alarm tüketicisini Ctrl+C ile durdurun.
Bellek açmak için bu projeye ait Kafka ve Cassandra servislerini durdurabilirsiniz.
Elasticsearch açık kalmalıdır.

```bash
docker compose -f infra/docker-compose.yml stop kafka cassandra
docker compose -f infra/docker-compose.yml up -d kibana
curl -fsS http://localhost:5601/api/status
```

Kibana hazır olduğunda yeni bir kurulumda aşağıdaki komutla V3 panelini içe aktarın.

```bash
curl -fsS -X POST http://localhost:5601/api/saved_objects/_import \
  -H 'kbn-xsrf: true' -F file=@infra/kibana/dashboard_v3.ndjson
```

Yanıtta `"success":true` değerini kontrol edin. Mevcut nesnelerle çakışma varsa Kibana Saved Objects üzerinden ilgili kayıtları inceleyin.
V1 dashboard’u `infra/kibana/dashboard.ndjson` dosyasında korunur.
V3 dosyası 11 kart ve 6 görselleştirme içerir. İşlem kayıtlarını içermez.
`scored_at` zaman aralığını kendi denemenize göre ayarlayın ve geçici risk filtrelerini temizleyin.
Aynı hedeflere farklı sürümler yazdıysa tarih aralığının yalnızca ilgili denemeyi kapsadığını kontrol edin.

## Sürüm ve sınırlar

- Sürüm belirtilmezse v1, transactions ve önceki checkpoint kullanılır.
  V3 için iki komutta da --version v3 gereklidir. V3 giriş konusu transactions-v3.
- V3, 15 geçmiş özelliği ile 34 sayısal ve ProductCD dahil 12 kategorik alan alır.
  Açık null değerleri pipeline işler. Eksik anahtarlar kontrol edilir.
  isFraud yalnızca simülasyon değerlendirmesinde kullanılır.
- Model eşiği docs/model_training_metadata_v3.json içindeki threshold alanıdır.
  Alarm, model skoru eşiği geçtiğinde veya eşit olduğunda ya da yuvarlanmış
  hibrit risk en az 70 olduğunda oluşur. Hibrit risk = 80 × skor + 0,2 × kural.
- Kafka anahtarı user_id olmalıdır. Aynı saniyedeki işlemler batch sınırında
  da birbirinin geçmişine girmez. Kullanıcı bazında geriye giden zaman hata verir.
- Bu bir yerel tekrar oynatma uygulamasıdır. Python kullanıcı geçmişi driver
  belleğindedir. Spark checkpoint'i Python geçmişini geri getirmez. V3 bu yüzden
  var olan bir checkpoint ile devam etmez. Yeni checkpoint seçin, latest ile
  önce tüketiciyi başlatın ve test dönemini baştan tek seferde üretin.
  Önizleme checkpoint adına otomatik olarak _preview eklenir.
  Aynı konuya birden çok oynatım yapıldıysa earliest kullanmayın.
- Gerçek zamanlı canlı banka verisinde anonim C/D değişkenlerinin
  erişilebilirliği doğrulanmamıştır. Bu uygulama IEEE-CIS simülasyonudur.
