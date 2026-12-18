
# Özellik Mühendisliği (Feature Engineering)

## 1. Amaç

Bu aşamada finansal işlemlerin tutar, sıklık ve davranış
özelliklerinden yararlanılarak dolandırıcılık tespit
modelinde kullanılabilecek sayısal özellikler üretilmiştir.

Özelliklerin hem toplu veri işleme (batch) hem de
gerçek zamanlı veri işleme (streaming) ortamlarında
hesaplanabilecek şekilde tasarlanması hedeflenmiştir.

- GitHub Issue: #5
- Notebook: `notebooks/02_feature_engineering.ipynb`
- Batch hesaplamaları: `src/features.py`
- Streaming state mekanizması: `src/feature_state.py`
- Çıktı: `data/processed/ieee_features.parquet`

## 2. Veri Seti

IEEE-CIS Fraud Detection veri setinin Transaction ve
Identity tabloları TransactionID üzerinden LEFT JOIN
yöntemiyle birleştirilmiştir.

| Ölçüm | Değer |
|---|---:|
| Toplam işlem | 590.540 |
| Normal işlem | 569.877 |
| Dolandırıcılık işlemi | 20.663 |
| Dolandırıcılık oranı | %3,499 |
| Üretilen model özelliği | 15 |
| Nihai veri seti sütun sayısı | 20 |

Credit Card Fraud veri setinde kullanıcıya ait
tanımlayıcı, e-posta ve cihaz bilgileri bulunmadığından
bu aşamadaki kullanıcı geçmişine dayalı özellik
mühendisliği IEEE-CIS üzerinde gerçekleştirilmiştir.

## 3. Kullanıcı Anahtarının Oluşturulması

IEEE-CIS veri setinde doğrudan bir kullanıcı kimliği
bulunmadığından card1 ve addr1 sütunları birleştirilerek
yaklaşık bir kullanıcı anahtarı oluşturulmuştur.

Örnek:

    card:13926|addr:315

card1 veya addr1 bilgisi eksik ya da geçersiz olduğunda
TransactionID kullanılarak işleme özel geçici anahtar
oluşturulmuştur.

Örnek:

    txn:2987000

| Ölçüm | İşlem veya anahtar sayısı |
|---|---:|
| Toplam işlem | 590.540 |
| Geçerli kullanıcı anahtarına sahip işlem | 524.834 |
| Geçici anahtara sahip işlem | 65.706 |
| Benzersiz toplam anahtar | 103.237 |
| Eksik anahtar | 0 |

Bu yaklaşım eksik kullanıcı bilgilerinin yanlışlıkla
ortak bir kullanıcı geçmişinde birleştirilmesini önler.

Oluşturulan anahtar gerçek bir müşteri kimliği değildir.
Birden fazla müşteri aynı anahtarı paylaşabilir veya
aynı müşteri farklı anahtarlarla temsil edilebilir.

## 4. Özellik Listesi

### 4.1. Tutar Özellikleri

| Özellik | Hesaplama mantığı |
|---|---|
| log_amount | log10(1 + TransactionAmt) |
| amount_zscore | Mevcut tutarın geçmiş kullanıcı ortalamasından standart sapma cinsinden farkı |
| amount_history_ready | Z-skor hesaplaması için yeterli geçmiş olup olmadığı |

Logaritmik dönüşüm, yüksek işlem tutarlarının etkisini
azaltmak ve dağılımın çarpıklığını azaltmak için
uygulanmıştır.

Z-skor formülü:

    z = (x - μ) / σ

- x: Mevcut işlem tutarı
- μ: Önceki işlem tutarlarının ortalaması
- σ: Önceki işlem tutarlarının popülasyon standart sapması

En az iki geçmiş işlem ve sıfırdan büyük standart
sapma bulunması gerekmektedir.

Yetersiz geçmiş durumunda amount_zscore = 0 ve
amount_history_ready = 0 olarak belirlenmiştir.

Streaming ortamında ortalama ve varyans,
Welford algoritması ile güncellenmektedir.

### 4.2. Sıklık Özellikleri

| Özellik | Hesaplama mantığı |
|---|---|
| txn_count_1h | Son 3600 saniyedeki geçmiş işlem sayısı |
| txn_count_24h | Son 86400 saniyedeki geçmiş işlem sayısı |
| time_since_last_txn | Son işlemden itibaren geçen süre (saniye) |
| has_previous_txn | Kullanıcının geçmiş işlemi olup olmadığı |

Mevcut işlem zamanı t olmak üzere zaman pencereleri:

    Son 1 saat:  [t - 3600, t - 1]
    Son 24 saat: [t - 86400, t - 1]

Mevcut işlem ve aynı zaman damgasındaki diğer işlemler
geçmiş işlem sayılarına dahil edilmemektedir.

İlk işlemde time_since_last_txn = -1 ve
has_previous_txn = 0 olarak belirlenmiştir.

Streaming ortamında işlem zamanları deque veri yapısı
kullanılarak kayan zaman pencereleri içerisinde
saklanmaktadır.

### 4.3. Davranışsal Özellikler

| Özellik | Hesaplama mantığı |
|---|---|
| is_new_email_domain | Daha önce görülmemiş e-posta domaini |
| is_new_device | Daha önce görülmemiş DeviceInfo değeri |
| is_unusual_hour | Kullanıcının daha önce işlem yapmadığı göreli saat |
| email_missing | E-posta bilgisinin eksik olması |
| device_missing | Cihaz bilgisinin eksik olması |
| email_history_ready | E-posta davranışının değerlendirilebilir olması |
| device_history_ready | Cihaz davranışının değerlendirilebilir olması |
| hour_history_ready | En az beş geçmiş işlemin bulunması |

E-posta bilgisi için P_emaildomain, cihaz bilgisi
için DeviceInfo sütunu kullanılmıştır.

Metinsel değerler küçük harfe dönüştürülmüş,
başındaki ve sonundaki boşluklar temizlenmiştir.

Boş, null ve nan değerleri eksik kabul edilmiştir.

Yeni e-posta ve yeni cihaz özellikleri yalnızca mevcut
bilgi ve karşılaştırılabilir geçmiş bilgi bulunduğunda
değerlendirilmektedir.

Alışılmadık saat özelliği için en az beş geçmiş işlem
bulunması ve mevcut göreli saatin geçmişteki işlemler
arasında görülmemiş olması gerekmektedir.

Göreli saat hesabı:

    hour = floor(TransactionDT / 3600) mod 24

TransactionDT göreli zaman bilgisidir. Bu nedenle
hesaplanan saatler gerçek yerel saat olarak
yorumlanmamalıdır.

Bu davranışsal özellikler tek başına dolandırıcılık
kanıtı değildir.

## 5. Veri Sızıntısının Önlenmesi

Geçmişe dayalı özellikler hesaplanırken yalnızca
mevcut işlemden daha eski zaman damgasına sahip
işlemler kullanılmıştır.

- Gelecekte gerçekleşen işlemler kullanılmamıştır.
- Mevcut işlem kendi geçmişine dahil edilmemiştir.
- Aynı saniyedeki işlemler birbirini etkilememektedir.
- isFraud etiketi özellik hesaplamalarında kullanılmamıştır.
- Kullanıcı geçmişleri birbirinden ayrı tutulmuştur.

Model eğitimi aşamasında kronolojik veri ayrımı
uygulanmalı, öğrenilen dönüşümler ve model ayarları
test verisi üzerinde belirlenmemelidir.

## 6. Batch ve Streaming Hesaplama Mimarisi

Batch hesaplamalarında PySpark Window fonksiyonları
kullanılmıştır.

Streaming uyumlu referans mekanizmada her kullanıcı
için bağımsız bir UserFeatureState oluşturulmaktadır.

| Geçmiş bilgisi | Kullanılan yöntem |
|---|---|
| Tutar ortalaması ve varyansı | Welford algoritması |
| Son 1 ve 24 saat işlemleri | deque |
| Son işlem zamanı | Son zaman damgası |
| E-posta geçmişi | set |
| Cihaz geçmişi | set |
| Saat alışkanlıkları | 24 elemanlı sayaç listesi |

Aynı saniyedeki işlemler önce mevcut geçmiş kullanılarak
değerlendirilmekte, ardından geçmiş güncellenmektedir.

Bu aşamada sıralı işlem replay mekanizması test
edilmiştir. Canlı Kafka entegrasyonu henüz
gerçekleştirilmemiştir.

Canlı streaming aşamasında olay zamanı yönetimi,
gecikmeli kayıtlar, tekrar eden işlemler, aynı saniyedeki
kayıtların gruplanması, state kalıcılığı ve state
belleğinin yönetilmesi ele alınmalıdır.

Gerekli e-posta ve cihaz bilgilerinin tahmin anında
erişilebilir olması gerekmektedir.

## 7. Özellik Mühendisliği Sonuçları

### 7.1. Tutar Analizi

| Ölçüm | Değer |
|---|---:|
| Ortalama log_amount | 1,9035 |
| Ortalama amount_zscore | 0,2786 |
| Yeterli tutar geçmişi bulunan işlem | 459.948 |
| Yetersiz tutar geçmişi bulunan işlem | 130.592 |
| Eksik z-skor | 0 |

### 7.2. Sıklık Analizi

| Ölçüm | Değer |
|---|---:|
| Son 1 saat ortalama işlem sayısı | 0,4837 |
| Son 1 saat maksimum işlem sayısı | 191 |
| Son 24 saat ortalama işlem sayısı | 3,9342 |
| Son 24 saat maksimum işlem sayısı | 880 |
| Geçmiş işlemi olmayan kayıt | 103.237 |

### 7.3. Davranışsal Analiz

| Ölçüm | İşlem sayısı |
|---|---:|
| Yeni e-posta domaini | 37.864 |
| Yeni cihaz | 12.921 |
| Alışılmadık saat | 68.352 |
| Eksik e-posta bilgisi | 94.456 |
| Eksik cihaz bilgisi | 471.874 |
| E-posta geçmişi hazır | 397.122 |
| Cihaz geçmişi hazır | 59.579 |
| Saat geçmişi hazır | 420.817 |

Geçmişi hazır olmayan işlemlerde davranışsal
göstergelerin sıfır olması, davranışın normal olduğunun
kesin kanıtı değildir.

Bu nedenle eksiklik ve geçmiş yeterliliği göstergeleri
ayrı model özellikleri olarak tutulmuştur.

## 8. Batch-Streaming Parity Test

PySpark hesaplamaları ile UserFeatureState
hesaplamaları aynı gerçek işlemler üzerinde
karşılaştırılmıştır.

Farklı işlem yoğunluklarına sahip kullanıcıların
tüm işlem geçmişleri kronolojik olarak işlenmiştir.

| Test ölçütü | Sonuç |
|---|---:|
| Test edilen işlem sayısı | 16.376 |
| Test edilen özellik sayısı | 15 |
| Toplam karşılaştırma | 245.640 |
| Uyumsuz karşılaştırma | 0 |
| Uyum oranı | %100 |

Ondalıklı özelliklerde rtol=1e-7 ve atol=1e-7
sayısal toleransları kullanılmıştır. Diğer özellikler
birebir karşılaştırılmıştır.

Bu sonuçlar test edilen işlemler üzerinde batch
ve streaming referans hesaplamalarının tutarlı
olduğunu göstermektedir.

Belirtilen uyum oranı model doğruluğu veya canlı
Kafka performans ölçümü değildir.

## 9. Nihai Veri Seti

Model eğitiminde kullanılmak üzere 15 sayısal
özellik ve 5 yardımcı sütun seçilmiştir.

Yardımcı sütunlar:

- TransactionID
- TransactionDT
- user_id
- user_key_valid
- isFraud

isFraud hedef değişkendir. Yardımcı sütunlar
model özellik vektörüne dahil edilmemelidir.

| Ölçüm | Değer |
|---|---:|
| İşlem sayısı | 590.540 |
| Model özelliği | 15 |
| Yardımcı sütun | 5 |
| Toplam sütun | 20 |
| Depolama formatı | Parquet |
| Sıkıştırma | Snappy |
| Depolama boyutu | 15,52 MiB |

Dosya konumu:

    data/processed/ieee_features.parquet/

Çıktı tekrar Spark ile okunarak satır sayısı,
sütun sırası ve veri tipleri doğrulanmıştır.

Ham ve işlenmiş veri setlerinin GitHub reposuna
yüklenmesi yerine yerel olarak üretilmesi hedeflenmiştir.

Notebook yeniden çalıştırılırken mevcut Parquet
çıktısının üzerine yazılmasını önleyen errorifexists
kayıt modu kullanılmıştır.

## 10. Sonuç

Özellik mühendisliği kapsamında tutar, sıklık ve
davranış kategorilerinde toplam 15 model özelliği
üretilmiştir.

Kontrollü testler, gerçek veri kontrolleri ve
batch-streaming hesaplama karşılaştırmaları
gerçekleştirilmiştir.

Oluşturulan veri seti bir sonraki aşamada Spark MLlib
ile dolandırıcılık tespit modellerinin eğitilmesi
için kullanılacaktır.
