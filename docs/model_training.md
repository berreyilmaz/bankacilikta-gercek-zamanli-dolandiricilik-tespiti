 
# Spark MLlib Model Eğitimi

## 1. Amaç

Bu aşamada finansal dolandırıcılık tespiti için
Apache Spark MLlib kullanılarak iki farklı makine
öğrenmesi modeli eğitilmiştir.

- Logistic Regression (Baseline)
- Gradient Boosted Trees (GBTClassifier)

Modellerin eğitiminde özellik mühendisliği aşamasında
üretilen sayısal özellikler ve kategorik işlem türü
bilgisi kullanılmıştır.

GitHub Issue: #6

## 2. Eğitim Ortamı

| Bileşen | Sürüm / Yapılandırma |
|---|---|
| Python | 3.12.3 |
| Java | OpenJDK 17 |
| Apache Spark | 3.5.3 |
| Spark çalışma modu | local[2] |
| Shuffle partition | 8 |
| Random seed | 42 |
| Donanım | Apple MacBook Air M2 |

## 3. Veri Setinin Hazırlanması

Özellik mühendisliği sonucunda oluşturulan
data/processed/ieee_features.parquet veri seti
Spark ile okunmuştur.

ProductCD kategorik işlem bilgisi TransactionID
üzerinden ham IEEE-CIS işlem tablosundan eklenmiştir.

| Ölçüm | Değer |
|---|---:|
| Toplam işlem | 590.540 |
| Benzersiz işlem | 590.540 |
| Normal işlem | 569.877 |
| Dolandırıcılık işlemi | 20.663 |
| Toplam sütun | 21 |
| Sayısal model girdisi | 15 |
| Kategorik model girdisi | 1 |
| Yardımcı sütun | 5 |

ProductCD sütununun beş farklı kategorisi bulunmaktadır.

| ProductCD | İşlem sayısı |
|---|---:|
| W | 439.670 |
| C | 68.519 |
| R | 37.699 |
| H | 33.024 |
| S | 11.628 |

## 4. Kronolojik Veri Ayrımı

Gerçek zamanlı bankacılık sisteminin çalışma yapısına
uygun olarak rastgele veri ayrımı kullanılmamıştır.

Veri seti TransactionDT sütununa göre kronolojik
olarak eğitim, doğrulama ve test gruplarına ayrılmıştır.

| Veri grubu | İşlem sayısı | Veri oranı | Normal | Fraud |
|---|---:|---:|---:|---:|
| Train | 413.088 | %69,9509 | 398.558 | 14.530 |
| Validation | 88.732 | %15,0256 | 85.694 | 3.038 |
| Test | 88.720 | %15,0235 | 85.625 | 3.095 |

### Zaman Sınırları

| Veri grubu | Minimum zaman | Maksimum zaman |
|---|---:|---:|
| Train | 86400 | 10434565 |
| Validation | 10434570 | 13145590 |
| Test | 13145618 | 15811131 |

TransactionDT göreli zaman bilgisi olup saniye
cinsinden ifade edilmektedir.

Veri grupları arasında zaman çakışması
bulunmadığı doğrulanmıştır.

Aynı zaman damgasına sahip işlemler farklı
veri gruplarına ayrılmamıştır.

Test veri seti model eğitiminde ve bu aşamadaki
performans karşılaştırmasında kullanılmamıştır.

## 5. Sınıf Dengesizliğinin Yönetilmesi

IEEE-CIS veri setindeki dolandırıcılık işlemlerinin
oranı yaklaşık %3,499'dur.

Azınlık sınıfının öğrenme sürecindeki etkisini
artırmak amacıyla sınıf ağırlıklandırması uygulanmıştır.

Sınıf ağırlıkları yalnızca eğitim veri setinden
hesaplanmıştır.

Formül:

    class_weight = N / (K * N_class)

N: Toplam eğitim işlemi sayısı
K: Sınıf sayısı
N_class: İlgili sınıfın işlem sayısı

| Sınıf | İşlem sayısı | Sınıf ağırlığı | Toplam ağırlık |
|---|---:|---:|---:|
| Normal | 398.558 | 0,518228 | 206.544 |
| Fraud | 14.530 | 14,215003 | 206.544 |

Dolandırıcılık işlemleri eğitim sırasında normal
işlemlerden yaklaşık 27,43 kat daha yüksek ağırlığa
sahiptir.

Spark MLlib weightCol parametresi kullanılmıştır.

Veri setindeki işlem sayıları değiştirilmemiş,
undersampling veya oversampling uygulanmamıştır.

## 6. Logistic Regression Baseline Modeli

Logistic Regression modeli, GBT modelinin
karşılaştırılacağı referans model olarak eğitilmiştir.

Pipeline:

    StringIndexer
        ↓
    OneHotEncoder
        ↓
    VectorAssembler
        ↓
    LogisticRegression

OneHotEncoder kullanılarak kategorik değerler arasında
yapay bir sıralama ilişkisi oluşturulması önlenmiştir.

| Parametre | Değer |
|---|---|
| maxIter | 50 |
| regParam | 0.01 |
| elasticNetParam | 0.0 |
| standardization | True |
| threshold | 0.5 |
| weightCol | class_weight |

Model özellik vektörü boyutu 22'dir.

## 7. Gradient Boosted Trees Modeli

GBTClassifier, finansal işlemler arasındaki doğrusal
olmayan ilişkileri öğrenmek amacıyla ana model
olarak seçilmiştir.

Pipeline:

    StringIndexer
        ↓
    VectorAssembler
        ↓
    GBTClassifier

| Parametre | Değer |
|---|---|
| maxIter | 30 |
| maxDepth | 5 |
| maxBins | 32 |
| stepSize | 0.1 |
| subsamplingRate | 0.8 |
| seed | 42 |
| weightCol | class_weight |

GBT model özellik vektörü 16 bileşenden oluşmaktadır.

Model 30 karar ağacından oluşmaktadır.

Belirtilen parametreler başlangıç modelinin eğitim
ayarlarıdır. Kapsamlı hiperparametre optimizasyonu
gerçekleştirilmemiştir.

## 8. Model Performans Karşılaştırması

Modeller aynı eğitim ve doğrulama veri grupları
kullanılarak eğitilmiş ve değerlendirilmiştir.

Sınıf dengesizliği nedeniyle PR-AUC metriğine
öncelik verilmiştir.

| Model | PR-AUC | ROC-AUC | Eğitim süresi |
|---|---:|---:|---:|
| Logistic Regression | 0.113095 | 0.745110 | 4.15 sn |
| GBTClassifier | 0.114431 | 0.761224 | 11.95 sn |

Eğitim süreleri son model eğitiminde yerel
MacBook Air M2 üzerinde ölçülmüştür.

Donanım, Spark yapılandırması ve çalışma ortamına
göre bu süreler değişebilir.

### Sonuçların Değerlendirilmesi

- GBT modeli PR-AUC açısından küçük bir iyileşme sağlamıştır.
- GBT modeli ROC-AUC açısından daha yüksek sonuç üretmiştir.
- Logistic Regression daha kısa eğitim süresine sahiptir.
- Doğrulama veri setindeki fraud oranı yaklaşık %3,4238'dir.
- Her iki modelin PR-AUC değeri bu rastgele sıralama
  referansının üzerindedir.
- GBT'nin üstünlüğü doğrulama sonuçlarıyla sınırlıdır.
- Nihai model performansı bağımsız test setinde
  değerlendirilmelidir.

GBT modelinin PR-AUC değeri Logistic Regression
modeline göre yaklaşık %1,18 daha yüksektir.

Bu iyileşme sınırlı olduğundan model optimizasyonu
ve karar eşiği analizi sonraki aşamada ele alınacaktır.

## 9. GBT Özellik Önem Analizi

GBTClassifier modelinin featureImportances özelliği
kullanılarak model girdilerinin göreli önem
dereceleri hesaplanmıştır.

![GBT Özellik Önem Analizi](figures/gbt_feature_importance.png)

Özellik önem değerleri, modelin ilgili özelliklerden
ne ölçüde yararlandığını gösterir.

Bu değerler nedensellik veya bir özelliğin tek başına
dolandırıcılığa neden olduğu anlamına gelmemektedir.

## 10. Model Kaydı

Eğitilen modeller PipelineModel formatında
kaydedilmiştir.

| Model | Dosya konumu | Yerel disk kullanımı |
|---|---|---:|
| Logistic Regression | models/lr_v1/ | 100 KB |
| GBTClassifier | models/gbt_v1/ | 184 KB |

Modeller, kategorik veri dönüşümleri, özellik
vektörü oluşturma aşamaları ve eğitilmiş sınıflandırıcı
ile birlikte saklanmıştır.

Model klasörleri mevcut .gitignore kuralları
gereğince GitHub reposuna dahil edilmemektedir.

Notebook ve kaynak kodlar kullanılarak modeller
yerel ortamda yeniden üretilebilir.

## 11. Model Yeniden Yükleme Testleri

Kaydedilen modeller tekrar yüklenerek tahmin
sonuçları karşılaştırılmıştır.

| Model | Test edilen işlem | Uyumsuz tahmin | Uyum |
|---|---:|---:|---:|
| Logistic Regression | 1.000 | 0 | %100 |
| GBTClassifier | 1.000 | 0 | %100 |

Toplam 2.000 model-işlem karşılaştırmasında
uyumsuzluk bulunmamıştır.

Bu sonuç model doğruluğunun %100 olduğu anlamına
gelmemektedir. Model kayıt ve yükleme işlemlerinin
tahmin sonuçlarını değiştirmediğini göstermektedir.

## 12. Eğitim Metadata Bilgileri

Model eğitiminde kullanılan zaman sınırları,
sınıf ağırlıkları, özellik listesi, model konumları
ve performans metrikleri JSON dosyasında
saklanmıştır.

Dosya:

    docs/model_training_metadata.json

Metadata dosyası tekrar okunarak doğrulanmıştır.

Bu bilgiler sonraki değerlendirme aşamasında
aynı veri ayrımının kullanılmasını sağlayacaktır.

## 13. Veri Sızıntısının Önlenmesi

- Rastgele veri ayrımı kullanılmamıştır.
- Özellik mühendisliğinde gelecekteki işlemler kullanılmamıştır.
- StringIndexer ve model pipeline'ları yalnızca eğitim
  verisi üzerinde fit edilmiştir.
- Sınıf ağırlıkları yalnızca eğitim verisinden hesaplanmıştır.
- isFraud model özellikleri arasına dahil edilmemiştir.
- Test verisi model eğitiminde ve doğrulama
  karşılaştırmasında kullanılmamıştır.

## 14. Sonraki Aşama

Bir sonraki aşamada aşağıdaki çalışmalar
gerçekleştirilecektir:

- Precision, Recall ve F1-Score değerlendirmesi
- Confusion Matrix
- Precision-Recall eğrisi
- Karar eşiğinin doğrulama verisi üzerinde optimizasyonu
- Bağımsız test verisi üzerinde nihai değerlendirme

Sınıf ağırlıklandırmalı modellerin risk skorları
gerçek dolandırıcılık olasılıklarına kalibre edilmiş
değerler olarak varsayılmamalıdır.

## 15. İlgili Dosyalar

- [Model Eğitim Notebook](../notebooks/03_model_training.ipynb)
- [Model Eğitim Fonksiyonları](../src/train_model.py)
- [Eğitim Metadata Bilgileri](model_training_metadata.json)
- [Özellik Mühendisliği Dokümantasyonu](features.md)
