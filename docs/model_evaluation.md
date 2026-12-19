
# Model Değerlendirme ve Alarm Eşiği Seçimi

## 1. Amaç

Bu aşamada finansal dolandırıcılık tespiti için
önceden eğitilen Logistic Regression ve Gradient
Boosted Trees modellerinin performansları
değerlendirilmiştir.

Model karşılaştırması gerçekleştirilmiş, optimal
alarm eşiği belirlenmiş ve bağımsız test verisi
üzerinde nihai performans ölçülmüştür.

GitHub Issue: #7

## 2. Değerlendirme Stratejisi

Önceki model eğitimi aşamasında kaydedilen
PipelineModel modelleri yeniden yüklenmiştir.

Bu aşamada yeni model eğitimi yapılmamıştır.

Kronolojik veri ayrımı, eğitim metadata dosyasındaki
zaman sınırları kullanılarak yeniden oluşturulmuştur.

| Veri grubu | İşlem sayısı | Kullanım amacı |
|---|---:|---|
| Train | 413.088 | Önceki model eğitimi |
| Validation | 88.732 | Alarm eşiği seçimi |
| Test | 88.720 | Bağımsız nihai değerlendirme |

Test veri seti model eğitiminde ve alarm eşiği
optimizasyonunda kullanılmamıştır.

## 3. Değerlendirme Metrikleri

Model performansının değerlendirilmesinde
aşağıdaki metrikler kullanılmıştır:

### Accuracy

Doğru sınıflandırılan işlemlerin toplam işlem
sayısına oranıdır.

    Accuracy = (TP + TN) / (TP + TN + FP + FN)

### Precision

Dolandırıcılık olarak işaretlenen işlemler
arasındaki gerçek dolandırıcılık oranıdır.

    Precision = TP / (TP + FP)

### Recall

Gerçek dolandırıcılık işlemlerinin ne kadarının
model tarafından yakalandığını gösterir.

    Recall = TP / (TP + FN)

### F1-Score

Precision ve Recall değerlerinin harmonik
ortalamasıdır.

    F1 = 2 * Precision * Recall / (Precision + Recall)

### PR-AUC

Precision-Recall eğrisinin altında kalan alandır.

Sınıf dengesizliği bulunan dolandırıcılık tespit
problemlerinde öncelikli performans
göstergelerinden biri olarak kullanılmıştır.

### ROC-AUC

Modelin normal ve dolandırıcılık işlemlerini
birbirinden ayırma performansını gösterir.

AUC değerleri Spark BinaryClassificationEvaluator
ile hesaplanmıştır.

## 4. Başlangıç Alarm Eşiği

Model risk skorunun 0.5 veya daha yüksek olması
durumunda işlem dolandırıcılık alarmı olarak
işaretlenmiştir.

Doğrulama veri setindeki başlangıç sonuçları:

| Model | Precision | Recall | F1 | Accuracy |
|---|---:|---:|---:|---:|
| Logistic Regression | 0.092681 | 0.576037 | 0.159672 | 0.792409 |
| GBTClassifier | 0.088063 | 0.627716 | 0.154457 | 0.764696 |

GBT modeli 0.5 eşik değerinde doğrulama veri
setindeki 3.038 dolandırıcılık işleminin
1.907 tanesini yakalamıştır.

Ancak 19.748 normal işlem için yanlış alarm
üretilmiştir.

## 5. Alarm Eşiği Optimizasyonu

Alarm eşiğinin belirlenmesi için doğrulama
verisindeki Precision-Recall eğrileri
kullanılmıştır.

Her olası risk skoru eşiği için Precision,
Recall ve F1 değerleri hesaplanmıştır.

Maksimum F1 skorunu sağlayan eşik seçilmiştir.

Eşit F1 değerlerinde daha yüksek eşik tercih
edilmiştir.

### Seçilen Eşikler

| Model | Varsayılan eşik | Seçilen eşik |
|---|---:|---:|
| Logistic Regression | 0.5 | 0.712340 |
| GBTClassifier | 0.5 | 0.714778 |

Tabloda eşikler okunabilirlik amacıyla
yuvarlanmıştır. Uygulamada JSON dosyasındaki
tam hassasiyetli eşikler kullanılacaktır.

![Precision-Recall Eğrisi](figures/precision_recall_curve.png)

![Alarm Eşiği Optimizasyonu](figures/threshold_analysis.png)

## 6. Optimizasyon Öncesi ve Sonrası

### Logistic Regression

| Ölçüm | Varsayılan | Optimize |
|---|---:|---:|
| Precision | 0.092681 | 0.143636 |
| Recall | 0.576037 | 0.346939 |
| F1 | 0.159672 | 0.203161 |
| Yanlış alarm | 17.132 | 6.284 |
| Yakalanan fraud | 1.750 | 1.054 |

### GBTClassifier

| Ölçüm | Varsayılan | Optimize |
|---|---:|---:|
| Precision | 0.088063 | 0.138101 |
| Recall | 0.627716 | 0.386438 |
| F1 | 0.154457 | 0.203484 |
| Yanlış alarm | 19.748 | 7.327 |
| Yakalanan fraud | 1.907 | 1.174 |

GBT modelinin doğrulama verisindeki F1 skoru
yaklaşık %31,74 oranında artmıştır.

Yanlış alarm sayısı 12.421 işlem azalmış,
yaklaşık %62,90 düşüş sağlanmıştır.

Ancak yakalanan dolandırıcılık işlemlerinin
sayısı da 733 azalmıştır.

Eşik optimizasyonu, Precision ve Recall
arasındaki dengeyi iyileştirmiştir. Bu işlem
Recall değerinin artmasını garanti etmez.

## 7. Bağımsız Test Sonuçları

Doğrulama verisinde belirlenen eşikler
sabitlendikten sonra modeller 88.720 işlemden
oluşan bağımsız test veri seti üzerinde
değerlendirilmiştir.

| Ölçüm | Değer |
|---|---:|
| Toplam test işlemi | 88.720 |
| Normal işlem | 85.625 |
| Dolandırıcılık işlemi | 3.095 |

### Nihai Model Karşılaştırması

| Metrik | Logistic Regression | GBTClassifier |
|---|---:|---:|
| PR-AUC | 0.091206 | 0.116529 |
| ROC-AUC | 0.746366 | 0.763061 |
| Precision | 0.121765 | 0.132424 |
| Recall | 0.351212 | 0.426494 |
| F1-Score | 0.180835 | 0.202098 |
| Accuracy | 0.888999 | 0.882518 |
| Alarm oranı | 0.100620 | 0.112353 |

GBT modeli Accuracy dışında bütün raporlanan
performans metriklerinde Logistic Regression
modelinden daha yüksek sonuç üretmiştir.

![Nihai Model Karşılaştırması](figures/model_comparison.png)

![ROC Eğrisi](figures/roc_curve.png)

## 8. Karmaşıklık Matrisi

| Ölçüm | Logistic Regression | GBTClassifier |
|---|---:|---:|
| True Negative | 77.785 | 76.977 |
| False Positive | 7.840 | 8.648 |
| False Negative | 2.008 | 1.775 |
| True Positive | 1.087 | 1.320 |
| Toplam alarm | 8.927 | 9.968 |

![Karmaşıklık Matrisleri](figures/confusion_matrices.png)

GBT modeli bağımsız test veri setindeki
3.095 gerçek dolandırıcılık işleminin
1.320 tanesini yakalamıştır.

Bu sonuç yaklaşık %42,65 Recall değerine
karşılık gelmektedir.

9.968 alarmın 1.320 tanesi gerçek
dolandırıcılık işlemleridir.

## 9. Ana Modelin Belirlenmesi

GBTClassifier, doğrulama verisinde elde edilen
PR-AUC, ROC-AUC ve optimize edilmiş F1 sonuçlarına
göre ana model olarak belirlenmiştir.

Bağımsız test sonuçları da bu tercihi
desteklemiştir.

Logistic Regression modeline göre:

- PR-AUC yaklaşık %27,76 daha yüksektir.
- F1-Score yaklaşık %11,76 daha yüksektir.
- 233 daha fazla dolandırıcılık işlemi yakalanmıştır.

GBT modeli daha fazla yanlış alarm üretmesine
rağmen daha yüksek Precision ve Recall
değerlerine ulaşmıştır.

## 10. Nihai Alarm Eşiği

Seçilen model:

    GBTClassifier

Model dosyası:

    models/gbt_v1/

Tam hassasiyetli alarm eşiği:

    0.7147783960651073

Karar kuralı:

    fraud_score >= 0.7147783960651073

Eşik değerine eşit veya daha yüksek risk skoruna
sahip işlemler için dolandırıcılık alarmı
üretilmesi planlanmıştır.

Eşik Streaming Pipeline içerisinde
modelin fraud sınıfına ait probability
vektörünün ikinci bileşenine uygulanmalıdır.

Modelin varsayılan prediction sütununun
bu yeni alarm eşiğini otomatik olarak
uyguladığı varsayılmamalıdır.

## 11. Sonuçların Kaydedilmesi

Aşağıdaki dosyalar oluşturulmuştur:

- docs/threshold_selection.json
- docs/model_evaluation_results.json

Eşik seçim dosyasında doğrulama veri setinden
elde edilen alarm eşikleri saklanmıştır.

Model değerlendirme dosyasında nihai test
sonuçları, seçilen model ve karar kuralı
saklanmıştır.

## 12. Sınırlılıklar ve Gelecek Çalışmalar

Model akademik bir dolandırıcılık tespit
prototipi olarak geliştirilmiştir.

Test verisindeki yanlış alarm sayısının
ve kaçırılan dolandırıcılık işlemlerinin
halen yüksek olduğu görülmektedir.

Accuracy tek başına yeterli bir değerlendirme
ölçütü değildir. Bütün test işlemlerini normal
olarak sınıflandıran bir sistem yaklaşık
%96,51 Accuracy elde edebilir ancak hiçbir
dolandırıcılığı yakalayamaz.

Maksimum F1 kriteri akademik bir başlangıç
eşik seçim yöntemidir. Gerçek bir bankacılık
uygulamasında yanlış alarm maliyeti, kaçırılan
dolandırıcılık maliyeti ve alarm inceleme
kapasitesi birlikte değerlendirilmelidir.

Sınıf ağırlıklandırmalı modellerin risk skorları
kalibre edilmiş gerçek dolandırıcılık
olasılıkları olarak varsayılmamalıdır.

Gelecek çalışmalarda hiperparametre optimizasyonu,
yeni davranışsal özellikler, maliyet odaklı
eşik seçimi ve olasılık kalibrasyonu
değerlendirilebilir.

## 13. İlgili Dosyalar

- [Model Değerlendirme Notebook](../notebooks/04_model_evaluation.ipynb)
- [Model Değerlendirme Fonksiyonları](../src/evaluate_model.py)
- [Alarm Eşiği Bilgileri](threshold_selection.json)
- [Nihai Değerlendirme Sonuçları](model_evaluation_results.json)
- [Model Eğitimi Dokümantasyonu](model_training.md)
