# Model İyileştirme Çalışması

## 1. Amaç

İlk GBT modelinde (v1) test kümesinde üretilen alarmların %86,8'i yanlıştı. Bu çalışmanın amacı, dolandırıcılık tespit oranını (Recall) koruyarak yanlış alarmları azaltmaktır.

## 2. Deney Düzeni

- **Veri:** IEEE-CIS Fraud Detection, 590.540 işlem, fraud oranı yaklaşık %3,5.
- **Ayrım:** `TransactionDT` sırasına göre kronolojik. Eğitim 413.088, validation 88.732, test 88.720 işlem.
- **Sınıf dengesizliği:** Yalnızca eğitim verisinden hesaplanan sınıf ağırlıkları (`class_weight`).
- **Seçim:** Model ve eşik seçimi validation kümesinde yapılmıştır.
- **Seed:** 42.

## 3. Model Sürümleri

| Sürüm | Girdi | Ağaç | Değişiklik |
|---|---|---|---|
| v1 | 16 | 30 | 15 davranışsal özellik ve `ProductCD` |
| v2 | 61 | 30 | 45 ham özellik: C1–C14, D1–D15, M1–M9, card2–card6, addr2, dist1 |
| v3 | 61 | 100 | v2 ile aynı girdiler, hiperparametre optimizasyonu |

339 adet `V` kolonu bu aşamada kullanılmamıştır. Yeni sayısal özelliklerde eksik değerler -999 ile doldurulmuş, kategorik özelliklerde `StringIndexer(handleInvalid="keep")` kullanılmıştır.

## 4. Hiperparametre Deneyleri (Validation)

Her deneyde metrikler o modelin maksimum F1 eşiğinde hesaplanmıştır.

| Model | maxIter | maxDepth | maxBins | stepSize | PR-AUC | Precision | Recall | F1 | Süre (sn) |
|---|---|---|---|---|---|---|---|---|---|
| v2 (referans) | 30 | 5 | 32 | 0,10 | 0,4374 | 0,5507 | 0,3930 | 0,4587 | 32 |
| Deney 1 | 50 | 5 | 32 | 0,10 | 0,4613 | 0,5729 | 0,4085 | 0,4769 | 43 |
| Deney 2 | 50 | 7 | 32 | 0,10 | 0,4638 | 0,6198 | 0,3943 | 0,4820 | 60 |
| Deney 3 | 75 | 7 | 32 | 0,05 | 0,4696 | 0,5404 | 0,4408 | 0,4855 | 89 |
| Deney 4 | 75 | 7 | 32 | 0,10 | 0,4807 | 0,6389 | 0,3996 | 0,4917 | 90 |
| Deney 5 | 75 | 7 | 64 | 0,10 | 0,4805 | 0,5599 | 0,4477 | 0,4975 | 97 |
| **Deney 6 (v3)** | 100 | 7 | 64 | 0,10 | **0,4873** | 0,5362 | 0,4658 | 0,4985 | 132 |

![Deney karşılaştırması](figures/final_experiment_comparison.png)

## 5. Alarm Eşiği Seçimi (Validation)

| Strateji | Eşik | Precision | Recall | F1 | TP | FP |
|---|---|---|---|---|---|---|
| Maksimum F1 | 0,816283 | 0,536 | 0,466 | 0,499 | 1415 | 1224 |
| **Precision ≥ %60 (seçilen)** | 0,850912 | 0,600 | 0,423 | 0,496 | 1285 | 856 |
| Precision ≥ %65 | 0,875972 | 0,652 | 0,391 | 0,489 | 1189 | 635 |
| v2 Recall korunur | 0,874567 | 0,650 | 0,394 | 0,491 | 1197 | 645 |

Seçilen eşikte, maksimum F1 eşiğine göre F1 yalnızca 0,002 düşerken yanlış alarm 368 azalmakta (yaklaşık %30), buna karşılık 130 daha az dolandırıcılık tespit edilmektedir. %60 hedefi bir maliyet analizine değil, proje tercihine dayanır.

![Eşik analizi](figures/final_threshold_comparison.png)

## 6. Test Sonuçları

| Model | PR-AUC | ROC-AUC | Precision | Recall | F1 | TP | FP | FPR |
|---|---|---|---|---|---|---|---|---|
| v1 | 0,117 | 0,763 | 0,132 | 0,426 | 0,202 | 1320 | 8648 | %10,10 |
| v2 | 0,431 | 0,871 | 0,530 | 0,408 | 0,461 | 1264 | 1121 | %1,31 |
| v3 (maks. F1) | 0,475 | 0,884 | 0,478 | 0,459 | 0,468 | 1421 | 1551 | %1,81 |
| **v3 (seçilen eşik)** | 0,475 | 0,884 | 0,550 | 0,430 | 0,482 | 1330 | 1088 | %1,27 |

v3 satırları aynı modelin iki farklı alarm eşiğidir.

- **v1 → v3:** Yanlış alarm 8648'den 1088'e inmiştir (%87,4 azalma); 10 fazla dolandırıcılık tespit edilmiştir.
- **v2 → v3:** 66 fazla dolandırıcılık ve 33 az yanlış alarm; toplam alarm sayısı ise 33 artmıştır.
- En büyük iyileşme yeni özelliklerin eklendiği v1 → v2 geçişinde elde edilmiştir.

![Performans](figures/final_performance_comparison.png)
![Doğru ve yanlış alarmlar](figures/final_alarm_comparison.png)
![PR ve ROC eğrileri](figures/final_pr_roc_curves.png)
![Karmaşıklık matrisleri](figures/final_confusion_matrices.png)

## 7. Özellik Önemi

v3 modelinde en önemli ilk üç özellik `card2`, `log_amount` ve `C1`'dir. İlk 20 özelliğin 13'ü `C` veya `D` grubundandır. Bu değerler nedensellik göstermez.

![Özellik önemi](figures/final_gbt_v3_feature_importance.png)

## 8. Sınırlılıklar

- Test kümesi önceki geliştirme aşamalarında da incelendiği için tamamen el değmemiş bir nihai test değildir.
- Validation'da hedeflenen %60 Precision testte korunamamıştır (0,550).
- Seçilen modelle dolandırıcılıkların yaklaşık %57'si kaçırılmaktadır.
- Anonimleştirilmiş `C` ve `D` kolonlarının işlem anında, yalnızca geçmiş veriyle hesaplanıp hesaplanmadığı doğrulanamamıştır. Veri sızıntısı riski dışlanamaz.
- `card2`, `card3`, `card5` ve `addr2` kod değerleri olmasına rağmen sayısal olarak işlenmiştir.
- `fraud_score` kalibre edilmemiştir; dolandırıcılık olasılığı olarak yorumlanmamalıdır.
- Kaggle verisinin Kafka ile tekrar oynatılması, gerçek bir bankada bu özelliklere anlık erişilebileceğini göstermez.

## 9. Streaming Entegrasyonu (Henüz Tamamlanmadı)

Streaming sistemi şu anda v1 modelini kullanmaktadır. v3 için:

1. Producer ve Kafka mesaj şemasına 45 yeni kolon eklenmelidir.
2. `model_scores` yeni kolonları işlem mesajından okumalı, eksik değerleri boş bırakmalıdır.
3. Model, metadata ve alarm eşiği v3'e göre ayarlanmalıdır (`docs/model_training_metadata_v3.json`).
4. Kullanıcı geçmişi, test dönemi öncesindeki işlemlerle başlatılmalıdır.
5. Hibrit kural skorunun alarm sayısına etkisi ayrıca ölçülmelidir. `0,8 × model + 0,2 × kural ≥ 70` koşulu, 0,851 eşiğinin altında da alarm üretebilir.

Model düzeyinde yapılan kontrolde, 1.000 işlemlik örnekte streaming tipindeki girdiyle üretilen skorlar offline skorlarla uyumlu bulunmuştur. Bu kontrol uçtan uca streaming testi değildir.
