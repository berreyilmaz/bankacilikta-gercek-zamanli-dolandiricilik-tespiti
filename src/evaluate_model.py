"""
Finansal dolandırıcılık tespit modellerinin
değerlendirilmesi ve alarm eşiği optimizasyonu.

GitHub Issue: #7

Değerlendirme aşamaları:
    1. Kaydedilmiş modellerin yüklenmesi
    2. Kronolojik veri ayrımının yeniden oluşturulması
    3. Model performans metrikleri
    4. Precision-Recall eğrisi
    5. Alarm eşiği seçimi
    6. Bağımsız test değerlendirmesi
"""

import json
from pathlib import Path

import numpy as np
import pandas as pd

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from pyspark.ml import PipelineModel
from pyspark.ml.functions import vector_to_array
from pyspark.ml.evaluation import BinaryClassificationEvaluator

from sklearn.metrics import (
    precision_score,
    recall_score,
    f1_score,
    accuracy_score,
    confusion_matrix,
    precision_recall_curve,
    roc_curve
)

def load_training_metadata(root: Path) -> dict:
    """
    Önceki eğitim aşamasında kaydedilen
    metadata bilgilerini yükler.
    """

    metadata_path = (
        root / "docs" / "model_training_metadata.json"
    )

    with open(metadata_path, encoding="utf-8") as file:
        metadata = json.load(file)

    return metadata
def restore_chronological_split(
    df: DataFrame,
    metadata: dict
):
    """
    Önceki model eğitimindeki zaman sınırlarını
    kullanarak aynı veri ayrımını oluşturur.
    """

    split = metadata["chronological_split"]

    train_cutoff = split["train_cutoff"]

    validation_cutoff = split["validation_cutoff"]

    train_df = df.filter(
        F.col("TransactionDT") <= train_cutoff
    )

    validation_df = df.filter(
        (F.col("TransactionDT") > train_cutoff)
        & (F.col("TransactionDT") <= validation_cutoff)
    )

    test_df = df.filter(
        F.col("TransactionDT") > validation_cutoff
    )

    return train_df, validation_df, test_df
def load_saved_models(root: Path, metadata: dict):
    """
    Kaydedilmiş Logistic Regression ve GBT
    pipeline modellerini yükler.
    """

    lr_path = root / metadata["models"]["logistic_regression"]["path"]

    gbt_path = root / metadata["models"]["gbt"]["path"]

    lr_model = PipelineModel.load(str(lr_path))

    gbt_model = PipelineModel.load(str(gbt_path))

    return lr_model, gbt_model
def score_dataset(model, df: DataFrame) -> DataFrame:
    """
    Eğitilmiş model ile işlemlerin risk skorlarını
    hesaplar.
    """

    scored_df = (
        model.transform(df)

        .withColumn(
            "fraud_score",
            vector_to_array("probability")[1]
        )

        .select(
            "TransactionID",
            "isFraud",
            "prediction",
            "rawPrediction",
            "fraud_score"
        )
    )

    return scored_df
def calculate_metrics(
    y_true,
    y_score,
    threshold=0.5
) -> dict:
    """
    Belirtilen alarm eşiğinde modelin
    sınıflandırma metriklerini hesaplar.
    """

    y_true = np.asarray(y_true)

    y_score = np.asarray(y_score)

    # Risk skoruna göre sınıf tahmini
    y_pred = (y_score >= threshold).astype(int)

    # Karmaşıklık matrisi
    tn, fp, fn, tp = confusion_matrix(
        y_true,
        y_pred,
        labels=[0, 1]
    ).ravel()

    return {

        "Threshold": float(threshold),

        "Accuracy": float(
            accuracy_score(y_true, y_pred)
        ),

        "Precision": float(
            precision_score(
                y_true, y_pred,
                zero_division=0
            )
        ),

        "Recall": float(
            recall_score(
                y_true, y_pred,
                zero_division=0
            )
        ),

        "F1": float(
            f1_score(
                y_true, y_pred,
                zero_division=0
            )
        ),

        "TN": int(tn),

        "FP": int(fp),

        "FN": int(fn),

        "TP": int(tp),

        "Alarm_Sayisi": int(tp + fp),

        "Alarm_Orani": float(
            (tp + fp) / len(y_true)
        )
    }
def find_optimal_threshold(
    y_true,
    y_score
):
    """
    Precision-Recall eğrisindeki kesim noktaları
    üzerinden F1 skorunu maksimum yapan
    alarm eşiğini belirler.

    Eşit F1 sonuçlarında daha yüksek eşik seçilir.
    """

    precision, recall, thresholds = precision_recall_curve(
        y_true,
        y_score
    )

    # Son precision-recall noktası bir eşiğe karşılık gelmez
    precision_at_threshold = precision[:-1]

    recall_at_threshold = recall[:-1]

    denominator = (
        precision_at_threshold + recall_at_threshold
    )

    f1_scores = np.divide(
        2 * precision_at_threshold * recall_at_threshold,
        denominator,
        out=np.zeros_like(denominator),
        where=denominator != 0
    )

    threshold_results = pd.DataFrame({

        "Threshold": thresholds,

        "Precision": precision_at_threshold,

        "Recall": recall_at_threshold,

        "F1": f1_scores
    })

    best_row = (
        threshold_results
        .sort_values(
            ["F1", "Threshold"],
            ascending=[False, False]
        )
        .iloc[0]
    )

    return float(best_row["Threshold"]), threshold_results