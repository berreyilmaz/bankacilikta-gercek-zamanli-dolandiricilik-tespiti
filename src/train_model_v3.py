"""
GBT v3 hiperparametre optimizasyonu.

GBT v2 veri ön işleme aşamaları korunarak farklı
GBTClassifier yapılandırmaları oluşturulmaktadır.
"""

from pyspark.ml import Pipeline
from pyspark.ml.classification import GBTClassifier

from src.train_model_v2 import build_preprocessing_stages


def build_gbt_v3_pipeline(
    base_numeric_features,
    new_numeric_features,
    categorical_features,
    max_iter=50,
    max_depth=5,
    max_bins=32,
    step_size=0.1,
    subsampling_rate=0.8,
    random_seed=42
):

    preprocessing_stages = build_preprocessing_stages(
        base_numeric_features,
        new_numeric_features,
        categorical_features
    )

    classifier = GBTClassifier(
        featuresCol="features",
        labelCol="isFraud",
        weightCol="class_weight",
        maxIter=max_iter,
        maxDepth=max_depth,
        maxBins=max_bins,
        stepSize=step_size,
        subsamplingRate=subsampling_rate,
        seed=random_seed,
        maxMemoryInMB=256
    )

    return Pipeline(
        stages=preprocessing_stages + [classifier]
    )