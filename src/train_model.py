"""
Spark MLlib ile finansal dolandırıcılık tespit modeli eğitimi.

GitHub Issue: #6

Eğitim aşamaları:
    1. Veri setinin yüklenmesi
    2. Kronolojik veri ayrımı
    3. Sınıf ağırlıklandırması
    4. Logistic Regression baseline modeli
    5. GBTClassifier modeli
    6. Pipeline modellerinin kaydedilmesi
"""

from pathlib import Path

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from pyspark.ml import Pipeline
from pyspark.ml.feature import (
    StringIndexer,
    OneHotEncoder,
    VectorAssembler
)

from pyspark.ml.classification import (
    LogisticRegression,
    GBTClassifier
)

from pyspark.ml.evaluation import BinaryClassificationEvaluator


# Tekrarlanabilir model eğitimi
RANDOM_SEED = 42

# Hedef değişken
LABEL_COLUMN = "isFraud"

# Özellik mühendisliği aşamasında üretilen 15 sayısal özellik
NUMERIC_FEATURES = [
    "log_amount",
    "amount_zscore",
    "amount_history_ready",

    "txn_count_1h",
    "txn_count_24h",
    "time_since_last_txn",
    "has_previous_txn",

    "is_new_email_domain",
    "is_new_device",
    "is_unusual_hour",

    "email_missing",
    "device_missing",
    "email_history_ready",
    "device_history_ready",
    "hour_history_ready"
]

# İşlem kategorisi
CATEGORICAL_FEATURES = [
    "ProductCD"
]

# Kronolojik veri ayrımı oranları
TRAIN_RATIO = 0.70
VALIDATION_RATIO = 0.15
TEST_RATIO = 0.15

def load_training_data(
    spark: SparkSession,
    root: Path
) -> DataFrame:
    """
    İşlenmiş IEEE-CIS veri setini yükler ve
    ProductCD kategorik özelliğini ekler.
    """

    processed_path = (
        root / "data" / "processed" / "ieee_features.parquet"
    )

    transaction_path = (
        root / "data" / "raw" / "ieee" / "train_transaction.csv"
    )

    if not processed_path.exists():
        raise FileNotFoundError(processed_path)

    if not transaction_path.exists():
        raise FileNotFoundError(transaction_path)

    # Önceki aşamada oluşturulan özellikler
    df_features = spark.read.parquet(str(processed_path))

    # Kategorik işlem bilgisini ham veriden al
    df_products = (
        spark.read
        .option("header", True)
        .csv(str(transaction_path))
        .select(
            F.col("TransactionID").cast("string"),
            F.col("ProductCD")
        )
    )

    # Birleştirme anahtarlarının benzersizliğini doğrula
    product_stats = df_products.agg(
        F.count("*").alias("total"),
        F.countDistinct("TransactionID").alias("unique")
    ).first()

    if product_stats["total"] != product_stats["unique"]:
        raise ValueError("TransactionID benzersiz değil.")

    # Mevcut özellik setindeki işlemleri koru
    df = df_features.join(
        df_products,
        on="TransactionID",
        how="left"
    )

    return df
def chronological_split(df: DataFrame):
    """
    Veri setini işlem zamanına göre eğitim,
    doğrulama ve test olarak ayırır.

    Aynı zaman damgasına sahip işlemler
    farklı veri gruplarına bölünmez.
    """

    # %70 ve %85 zaman sınırlarını belirle
    train_cutoff, validation_cutoff = df.approxQuantile(
        "TransactionDT",
        [
            TRAIN_RATIO,
            TRAIN_RATIO + VALIDATION_RATIO
        ],
        0.001
    )

    train_cutoff = int(train_cutoff)
    validation_cutoff = int(validation_cutoff)

    if train_cutoff >= validation_cutoff:
        raise ValueError("Geçersiz zaman sınırları.")

    # Eğitim verisi
    train_df = df.filter(
        F.col("TransactionDT") <= train_cutoff
    )

    # Doğrulama verisi
    validation_df = df.filter(
        (F.col("TransactionDT") > train_cutoff)
        & (F.col("TransactionDT") <= validation_cutoff)
    )

    # Test verisi
    test_df = df.filter(
        F.col("TransactionDT") > validation_cutoff
    )

    return (
        train_df,
        validation_df,
        test_df,
        train_cutoff,
        validation_cutoff
    )
def add_class_weights(train_df: DataFrame):
    """
    Yalnızca eğitim verisini kullanarak
    dengeli sınıf ağırlıklarını hesaplar.
    """

    class_counts = {
        row[LABEL_COLUMN]: row["count"]
        for row in (
            train_df
            .groupBy(LABEL_COLUMN)
            .count()
            .collect()
        )
    }

    if set(class_counts.keys()) != {0, 1}:
        raise ValueError("Eğitim verisinde iki sınıf bulunmalıdır.")

    total = sum(class_counts.values())

    normal_weight = total / (2 * class_counts[0])
    fraud_weight = total / (2 * class_counts[1])

    weighted_train_df = train_df.withColumn(
        "class_weight",

        F.when(
            F.col(LABEL_COLUMN) == 0,
            F.lit(normal_weight)
        ).otherwise(
            F.lit(fraud_weight)
        )
    )

    weights = {
        0: normal_weight,
        1: fraud_weight
    }

    return weighted_train_df, weights
def build_logistic_pipeline() -> Pipeline:
    """
    Logistic Regression baseline modeli için
    Spark MLlib Pipeline oluşturur.
    """

    indexer = StringIndexer(
        inputCol="ProductCD",
        outputCol="ProductCD_index",
        handleInvalid="keep"
    )

    encoder = OneHotEncoder(
        inputCols=["ProductCD_index"],
        outputCols=["ProductCD_encoded"],
        handleInvalid="keep",
        dropLast=False
    )

    assembler = VectorAssembler(
        inputCols=NUMERIC_FEATURES + ["ProductCD_encoded"],
        outputCol="features",
        handleInvalid="error"
    )

    classifier = LogisticRegression(
        featuresCol="features",
        labelCol=LABEL_COLUMN,
        weightCol="class_weight",
        maxIter=50,
        regParam=0.01,
        elasticNetParam=0.0,
        standardization=True,
        threshold=0.5
    )

    pipeline = Pipeline(
        stages=[
            indexer,
            encoder,
            assembler,
            classifier
        ]
    )

    return pipeline
def build_gbt_pipeline() -> Pipeline:
    """
    Gradient Boosted Trees modeli için
    Spark MLlib Pipeline oluşturur.
    """

    # Kategorik işlem bilgisini indeksle
    indexer = StringIndexer(
        inputCol="ProductCD",
        outputCol="ProductCD_index",
        handleInvalid="keep"
    )

    # Model özelliklerini tek vektörde birleştir
    assembler = VectorAssembler(
        inputCols=NUMERIC_FEATURES + ["ProductCD_index"],
        outputCol="features",
        handleInvalid="error"
    )

    # Sınıf ağırlıklandırmalı GBT modeli
    classifier = GBTClassifier(
        featuresCol="features",
        labelCol=LABEL_COLUMN,
        weightCol="class_weight",
        maxIter=30,
        maxDepth=5,
        maxBins=32,
        stepSize=0.1,
        subsamplingRate=0.8,
        seed=RANDOM_SEED
    )

    pipeline = Pipeline(
        stages=[
            indexer,
            assembler,
            classifier
        ]
    )

    return pipeline