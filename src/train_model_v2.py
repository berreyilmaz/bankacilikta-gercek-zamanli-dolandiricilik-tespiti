"""
GBT v2 model geliştirme modülü.

Amaç:
    GBT v1 modelini genişletilmiş işlem özellikleriyle
    iyileştirmek ve streaming uyumlu bir pipeline
    oluşturmak.
"""

from pyspark.ml.feature import (
    SQLTransformer,
    StringIndexer,
    VectorAssembler
)


def build_preprocessing_stages(
    base_numeric_features,
    new_numeric_features,
    categorical_features
):
    """
    GBT v2 veri ön işleme aşamalarını oluşturur.

    Sayısal eksik değerler -999 olarak temsil edilir.
    Kategorik eksik ve bilinmeyen değerler StringIndexer
    tarafından yönetilir.
    """

    expressions = []

    prepared_numeric_columns = []

    # Yeni sayısal özelliklerin hazırlanması

    for column in new_numeric_features:

        output_column = f"v2_numeric_{column}"

        value = f"TRY_CAST(`{column}` AS DOUBLE)"

        expressions.append(
            f"""
            CASE
                WHEN {value} IS NULL
                    OR isnan({value})
                    OR ABS({value}) = CAST('Infinity' AS DOUBLE)
                THEN CAST(-999 AS DOUBLE)
                ELSE {value}
            END AS `{output_column}`
            """
        )

        prepared_numeric_columns.append(output_column)

    # Kategorik özelliklerin hazırlanması

    prepared_categorical_columns = []

    for column in categorical_features:

        output_column = f"v2_category_{column}"

        value = f"TRIM(CAST(`{column}` AS STRING))"

        expressions.append(
            f"""
            CASE
                WHEN {value} IS NULL
                    OR LOWER({value}) IN ('', 'nan', 'null')
                THEN CAST(NULL AS STRING)
                ELSE {value}
            END AS `{output_column}`
            """
        )

        prepared_categorical_columns.append(output_column)

    statement = (
        "SELECT *, "
        + ", ".join(expressions)
        + " FROM __THIS__"
    )

    preprocessor = SQLTransformer(
        statement=statement
    )

    # Kategorik değerlerin sayısallaştırılması

    indexed_columns = [
        f"v2_index_{column}"
        for column in categorical_features
    ]

    indexer = StringIndexer(
        inputCols=prepared_categorical_columns,
        outputCols=indexed_columns,
        handleInvalid="keep"
    )

    # Model özellik vektörünün oluşturulması

    assembler_columns = (
        list(base_numeric_features)
        + prepared_numeric_columns
        + indexed_columns
    )

    assembler = VectorAssembler(
        inputCols=assembler_columns,
        outputCol="features",
        handleInvalid="error"
    )

    assert len(assembler_columns) == 61

    return [preprocessor, indexer, assembler]

from pyspark.ml import Pipeline
from pyspark.ml.classification import GBTClassifier


def build_gbt_v2_pipeline(
    base_numeric_features,
    new_numeric_features,
    categorical_features,
    random_seed=42
):
    """
    GBT v2 sınıflandırma pipeline'ını oluşturur.

    GBT v1 hiperparametreleri korunarak genişletilmiş
    özellik uzayının model performansına etkisi ölçülür.
    """

    preprocessing_stages = build_preprocessing_stages(
        base_numeric_features,
        new_numeric_features,
        categorical_features
    )

    classifier = GBTClassifier(
        featuresCol="features",
        labelCol="isFraud",
        weightCol="class_weight",
        maxIter=30,
        maxDepth=5,
        maxBins=32,
        stepSize=0.1,
        subsamplingRate=0.8,
        seed=random_seed
    )

    pipeline = Pipeline(
        stages=preprocessing_stages + [classifier]
    )

    return pipeline