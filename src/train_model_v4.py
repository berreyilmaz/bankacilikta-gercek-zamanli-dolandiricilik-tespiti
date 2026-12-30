"""
GBT v4 model geliştirme modülü.

v2/v3 ön işleme mantığı korunur; tek fark özellik
sayısının sabit 61 olmak zorunda olmamasıdır.
"""

from pyspark.ml import Pipeline
from pyspark.ml.classification import GBTClassifier
from pyspark.ml.feature import SQLTransformer, StringIndexer, VectorAssembler


def build_preprocessing_stages_v4(base_numeric_features, new_numeric_features, categorical_features):
    expressions = []
    prepared_numeric_columns = []

    for column in new_numeric_features:
        output_column = f"v4_numeric_{column}"
        value = f"TRY_CAST(`{column}` AS DOUBLE)"
        expressions.append(f"""
            CASE
                WHEN {value} IS NULL
                    OR isnan({value})
                    OR ABS({value}) = CAST('Infinity' AS DOUBLE)
                THEN CAST(-999 AS DOUBLE)
                ELSE {value}
            END AS `{output_column}`
        """)
        prepared_numeric_columns.append(output_column)

    prepared_categorical_columns = []

    for column in categorical_features:
        output_column = f"v4_category_{column}"
        value = f"TRIM(CAST(`{column}` AS STRING))"
        expressions.append(f"""
            CASE
                WHEN {value} IS NULL
                    OR LOWER({value}) IN ('', 'nan', 'null')
                THEN CAST(NULL AS STRING)
                ELSE {value}
            END AS `{output_column}`
        """)
        prepared_categorical_columns.append(output_column)

    preprocessor = SQLTransformer(
        statement="SELECT *, " + ", ".join(expressions) + " FROM __THIS__"
    )

    indexed_columns = [f"v4_index_{column}" for column in categorical_features]

    indexer = StringIndexer(
        inputCols=prepared_categorical_columns,
        outputCols=indexed_columns,
        handleInvalid="keep"
    )

    assembler_columns = list(base_numeric_features) + prepared_numeric_columns + indexed_columns

    assembler = VectorAssembler(
        inputCols=assembler_columns,
        outputCol="features",
        handleInvalid="error"
    )

    expected = len(base_numeric_features) + len(new_numeric_features) + len(categorical_features)
    assert len(assembler_columns) == expected

    return [preprocessor, indexer, assembler]


def build_gbt_v4_pipeline(base_numeric_features, new_numeric_features, categorical_features,
                          max_iter=100, max_depth=7, max_bins=64, step_size=0.1,
                          subsampling_rate=0.8, random_seed=42):
    stages = build_preprocessing_stages_v4(
        base_numeric_features, new_numeric_features, categorical_features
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

    return Pipeline(stages=stages + [classifier])
