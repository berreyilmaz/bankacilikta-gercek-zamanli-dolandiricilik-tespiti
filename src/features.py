"""
Özellik Mühendisliği (Feature Engineering)

Gerçek Zamanlı Finansal Dolandırıcılık Tespit Sistemi

Amaç:
    Finansal işlem verilerinden tutar, sıklık ve
    davranış temelli özellikler oluşturmak.

    Batch ve streaming ortamlarında tutarlı
    hesaplama yöntemleri kullanmak.

    Gelecekteki işlemlerin modele sızmasını önlemek.
"""

from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql.window import Window

def add_user_key(df: DataFrame) -> DataFrame:
    """
    card1 ve addr1 üzerinden yaklaşık bir kullanıcı
    anahtarı oluşturur.

    Eksik kart veya adres bilgisinde TransactionID
    üzerinden benzersiz bir geçici anahtar kullanır.
    """

    card = F.trim(F.col("card1").cast("string"))
    address = F.trim(F.col("addr1").cast("string"))

    # Sayısal kimlik değerlerini standartlaştır
    card = F.when(
        card.rlike(r"^[0-9]+(\.0+)?$"),
        card.cast("double").cast("long")
    )

    address = F.when(
        address.rlike(r"^[0-9]+(\.0+)?$"),
        address.cast("double").cast("long")
    )

    valid_key = card.isNotNull() & address.isNotNull()

    return (
        df.withColumn("user_key_valid", valid_key)
        .withColumn(
            "user_id",
            F.when(
                F.col("user_key_valid"),
                F.concat(
                    F.lit("card:"),
                    card.cast("string"),
                    F.lit("|addr:"),
                    address.cast("string")
                )
            ).otherwise(
                F.concat(
                    F.lit("txn:"),
                    F.col("TransactionID").cast("string")
                )
            )
        )
    )
def add_amount_features(df: DataFrame) -> DataFrame:
    """
    İşlem tutarına dayalı özellikleri oluşturur.

    Kullanıcı geçmişi yalnızca mevcut işlemden
    önceki zaman dilimlerini kapsar.
    """

    # Kullanıcı bazlı geçmiş işlem penceresi
    history_window = (
        Window.partitionBy("user_id")
        .orderBy("TransactionDT")
        .rangeBetween(Window.unboundedPreceding, -1)
    )

    df = (
        df.withColumn(
            "log_amount",
            F.log10(F.col("TransactionAmt") + 1)
        )
        .withColumn(
            "history_amount_count",
            F.count("TransactionAmt").over(history_window)
        )
        .withColumn(
            "history_amount_mean",
            F.avg("TransactionAmt").over(history_window)
        )
        .withColumn(
            "history_amount_std",
            F.stddev_pop("TransactionAmt").over(history_window)
        )
    )

    # Z-skoru hesaplaması için yeterli geçmiş kontrolü
    ready = (
        (F.col("history_amount_count") >= 2)
        & (F.col("history_amount_std") > 0)
    )

    df = df.withColumn(
        "amount_history_ready",
        F.coalesce(ready, F.lit(False)).cast("int")
    )

    # Kullanıcının geçmiş işlem ortalamasından sapması
    df = df.withColumn(
        "amount_zscore",
        F.when(
            F.col("amount_history_ready") == 1,
            (
                F.col("TransactionAmt")
                - F.col("history_amount_mean")
            ) / F.col("history_amount_std")
        ).otherwise(F.lit(0.0))
    )
    

    return df
def add_frequency_features(df: DataFrame) -> DataFrame:
    """
    Kullanıcının geçmiş işlem sıklığına dayalı
    özellikleri oluşturur.

    Mevcut işlem ve aynı saniyede gerçekleşen
    işlemler geçmiş hesaplamalarından hariç tutulur.
    """

    base_window = (
        Window.partitionBy("user_id")
        .orderBy("TransactionDT")
    )

    # Önceki 1 saat
    window_1h = base_window.rangeBetween(-3600, -1)

    # Önceki 24 saat
    window_24h = base_window.rangeBetween(-86400, -1)

    # Kullanıcının tüm geçmişi
    history_window = base_window.rangeBetween(
        Window.unboundedPreceding,
        -1
    )

    df = (
        df.withColumn(
            "txn_count_1h",
            F.count(F.lit(1)).over(window_1h)
        )
        .withColumn(
            "txn_count_24h",
            F.count(F.lit(1)).over(window_24h)
        )
        .withColumn(
            "last_txn_time",
            F.max("TransactionDT").over(history_window)
        )
    )

    # Önceki işlem bulunuyor mu?
    df = df.withColumn(
        "has_previous_txn",
        F.col("last_txn_time").isNotNull().cast("int")
    )

    # Son işlemden itibaren geçen süre
    df = df.withColumn(
        "time_since_last_txn",
        F.when(
            F.col("has_previous_txn") == 1,
            F.col("TransactionDT") - F.col("last_txn_time")
        ).otherwise(F.lit(-1)).cast("long")
    )

    return df
def add_behavior_features(
    df: DataFrame,
    min_hour_history: int = 5
) -> DataFrame:
    """
    Kullanıcı davranışlarına dayalı özellikleri oluşturur.

    - Yeni e-posta alan adı
    - Yeni cihaz bilgisi
    - Alışılmadık işlem saati

    Yalnızca mevcut işlemden önceki kayıtlar kullanılır.
    """

    # Eksik metin değerlerini standartlaştır

    def normalize_text(column_name):

        value = F.lower(
            F.trim(F.col(column_name).cast("string"))
        )

        return F.when(
            value.isNull()
            | value.isin("", "nan", "null"),
            F.lit(None).cast("string")
        ).otherwise(value)

    df = (
        df.withColumn(
            "email_domain_normalized",
            normalize_text("P_emaildomain")
        )
        .withColumn(
            "device_normalized",
            normalize_text("DeviceInfo")
        )
        .withColumn(
            "transaction_hour",
            (
                F.floor(F.col("TransactionDT") / 3600) % 24
            ).cast("int")
        )
    )

    # Kullanıcının geçmiş işlem penceresi

    history_window = (
        Window.partitionBy("user_id")
        .orderBy("TransactionDT")
        .rangeBetween(Window.unboundedPreceding, -1)
    )

    # Kullanıcının aynı e-posta domainine ait geçmişi

    email_window = (
        Window.partitionBy(
            "user_id",
            "email_domain_normalized"
        )
        .orderBy("TransactionDT")
        .rangeBetween(Window.unboundedPreceding, -1)
    )

    # Kullanıcının aynı cihaz bilgisine ait geçmişi

    device_window = (
        Window.partitionBy(
            "user_id",
            "device_normalized"
        )
        .orderBy("TransactionDT")
        .rangeBetween(Window.unboundedPreceding, -1)
    )

    # Kullanıcının aynı saatteki işlem geçmişi

    hour_window = (
        Window.partitionBy(
            "user_id",
            "transaction_hour"
        )
        .orderBy("TransactionDT")
        .rangeBetween(Window.unboundedPreceding, -1)
    )

    # Geçmiş davranış istatistikleri

    df = (
        df.withColumn(
            "history_txn_count",
            F.count(F.lit(1)).over(history_window)
        )
        .withColumn(
            "history_known_email_count",
            F.count("email_domain_normalized")
            .over(history_window)
        )
        .withColumn(
            "history_known_device_count",
            F.count("device_normalized")
            .over(history_window)
        )
        .withColumn(
            "same_email_history_count",
            F.count("email_domain_normalized")
            .over(email_window)
        )
        .withColumn(
            "same_device_history_count",
            F.count("device_normalized")
            .over(device_window)
        )
        .withColumn(
            "same_hour_history_count",
            F.count(F.lit(1)).over(hour_window)
        )
    )

    # Eksik bilgi göstergeleri

    df = (
        df.withColumn(
            "email_missing",
            F.col("email_domain_normalized")
            .isNull().cast("int")
        )
        .withColumn(
            "device_missing",
            F.col("device_normalized")
            .isNull().cast("int")
        )
    )

    # Karşılaştırma yapılabilmesi için geçmiş kontrolü

    df = (
        df.withColumn(
            "email_history_ready",
            (
                (F.col("history_known_email_count") > 0)
                & (F.col("email_missing") == 0)
            ).cast("int")
        )
        .withColumn(
            "device_history_ready",
            (
                (F.col("history_known_device_count") > 0)
                & (F.col("device_missing") == 0)
            ).cast("int")
        )
        .withColumn(
            "hour_history_ready",
            (
                F.col("history_txn_count") >= min_hour_history
            ).cast("int")
        )
    )

    # Yeni e-posta domaini kontrolü

    df = df.withColumn(
        "is_new_email_domain",
        F.when(
            (F.col("email_history_ready") == 1)
            & (F.col("same_email_history_count") == 0),
            1
        ).otherwise(0)
    )

    # Yeni cihaz kontrolü

    df = df.withColumn(
        "is_new_device",
        F.when(
            (F.col("device_history_ready") == 1)
            & (F.col("same_device_history_count") == 0),
            1
        ).otherwise(0)
    )

    # Alışılmadık saat kontrolü

    df = df.withColumn(
        "is_unusual_hour",
        F.when(
            (F.col("hour_history_ready") == 1)
            & (F.col("same_hour_history_count") == 0),
            1
        ).otherwise(0)
    )

    return df