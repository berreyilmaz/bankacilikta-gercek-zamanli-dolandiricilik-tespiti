from pyspark.sql import SparkSession

PACKAGES = ",".join([
    "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.3",
    "com.datastax.spark:spark-cassandra-connector_2.12:3.5.1",
    "org.elasticsearch:elasticsearch-spark-30_2.12:8.15.3",
])

spark = (SparkSession.builder
         .appName("connector-test")
         .master("local[*]")
         .config("spark.jars.packages", PACKAGES)
         .config("spark.cassandra.connection.host", "localhost")
         .config("spark.cassandra.connection.port", "9042")
         .config("spark.es.nodes", "localhost")
         .config("spark.es.port", "9200")
         .config("spark.es.nodes.wan.only", "true")
         .getOrCreate())
spark.sparkContext.setLogLevel("WARN")

# 1) KAFKA: transactions topic'ini bastan oku
kafka_df = (spark.read.format("kafka")
            .option("kafka.bootstrap.servers", "localhost:9092")
            .option("subscribe", "transactions")
            .option("startingOffsets", "earliest")
            .load())
kafka_df.selectExpr("CAST(key AS STRING)", "CAST(value AS STRING)", "partition", "offset").show(truncate=False)
print(">>> KAFKA OK, mesaj sayisi:", kafka_df.count())

# 2) CASSANDRA: yaz ve geri oku
test_df = spark.createDataFrame([(1, "merhaba cassandra"), (2, "spark buraya yazdi")], ["id", "mesaj"])
(test_df.write.format("org.apache.spark.sql.cassandra")
 .options(keyspace="fraud", table="connector_test")
 .mode("append").save())
cass_df = (spark.read.format("org.apache.spark.sql.cassandra")
           .options(keyspace="fraud", table="connector_test").load())
cass_df.show()
print(">>> CASSANDRA OK, satir sayisi:", cass_df.count())

# 3) ELASTICSEARCH: yaz ve geri oku
(test_df.write.format("org.elasticsearch.spark.sql")
 .option("es.resource", "connector-test")
 .mode("append").save())
es_df = spark.read.format("org.elasticsearch.spark.sql").load("connector-test")
es_df.show()
print(">>> ELASTICSEARCH OK, dokuman sayisi:", es_df.count())

spark.stop()
