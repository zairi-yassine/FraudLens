import os
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, from_json
from pyspark.sql.types import StructType, StructField, StringType, FloatType, IntegerType

# Configuration de Spark avec S3A (MinIO) et Delta Lake
spark = SparkSession.builder \
    .appName("FraudLens-Bronze") \
    .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension") \
    .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog") \
    .config("spark.hadoop.fs.s3a.endpoint", "http://minio:9000") \
    .config("spark.hadoop.fs.s3a.access.key", os.environ.get("MINIO_ROOT_USER", "minioadmin")) \
    .config("spark.hadoop.fs.s3a.secret.key", os.environ.get("MINIO_ROOT_PASSWORD", "minioadmin")) \
    .config("spark.hadoop.fs.s3a.path.style.access", "true") \
    .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem") \
    .getOrCreate()

# Réduire le niveau de log de Spark pour y voir plus clair
spark.sparkContext.setLogLevel("WARN")

# ==========================================
# DÉFINITION DU SCHÉMA (Basé sur mon nouveau producer.py)
# ==========================================
json_schema = StructType([
    StructField("transaction_id", StringType(), True),
    StructField("customer_id", StringType(), True),
    StructField("merchant_id", IntegerType(), True),
    StructField("amount", FloatType(), True),
    StructField("timestamp", StringType(), True),
    StructField("currency", StringType(), True),
    StructField("channel", StringType(), True),
    StructField("country", StringType(), True),
    StructField("txns_last_1h", FloatType(), True),
    StructField("km_from_last", FloatType(), True),
    StructField("is_declined", IntegerType(), True),
    StructField("is_fraud", IntegerType(), True)
])

# ==========================================
# LECTURE DE KAFKA
# ==========================================
df_kafka = spark.readStream \
    .format("kafka") \
    .option("kafka.bootstrap.servers", "kafka:29092") \
    .option("subscribe", "transactions_topic") \
    .option("startingOffsets", "earliest") \
    .option("maxOffsetsPerTrigger", 10000) \
    .load()

# Le message Kafka arrive sous forme de bytes dans la colonne "value"
# On le convertit en String, puis on parse le JSON
df_parsed = df_kafka.select(
    from_json(col("value").cast("string"), json_schema).alias("data")
).select("data.*")

# ==========================================
# ÉCRITURE DANS MINIO (COUCHE BRONZE)
# ==========================================
query = df_parsed.writeStream \
    .format("delta") \
    .outputMode("append") \
    .option("checkpointLocation", "s3a://fraudlens/checkpoints/bronze_transactions_v2") \
    .start("s3a://fraudlens/bronze/transactions")

print("Le job Spark Streaming tourne... Attente de données de Kafka.")
query.awaitTermination()