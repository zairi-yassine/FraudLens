import os
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, from_json, current_timestamp
from pyspark.sql.types import StructType, StructField, StringType, IntegerType

# Configuration Spark
spark = SparkSession.builder \
    .appName("Bronze_Customers_CDC") \
    .config("spark.hadoop.fs.s3a.endpoint", "http://minio:9000") \
    .config("spark.hadoop.fs.s3a.access.key", os.environ.get("MINIO_ROOT_USER", "minioadmin")) \
    .config("spark.hadoop.fs.s3a.secret.key", os.environ.get("MINIO_ROOT_PASSWORD", "minioadmin")) \
    .config("spark.hadoop.fs.s3a.path.style.access", "true") \
    .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem") \
    .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension") \
    .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog") \
    .getOrCreate()

# Le schéma correspond exactement à la table PostgreSQL (customers)
customer_schema = StructType([
    StructField("customer_id", IntegerType(), True),
    StructField("full_name", StringType(), True),
    StructField("date_of_birth", StringType(), True),
    StructField("country", StringType(), True),
    StructField("city", StringType(), True),
    StructField("risk_segment", StringType(), True),
    StructField("joined_on", StringType(), True)
])

# Le schéma Debezium (les données sont dans le champ "after" pour les insertions)
debezium_schema = StructType([
    StructField("after", customer_schema, True)
])

print("Connexion à Kafka et attente des données clients...")

# Lecture du flux Kafka (topic Debezium)
df = spark.readStream \
    .format("kafka") \
    .option("kafka.bootstrap.servers", "kafka:29092") \
    .option("subscribe", "fraudlens.public.customers") \
    .option("startingOffsets", "earliest") \
    .load()

# Parsing du JSON Debezium
parsed_df = df.select(
    from_json(col("value").cast("string"), debezium_schema).alias("data")
).select("data.after.*") \
 .withColumn("ingestion_timestamp", current_timestamp())

# Écriture dans MinIO (Couche Bronze)
query = parsed_df.writeStream \
    .format("delta") \
    .outputMode("append") \
    .option("checkpointLocation", "s3a://fraudlens/checkpoints/bronze_customers_v2") \
    .start("s3a://fraudlens/bronze/customers/")

query.awaitTermination()