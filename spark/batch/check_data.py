import os
from pyspark.sql import SparkSession

spark = SparkSession.builder \
    .appName("CheckFraudDistribution") \
    .config("spark.hadoop.fs.s3a.endpoint", "http://minio:9000") \
    .config("spark.hadoop.fs.s3a.access.key", os.environ.get("MINIO_ROOT_USER", "minioadmin")) \
    .config("spark.hadoop.fs.s3a.secret.key", os.environ.get("MINIO_ROOT_PASSWORD", "minioadmin")) \
    .config("spark.hadoop.fs.s3a.path.style.access", "true") \
    .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem") \
    .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension") \
    .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog") \
    .getOrCreate()

print("Lecture de la table Silver...")
df = spark.read.format("delta").load("s3a://fraudlens/silver/transactions_clean/")

print("=== DISTRIBUTION DE is_fraud ===")
df.groupBy("is_fraud").count().show()

print("=== ÉCHANTILLON DE 5 LIGNES ===")
df.select("transaction_id", "amount", "channel", "is_fraud").show(5)