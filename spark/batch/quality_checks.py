import os
from pyspark.sql import SparkSession
from pyspark.sql.functions import col

spark = SparkSession.builder \
    .appName("FraudLens-Quality") \
    .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension") \
    .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog") \
    .config("spark.hadoop.fs.s3a.endpoint", "http://minio:9000") \
    .config("spark.hadoop.fs.s3a.access.key", os.environ.get("MINIO_ROOT_USER", "minioadmin")) \
    .config("spark.hadoop.fs.s3a.secret.key", os.environ.get("MINIO_ROOT_PASSWORD", "minioadmin")) \
    .config("spark.hadoop.fs.s3a.path.style.access", "true") \
    .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem") \
    .getOrCreate()

spark.sparkContext.setLogLevel("ERROR")
print("Lecture de la couche Silver pour validation...")
df = spark.read.format("delta").load("s3a://fraudlens/silver/transactions_clean")

null_ids = df.filter(col("transaction_id").isNull()).count()
print(f"Check 1 : Aucun transaction_id null. ({null_ids} trouves)")

negative_amounts = df.filter(col("amount") <= 0).count()
print(f"Check 2 : Tous les montants sont > 0. ({negative_amounts} trouves)")

invalid_fraud = df.filter(~col("is_fraud").isin(0, 1)).count()
print(f"Check 3 : is_fraud est toujours 0 ou 1. ({invalid_fraud} trouves)")

print("==========================================")
print(f"Nombre total de transactions valides : {df.count()}")
print("==========================================")
