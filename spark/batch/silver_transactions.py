import os
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, to_timestamp, when, trim
from delta import *

# Configuration Spark + Delta + S3A
spark = SparkSession.builder \
    .appName("FraudLens-Silver") \
    .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension") \
    .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog") \
    .config("spark.hadoop.fs.s3a.endpoint", "http://minio:9000") \
    .config("spark.hadoop.fs.s3a.access.key", "minioadmin") \
    .config("spark.hadoop.fs.s3a.secret.key", "minioadmin") \
    .config("spark.hadoop.fs.s3a.path.style.access", "true") \
    .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem") \
    .getOrCreate()

spark.sparkContext.setLogLevel("WARN")

# 1. Lire la couche Bronze
print("Lecture de la couche Bronze...")
df_bronze = spark.read.format("delta").load("s3a://fraudlens/bronze/transactions")

# 2. Nettoyage et typage
print("Nettoyage des données...")
df_silver = df_bronze \
    .filter(col("transaction_id").isNotNull()) \
    .filter(col("amount") > 0) \
    .withColumn("timestamp", to_timestamp(col("timestamp"), "yyyy-MM-dd'T'HH:mm:ss.SSS'Z'")) \
    .withColumn("is_fraud", when(col("is_fraud") == 1, 1).otherwise(0)) \
    .dropDuplicates(["transaction_id"])

# 3. Écriture dans la couche Silver (mode overwrite pour le batch)
print("Écriture dans la couche Silver...")
df_silver.write \
    .format("delta") \
    .mode("overwrite") \
    .save("s3a://fraudlens/silver/transactions_clean")

print("Traitement Silver terminé !")