import os
from pyspark.sql import SparkSession
from pyspark.sql.functions import coalesce, col, to_timestamp, when

# Configuration Spark pour MinIO (comme d'habitude)
spark = SparkSession.builder \
    .appName("Silver_Transactions") \
    .config("spark.hadoop.fs.s3a.endpoint", "http://minio:9000") \
    .config("spark.hadoop.fs.s3a.access.key", os.environ.get("MINIO_ROOT_USER", "minioadmin")) \
    .config("spark.hadoop.fs.s3a.secret.key", os.environ.get("MINIO_ROOT_PASSWORD", "minioadmin")) \
    .config("spark.hadoop.fs.s3a.path.style.access", "true") \
    .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem") \
    .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension") \
    .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog") \
    .getOrCreate()

print("Lecture de la couche Bronze...")

# 1. Lire la table Bronze
df_bronze = spark.read.format("delta").load("s3a://fraudlens/bronze/transactions/")

print(f"Nombre de lignes brutes : {df_bronze.count()}")

# 2. Nettoyage et typage
# Le producer envoie un timestamp ISO (datetime.now().isoformat()),
# alors que l'ancien format attendu était dd/MM/yyyy HH:mm : le parsing
# renvoyait NULL, ce qui vidait la colonne jour de la table Gold
# evolution_temporelle. On accepte les deux formats.
df_silver = df_bronze \
    .dropDuplicates(["transaction_id"]) \
    .filter(col("transaction_id").isNotNull()) \
    .filter(col("amount") > 0) \
    .withColumn("timestamp", coalesce(
        to_timestamp(col("timestamp"), "yyyy-MM-dd'T'HH:mm:ss.SSSSSS"),
        to_timestamp(col("timestamp"), "yyyy-MM-dd'T'HH:mm:ss"),
        to_timestamp(col("timestamp"), "yyyy-MM-dd HH:mm:ss"),
        to_timestamp(col("timestamp"), "dd/MM/yyyy HH:mm"),
    )) \
    .withColumn("is_fraud", when(col("is_fraud") == 1, 1).otherwise(0))

# 3. Écriture dans la couche Silver
print("Écriture de la couche Silver...")
df_silver.write \
    .format("delta") \
    .mode("overwrite") \
    .option("overwriteSchema", "true") \
    .save("s3a://fraudlens/silver/transactions_clean/")

print("✅ Job Silver Transactions terminé avec succès !")
