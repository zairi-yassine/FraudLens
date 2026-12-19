import os
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, count, sum, avg, date_format, round, when

spark = SparkSession.builder \
    .appName("FraudLens-Gold-Analytics") \
    .config("spark.hadoop.fs.s3a.endpoint", "http://minio:9000") \
    .config("spark.hadoop.fs.s3a.access.key", os.environ.get("MINIO_ROOT_USER", "minioadmin")) \
    .config("spark.hadoop.fs.s3a.secret.key", os.environ.get("MINIO_ROOT_PASSWORD", "minioadmin")) \
    .config("spark.hadoop.fs.s3a.path.style.access", "true") \
    .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem") \
    .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension") \
    .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog") \
    .getOrCreate()

df = spark.read.format("delta").load("s3a://fraudlens/silver/transactions_clean/")

# 1. Fraudes par pays
df.groupBy("country").agg(count("*").alias("total_tx"), sum("is_fraud").alias("fraudes")) \
  .write.format("delta").mode("overwrite").save("s3a://fraudlens/gold/fraudes_par_pays")

# 2. Fraudes par canal
df.groupBy("channel").agg(count("*").alias("total_tx"), sum("is_fraud").alias("fraudes")) \
  .write.format("delta").mode("overwrite").save("s3a://fraudlens/gold/fraudes_par_canal")

# ==========================================
# TABLE 3 : Évolution temporelle (par jour)
# ==========================================
print("Création de la table Gold : evolution_temporelle (par jour)...")

# On caste la colonne timestamp (String) en Timestamp, puis on extrait le jour
gold_temps = df.withColumn("timestamp_ts", col("timestamp").cast("timestamp")) \
    .withColumn("jour", date_format(col("timestamp_ts"), "yyyy-MM-dd")) \
    .groupBy("jour").agg(
        count("*").alias("total_transactions"),
        sum("is_fraud").alias("total_fraudes"),
        round(sum(col("amount") * col("is_fraud")), 2).alias("montant_fraude")
    ).orderBy("jour")

gold_temps.write.format("delta") \
    .mode("overwrite") \
    .option("overwriteSchema", "true") \
    .save("s3a://fraudlens/gold/evolution_temporelle")

# 4. NOUVEAU : Analyse du risque (Vélocité et Distance)
df.withColumn("segment_risque",
    when((col("txns_last_1h") > 5) | (col("km_from_last") > 100), "Haut Risque").otherwise("Normal")
).groupBy("segment_risque").agg(count("*").alias("total_tx"), sum("is_fraud").alias("fraudes")) \
 .write.format("delta").mode("overwrite").save("s3a://fraudlens/gold/analyse_risque")

# 5. NOUVEAU : Impact des refus
df.groupBy("is_declined").agg(count("*").alias("total_tx"), sum("is_fraud").alias("fraudes"), round(sum(col("amount") * col("is_fraud")), 2).alias("montant_fraude")) \
  .write.format("delta").mode("overwrite").save("s3a://fraudlens/gold/impact_refus")

# 6. NOUVEAU : Top clients fraudés
df.filter(col("is_fraud") == 1).groupBy("customer_id").count().orderBy(col("count").desc()).limit(10) \
  .write.format("delta").mode("overwrite").save("s3a://fraudlens/gold/top_clients_fraudes")

print("✅ 6 tables Gold générées !")