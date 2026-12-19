import os
from pyspark.sql import SparkSession

spark = SparkSession.builder \
    .appName("Export-Gold-Postgres") \
    .config("spark.hadoop.fs.s3a.endpoint", "http://minio:9000") \
    .config("spark.hadoop.fs.s3a.access.key", os.environ.get("MINIO_ROOT_USER", "minioadmin")) \
    .config("spark.hadoop.fs.s3a.secret.key", os.environ.get("MINIO_ROOT_PASSWORD", "minioadmin")) \
    .config("spark.hadoop.fs.s3a.path.style.access", "true") \
    .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem") \
    .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension") \
    .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog") \
    .getOrCreate()

# Configuration JDBC
jdbc_url = "jdbc:postgresql://postgres:5432/fraudlens"
properties = {
    "user": os.environ.get("POSTGRES_USER", "admin"),
    "password": os.environ.get("POSTGRES_PASSWORD", "adminpassword"),
    "driver": "org.postgresql.Driver"
}

tables = [
    "fraudes_par_pays", "fraudes_par_canal", "evolution_temporelle",
    "analyse_risque", "impact_refus", "top_clients_fraudes"
]

for table in tables:
    print(f"Export de {table} vers Postgres...")
    df = spark.read.format("delta").load(f"s3a://fraudlens/gold/{table}")
    
    # On écrit dans Postgres
    df.write.jdbc(url=jdbc_url, table=table, mode="overwrite", properties=properties)
    print(f"✅ {table} exporté.")

print("✅ Toutes les tables Gold sont dans Postgres !")