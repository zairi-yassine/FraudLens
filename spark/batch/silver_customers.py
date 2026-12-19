import os
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, current_date, lit, to_date, trim, upper, when

# Configuration Spark
spark = SparkSession.builder \
    .appName("Silver_Customers") \
    .config("spark.hadoop.fs.s3a.endpoint", "http://minio:9000") \
    .config("spark.hadoop.fs.s3a.access.key", os.environ.get("MINIO_ROOT_USER", "minioadmin")) \
    .config("spark.hadoop.fs.s3a.secret.key", os.environ.get("MINIO_ROOT_PASSWORD", "minioadmin")) \
    .config("spark.hadoop.fs.s3a.path.style.access", "true") \
    .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem") \
    .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension") \
    .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog") \
    .getOrCreate()

print("Lecture de la couche Bronze des clients...")

# 1. Lire la table Bronze
df_bronze = spark.read.format("delta").load("s3a://fraudlens/bronze/customers/")
print(f"Nombre de clients bruts : {df_bronze.count()}")


def clean_date(column):
    """Parse a date and null out implausible values.

    Some generated customers carry dates before 1900 (or in the future).
    Writing those to Parquet raises WRITE_ANCIENT_DATETIME in Spark 3.x,
    and they are data-quality errors anyway, so Silver keeps the row but
    drops the bogus date instead of failing the whole job.
    """
    parsed = to_date(col(column))
    return when(
        parsed.between(lit("1900-01-01").cast("date"), current_date()),
        parsed,
    ).otherwise(lit(None).cast("date"))


# 2. Nettoyage et typage
df_silver = df_bronze \
    .dropDuplicates(["customer_id"]) \
    .filter(col("customer_id").isNotNull()) \
    .withColumn("full_name", trim(col("full_name"))) \
    .withColumn("country", upper(trim(col("country")))) \
    .withColumn("city", trim(col("city"))) \
    .withColumn("date_of_birth", clean_date("date_of_birth")) \
    .withColumn("joined_on", clean_date("joined_on"))

# 3. Écriture dans la couche Silver
print("Écriture de la couche Silver des clients...")
df_silver.write \
    .format("delta") \
    .mode("overwrite") \
    .option("overwriteSchema", "true") \
    .save("s3a://fraudlens/silver/customers_clean/")

print("✅ Job Silver Customers terminé avec succès !")
