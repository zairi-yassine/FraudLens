from pyspark.sql import SparkSession
from pyspark.sql.functions import col, to_date, trim, upper

# Configuration Spark
spark = SparkSession.builder \
    .appName("Silver_Customers") \
    .config("spark.hadoop.fs.s3a.endpoint", "http://minio:9000") \
    .config("spark.hadoop.fs.s3a.access.key", "minioadmin") \
    .config("spark.hadoop.fs.s3a.secret.key", "minioadmin") \
    .config("spark.hadoop.fs.s3a.path.style.access", "true") \
    .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem") \
    .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension") \
    .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog") \
    .getOrCreate()

print("Lecture de la couche Bronze des clients...")

# 1. Lire la table Bronze
df_bronze = spark.read.format("delta").load("s3a://fraudlens/bronze/customers/")
print(f"Nombre de clients bruts : {df_bronze.count()}")

# 2. Nettoyage et typage
df_silver = df_bronze \
    .dropDuplicates(["customer_id"]) \
    .filter(col("customer_id").isNotNull()) \
    .withColumn("full_name", trim(col("full_name"))) \
    .withColumn("country", upper(trim(col("country")))) \
    .withColumn("city", trim(col("city"))) \
    .withColumn("date_of_birth", to_date(col("date_of_birth"))) \
    .withColumn("joined_on", to_date(col("joined_on")))

# 3. Écriture dans la couche Silver
print("Écriture de la couche Silver des clients...")
df_silver.write \
    .format("delta") \
    .mode("overwrite") \
    .save("s3a://fraudlens/silver/customers_clean/")

print("✅ Job Silver Customers terminé avec succès !")