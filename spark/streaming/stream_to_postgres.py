from pyspark.sql import SparkSession
from pyspark.sql.functions import col, from_json, current_timestamp
from pyspark.sql.types import StructType, StructField, StringType, FloatType, IntegerType

spark = SparkSession.builder \
    .appName("FraudLens-Realtime-Grafana") \
    .config("spark.hadoop.fs.s3a.endpoint", "http://minio:9000") \
    .config("spark.hadoop.fs.s3a.access.key", "minioadmin") \
    .config("spark.hadoop.fs.s3a.secret.key", "minioadmin") \
    .config("spark.hadoop.fs.s3a.path.style.access", "true") \
    .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem") \
    .getOrCreate()

# Schéma simplifié pour le temps réel
schema = StructType([
    StructField("transaction_id", StringType(), True),
    StructField("amount", FloatType(), True),
    StructField("is_fraud", IntegerType(), True),
    StructField("timestamp", StringType(), True)
])

# Lecture de Kafka
df = spark.readStream \
    .format("kafka") \
    .option("kafka.bootstrap.servers", "kafka:29092") \
    .option("subscribe", "transactions_topic") \
    .load()

# Parsing
df_parsed = df.select(from_json(col("value").cast("string"), schema).alias("data")).select("data.*")

# Écriture dans Postgres en temps réel
# Note : On utilise foreachBatch pour écrire dans Postgres
def write_to_postgres(batch_df, batch_id):
    batch_df.write \
        .format("jdbc") \
        .option("url", "jdbc:postgresql://postgres:5432/fraudlens") \
        .option("dbtable", "transactions_realtime") \
        .option("user", "admin") \
        .option("password", "adminpassword") \
        .option("driver", "org.postgresql.Driver") \
        .mode("append") \
        .save()

query = df_parsed.writeStream \
    .foreachBatch(write_to_postgres) \
    .outputMode("append") \
    .option("checkpointLocation", "s3a://fraudlens/checkpoints/realtime_postgres") \
    .start()

query.awaitTermination()