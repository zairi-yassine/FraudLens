import os
import time
from datetime import datetime, timezone

from pyspark.ml import PipelineModel
from pyspark.sql import SparkSession
from pyspark.sql.functions import coalesce, col, dayofweek, from_json, hour, lit, to_timestamp, udf
from pyspark.sql.types import DoubleType, FloatType, IntegerType, StringType, StructField, StructType

# Le modèle entraîné par le job ML (train_fraud_model.py) est dans MinIO.
# Je le charge ici pour prédire la fraude en temps réel, au lieu de
# simplement compter le label is_fraud du dataset comme avant.
MODEL_PATH = "s3a://fraudlens/models/fraud_model"

spark = SparkSession.builder \
    .appName("FraudLens-Realtime-Scoring") \
    .config("spark.hadoop.fs.s3a.endpoint", "http://minio:9000") \
    .config("spark.hadoop.fs.s3a.access.key", os.environ.get("MINIO_ROOT_USER", "minioadmin")) \
    .config("spark.hadoop.fs.s3a.secret.key", os.environ.get("MINIO_ROOT_PASSWORD", "minioadmin")) \
    .config("spark.hadoop.fs.s3a.path.style.access", "true") \
    .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem") \
    .getOrCreate()

# Je lis toutes les colonnes dont le modèle a besoin pour ses features :
# amount, channel, country, currency et le timestamp (heure + jour).
# Je garde aussi is_fraud pour la table transactions_realtime historique,
# mais Grafana ne l'utilise plus : il lit les prédictions.
schema = StructType([
    StructField("transaction_id", StringType(), True),
    StructField("amount", FloatType(), True),
    StructField("currency", StringType(), True),
    StructField("channel", StringType(), True),
    StructField("country", StringType(), True),
    StructField("is_fraud", IntegerType(), True),
    StructField("timestamp", StringType(), True),
])

# Lecture de Kafka
df = spark.readStream \
    .format("kafka") \
    .option("kafka.bootstrap.servers", "kafka:29092") \
    .option("subscribe", "transactions_topic") \
    .load()

# Parsing du JSON envoyé par le producer
df_parsed = df.select(
    from_json(col("value").cast("string"), schema).alias("data")
).select("data.*")

# --- Chargement du modèle ---
# Au premier démarrage, le modèle n'existe pas encore (il faut d'abord
# lancer le DAG qui entraîne). Je ne veux pas que le streaming plante
# en boucle : si le modèle est absent, je continue d'écrire le flux brut
# et je réessaie de le charger plus tard, une fois par minute maximum.
model = None
model_loaded_at = None
last_load_attempt = 0


def try_load_model():
    global model, model_loaded_at, last_load_attempt
    if model is not None:
        return
    now = time.time()
    if now - last_load_attempt < 60:
        return
    last_load_attempt = now
    try:
        model = PipelineModel.load(MODEL_PATH)
        model_loaded_at = datetime.now(timezone.utc).isoformat()
        print(f"✅ Modèle chargé depuis {MODEL_PATH}")
    except Exception:
        print("⏳ Modèle pas encore entraîné : je continue sans prédiction, "
              "je réessaierai dans une minute. Lance le DAG Airflow pour l'entraîner.")


# Spark ML renvoie un vecteur de probabilités [proba_normale, proba_fraude].
# Je récupère juste la probabilité de fraude, plus lisible dans Grafana.
fraud_probability = udf(
    lambda vector: float(vector[1]) if vector is not None else 0.0,
    DoubleType(),
)


def write_to_postgres(batch_df, table):
    batch_df.write \
        .format("jdbc") \
        .option("url", "jdbc:postgresql://postgres:5432/fraudlens") \
        .option("dbtable", table) \
        .option("user", os.environ.get("POSTGRES_USER", "admin")) \
        .option("password", os.environ.get("POSTGRES_PASSWORD", "adminpassword")) \
        .option("driver", "org.postgresql.Driver") \
        .mode("append") \
        .save()


def process_batch(batch_df, batch_id):
    # Un micro-batch vide ne doit rien écrire (et peut faire échouer JDBC).
    if batch_df.isEmpty():
        return

    # 1. Je garde le flux brut comme avant : Grafana l'utilise pour
    #    le panel "Flux de Transactions".
    raw = batch_df.select("transaction_id", "amount", "is_fraud", "timestamp")
    write_to_postgres(raw, "transactions_realtime")

    # 2. Si le modèle est prêt, je prédis chaque transaction du batch.
    try_load_model()
    if model is None:
        return

    # Je prépare les mêmes features qu'à l'entraînement.
    # Les valeurs manquantes sont remplacées par des valeurs neutres
    # pour ne jamais bloquer le flux temps réel.
    prepared = batch_df \
        .withColumn("amount", coalesce(col("amount").cast("double"), lit(0.0))) \
        .withColumn("channel", coalesce(col("channel"), lit("unknown"))) \
        .withColumn("country", coalesce(col("country"), lit("unknown"))) \
        .withColumn("currency", coalesce(col("currency"), lit("unknown"))) \
        .withColumn("event_time", to_timestamp(col("timestamp"))) \
        .withColumn("hour", coalesce(hour(col("event_time")).cast("double"), lit(0.0))) \
        .withColumn("day_of_week", coalesce(dayofweek(col("event_time")).cast("double"), lit(0.0)))

    predictions = model.transform(prepared).select(
        col("transaction_id"),
        col("timestamp"),
        col("amount"),
        fraud_probability(col("probability")).alias("fraud_probability"),
        col("prediction").cast("integer").alias("prediction"),
        lit(model_loaded_at).alias("model_loaded_at"),
    )
    write_to_postgres(predictions, "fraud_predictions")


# Je traite un micro-batch toutes les 10 secondes : assez réactif pour
# la démo Grafana, sans écrire dans Postgres en continu.
query = df_parsed.writeStream \
    .foreachBatch(process_batch) \
    .outputMode("append") \
    .trigger(processingTime="10 seconds") \
    .option("checkpointLocation", "s3a://fraudlens/checkpoints/realtime_postgres") \
    .start()

query.awaitTermination()
