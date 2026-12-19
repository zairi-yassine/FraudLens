import os
import mlflow
from pyspark.ml import Pipeline
from pyspark.ml.classification import GBTClassifier, RandomForestClassifier
from pyspark.ml.evaluation import BinaryClassificationEvaluator
from pyspark.ml.feature import StringIndexer, VectorAssembler
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, dayofweek, hour

# Je garde le modèle entraîné dans MinIO, au même endroit que les données.
# Le streaming temps réel viendra le charger depuis ce chemin.
MODEL_PATH = "s3a://fraudlens/models/fraud_model"

# Configuration Spark (accès MinIO + Delta Lake)
spark = SparkSession.builder \
    .appName("FraudLens-ML-Training") \
    .config("spark.hadoop.fs.s3a.endpoint", "http://minio:9000") \
    .config("spark.hadoop.fs.s3a.access.key", os.environ.get("MINIO_ROOT_USER", "minioadmin")) \
    .config("spark.hadoop.fs.s3a.secret.key", os.environ.get("MINIO_ROOT_PASSWORD", "minioadmin")) \
    .config("spark.hadoop.fs.s3a.path.style.access", "true") \
    .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem") \
    .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension") \
    .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog") \
    .getOrCreate()

# Configuration MLflow : je trace chaque entraînement (AUC, features, modèle)
mlflow.set_tracking_uri("http://mlflow:5000")
mlflow.set_experiment("Fraud_Detection_Training")

print("1. Chargement des données depuis la couche Silver...")
df = spark.read.format("delta").load("s3a://fraudlens/silver/transactions_clean/")

# Je prépare les colonnes que le modèle va utiliser.
# hour et day_of_week viennent du timestamp : une fraude à 3h du matin
# n'a pas le même sens qu'une fraude en pleine journée.
df = df.withColumn("is_fraud", col("is_fraud").cast("double")) \
       .withColumn("amount", col("amount").cast("double")) \
       .withColumn("hour", hour(col("timestamp")).cast("double")) \
       .withColumn("day_of_week", dayofweek(col("timestamp")).cast("double"))

# Je retire les lignes incomplètes, sinon Spark ML refuse de s'entraîner.
df = df.dropna(subset=["amount", "hour", "day_of_week",
                       "channel", "country", "currency", "is_fraud"])
print(f"   Nombre de lignes chargées : {df.count()}")

# Je sépare train/test AVANT d'apprendre l'encodage des catégories,
# pour que le test ne influence pas l'entraînement (pas de fuite de données).
train_data, test_data = df.randomSplit([0.8, 0.2], seed=42)

print("2. Préparation des Features...")
# Les colonnes texte (channel, country, currency) deviennent des nombres.
# handleInvalid="keep" : si le streaming voit une valeur jamais vue
# à l'entraînement, je la garde au lieu de planter.
indexers = [
    StringIndexer(inputCol="channel", outputCol="channel_idx", handleInvalid="keep"),
    StringIndexer(inputCol="country", outputCol="country_idx", handleInvalid="keep"),
    StringIndexer(inputCol="currency", outputCol="currency_idx", handleInvalid="keep"),
]

FEATURES = ["amount", "hour", "day_of_week",
            "channel_idx", "country_idx", "currency_idx"]
assembler = VectorAssembler(inputCols=FEATURES, outputCol="features")

print("3. Entraînement en cours...")
evaluator = BinaryClassificationEvaluator(
    labelCol="is_fraud", metricName="areaUnderROC")

# Je mets la préparation ET le classifieur dans le même Pipeline.
# Comme ça, le modèle sauvegardé sait refaire exactement les mêmes
# transformations en temps réel : pas de risque de features différentes
# entre l'entraînement et le streaming.
candidates = [
    ("RandomForest", RandomForestClassifier(
        labelCol="is_fraud", featuresCol="features", numTrees=10, seed=42)),
    ("GBT", GBTClassifier(
        labelCol="is_fraud", featuresCol="features", maxIter=10, seed=42)),
]

best_model = None
best_name = None
best_auc = -1.0

for name, classifier in candidates:
    print(f"   -> {name}...")
    try:
        pipeline = Pipeline(stages=indexers + [assembler, classifier])
        with mlflow.start_run(run_name=name):
            model = pipeline.fit(train_data)
            auc = evaluator.evaluate(model.transform(test_data))
            print(f"   AUC {name} : {auc:.4f}")
            mlflow.log_param("model", name)
            mlflow.log_param("features", ",".join(FEATURES))
            mlflow.log_metric("auc", auc)

            # Je garde le meilleur modèle des deux pour le temps réel.
            if auc > best_auc:
                best_model = model
                best_name = name
                best_auc = auc
    except Exception as e:
        print(f"❌ ERREUR FATALE DANS {name} : {e}")

# Je sauvegarde le meilleur Pipeline complet dans MinIO.
# C'est ce fichier que le streaming charge pour prédire en direct.
if best_model is not None:
    best_model.write().overwrite().save(MODEL_PATH)
    print(f"✅ Modèle {best_name} (AUC {best_auc:.4f}) sauvegardé dans {MODEL_PATH}")
else:
    print("❌ Aucun modèle entraîné, rien à sauvegarder.")
