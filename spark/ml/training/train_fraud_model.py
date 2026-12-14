import os
from pyspark.sql import SparkSession
from pyspark.sql.functions import col
from pyspark.ml.feature import StringIndexer, VectorAssembler
from pyspark.ml.classification import RandomForestClassifier, GBTClassifier
from pyspark.ml.evaluation import BinaryClassificationEvaluator
import mlflow
import mlflow.spark

# Configuration Spark
spark = SparkSession.builder \
    .appName("FraudLens-ML-Training") \
    .config("spark.hadoop.fs.s3a.endpoint", "http://minio:9000") \
    .config("spark.hadoop.fs.s3a.access.key", "minioadmin") \
    .config("spark.hadoop.fs.s3a.secret.key", "minioadmin") \
    .config("spark.hadoop.fs.s3a.path.style.access", "true") \
    .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem") \
    .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension") \
    .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog") \
    .getOrCreate()

# Configuration MLflow
mlflow.set_tracking_uri("http://mlflow:5000")
mlflow.set_experiment("Fraud_Detection_Training")

print("1. Chargement des données depuis la couche Silver...")
df = spark.read.format("delta").load("s3a://fraudlens/silver/transactions_clean/")
df = df.withColumn("is_fraud", col("is_fraud").cast("double"))
print(f"   Nombre de lignes chargées : {df.count()}")

print("2. Préparation des Features...")
# 1. On transforme les colonnes textuelles en index 
indexers = [
    StringIndexer(inputCol="channel", outputCol="channel_idx", handleInvalid="keep"),
    StringIndexer(inputCol="country", outputCol="country_idx", handleInvalid="keep"),
    StringIndexer(inputCol="currency", outputCol="currency_idx", handleInvalid="keep")
]

# 2. On assemble toutes les features(ici je dois lui donner tous les noms de colonnes que je veux utiliser comme features, corrige la)
assembler = VectorAssembler(
    inputCols=["amount"], 
    outputCol="features"
)

# 3. On applique la préparation sur le df complet
from pyspark.ml import Pipeline
pipeline_prep = Pipeline(stages=indexers + [assembler])
df_transformed = pipeline_prep.fit(df).transform(df)

# 4. On sélectionne les features et le label
dataset = df_transformed.select("features", "is_fraud")

# 5. Split
train_data, test_data = dataset.randomSplit([0.8, 0.2], seed=42)

print("3. Entraînement en cours...")

# --- Random Forest ---
print("   -> Random Forest...")
try:
    # On crée le pipeline UNIQUEMENT avec l'algorithme (les features sont déjà prêtes)
    rf = RandomForestClassifier(labelCol="is_fraud", featuresCol="features", numTrees=10) # 10 arbres suffisent pour tester
    
    with mlflow.start_run(run_name="RandomForest"):
        model_rf = rf.fit(train_data)
        predictions_rf = model_rf.transform(test_data)
        evaluator = BinaryClassificationEvaluator(labelCol="is_fraud", metricName="areaUnderROC")
        auc_rf = evaluator.evaluate(predictions_rf)
        print(f"   AUC Random Forest : {auc_rf:.4f}")
        mlflow.log_metric("auc", auc_rf)
except Exception as e:
    print(f"❌ ERREUR FATALE DANS RANDOM FOREST : {e}")

# --- GBT ---
print("   -> GBT...")
try:
    gbt = GBTClassifier(labelCol="is_fraud", featuresCol="features", maxIter=10)
    
    with mlflow.start_run(run_name="GBT"):
        model_gbt = gbt.fit(train_data)
        predictions_gbt = model_gbt.transform(test_data)
        evaluator = BinaryClassificationEvaluator(labelCol="is_fraud", metricName="areaUnderROC")
        auc_gbt = evaluator.evaluate(predictions_gbt)
        print(f"   AUC GBT : {auc_gbt:.4f}")
        mlflow.log_metric("auc", auc_gbt)
except Exception as e:
    print(f"❌ ERREUR FATALE DANS GBT : {e}")

print("✅ Entraînement terminé !")