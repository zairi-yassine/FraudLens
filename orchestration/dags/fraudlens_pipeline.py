"""FraudLens end-to-end batch orchestration.

Operating model (demo / local):
    1. Start the infrastructure: ``docker compose up -d``.
    2. Register the Debezium customers connector (CDC -> Kafka).
    3. Launch the transactions producer manually, in its own terminal:
       ``uv run ingestion/producers/producer.py``
    4. Trigger this DAG manually from the Airflow UI.

Airflow orchestrates the bounded pipeline run:
    Bronze (transactions + customers, streaming jobs bounded to 5 minutes)
    -> Silver (transactions + customers)
    -> Gold -> Export to PostgreSQL -> ML training (MLflow).

The Bronze jobs are Spark Structured Streaming applications, so they never
exit on their own. Each Bronze task runs for ``BRONZE_TIMEOUT_SECONDS`` and
is then stopped; exit codes 124/143 (timeout/SIGTERM) are treated as success,
while any real Spark failure still fails the task. This is a pragmatic demo
pattern: in production the streaming jobs would run as long-lived services
outside Airflow, and the DAG would start at the Silver layer.

Configuration through environment variables (set on the Airflow containers):
    FRAUDLENS_HOST_SPARK_PATH: host path of the ``spark/`` folder, bind-mounted
        into each task container. Defaults to the original Windows dev path.
    FRAUDLENS_SPARK_IMAGE: Spark image built by docker-compose (it already
        contains the Delta/Kafka/Hadoop-AWS JARs and the mlflow package).
    FRAUDLENS_NETWORK: Docker network created by docker-compose.
"""

import os
from datetime import datetime, timedelta, timezone

from airflow import DAG
from airflow.models.baseoperator import chain
from airflow.providers.docker.operators.docker import DockerOperator
from docker.types import Mount

# Je traite une variable vide comme absente : docker-compose peut la
# transmettre vide, et un Mount bind avec source vide fait echouer Docker.
SPARK_HOST_PATH = os.environ.get("FRAUDLENS_HOST_SPARK_PATH") or (
    "C:/Users/Lenovo/Desktop/5IA-DATA/Projets/FraudLens/spark"
)
SPARK_IMAGE = os.environ.get("FRAUDLENS_SPARK_IMAGE", "fraudlens-spark-master:latest")
NETWORK = os.environ.get("FRAUDLENS_NETWORK", "fraudlens_default")
BRONZE_TIMEOUT_SECONDS = 300

JOBS_DIR = "/opt/bitnami/spark/jobs"
SPARK_MASTER = "spark://spark-master:7077"

default_args = {
    "owner": "FraudLens_Team",
    "depends_on_past": False,
    "retries": 1,
    "retry_delay": timedelta(minutes=5),
}


def spark_task(task_id, script, packages=None, streaming=False):
    """Build a DockerOperator running one Spark job from the jobs folder."""
    # Je limite chaque job a 1 core, sinon le premier job prend
    # tous les cores du worker et les autres attendent sans rien ecrire.
    submit = [
        "spark-submit",
        "--master", SPARK_MASTER,
        "--executor-cores", "1",
        "--total-executor-cores", "1",
        "--executor-memory", "1g",
    ]
    if packages:
        submit += ["--packages", packages]
    submit.append(f"{JOBS_DIR}/{script}")

    if streaming:
        # Bound the streaming job; only a timeout stop counts as success.
        script_cmd = (
            f"timeout {BRONZE_TIMEOUT_SECONDS} {' '.join(submit)}; "
            "code=$?; "
            "if [ $code -eq 124 ] || [ $code -eq 143 ]; then "
            f"echo 'Bronze window of {BRONZE_TIMEOUT_SECONDS}s completed.'; exit 0; "
            "else exit $code; fi"
        )
        command = ["bash", "-c", script_cmd]
    else:
        command = submit

    return DockerOperator(
        task_id=task_id,
        image=SPARK_IMAGE,
        container_name=f"airflow_{task_id}_{{{{ ts_nodash }}}}_{{{{ task_instance.try_number }}}}",
        api_version="auto",
        auto_remove=True,
        command=command,
        docker_url="unix://var/run/docker.sock",
        network_mode=NETWORK,
        mount_tmp_dir=False,
        environment={
            "HADOOP_USER_NAME": "spark",
            "POSTGRES_USER": os.environ.get("POSTGRES_USER", "admin"),
            "POSTGRES_PASSWORD": os.environ.get("POSTGRES_PASSWORD", "adminpassword"),
            "POSTGRES_DB": os.environ.get("POSTGRES_DB", "fraudlens"),
            "MINIO_ROOT_USER": os.environ.get("MINIO_ROOT_USER", "minioadmin"),
            "MINIO_ROOT_PASSWORD": os.environ.get("MINIO_ROOT_PASSWORD", "minioadmin"),
        },
        mounts=[
            Mount(source=SPARK_HOST_PATH, target=JOBS_DIR, type="bind", read_only=True)
        ],
        retries=0 if streaming else 1,
    )


with DAG(
    dag_id="fraudlens_end_to_end_pipeline",
    default_args=default_args,
    description=(
        "Pipeline complet : Bronze (transactions + customers) -> "
        "Silver (transactions + customers) -> Gold -> Postgres -> ML. "
        "Lancer le producer transactions manuellement avant de declencher ce DAG."
    ),
    # Manual trigger only: the producer is launched by hand for the demo,
    # so a daily schedule would run the pipeline without fresh transactions.
    schedule=None,
    start_date=datetime(2026, 12, 1, tzinfo=timezone.utc),
    catchup=False,
    max_active_runs=1,
    tags=["fraudlens", "bigdata"],
) as dag:

    # 1. Bronze layer (streaming, bounded to 5 minutes per run)
    run_bronze_transactions = spark_task(
        "run_bronze_transactions",
        "streaming/bronze_transactions.py",
        streaming=True,
    )
    run_bronze_customers = spark_task(
        "run_bronze_customers",
        "streaming/bronze_customers.py",
        streaming=True,
    )

    # 2. Silver layer (batch cleaning)
    run_silver_transactions = spark_task(
        "run_silver_transactions",
        "batch/silver_transactions.py",
    )
    run_silver_customers = spark_task(
        "run_silver_customers",
        "batch/silver_customers.py",
    )

    # 3. Gold layer (business aggregations)
    run_gold = spark_task(
        "run_gold_layer",
        "batch/gold_analytics.py",
    )

    # 4. Export Gold tables to PostgreSQL (for Superset)
    # The PostgreSQL JDBC driver is the only JAR not baked into the image.
    run_export = spark_task(
        "run_export_to_postgres",
        "batch/export_to_postgres.py",
        packages="org.postgresql:postgresql:42.6.0",
    )

    # 5. ML training (Random Forest + GBT, tracked in MLflow)
    # No --packages needed: mlflow is pip-installed in the Spark image and
    # the Delta/Hadoop-AWS JARs are baked in by spark/Dockerfile.
    run_ml = spark_task(
        "run_ml_training",
        "ml/training/train_fraud_model.py",
    )

    # Bronze (transactions + customers) in parallel,
    # then Silver (transactions + customers) in parallel,
    # then Gold -> Export -> ML.
    chain(
        [run_bronze_transactions, run_bronze_customers],
        [run_silver_transactions, run_silver_customers],
        run_gold,
        run_export,
        run_ml,
    )
