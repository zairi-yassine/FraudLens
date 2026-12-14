from datetime import datetime, timedelta
from airflow import DAG
from airflow.providers.docker.operators.docker import DockerOperator
from docker.types import Mount

default_args = {
    'owner': 'FraudLens_Team',
    'depends_on_past': False,
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
}

with DAG(
    dag_id='fraudlens_end_to_end_pipeline',
    default_args=default_args,
    description='Pipeline complet : Bronze -> Silver -> Gold -> Postgres -> ML',
    schedule_interval='@daily',
    start_date=datetime(2026, 12, 1),
    catchup=False,
    tags=['fraudlens', 'bigdata'],
) as dag:

    # ==========================================
    # 0. TÂCHE : Producer
    # ==========================================

    run_producer_transactions = DockerOperator(
    task_id='run_producer_transactions',
    image='fraudlens-ingestion:latest',
    container_name='airflow_producer_tx_{{ ts_nodash }}',
    api_version='auto',
    auto_remove=True,
    command=[
        "bash", "-c",
        "timeout 300s uv run ingestion/producer.py; "
        "code=$?; "
        "if [ $code -eq 124 ] || [ $code -eq 143 ]; "
        "then exit 0; else exit $code; fi"
    ],
    docker_url="unix://var/run/docker.sock",
    network_mode="fraudlens_default",
    mount_tmp_dir=False,
)

    # ==========================================
    # 1. TÂCHE : Couche Bronze (Ingestion Kafka)
    # ==========================================
    run_bronze = DockerOperator(
        task_id='run_bronze_layer',
        image='bitnamilegacy/spark:3.5.6',
        container_name='airflow_bronze_task_{{ ts_nodash }}',
        api_version='auto',
        auto_remove=True,
        command="timeout 300 spark-submit --master spark://spark-master:7077 --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.6,io.delta:delta-spark_2.12:3.1.0,io.delta:delta-storage:3.1.0 /opt/bitnami/spark/jobs/streaming/bronze_transactions.py",        
        docker_url="unix://var/run/docker.sock",
        network_mode="fraudlens_default",
        mount_tmp_dir=False,
        mounts=[
            Mount(source='C:/Users/Lenovo/Desktop/5IA-DATA/Projets/FraudLens/spark', target='/opt/bitnami/spark/jobs', type='bind')
        ]
    )

    # ==========================================
    # 2. TÂCHE : Couche Silver
    # ==========================================
    run_silver = DockerOperator(
        task_id='run_silver_layer',
        image='bitnamilegacy/spark:3.5.6',
        container_name='airflow_silver_task_{{ ts_nodash }}',
        api_version='auto',
        auto_remove=True,
        command="spark-submit --master spark://spark-master:7077 --packages io.delta:delta-spark_2.12:3.1.0,io.delta:delta-storage:3.1.0 /opt/bitnami/spark/jobs/batch/silver_transactions.py",
        docker_url="unix://var/run/docker.sock",
        network_mode="fraudlens_default",
        mount_tmp_dir=False,
        mounts=[
            Mount(source='C:/Users/Lenovo/Desktop/5IA-DATA/Projets/FraudLens/spark', target='/opt/bitnami/spark/jobs', type='bind')
        ]
    )

    # ==========================================
    # 3. TÂCHE : Couche Gold
    # ==========================================
    run_gold = DockerOperator(
        task_id='run_gold_layer',
        image='bitnamilegacy/spark:3.5.6',
        container_name='airflow_gold_task_{{ ts_nodash }}',
        api_version='auto',
        auto_remove=True,
        command="spark-submit --master spark://spark-master:7077 --packages io.delta:delta-spark_2.12:3.1.0,io.delta:delta-storage:3.1.0 /opt/bitnami/spark/jobs/batch/gold_analytics.py",
        docker_url="unix://var/run/docker.sock",
        network_mode="fraudlens_default",
        mount_tmp_dir=False,
        mounts=[
            Mount(source='C:/Users/Lenovo/Desktop/5IA-DATA/Projets/FraudLens/spark', target='/opt/bitnami/spark/jobs', type='bind')
        ]
    )

    # ==========================================
    # 4. TÂCHE : Export PostgreSQL
    # ==========================================
    run_export = DockerOperator(
        task_id='run_export_to_postgres',
        image='bitnamilegacy/spark:3.5.6',
        container_name='airflow_export_task_{{ ts_nodash }}',
        api_version='auto',
        auto_remove=True,
        command="spark-submit --master spark://spark-master:7077 --packages io.delta:delta-spark_2.12:3.1.0,io.delta:delta-storage:3.1.0,org.postgresql:postgresql:42.6.0 /opt/bitnami/spark/jobs/batch/export_to_postgres.py",
        docker_url="unix://var/run/docker.sock",
        network_mode="fraudlens_default",
        mount_tmp_dir=False,
        mounts=[
            Mount(source='C:/Users/Lenovo/Desktop/5IA-DATA/Projets/FraudLens/spark', target='/opt/bitnami/spark/jobs', type='bind')
        ]
    )

    # ==========================================
    # 5. TÂCHE : Entraînement ML
    # ==========================================
    run_ml = DockerOperator(
        task_id='run_ml_training',
        image='bitnamilegacy/spark:3.5.6',
        container_name='airflow_ml_task_{{ ts_nodash }}',
        api_version='auto',
        auto_remove=True,
        command="spark-submit --master spark://spark-master:7077 --packages org.mlflow:mlflow-spark_2.12:2.13.2 /opt/bitnami/spark/jobs/ml/training/train_fraud_model.py",
        docker_url="unix://var/run/docker.sock",
        network_mode="fraudlens_default",
        mount_tmp_dir=False,
        mounts=[
            Mount(source='C:/Users/Lenovo/Desktop/5IA-DATA/Projets/FraudLens/spark', target='/opt/bitnami/spark/jobs', type='bind')
        ]
    )

    # ==========================================
    # ORDRE D'EXÉCUTION
    # ==========================================
    run_bronze >> run_silver >> run_gold >> run_export >> run_ml
[
    run_producer_transactions,
    run_bronze_transactions,
    run_bronze_customers,
    run_producer_customers
] >> [
    run_silver_transactions,
    run_silver_customers
] >> run_gold >> run_export >> run_ml