
from pathlib import Path

directories = [
    "docs/architecture",
    "docs/technical",
    "docs/governance",

    "infrastructure/kafka/topics",
    "infrastructure/debezium/connectors",
    "infrastructure/postgres",
    "infrastructure/minio",
    "infrastructure/monitoring/prometheus",

    "ingestion/producers",
    "ingestion/consumers",
    "ingestion/schemas",
    "ingestion/tests",

    "data/raw",
    "data/processed",

    "spark/batch",
    "spark/streaming",
    "spark/transformations",
    "spark/tests",

    "ml/notebooks",
    "ml/features",
    "ml/training",
    "ml/evaluation",
    "ml/models",

    "orchestration/dags",

    "dashboards/superset",
    "dashboards/grafana",

    "monitoring/metrics",

    "tests/integration",
    "tests/end_to_end",

    "scripts"
]

for directory in directories:
    path = Path(directory)
    path.mkdir(parents=True, exist_ok=True)

    # Git ne versionne pas les dossiers vides
    (path / ".gitkeep").touch(exist_ok=True)

print("FraudLens project structure created successfully!")
print(f"{len(directories)} directories created.")
