# FraudLens

Real-Time Credit Card Fraud Detection Platform using Lambda Architecture, Kafka, Spark and Delta Lake.
credit-card-fraud-detection/
│
├── data/
│ ├── raw/
│ └── README.md
│
├── ingestion/
│ ├── kafka/
│ ├── debezium/
│ ├── postgresql/
│ └── README.md
│
├── processing/
│ ├── bronze/
│ ├── silver/
│ ├── gold/
│ └── README.md
│
├── ml/
│ ├── notebooks/
│ ├── features/
│ ├── training/
│ ├── evaluation/
│ └── README.md
│
├── streaming/
│ ├── producer/
│ ├── consumer/
│ └── README.md
│
├── orchestration/
│ └── dags/
│
├── dashboards/
│ ├── superset/
│ └── grafana/
│
├── quality/
│ └── great_expectations/
│
├── governance/
│ └── rgpd/
│
├── infrastructure/
│ ├── docker/
│ └── docker-compose.yml
│
├── docs/
│ ├── architecture.md
│ ├── data_dictionary.md
│ └── workflow.md
│
├── tests/
├── .gitignore
├── README.md
└── requirements.txt
