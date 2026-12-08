<div align="center">
  <!-- Remplace ce lien par le chemin de ton logo une fois ajouté dans docs/assets/ -->
  <img src="docs/assets/logo.png" alt="FraudLens Logo" width="150"/>
  
  <h1>🛡️ FraudLens</h1>
  
  <p><strong>Plateforme Décisionnelle Big Data de Détection de Fraude en Temps Réel</strong></p>

  <p>
    <img src="https://img.shields.io/badge/Architecture-Lambda-blue?style=for-the-badge" alt="Architecture Lambda"/>
    <img src="https://img.shields.io/badge/Lakehouse-Delta%20Lake-00ADD8?style=for-the-badge" alt="Delta Lake"/>
    <img src="https://img.shields.io/badge/Streaming-Apache%20Kafka-black?style=for-the-badge" alt="Kafka"/>
    <img src="https://img.shields.io/badge/Big%20Data-Apache%20Spark-orange?style=for-the-badge" alt="Spark"/>
    <img src="https://img.shields.io/badge/Orchestration-Airflow-red?style=for-the-badge" alt="Airflow"/>
  </p>
</div>

---

## 📖 1. Contexte et Problématique

Chaque année, les fraudes par carte bancaire coûtent des milliards d'euros aux institutions financières. Les systèmes traditionnels d'analyse batch ne permettent pas de bloquer une transaction frauduleuse *avant* qu'elle ne soit validée par le réseau bancaire.

**FraudLens** est une solution End-to-End (de l'ingestion à la restitution) conçue pour :
*   **Analyser en temps réel** un flux de transactions (Scoring < 500ms).
*   **Entraîner des modèles de Machine Learning** sur l'historique pour détecter les schémas de fraude.
*   **Fournir des tableaux de bord métier** pour les analystes financiers et les équipes d'infrastructure.

## 🏗️ 2. Architecture Globale

Le projet repose sur une **Architecture Lambda**, divisée en deux chemins qui fusionnent dans la couche Gold, organisée selon le modèle **Médaillon** (Bronze, Silver, Gold).

<div align="center">
  <!-- Remplace ce lien par le chemin de ton infographie une fois ajoutée dans docs/assets/ -->
  <img src="docs/assets/architecture.png" alt="Architecture FraudLens" width="800"/>
</div>

*   **Chemin Batch :** L'historique des transactions est traité par Spark pour entraîner le modèle (Spark MLlib) et générer des agrégations.
*   **Chemin Speed (Temps Réel) :** Le flux continu de transactions transite par Kafka, est nettoyé puis scoré instantanément par le modèle en production.
*   **Réconciliation (Gold) :** Fusion des données batch (profil client) et temps réel (score de fraude) pour les dashboards.

## 🛠️ 3. Stack Technique

| Domaine | Technologies Utilisées |
| :--- | :--- |
| **Ingestion** | Apache Kafka, Debezium (CDC), Python Producers |
| **Stockage (Lakehouse)** | MinIO (S3), Delta Lake (Format ACID) |
| **Traitement & ML** | Apache Spark (PySpark, Spark SQL, MLlib) |
| **Qualité de données** | Great Expectations |
| **Orchestration & MLOps** | Apache Airflow, MLflow |
| **Restitution (BI)** | Apache Superset, Grafana |
| **Infrastructure** | Docker, Docker Compose |

## 📂 4. Structure du Dépôt

```text
FraudLens/
│
├── .env.example            # Variables d'environnement (Ne jamais commit le .env)
├── .gitignore              # Fichiers ignorés par Git
├── .python-version         # Version de Python requise
├── docker-compose.yml      # Définition de l'infrastructure locale (Membre C)
├── pyproject.toml          # Dépendances et configuration Python
├── requirements.txt        # Dépendances Python (pip)
├── uv.lock                 # Verrouillage des dépendances (uv)
├── README.md               # Documentation principale
│
├── dashboards/             # Exports Superset et Grafana (Membre C)
├── data/                   # Dataset local (ignoré par Git)
├── docs/                   # Schémas, rapports, contrats de données
│   └── assets/             # Images (logo.png, architecture.png)
├── infrastructure/         # Fichiers de configuration Docker (init SQL, etc.)
├── ingestion/              # Scripts Kafka & Debezium (Membre A)
├── ml/                     # Notebooks et scripts Spark MLlib (Membre B)
├── monitoring/metrics/     # Configuration des métriques Grafana/Prometheus
├── orchestration/dags/     # DAGs Airflow (Membre C)
├── scripts/                # Scripts utilitaires divers
├── spark/                  # Jobs Spark (Batch, Streaming, Couches Delta)
├── src/bigdata/            # Code source principal (modules Python réutilisables)
└── tests/                  # Tests unitaires et d'intégration


Kafka (Le broker) : Il tourne sur le port 9092 (interne) et 29092 (externe). Pour voir les topics en ligne de commande:
docker exec -it fraudlens_kafka kafka-topics --list --bootstrap-server localhost:9092

Debezium / Kafka Connect : C'est une API REST, pas une page web. Pour voir si ton connecteur customers tourne :
curl http://localhost:8083/connectors