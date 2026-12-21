<p align="center"><img src="docs/assets/logo.png" alt="Logo FraudLens" width="160"></p>

# 🔎 FraudLens — Repérer la fraude bancaire, en direct et dans l'historique

**Imaginez une banque qui reçoit des milliers de paiements par minute. FraudLens regarde chaque paiement dès son arrivée, dit s'il ressemble à une fraude, et garde en plus une vue d'ensemble : quels pays, quels canaux et quels clients concentrent la fraude.**

![Comment FraudLens fonctionne, en une image](docs/assets/architecture.png)

> 🗺️ **Version interactive :** [explorer l'architecture en ligne](https://zairi-yassine.github.io/FraudLens/architecture-archify.html) — cliquez pour ouvrir le diagramme interactif dans le navigateur.

---

## ⏱️ En 30 secondes

Prenons un exemple concret. Une transaction arrive : **un paiement en ligne, d'un montant inhabituel, depuis un pays différent de d'habitude**.

1. 📥 Elle entre dans **Kafka**, la file d'attente qui reçoit tous les paiements.
2. ⚡ Le **modèle** (un programme qui a appris à reconnaître les fraudes passées) la note immédiatement : normale ou frauduleuse.
3. 📈 Le résultat apparaît **en direct dans Grafana**, le tableau de bord temps réel.
4. 🗄️ En parallèle, la transaction est rangée, nettoyée puis résumée dans des tableaux de synthèse.
5. 📊 Ces synthèses alimentent **Superset**, le tableau de bord d'analyse : pays les plus touchés, canal le plus risqué, clients les plus exposés…

> Deux questions, deux réponses : **« Que se passe-t-il maintenant ? »** → Grafana. **« Qu'est-ce qui s'est passé, et où ? »** → Superset.

---

## 👀 Le projet en images

### 1. La fraude prédite, en direct — Grafana

![Grafana : pics de fraude prédite, flux de transactions et total des fraudes prédites](docs/assets/grafana-fraudes-predites.png)

*Ce que vous regardez :* en haut, les fraudes **prédites par le modèle** minute par minute ; au milieu, le flux de transactions qui arrive ; en bas, le compteur des fraudes prédites (527 au moment de la capture).
*Ce que ça prouve :* le modèle note bien les transactions en continu, ce n'est pas un simple comptage d'étiquettes déjà connues.

### 2. L'analyse historique — Superset

![Superset : six graphiques d'analyse de la fraude](docs/assets/superset-analyse.png)

*Ce que vous regardez :* six graphiques — pays les plus fraudés, répartition par canal (le paiement **en ligne** domine largement), évolution dans le temps, impact des refus, fraudes à haut risque (2,16 k) et les 10 clients les plus touchés.
*Ce que ça prouve :* les données brutes ont été transformées en réponses lisibles pour décider où agir.

### 3. Le chef d'orchestre — Airflow

![Airflow : toutes les étapes du pipeline en vert](docs/assets/airflow-pipeline.png)

*Ce que vous regardez :* chaque case est une étape du traitement, et elles sont **toutes vertes** : réception des transactions et des clients, nettoyage, synthèse, export, puis entraînement du modèle.
*Ce que ça prouve :* la chaîne complète tourne de bout en bout, dans le bon ordre, sans intervention manuelle entre les étapes.

### 4. La file d'attente — Kafka

![Kafka : les topics transactions et clients, avec leurs volumes](docs/assets/kafka-topics.png)

*Ce que vous regardez :* les deux « boîtes aux lettres » du système — `transactions_topic` (plus de 1,5 million de messages pendant le développement) et `fraudlens.public.customers` (20 006 événements clients).
*Ce que ça prouve :* les deux sources de données convergent bien au même endroit avant d'être traitées.

### 5. Le surveillant des clients — Debezium

![Debezium : le connecteur clients en état RUNNING](docs/assets/debezium-connecteur.png)

*Ce que vous regardez :* le connecteur qui surveille la base des clients, en état **RUNNING** (actif).
*Ce que ça prouve :* dès qu'un client change dans la base, le changement est envoyé automatiquement dans Kafka — personne n'a besoin de recopier les données à la main.

### 6. L'entrepôt — MinIO

![MinIO : les dossiers bronze, silver, gold et checkpoints](docs/assets/minio-entrepot.png)

*Ce que vous regardez :* les étagères de l'entrepôt de données : `bronze` (brut), `silver` (nettoyé), `gold` (synthèses) et `checkpoints` (la mémoire du traitement en continu).
*Ce que ça prouve :* les données sont rangées par niveau de qualité, comme on trie avant de cuisiner : brut → propre → prêt à servir.

### 7. L'entraînement du modèle — MLflow

![MLflow : les deux modèles entraînés, GBT et RandomForest](docs/assets/mlflow-modeles.png)

*Ce que vous regardez :* les deux modèles essayés — **GBT** (entraîné en 22,7 s) et **RandomForest** (38,8 s) — avec leur historique dans MLflow.
*Ce que ça prouve :* on compare les modèles proprement avant de choisir celui qui notera les transactions en direct.

### 8. Le travail en parallèle — Spark

![Spark : trois tâches qui tournent en même temps, une par cœur](docs/assets/spark-parallele.png)

*Ce que vous regardez :* trois tâches qui tournent **en même temps** (réception des transactions, réception des clients, notation en direct), chacune limitée à **1 cœur** de calcul sur les 4 disponibles.
*Ce que ça prouve :* sans cette limite, la première tâche prendrait toute la place et les autres attendraient sans rien écrire. Ici, tout avance en parallèle.

---

## 🧭 Comment ça marche, simplement

FraudLens suit le principe de l'**architecture Lambda** : une seule entrée, deux chemins.

### L'entrée : deux sources, une file d'attente

| Source | Comment elle arrive |
|---|---|
| 💳 Les transactions | Un programme Python les envoie une par une dans Kafka (`transactions_topic`) |
| 👥 Les clients | Ils vivent dans une base PostgreSQL ; **Debezium** surveille la base et envoie chaque changement dans Kafka (`fraudlens.public.customers`) — c'est le principe du **CDC** |

### Chemin 1 — Analyser l'historique (batch)

Spark range les données dans **MinIO** (l'entrepôt) au format **Delta Lake**, en trois niveaux de qualité :

1. **Bronze** — les données brutes, telles qu'elles arrivent.
2. **Silver** — les données nettoyées : types corrigés, dates réparées, doublons retirés.
3. **Gold** — 6 tableaux de synthèse prêts à lire : risque, évolution temporelle, fraudes par canal, par pays, impact des refus, top clients.

Ces synthèses sont copiées dans **PostgreSQL** pour que **Superset** puisse les afficher en graphiques. Et c'est aussi depuis Silver que le **modèle apprend** : deux algorithmes (Random Forest et Gradient Boosting) sont entraînés, comparés dans **MLflow**, et le meilleur est gardé dans MinIO, prêt à servir.

**Airflow** est le chef d'orchestre de ce chemin : il lance les étapes dans l'ordre — Bronze → Silver → Gold → Export → Entraînement.

### Chemin 2 — Détecter en direct (temps réel)

Un programme Spark écoute Kafka en continu. Pour chaque transaction, il demande au modèle entraîné : « fraude ou pas ? », puis il écrit la réponse dans la table PostgreSQL `fraud_predictions`. **Grafana** lit cette table et affiche les fraudes prédites en direct.

Pourquoi passer par PostgreSQL plutôt que lire Kafka directement ? Parce que Grafana pose des questions du type « combien de fraudes ces 5 dernières minutes ? » — il lui faut un historique interrogeable, pas juste un flux qui passe.

Petit détail qui compte : si le modèle n'est pas encore entraîné (premier démarrage), le programme temps réel ne plante pas. Il écrit le flux brut, attend, et réessaie de charger le modèle chaque minute.

---

## 📌 Résultats mesurés

Test complet du **18 décembre 2026**, en repartant de zéro (volumes Docker vides) :

| Ce qui a été vérifié | Résultat |
|---|---|
| Chaîne complète Airflow | ✅ Toutes les étapes en vert, de Bronze à l'entraînement |
| Graphiques Superset | ✅ 6 graphiques remplis de données |
| Fraudes prédites en direct | ✅ 138 861 transactions prédites normales, **2 147 prédites frauduleuses** |
| Modèles entraînés | ✅ Random Forest et GBT, suivis dans MLflow |
| Redémarrage complet | ✅ Tableaux de bord et connecteurs se réinstallent seuls depuis le dépôt |

> ⚠️ **Honnêteté sur les chiffres :** le jeu de données est **synthétique** (inventé pour l'exercice) et le programme qui envoie les transactions rejoue la même source que celle qui a servi à entraîner le modèle. Les motifs de fraude y sont très nets, donc le score du modèle (AUC) atteint **1** et ses probabilités sortent proches de 0 ou 1. Cela prouve que la chaîne complète fonctionne de bout en bout — pas que le modèle serait aussi parfait sur de vraies données bancaires.

---

## ▶️ Lancer le projet

Prérequis : Docker. Aucun fichier `.env` n'est nécessaire pour la démo
(valeurs de développement par défaut ; voir `.env.example` pour personnaliser).
Sur une autre machine que celle de démonstration, définir
`FRAUDLENS_HOST_SPARK_PATH` dans `.env` avec le chemin réel du dossier
`spark/` du clone (Airflow le monte dans ses tâches Spark).

Le dataset complet est inclus dans le dépôt : les transactions dans
`data/raw/transactions.csv` et les clients dans
`infrastructure/postgres/customers.csv` (chargés dans PostgreSQL au premier
démarrage, puis suivis par Debezium). Un clone frais contient donc tout ce
qu'il faut : `docker compose up -d`, puis le producer, puis le DAG.
`TRANSACTIONS_CSV` permet de pointer le producer sur un autre fichier.

```powershell
# 1. Tout démarrer (Kafka, Spark, Airflow, MinIO, Grafana, Superset, MLflow…)
docker compose up -d

# 2. Dans un autre terminal : envoyer les transactions
uv run ingestion/producers/producer.py

# 3. Dans Airflow (http://localhost:8080) : déclencher le DAG
#    fraudlens_end_to_end_pipeline
```

Les connecteurs et tableaux de bord s'installent tout seuls au démarrage. Il reste deux gestes volontaires : lancer l'envoi des transactions et déclencher le pipeline — c'est ce qui rend la démo lisible, étape par étape.

| Interface | À quoi ça sert | Adresse |
|---|---|---|
| Grafana | La fraude prédite, en direct | http://localhost:3000 |
| Superset | L'analyse historique en graphiques | http://localhost:8088 |
| Airflow | Le chef d'orchestre du pipeline | http://localhost:8080 |
| MLflow | L'historique des modèles entraînés | http://localhost:5000 |
| MinIO | L'entrepôt de données | http://localhost:9001 |
| Kafka UI | La file d'attente et ses volumes | http://localhost:8085 |
| Spark | Les tâches de calcul en cours | http://localhost:8082 |

---

## 🧰 Les outils, en une phrase chacun

| Outil | Son rôle, simplement |
|---|---|
| **Kafka** | La file d'attente qui reçoit toutes les transactions et les changements clients |
| **Debezium** | Le surveillant qui signale chaque changement dans la base des clients |
| **Spark** | Le moteur de calcul qui trie, nettoie, résume et note les transactions |
| **Delta Lake + MinIO** | L'entrepôt où les données sont rangées par niveau de qualité (Bronze, Silver, Gold) |
| **Airflow** | Le chef d'orchestre qui lance les étapes dans le bon ordre |
| **Spark MLlib + MLflow** | L'entraînement des modèles et le carnet de suivi de leurs résultats |
| **PostgreSQL** | La base qui sert les réponses aux tableaux de bord |
| **Grafana** | L'écran temps réel : « que se passe-t-il maintenant ? » |
| **Superset** | L'écran d'analyse : « où la fraude se concentre-t-elle ? » |
| **Docker Compose** | Le bouton qui démarre toute la plateforme d'une seule commande |

---

## ⚠️ Limites connues

- **Données synthétiques** : les résultats valident la chaîne technique, pas une performance en conditions réelles (voir l'encadré honnêteté plus haut).
- **Dates de démonstration** : chaque transaction reçoit la date du jour au moment de l'envoi, donc le graphique d'évolution temporelle montre surtout le jour du lancement.
- **Fenêtre Bronze de 5 minutes** : dans Airflow, la réception est bornée pour la démo. En production, elle tournerait en continu et le pipeline commencerait au nettoyage.
- **Identifiants de développement** : certains programmes contiennent encore des identifiants en dur ; leur externalisation complète vers un fichier `.env` est en cours.

---

## 🇬🇧 English summary

FraudLens is a bank-fraud detection platform built on the Lambda architecture: one entry point, two paths. Transactions are published to Kafka by a Python producer, while Debezium CDC streams customer changes from PostgreSQL into the same Kafka. The batch path lands both streams in a Delta Lake medallion architecture on MinIO (Bronze → Silver → six Gold tables), orchestrated by an Airflow DAG; Gold tables are exported to PostgreSQL for Superset analytics, and Spark MLlib trains Random Forest and Gradient Boosting models tracked in MLflow, saving the best as a complete Spark Pipeline in MinIO. The speed path scores every Kafka transaction with that model in Spark Structured Streaming and writes predictions to PostgreSQL, which Grafana reads for real-time monitoring. Each Spark job is limited to one core so ingestion and scoring run in parallel. A fresh-volume test on 18 December 2026 passed end to end: full DAG success, six populated Superset charts, and 2,147 predicted frauds in the real-time table. The dataset is synthetic, so the AUC of 1 validates the pipeline rather than real-world performance. The whole stack, including dashboards and connectors, starts with a single `docker compose up`.
