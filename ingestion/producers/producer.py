import os
import json
import time
import uuid
from datetime import datetime, timezone

import pandas as pd
from confluent_kafka import Producer

# ==========================================
# CONFIGURATION KAFKA
# ==========================================
KAFKA_BOOTSTRAP = "localhost:9092"
TOPIC = "transactions_topic"

BASE_DIR = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
CSV_PATH = os.path.join(BASE_DIR, "data", "raw", "creditcard.csv")

# ==========================================
# INITIALISATION DU PRODUCER
# ==========================================
producer = Producer({
    "bootstrap.servers": KAFKA_BOOTSTRAP,
    "client.id": "fraudlens-producer"
})

# ==========================================
# CALLBACK DE LIVRAISON
# ==========================================
def delivery_report(err, msg):
    if err is not None:
        print(f"[ERREUR] Livraison échouée : {err}")

# ==========================================
# FONCTION PRINCIPALE
# ==========================================
def main():
    # Vérifier que le fichier CSV existe
    if not os.path.exists(CSV_PATH):
        print(f"[ERREUR] Dataset introuvable : {CSV_PATH}")
        return

    # Charger le dataset
    df = pd.read_csv(CSV_PATH)
    print(f"[INFO] Dataset chargé : {len(df)} lignes.")

    # Vérifier les colonnes nécessaires
    required_columns = ["Time", "Amount", "Class"] + [f"V{i}" for i in range(1, 29)]
    missing_columns = [col for col in required_columns if col not in df.columns]

    if missing_columns:
        print(f"[ERREUR] Colonnes manquantes : {missing_columns}")
        return

    # ==========================================
    # ENVOI DES TRANSACTIONS VERS KAFKA
    # ==========================================
    try:
        for idx, row in df.iterrows():
            # 1. Champs principaux du contrat
            payload = {
                "transaction_id": str(uuid.uuid4()),
                "customer_id": f"CUST_{idx % 1000:04d}",
                "amount": float(row["Amount"]),
                "timestamp": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.%f")[:-3] + "Z",
                "is_fraud": int(row["Class"])
            }

            # 2. Ajouter les features V1 à V28
            for i in range(1, 29):
                payload[f"V{i}"] = float(row[f"V{i}"])

            # 3. Ajouter le temps écoulé
            payload["time_elapsed"] = float(row["Time"])

            # 4. Envoyer le message dans Kafka
            producer.produce(
                topic=TOPIC,
                key=payload["transaction_id"].encode("utf-8"),
                value=json.dumps(payload).encode("utf-8"),
                callback=delivery_report
            )

            # Traiter les événements Kafka
            producer.poll(0)

            # Petite pause pour simuler un flux de transactions
            time.sleep(0.05)

            # Afficher la progression
            if (idx + 1) % 500 == 0:
                print(f"[INFO] {idx + 1} transactions envoyées...")

        # Attendre la livraison de tous les messages
        remaining = producer.flush(30)
        if remaining > 0:
            print(f"[AVERTISSEMENT] {remaining} messages non livrés.")
        else:
            print("[SUCCESS] Toutes les transactions ont été envoyées.")

    except KeyboardInterrupt:
        print("[INFO] Arrêt demandé par l'utilisateur.")
        producer.flush(30)
    except Exception as e:
        print(f"[ERREUR] {e}")
        producer.flush(30)

# ==========================================
# EXECUTION
# ==========================================
if __name__ == "__main__":
    main()