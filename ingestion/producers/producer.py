import os
import json
import time
from datetime import datetime
import pandas as pd
from confluent_kafka import Producer

KAFKA_BOOTSTRAP = "localhost:9092"
TOPIC = "transactions_topic"

BASE_DIR = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
# Je cherche le dataset complet d'abord ; sur un clone frais il n'existe pas
# (il est ignore par Git), donc je retombe sur l'echantillon commite.
# TRANSACTIONS_CSV permet de forcer un autre chemin.
CSV_PATH = os.environ.get(
    "TRANSACTIONS_CSV",
    os.path.join(BASE_DIR, "data", "raw", "transactions.csv"),
)
SAMPLE_CSV_PATH = os.path.join(BASE_DIR, "data", "raw", "transactions_sample.csv")
if not os.path.exists(CSV_PATH) and os.path.exists(SAMPLE_CSV_PATH):
    CSV_PATH = SAMPLE_CSV_PATH

producer = Producer({'bootstrap.servers': KAFKA_BOOTSTRAP})

def main():
    if not os.path.exists(CSV_PATH):
        print(f"Fichier introuvable : {CSV_PATH}")
        return

    # AJOUT IMPORTANT : sep=';' car mon fichier utilise des points-virgules
    df = pd.read_csv(CSV_PATH, sep=';')
    print(f"Début de l'envoi de {len(df)} transactions...")

    try:
        for idx, row in df.iterrows():
            payload = {
                "transaction_id": str(row["txn_id"]),
                "customer_id": str(row["card_id"]), 
                "merchant_id": int(row["merchant_id"]),
                "amount": float(row["amount"]),
                "timestamp": datetime.now().isoformat(),
                "currency": str(row["currency"]),
                "channel": str(row["channel"]),
                "country": str(row["entry_country"]),
                "txns_last_1h": float(row["txns_last_1h"]),
                "km_from_last": float(row["km_from_last"]),
                "is_declined": int(row["is_declined"]),
                "is_fraud": int(row["is_fraud"])
            }

            producer.produce(
                TOPIC, 
                key=payload["transaction_id"].encode('utf-8'), 
                value=json.dumps(payload).encode('utf-8')
            )
            producer.poll(0)
            time.sleep(0.001)

            if (idx + 1) % 1000 == 0:
                print(f"{idx + 1} transactions envoyées...")

        producer.flush()
        print("Terminé !")
    except Exception as e:
        print(f"Erreur : {e}")

if __name__ == "__main__":
    main()