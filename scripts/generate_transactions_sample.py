"""Je regenere l'echantillon synthetique data/raw/transactions_sample.csv.

Utile sur un clone frais : le dataset complet transactions.csv n'est pas
dans Git, mais cet echantillon (10 000 lignes, memes colonnes, separateur ;)
suffit pour lancer toute la chaine. Donnees 100 % synthetiques.
"""
import os
import random

random.seed(42)
countries = ["FR", "MA", "ES", "BR", "NL", "VN", "DE", "IT"]
channels = ["online", "contactless", "chip", "atm"]
rows = ["txn_id;card_id;merchant_id;amount;currency;channel;entry_country;"
        "txns_last_1h;km_from_last;is_declined;is_fraud"]
for i in range(1, 10001):
    fraud = 1 if random.random() < 0.015 else 0
    if fraud:
        amount = round(random.uniform(300, 2500), 2)
        txns, km = random.randint(6, 15), round(random.uniform(200, 3000), 1)
        ch = random.choices(channels, [0.8, 0.05, 0.05, 0.1])[0]
        declined = random.choices([0, 1], [0.4, 0.6])[0]
    else:
        amount = round(random.uniform(3, 250), 2)
        txns, km = random.randint(0, 4), round(random.uniform(0, 80), 1)
        ch = random.choices(channels, [0.45, 0.3, 0.2, 0.05])[0]
        declined = random.choices([0, 1], [0.95, 0.05])[0]
    rows.append(f"{i};{random.randint(1, 20000)};{random.randint(1, 500)};"
                f"{amount};EUR;{ch};{random.choice(countries)};{txns};{km};"
                f"{declined};{fraud}")

out = os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))),
                   "data", "raw", "transactions_sample.csv")
with open(out, "w", encoding="utf-8") as f:
    f.write("\n".join(rows) + "\n")
print(f"Ecrit : {out} ({len(rows) - 1} transactions)")
