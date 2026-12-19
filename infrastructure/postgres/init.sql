-- 1. Création de la table
CREATE TABLE IF NOT EXISTS customers (
    customer_id INT PRIMARY KEY,
    full_name VARCHAR(150),
    date_of_birth DATE,
    country VARCHAR(50),
    city VARCHAR(100),
    risk_segment VARCHAR(50),
    joined_on DATE
);

-- 2. Importation automatique du CSV
-- Le chemin /docker-entrypoint-initdb.d/ correspond au dossier monté
COPY customers(customer_id, full_name, date_of_birth, country, city, risk_segment, joined_on)
FROM '/docker-entrypoint-initdb.d/customers.csv'
DELIMITER ',' CSV HEADER;

-- 3. Tables temps reel vides des le depart.
-- Sans elles, Grafana affiche "fraud_predictions does not exist" avant la
-- premiere prediction. Spark ecrit dedans en JDBC (mode append), donc les
-- colonnes doivent correspondre exactement a stream_to_postgres.py.
CREATE TABLE IF NOT EXISTS transactions_realtime (
    transaction_id TEXT,
    amount DOUBLE PRECISION,
    is_fraud INTEGER,
    timestamp TEXT
);

CREATE TABLE IF NOT EXISTS fraud_predictions (
    transaction_id TEXT,
    timestamp TEXT,
    amount DOUBLE PRECISION,
    fraud_probability DOUBLE PRECISION,
    prediction INTEGER,
    model_loaded_at TEXT
);
