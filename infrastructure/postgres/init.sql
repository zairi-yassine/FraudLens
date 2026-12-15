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
