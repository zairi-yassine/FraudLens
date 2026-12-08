-- Création de la table des clients (basée sur ton fichier customers.csv)
CREATE TABLE IF NOT EXISTS customers (
    customer_id INT PRIMARY KEY,
    full_name VARCHAR(150),
    date_of_birth DATE,
    country VARCHAR(50),
    city VARCHAR(100),
    risk_segment VARCHAR(50),
    joined_on DATE
);

-- Insertion de 2 lignes pour le test (Debezium captera ça au démarrage)
INSERT INTO customers (customer_id, full_name, date_of_birth, country, city, risk_segment, joined_on) 
VALUES 
(1001, 'Test User 1', '1990-01-01', 'Morocco', 'Casablanca', 'low', '2023-01-01'),
(1002, 'Test User 2', '1985-05-15', 'France', 'Paris', 'high', '2023-02-01')
ON CONFLICT (customer_id) DO NOTHING;